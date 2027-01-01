// nested_write.go — #943: whether a resolve may write is known before its first stage,
// also when the write is in a RESTAction that a `resolve: true` stage reaches.
//
// declaredWriteStage sees the RESTAction's own stages. A write of a RESTAction it
// resolves in-process was seen only when that one ran. When it did not run (its stage
// waits for an item, a time, another stage), the outer answer was stored, and a call
// that found it stored did not send a write that had fallen due since.
//
// So the resolve asks before it runs: does anything that a `resolve: true` stage names,
// directly or through others, declare a write? It reads the referenced objects from
// snowplow's own copy and runs nothing. What it cannot know it takes for a write: a
// path with a template in it, an object that is not there or cannot be read. The
// consequence is that the answer is computed at each call, never that a write is lost.
// One missing object is no write: one of a type that is not installed, its name taken as a
// plural and as a singular (cache.NameStateOf). There is nothing to run until a CRD or an
// API server brings the type, so the cell depends on what the CRDs and the APIService say
// of it (#1882). While snowplow isn't sure of that, and for an installed widget type under
// another name than its plural, it takes the object for a write.
//
// The cell depends on every object the question read, reached by the resolve or not: one
// that gains a write stage later changes the answer to the question, and the stored
// answer has to go.
//
// A RESTAction without `resolve: true` costs one look at each of its stages.
package api

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/krateo-platformops/plumbing/maps"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// nestedObject is a RESTAction or a widget that a resolve runs in-process.
type nestedObject struct {
	gvr             schema.GroupVersionResource
	namespace, name string
}

// nestedTarget is the object that a GET of path resolves in-process: a single object of
// this cluster that is a RESTAction or a widget (templates.RouteKey, the decision the
// /call dispatcher makes, so every widget kind qualifies, #1795). ok=false for a list,
// an external, templated or malformed path, and any other kind. It is the one rule of
// the stage that resolves (maybeResolveInProcess) and of mayWriteNested, which looks
// ahead for it.
//
// A query changes nothing: a query on a single object names the same object, and the stage
// resolves it and drops the query. A list, with or without one, is no target.
func nestedTarget(path string) (nestedObject, bool) {
	gvr, ns, name, ok := cache.ParseAPIServerPathToDep(path)
	if !ok || name == "" {
		return nestedObject{}, false
	}
	switch templates.RouteKey(gvr) {
	case templates.RouteRESTActions, templates.RouteWidgets:
		return nestedObject{gvr, ns, name}, true
	}
	return nestedObject{}, false
}

// mayWriteNested reports whether a RESTAction that opts resolves in-process may write.
func mayWriteNested(ctx context.Context, opts ResolveOptions) bool {
	if !resolvesNested(opts.Items) {
		return false
	}
	// Nothing is stored, or nothing is resolved in-process: there is no question.
	if cache.Disabled() || nestedCallResolver == nil {
		return false
	}
	w := nestedWalk{seen: map[nestedObject]struct{}{}}
	w.seen[nestedObject{gvr: restActionGVR, namespace: opts.RESTActionNamespace, name: opts.RESTActionName}] = struct{}{}
	if !w.follow(opts.Items) {
		return true
	}
	for len(w.todo) > 0 {
		next := w.todo[len(w.todo)-1]
		w.todo = w.todo[:len(w.todo)-1]
		if !w.visit(ctx, next) {
			return true
		}
	}
	return false
}

// resolvesNested reports whether a stage has `resolve: true`.
func resolvesNested(items []*templates.API) bool {
	for _, a := range items {
		if a != nil && ptr.Deref(a.Resolve, false) {
			return true
		}
	}
	return false
}

var restActionGVR = schema.GroupVersionResource{Group: templates.Group, Version: templates.Version, Resource: "restactions"}

// nestedWalk visits each object once per version that names it: one version may not be
// installed while another is. References in a circle end, also through several versions:
// only an object that was read adds to the walk, and it adds what its literal paths name,
// so there is an end to what can be added, and nothing is added twice.
type nestedWalk struct {
	seen map[nestedObject]struct{}
	todo []nestedObject
}

func (w *nestedWalk) add(o nestedObject) {
	if _, dup := w.seen[o]; dup {
		return
	}
	w.seen[o] = struct{}{}
	w.todo = append(w.todo, o)
}

// follow adds what the stages resolve in-process. false: that is not known from the
// stages alone, because a path has a template.
func (w *nestedWalk) follow(items []*templates.API) bool {
	for _, a := range items {
		if a == nil || !ptr.Deref(a.Resolve, false) || !isPlainGet(a.Verb) {
			continue
		}
		if strings.Contains(a.Path, "${") {
			return false
		}
		if o, ok := nestedTarget(a.Path); ok {
			w.add(o)
		}
	}
	return true
}

// visit reads o and adds what it resolves in turn. false: o may write.
func (w *nestedWalk) visit(ctx context.Context, o nestedObject) bool {
	// Before the read, so that a change in between is a change of the cell's inputs.
	if l1Key := cache.L1KeyFromContext(ctx); l1Key != "" {
		cache.Deps().Record(ctx, l1Key, o.gvr, o.namespace, o.name)
	}
	rw := cache.Global()
	if rw == nil {
		return false
	}
	rw.EnsureResourceTypeFor(ctx, o.gvr) // a type nobody has read yet is known at a later call
	obj, ok := rw.GetObject(ctx, o.gvr, o.namespace, o.name)
	if !ok || obj == nil {
		// #1882: a type that is not installed has no object that could write. By its name,
		// not by the plural alone: the in-process read finds an installed type by its
		// singular too. A servable informer proves that the type is there, so it is asked
		// first, as in not_installed.go. The state is read before the dependency is
		// recorded: a change in between has moved what the dependency is on, and the Put
		// compares that.
		if rw.IsServable(o.gvr) || cache.NameStateOf(o.gvr) != cache.NotInstalled {
			return false
		}
		cache.Deps().RecordNameState(ctx, cache.L1KeyFromContext(ctx), o.gvr)
		return true
	}
	if templates.RouteKey(o.gvr) == templates.RouteWidgets {
		return w.visitWidget(obj.Object)
	}
	var cr templates.RESTAction
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &cr); err != nil {
		return false
	}
	return declaredWriteStage(cr.Spec.API) == "" && w.follow(cr.Spec.API)
}

// visitWidget adds the RESTAction the widget's apiRef names: a widget always resolves it.
func (w *nestedWalk) visitWidget(obj map[string]any) bool {
	ref, err := WidgetApiRef(obj)
	if err != nil {
		return false
	}
	if ref.Name == "" || ref.Namespace == "" {
		return true // apiref.Resolve reads nothing
	}
	gv, err := schema.ParseGroupVersion(ref.APIVersion)
	if err != nil {
		return false
	}
	o := nestedObject{gv.WithResource(ref.Resource), ref.Namespace, ref.Name}
	if templates.RouteKey(o.gvr) != templates.RouteRESTActions {
		return false
	}
	w.add(o)
	return true
}

// WidgetApiRef is the reference in a widget's spec.apiRef; the zero reference when it
// has none.
func WidgetApiRef(obj map[string]any) (templates.ObjectReference, error) {
	src, ok, err := maps.NestedMapNoCopy(obj, "spec", "apiRef")
	if !ok || err != nil {
		return templates.ObjectReference{}, err
	}
	dat, err := json.Marshal(src)
	if err != nil {
		return templates.ObjectReference{}, err
	}
	ref := templates.ObjectReference{Resource: restActionGVR.Resource, APIVersion: restActionGVR.GroupVersion().String()}
	err = json.Unmarshal(dat, &ref)
	return ref, err
}
