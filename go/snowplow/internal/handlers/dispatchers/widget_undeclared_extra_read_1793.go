package dispatchers

// widget_undeclared_extra_read_1793.go — #1793: the READ side of the F6
// quarantine.
//
// A widget's cache keys fold only the extras its spec.keyExtras declares
// (effectiveKeyExtras), so a request carrying an undeclared extra derives the
// key of a request without it. The Put already declines such a request
// (requestExtrasFullyDeclared); this is the lookup's rule: a request that
// carries an extra the widget does NOT declare AND whose resolve can READ is a
// lookup MISS on both lookups (per-user and content cell), resolved fresh and
// not stored. A widget that cannot read the extra keeps its hits: every page
// sends URL and route parameters as extras (#809), and for most widgets they are
// noise.
//
// "Read" is the read-set analysis over every template the widget resolve
// evaluates and feeds the request extras to: widgetDataTemplate, the
// resourcesRefsTemplate iterator and fields (resolveWidgetData,
// resolveResourceRefs in resolvers/widgets/resolve.go), and the apiRef
// RESTAction's templates (apiref.ExtrasRead). jqsupport.RootKeys is the
// analysis. What it cannot prove unread counts as read.
//
// The keys are FROZEN: nothing here changes key derivation or its format.
//
// The analysis runs once per widget version (memoised on the widget's
// resourceVersion), not per request; a request with no undeclared extra pays
// one map scan.

import (
	"context"
	"expvar"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jqutil"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets/apiref"
	"github.com/krateo-platformops/snowplow/internal/viewercontext"
	"k8s.io/utils/ptr"
)

// widgetSelfExtrasRead is what the widget's OWN spec reads (its templates), plus
// the apiRef whose RESTAction receives the extras.
type widgetSelfExtrasRead struct {
	rv     string
	read   api.ExtrasRead
	hasRef bool
	// apiRefErr: spec.apiRef is present but unreadable; the RESTAction is
	// unknown, so every key is read.
	apiRefErr bool
}

// widgetSelfExtrasReadMemo holds ONE entry per widget (gvr/namespace/name),
// replaced when the widget's resourceVersion moves.
var widgetSelfExtrasReadMemo sync.Map

// ResetWidgetExtrasReadMemoForTest drops the widget memo, and the RESTAction one.
func ResetWidgetExtrasReadMemoForTest() {
	widgetSelfExtrasReadMemo.Range(func(k, _ any) bool { widgetSelfExtrasReadMemo.Delete(k); return true })
	apiref.ResetExtrasReadMemoForTest()
}

// analyzeWidgetSelfExtrasRead is the read set of the widget's own templates.
// Each is read through the accessor the resolve reads it with; where the
// resolve fail-softs on a read error the analysis answers All instead (it must
// not under-approximate).
func analyzeWidgetSelfExtrasRead(cr map[string]any) widgetSelfExtrasRead {
	var out widgetSelfExtrasRead
	if wdt, err := widgets.GetWidgetDataTemplate(cr); err != nil {
		out.read.All = true
	} else {
		for _, it := range wdt {
			out.read.AddTemplate(it.Expression, true)
		}
	}
	if rrt, err := widgets.GetResourcesRefsTemplate(cr); err != nil {
		out.read.All = true
	} else {
		for _, it := range rrt {
			// An iterated template renders its fields from the iterator's
			// elements; only the iterator reads the dict. A non-iterated one
			// renders its fields from the dict.
			if q, ok := jqutil.MaybeQuery(ptr.Deref(it.Iterator, "")); ok && q != "" {
				out.read.AddTemplate(*it.Iterator, true)
				continue
			}
			t := it.Template
			for _, f := range []string{t.ID, t.APIVersion, t.Name, t.Namespace, t.Resource} {
				out.read.AddTemplate(f, true)
			}
		}
	}
	if widgets.HasApiRef(cr) {
		out.hasRef = true
		if _, err := widgets.GetApiRef(cr); err != nil {
			out.apiRefErr = true
		}
	}
	return out
}

// undeclaredReadExtras returns the request extras the widget does not declare
// AND whose resolve can read, sorted. Empty means the lookups are unchanged.
//
// readable, when non-nil, receives the subset the analysis NAMES as read; the
// rest are unprovable (All) and carry no key name onto a counter label.
func undeclaredReadExtras(ctx context.Context, gvrKey, ns, name string, cr map[string]any, extras map[string]any) (read, unprovable []string) {
	if len(extras) == 0 {
		return nil, nil
	}
	declared := widgets.GetKeyExtras(cr)
	declaredSet := make(map[string]struct{}, len(declared))
	for _, k := range declared {
		declaredSet[k] = struct{}{}
	}
	inline := hasInlineGETRef(cr)
	var cand []string
	for k := range extras {
		if _, ok := declaredSet[k]; ok {
			continue
		}
		// The same exclusions as requestExtrasFullyDeclared: the identity axis
		// and tz are stripped from the resolve input when undeclared, so they
		// cannot shape the body.
		if _, ok := viewerContextKeys[k]; ok && !(viewercontext.ClientAsserted(k) && inline) {
			continue
		}
		cand = append(cand, k)
	}
	if len(cand) == 0 {
		return nil, nil
	}
	// #777 b′: no extras-reading spec surface, so no path from an extra to the
	// body. The analysis below agrees (an empty read set); this is the cheap
	// decision for the widgets the exemption exists for.
	if widgets.WidgetReadsNoRequestExtras(cr) {
		return nil, nil
	}

	self := widgetSelfRead(gvrKey, ns, name, cr)
	reads := self.read
	if inline {
		// Embedded inline children receive the RAW request extras
		// (embedInlineChildren); what they read is not analysed here.
		reads.All = true
	}
	if self.apiRefErr {
		reads.All = true
	}
	// The apiRef RESTAction is read only when some candidate is not already
	// decided by the widget's own templates.
	var ra api.ExtrasRead
	raLoaded := false
	loadRA := func() {
		if raLoaded {
			return
		}
		raLoaded = true
		if self.hasRef && !self.apiRefErr {
			ref, _ := widgets.GetApiRef(cr)
			ra = apiref.ExtrasRead(ctx, ref)
		}
	}
	sort.Strings(cand)
	for _, k := range cand {
		if _, ok := reads.Keys[k]; ok {
			read = append(read, k)
			continue
		}
		if reads.All {
			unprovable = append(unprovable, k)
			continue
		}
		loadRA()
		switch {
		case ra.All:
			unprovable = append(unprovable, k)
		case ra.Reads(k):
			read = append(read, k)
		}
	}
	return read, unprovable
}

func widgetSelfRead(gvrKey, ns, name string, cr map[string]any) widgetSelfExtrasRead {
	rv := ""
	if md, ok := cr["metadata"].(map[string]any); ok {
		rv, _ = md["resourceVersion"].(string)
	}
	key := gvrKey + "|" + ns + "/" + name
	if rv != "" {
		if v, ok := widgetSelfExtrasReadMemo.Load(key); ok {
			if e := v.(widgetSelfExtrasRead); e.rv == rv {
				return e
			}
		}
	}
	e := analyzeWidgetSelfExtrasRead(cr)
	e.rv = rv
	if rv != "" {
		widgetSelfExtrasReadMemo.Store(key, e)
	}
	return e
}

// ---- signals ----------------------------------------------------------------

// unanalysableExtraKey labels a miss whose key the analysis could not name: the
// widget's templates cannot be bounded, so any extra counts as read. The label
// is a constant; a client-chosen key name never becomes one.
const unanalysableExtraKey = "_unanalysable"

type undeclaredReadMissKey struct{ gvr, key string }

var (
	undeclaredReadMissMu     sync.Mutex
	undeclaredReadMissCounts = map[undeclaredReadMissKey]uint64{}
	undeclaredReadMissTotal  atomic.Uint64
	// undeclaredReadWarned holds the widgets already warned about (gvr/ns/name):
	// one WARN per widget, not per request.
	undeclaredReadWarned sync.Map
	undeclaredReadOnce   sync.Once
)

// noteUndeclaredExtraReadMiss counts one lookup miss per key, labelled by widget
// GVR and key name (the keys the widget's templates name; never a value, never
// an identity), and warns once per widget.
func noteUndeclaredExtraReadMiss(ctx context.Context, gvr, ns, name string, read, unprovable []string) {
	undeclaredReadMissTotal.Add(1)
	undeclaredReadMissMu.Lock()
	for _, k := range read {
		undeclaredReadMissCounts[undeclaredReadMissKey{gvr, k}]++
	}
	if len(unprovable) > 0 {
		undeclaredReadMissCounts[undeclaredReadMissKey{gvr, unanalysableExtraKey}]++
	}
	undeclaredReadMissMu.Unlock()

	if _, dup := undeclaredReadWarned.LoadOrStore(gvr+"|"+ns+"/"+name, struct{}{}); dup {
		return
	}
	log := xcontext.Logger(ctx)
	if log == nil {
		log = slog.Default()
	}
	log.WarnContext(ctx, "Widget reads a request extra it does not declare in spec.keyExtras; serving a fresh resolve and not caching it (add the key to spec.keyExtras to cache it per value)",
		slog.String("gvr", gvr),
		slog.String("widget_namespace", ns),
		slog.String("widget_name", name),
		slog.Any("keys", read),
		slog.Bool("unanalysable_templates", len(unprovable) > 0),
	)
}

// UndeclaredExtraReadMissSnapshot is the counter by {gvr, key}.
func UndeclaredExtraReadMissSnapshot() map[[2]string]uint64 {
	undeclaredReadMissMu.Lock()
	defer undeclaredReadMissMu.Unlock()
	out := make(map[[2]string]uint64, len(undeclaredReadMissCounts))
	for k, v := range undeclaredReadMissCounts {
		out[[2]string{k.gvr, k.key}] = v
	}
	return out
}

// ResetUndeclaredExtraReadMissForTest zeroes the counter and the once-per-widget
// WARN memo.
func ResetUndeclaredExtraReadMissForTest() {
	undeclaredReadMissMu.Lock()
	undeclaredReadMissCounts = map[undeclaredReadMissKey]uint64{}
	undeclaredReadMissMu.Unlock()
	undeclaredReadMissTotal.Store(0)
	undeclaredReadWarned.Range(func(k, _ any) bool { undeclaredReadWarned.Delete(k); return true })
}

func registerUndeclaredExtraReadMetrics() {
	undeclaredReadOnce.Do(func() {
		expvar.Publish("snowplow_widget_undeclared_extra_read_miss_total", expvar.Func(func() any {
			snap := UndeclaredExtraReadMissSnapshot()
			out := make(map[string]uint64, len(snap))
			for k, v := range snap {
				out[k[0]+"|"+k[1]] = v
			}
			return out
		}))
	})
}
