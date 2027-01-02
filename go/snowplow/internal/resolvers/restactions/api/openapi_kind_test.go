//go:build integration

package api

// openapi_kind_test.go: the OpenAPI document snowplow builds from the CRDs against the one
// of a REAL API server (the kind cluster of this package's TestMain), after every kind of
// change. issue1896_discovery_kind_test.go has the cluster and the person who asks.
//
// EQUAL must be everything that comes from a CRD: each schema that is not one of the
// shared io.k8s.* definitions, the paths, and which operations each path has. The shared
// definitions and the query parameters are those of the Kubernetes version snowplow is
// built with, so they are not compared.
//
// It also writes down (RUN) how long after the CRD's event the API server still answers
// with the document from before.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

const kOpenAPIPath = "/openapi/v3/apis/" + k1896Group + "/v1"

var kOpenAPIGV = schema.GroupVersion{Group: k1896Group, Version: "v1"}

func TestOpenAPI_Kind_TheAPIServersOwnDocument(t *testing.T) {
	testenv.Test(t, features.New("openapi-document").
		Assess("after every change", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			kOpenAPIRun(t, cfg.Client().RESTConfig())
			return ctx
		}).Feature())
}

// kOpenAPIV is a version whose schema uses what a CRD's schema can, plus one field.
func kOpenAPIV(name string, served, storage bool, field string) any {
	v := k1896V(name, served, storage).(map[string]any)
	v["selectableFields"] = []any{map[string]any{"jsonPath": ".spec.size"}}
	v["schema"] = map[string]any{"openAPIV3Schema": map[string]any{"type": "object", "description": "A thing", "required": []any{"spec"}, "properties": map[string]any{
		"status": map[string]any{"type": "object", "x-kubernetes-preserve-unknown-fields": true},
		"spec": map[string]any{"type": "object", "required": []any{"size"},
			"x-kubernetes-validations": []any{map[string]any{"rule": "self.size != 'none'", "message": "no"}},
			"properties": map[string]any{
				field:      map[string]any{"type": "string", "description": "the field of this moment"},
				"size":     map[string]any{"type": "string", "enum": []any{"small", "large", "none"}, "default": "small"},
				"replicas": map[string]any{"type": "integer", "format": "int32", "minimum": int64(1), "maximum": int64(9), "nullable": true},
				"port":     map[string]any{"x-kubernetes-int-or-string": true, "anyOf": []any{map[string]any{"type": "integer"}, map[string]any{"type": "string"}}},
				"name":     map[string]any{"type": "string", "pattern": "^[a-z]+$", "maxLength": int64(20)},
				"labels":   map[string]any{"type": "object", "additionalProperties": map[string]any{"type": "string"}},
				"list": map[string]any{"type": "array", "x-kubernetes-list-type": "map", "x-kubernetes-list-map-keys": []any{"k"},
					"items": map[string]any{"type": "object", "required": []any{"k"}, "properties": map[string]any{"k": map[string]any{"type": "string"}, "v": map[string]any{"type": "number"}}}},
				"template": map[string]any{"type": "object", "x-kubernetes-embedded-resource": true, "x-kubernetes-preserve-unknown-fields": true},
			}}}}}
	return v
}

func kOpenAPIRun(t *testing.T, rc *rest.Config) {
	k := k1896Start(t, rc)
	both := func(what string, has, lacks []string) {
		t.Helper()
		schemas, paths := 0, 0
		k.until(what, func() (err error) {
			code, theirs := k.asPerson(kOpenAPIPath)
			ours, state := cache.OpenAPIDocument(context.Background(), kOpenAPIGV)
			if code != http.StatusOK || state != cache.Installed {
				return fmt.Errorf("the API server says %d, snowplow %v", code, state)
			}
			schemas, paths, err = kOpenAPISame(ours, theirs)
			for _, s := range has {
				if err == nil && !strings.Contains(string(ours), s) {
					err = fmt.Errorf("both agree, and neither has %s", s)
				}
			}
			for _, s := range lacks {
				if err == nil && strings.Contains(string(ours), s) {
					err = fmt.Errorf("both agree, and both still have %s", s)
				}
			}
			return err
		})
		t.Logf("RUN openapi %s: %d schemas and %d paths equal to the API server's", what, schemas, paths)
	}
	none := func(what string) {
		t.Helper()
		k.until(what, func() error {
			code, body := k.asPerson(kOpenAPIPath)
			if _, state := cache.OpenAPIDocument(context.Background(), kOpenAPIGV); code != http.StatusNotFound || len(body) != 0 || state != cache.NotInstalled {
				return fmt.Errorf("the API server says %d %q, snowplow %v", code, body, state)
			}
			return nil
		})
		t.Logf("RUN openapi %s: both say that there is none", what)
	}
	none("nobody serves the version")
	k.crd("gadgets", "Gadget", "Namespaced", nil, kOpenAPIV("v1", true, true, "fieldOne"))
	both("a CRD", []string{`"fieldOne"`, "example.issue1896.v1.Gadget", "gadgets/{name}/scale"}, nil)
	k.crd("widgets", "Widget", "Cluster", nil, kOpenAPIV("v1", true, true, "fieldTwo"))
	both("another one, cluster-wide", []string{`"fieldOne"`, `"fieldTwo"`, "/v1/widgets/{name}"}, nil)

	for i := range 5 { // the moment after the event: who has the change?
		field := fmt.Sprintf("fieldNew%d", i)
		k.crd("gadgets", "Gadget", "Namespaced", nil, kOpenAPIV("v1", true, true, field))
		end, late, old := time.Now().Add(90*time.Second), time.Time{}, 0
		for ; ; time.Sleep(time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("RED: 90 s after the change not both have %s", field)
			}
			if late.IsZero() {
				if ours, _ := cache.OpenAPIDocument(context.Background(), kOpenAPIGV); !strings.Contains(string(ours), field) {
					continue
				}
				late = time.Now()
			}
			if _, theirs := k.asPerson(kOpenAPIPath); strings.Contains(string(theirs), field) {
				break
			}
			old++
		}
		t.Logf("RUN openapi order: after snowplow had the change, the API server answered %d times with the old document, for %s", old, time.Since(late).Round(time.Millisecond))
	}
	both("a changed schema", []string{`"fieldNew4"`}, []string{`"fieldOne"`, `"fieldNew3"`})
	k.crd("widgets", "Widget", "Cluster", nil, kOpenAPIV("v1", false, false, "fieldTwo"), kOpenAPIV("v2", true, true, "fieldTwo"))
	// The API server leaves the schema in the document of the version until the CRD is deleted or
	// it starts again (cache/openapi_answer.go). So this one is not compared, only written down.
	k.until("one is not served any more", func() error {
		if ours, _ := cache.OpenAPIDocument(context.Background(), kOpenAPIGV); !strings.Contains(string(ours), `"fieldNew4"`) || strings.Contains(string(ours), "Widget") {
			return errors.New("snowplow still has it, or has nothing")
		}
		return nil
	})
	_, theirs := k.asPerson(kOpenAPIPath)
	t.Logf("RUN openapi one is not served any more: the API server still has its schema: %v", strings.Contains(string(theirs), "Widget"))
	k.until("who may read it", func() error {
		code, _ := k.asPerson(kOpenAPIPath)
		allowed, decided := requesterMayRead(k.ctx, buildCall(http.MethodGet, kOpenAPIPath))
		if code != http.StatusOK || !allowed || !decided {
			return fmt.Errorf("the API server says %d, snowplow says %v (decided: %v)", code, allowed, decided)
		}
		return nil
	})
	k.clean()
	none("the last CRD of the version is gone")
	if _, state := cache.OpenAPIDocument(context.Background(), schema.GroupVersion{Group: "apps", Version: "v1"}); state != cache.InstallUnknown {
		t.Errorf("RED: a built-in group: %v, want unknown", state)
	}
}

// kOpenAPISame compares what comes from the CRDs.
func kOpenAPISame(ours, theirs []byte) (schemas, paths int, err error) {
	type document struct {
		Paths      map[string]map[string]any `json:"paths"`
		Components struct {
			Schemas map[string]any `json:"schemas"`
		} `json:"components"`
	}
	var a, b document
	if err := errors.Join(json.Unmarshal(ours, &a), json.Unmarshal(theirs, &b)); err != nil {
		return 0, 0, err
	}
	own := func(d document) map[string]any {
		out := map[string]any{}
		for name, s := range d.Components.Schemas {
			if !strings.HasPrefix(name, "io.k8s.") {
				out[name] = s
			}
		}
		return out
	}
	operations := func(d document) map[string]string {
		out := map[string]string{}
		for path, item := range d.Paths {
			for method, op := range item {
				if o, ok := op.(map[string]any); ok {
					out[method+" "+path] = fmt.Sprint(o["operationId"])
				}
			}
		}
		return out
	}
	x, y := own(a), own(b)
	if !reflect.DeepEqual(x, y) {
		xs, _ := json.Marshal(x)
		ys, _ := json.Marshal(y)
		return 0, 0, fmt.Errorf("the schemas\nsnowplow       %s\nthe API server %s", xs, ys)
	}
	if p, q := operations(a), operations(b); !reflect.DeepEqual(p, q) {
		return 0, 0, fmt.Errorf("the paths\nsnowplow       %v\nthe API server %v", p, q)
	}
	return len(x), len(a.Paths), nil
}
