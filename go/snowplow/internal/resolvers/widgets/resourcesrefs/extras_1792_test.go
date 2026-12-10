//go:build unit || integration

package resourcesrefs

// extras_1792_test.go — #1792: a resourcesRefs item's own extras.
//
//	(a) a plain ref's extras are copied to its result, next to path and never
//	    inside it; a ref without extras serves the shape it always did (no
//	    "extras" key);
//	(b) a ref whose extras name `slice` or a viewer-context key is a failure
//	    entry in the #1564 form (id, verb, allowed:false, no path, `error`
//	    with a 400), the other refs resolve unaffected, and the entry, the
//	    log line and the count name the keys, never a value.

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

func TestExtras1792_PlainRefCopiesExtrasNextToPath(t *testing.T) {
	api := newF1564API(t)
	ctx, _, _ := f1564Ctx(api, nil)

	ref := f1564Good()
	ref.ID = "withextras"
	ref.Extras = map[string]string{"currency": "EUR", "region": "eu"}
	out, err := Resolve(ctx, []templatesv1.ResourceRef{f1564Good(), ref})
	if err != nil {
		t.Fatal(err)
	}
	assertGoodUnaffected(t, out)

	got := f1564ByID(out, "withextras")
	if len(got) != 1 {
		t.Fatalf("want one entry, got %+v", got)
	}
	e := got[0]
	if len(e.Extras) != 2 || e.Extras["currency"] != "EUR" || e.Extras["region"] != "eu" {
		t.Fatalf("extras not carried to the result: %+v", e.Extras)
	}
	if strings.Contains(e.Path, "extras") || strings.Contains(e.Path, "EUR") {
		t.Fatalf("extras must NOT be folded into path: %q", e.Path)
	}
	// The result's copy is its own: mutating it must not reach the ref.
	e.Extras["currency"] = "mutated"
	if ref.Extras["currency"] != "EUR" {
		t.Fatal("the result shares the ref's extras map")
	}

	// A ref with none serves the shape it always did.
	plain := f1564ByID(out, "good")[0]
	if plain.Extras != nil {
		t.Fatalf("a ref without extras must carry none: %+v", plain.Extras)
	}
	b, _ := json.Marshal(plain)
	if strings.Contains(string(b), `"extras"`) {
		t.Fatalf("a ref without extras must not encode an extras key: %s", b)
	}
	b, _ = json.Marshal(f1564ByID(out, "withextras")[0])
	if !strings.Contains(string(b), `"extras":{`) {
		t.Fatalf("a ref with extras encodes them: %s", b)
	}
}

func TestExtras1792_ReservedKeysAreAFailureEntry(t *testing.T) {
	for _, key := range []string{"slice", "username", "groups", "displayName", "tz"} {
		t.Run(key, func(t *testing.T) {
			api := newF1564API(t)
			ctx, recs, sink := f1564Ctx(api, nil)
			before := FailedRefSnapshot()

			bad := f1564Good()
			bad.ID = "bad"
			bad.Extras = map[string]string{"ok": "v-1792-sentinel", key: "v-1792-secret"}
			out, err := Resolve(ctx, []templatesv1.ResourceRef{f1564Good(), bad})
			if err != nil {
				t.Fatal(err)
			}
			assertGoodUnaffected(t, out)
			e := assertFailureEntry(t, out, "bad", http.StatusBadRequest, "BadRequest")
			if e.Extras != nil {
				t.Fatalf("a failure entry carries no extras: %+v", e.Extras)
			}
			if !strings.Contains(e.Error.Message, key) {
				t.Fatalf("the message must name the refused key %q: %q", key, e.Error.Message)
			}
			for _, leak := range []string{"v-1792-secret", "v-1792-sentinel"} {
				if strings.Contains(e.Error.Message, leak) {
					t.Fatalf("the message must never carry a value: %q", e.Error.Message)
				}
			}

			if len(*recs) != 1 || (*recs)[0].level != slog.LevelWarn || (*recs)[0].attrs["reason"] != FailedRefExtrasReserved {
				t.Fatalf("want one WARN with reason %q; got %+v", FailedRefExtrasReserved, *recs)
			}
			for _, v := range (*recs)[0].attrs {
				if strings.Contains(v, "v-1792") {
					t.Fatalf("the log line must never carry a value: %q", v)
				}
			}
			after := FailedRefSnapshot()
			if after[FailedRefExtrasReserved] != before[FailedRefExtrasReserved]+1 {
				t.Fatalf("count %d -> %d, want +1", before[FailedRefExtrasReserved], after[FailedRefExtrasReserved])
			}
			if sink.Count() == 0 {
				t.Fatal("the stage-error sink must be bumped: the partial widget is served, never persisted")
			}
		})
	}
}

func TestExtras1792_DiscoveryNotConsultedForARefusedRef(t *testing.T) {
	api := newF1564API(t)
	ctx, _, _ := f1564Ctx(api, nil)
	bad := templatesv1.ResourceRef{ID: "bad", APIVersion: "never1792.example.io/v1", Resource: "things", Name: "x", Namespace: "ns", Verb: "GET",
		Extras: map[string]string{"slice": "x"}}
	if _, err := Resolve(ctx, []templatesv1.ResourceRef{bad}); err != nil {
		t.Fatal(err)
	}
	if n := api.gets.Load(); n != 0 {
		t.Fatalf("a refused ref is refused statically, before any lookup; discovery was asked %d times", n)
	}
}
