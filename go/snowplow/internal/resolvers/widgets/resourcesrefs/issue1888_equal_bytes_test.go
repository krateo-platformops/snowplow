// issue1888_equal_bytes_test.go — #1888: a reference that names no verb lists
// one entry per verb in a fixed order, so equal inputs give equal bytes.
package resourcesrefs

import (
	"bytes"
	"encoding/json"
	"testing"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

// Through the real Resolve, on both shapes that expand the verbs: a reference
// that resolves and a failure entry. 200 resolves: with the map walk, each one
// had four chances in five to start at another verb than the first did.
func TestIssue1888_AReferenceWithoutAVerbGivesTheSameBytesEveryTime(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	api := newF1564API(t)
	good := f1564Good()
	good.Verb = ""
	refs := []templatesv1.ResourceRef{good,
		{ID: "bad", APIVersion: "noverb1888.example.io/v1", Resource: "things"}}

	var first []byte
	for i := 0; i < 200; i++ {
		ctx, _, _ := f1564Ctx(api, nil)
		out, err := Resolve(ctx, refs)
		if err != nil {
			t.Fatal(err)
		}
		if n := len(f1564ByID(out, "good")); n != len(kubeToREST) {
			t.Fatalf("SETUP: a reference without a verb must give one entry per verb (%d), got %d", len(kubeToREST), n)
		}
		b, err := json.Marshal(out)
		if err != nil {
			t.Fatal(err)
		}
		if first == nil {
			first = b
			continue
		}
		if !bytes.Equal(b, first) {
			t.Fatalf("#1888 RED: resolve %d of the same references gave other bytes\nfirst: %s\nnow:   %s", i+1, first, b)
		}
	}
}

// The two lookups by verb and the order agree: every verb is listed once.
func TestIssue1888_TheVerbOrderCoversTheVerbMap(t *testing.T) {
	got := mapVerbs("")
	seen := map[string]bool{}
	for _, v := range got {
		if kubeToREST[v] == "" || seen[v] {
			t.Fatalf("mapVerbs(\"\") = %v: %q is unknown or listed twice", got, v)
		}
		seen[v] = true
	}
	if len(got) != len(kubeToREST) || got[0] != "get" {
		t.Fatalf("mapVerbs(\"\") = %v, want every verb of the map, the read first", got)
	}
}
