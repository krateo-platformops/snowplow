package cache

import (
	"bytes"
	"encoding/json"
	"testing"
)

// #1871 — the mark a widget key folds for "the request supplied this name, with
// the inline value" cannot be produced by a request: whatever JSON a request
// sends, its canonical form holds no raw control byte, and the marked form does.
func TestIssue1871_RequestCannotForgeTheSameAsInlineMark(t *testing.T) {
	marked := map[string]any{"x": MarkRequestSameAsInline("v")}
	markedForm, err := canonicaliseExtras(marked)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Count(markedForm, []byte{sameAsInlineMark}) != 1 {
		t.Fatalf("the marked form must hold the raw mark byte once: %q", markedForm)
	}

	// Requests that try to imitate it: the mark byte in a value, in a name, in a
	// nested value, escaped once and twice, the canonical text itself, the Go
	// type's shape, invalid UTF-8.
	attempts := []string{
		`{"x":"v"}`,
		`{"x":"v\u0001"}`,
		`{"x\u0001":"v"}`,
		`{"x":"v\\u0001"}`,
		`{"x":"\"v\"\u0001"}`,
		`{"x":{"value":"v"}}`,
		`{"x":{"Value":"v"}}`,
		`{"x":["v","\u0001"]}`,
		`{"x":{"v\u0001":"\u0001"}}`,
		`{"x":"v","\u0001":""}`,
		`{"x\":\"v\"\u0001":"v"}`,
		"{\"x\":\"v\xff\\u0001\"}",
	}
	// Every single byte value, as a \u escape, in the name and in the value.
	for b := 0; b < 256; b++ {
		esc := `\u00` + string("0123456789abcdef"[b>>4]) + string("0123456789abcdef"[b&15])
		attempts = append(attempts, `{"x":"v`+esc+`"}`, `{"x`+esc+`":"v"}`)
	}
	keyOf := func(extras map[string]any) string {
		return ComputeKey(ResolvedKeyInputs{CacheEntryClass: CacheEntryClassWidgetContent, Name: "w", PerPage: -1, Page: -1, Extras: extras})
	}
	markedKey, markedHash := keyOf(marked), HashExtras(marked)
	for _, js := range attempts {
		var m map[string]any
		if err := json.Unmarshal([]byte(js), &m); err != nil {
			t.Fatalf("attempt %q must be JSON a request can send: %v", js, err)
		}
		form, err := canonicaliseExtras(m)
		if err != nil {
			t.Fatal(err)
		}
		if i := bytes.IndexFunc(form, func(r rune) bool { return r < 0x20 }); i >= 0 {
			t.Fatalf("attempt %q: raw control byte in the canonical form %q", js, form)
		}
		if keyOf(m) == markedKey || HashExtras(m) == markedHash {
			t.Fatalf("attempt %q imitates the mark", js)
		}
	}

	// The mark also cannot run into the next name: two marked extras and one
	// marked extra differ, and so does which of the two is marked.
	seen := map[string]string{}
	for name, m := range map[string]map[string]any{
		"none":   {"x": "v", "y": "v"},
		"x":      {"x": MarkRequestSameAsInline("v"), "y": "v"},
		"y":      {"x": "v", "y": MarkRequestSameAsInline("v")},
		"x+y":    {"x": MarkRequestSameAsInline("v"), "y": MarkRequestSameAsInline("v")},
		"x only": {"x": MarkRequestSameAsInline("v")},
	} {
		k := keyOf(m)
		if prev, dup := seen[k]; dup {
			t.Fatalf("%q and %q share a key", name, prev)
		}
		seen[k] = name
	}
}

// SameExtrasValue is equality of the bytes the key folds, not Go equality.
func TestIssue1871_SameExtrasValueIsTheKeysOwnEquality(t *testing.T) {
	same := [][2]any{
		{int64(1), float64(1)},
		{"a", "a"},
		{nil, nil},
		{map[string]any{"a": int64(1), "b": "c"}, map[string]any{"b": "c", "a": float64(1)}},
		{[]any{int64(1), map[string]any{"b": "", "a": ""}}, []any{float64(1), map[string]any{"a": "", "b": ""}}},
	}
	for _, p := range same {
		if !SameExtrasValue(p[0], p[1]) {
			t.Errorf("%#v and %#v fold the same bytes", p[0], p[1])
		}
	}
	different := [][2]any{
		{int64(1), "1"}, {"a", "A"}, {nil, ""}, {nil, false}, {map[string]any{}, []any{}}, {[]any{"a", "b"}, []any{"b", "a"}},
		// No canonical form: equal to nothing, itself included.
		{func() {}, func() {}},
	}
	for _, p := range different {
		if SameExtrasValue(p[0], p[1]) {
			t.Errorf("%#v and %#v do not fold the same bytes", p[0], p[1])
		}
	}
}
