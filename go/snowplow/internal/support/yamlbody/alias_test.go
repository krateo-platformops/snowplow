package yamlbody

import (
	"fmt"
	"strings"
	"testing"
)

func TestUsesAlias(t *testing.T) {
	var everyLetter strings.Builder
	for _, r := range firstLetters {
		everyLetter.WriteString("*" + string(r))
	}
	for text, want := range map[string]bool{
		"a: &x 1\nb: *x\n":                      true,
		"{a: &x 1,b: *x}":                       true,
		"&x a: 1\n*x : 2\n":                     true,
		"- &x 1\n- &x 2\n- *x\n":                true, // the name is given twice
		"a: &x {b: 1}\nc: {<<: *x}\n":           true,
		"a: &x [*x]\n":                          true,
		"a: &-x 1\nb: *-x\n":                    true,
		"a: &0 1\nb: *0\n":                      true,
		"a: &x 1\nb: [*0, *x]\n":                false, // *0 stands for nothing
		"a: R&D 2*x\nb: &x 1\nc: *x\n":          true,
		"a: use &x and *x\nb: &x 1\nc: *x\n":    true,
		"a: 1\n---\nb: &x 1\nc: *x\n":           true, // in the second document
		"'null'\n---\na: &x 1\nb: *x\n":         true, // behind a text that is written null
		"a: &x 1\nb: *x\n---\n'":                true, // and the second is broken
		"a: !!binary &x aGk=\nb: *x\n":          true,
		"":                                      false,
		"a: use &x and *x here\n":               false,
		"a: 'b, &x, *x'\n":                      false,
		"a: \"&x\\n*x\"\n":                      false,
		"a: 1 # &x *x\n":                        false,
		"a: |\n  &x\n  *x\n  - *x\n":            false,
		"a: >\n  &x\n  *x\n":                    false,
		"a: &x 1\n":                             false,
		"a: &x 1\nb: '*x'\n":                    false,
		"a: *x\n":                               false,
		"a: &x 1\nb: *y\n":                      false,
		"a: &x 1\n---\nb: *x\n":                 false, // another document's anchor
		"a: &x 1\nb: *x c\n":                    false, // no YAML
		"a: R&D, **bold**, [&x](*y)\n":          false,
		"a: &x 1 # " + everyLetter.String():     true, // no name is left, so it is not known
		"a: \"&x " + everyLetter.String() + `"`: true,
	} {
		for form, body := range forms(text) {
			if got := UsesAlias(body); got != want {
				t.Errorf("RED: %q in %s: %v, want %v", text, form, got, want)
			}
		}
	}
	// Behind a second byte order mark a "&" can be passed over, and "-" is a list entry.
	for form, body := range forms("\ufeff- a\n- '&-x *y'\n") {
		if want := form != "UTF-8"; UsesAlias(body) != want {
			t.Errorf("RED: a second mark in %s: %v, want %v", form, !want, want)
		}
	}
	for _, body := range []string{"&", "*", "&x*", "\xff\xfe&\x00x\x00*", "\xfe\xff\x00&\x00x\x00*\x00", "\xff\xfe"} {
		if UsesAlias([]byte(body)) {
			t.Errorf("RED: %q", body)
		}
	}
	body := []byte("a: R&D, a & b, 2*3, '*x'\n")
	if n := testing.AllocsPerRun(10, func() { UsesAlias(body) }); n > 0 {
		t.Errorf("RED: %v allocations for a text without an anchor", n)
	}
}

func TestHasDirectiveAndBinaryTag(t *testing.T) {
	for text, want := range map[string][2]bool{
		"": {}, "a: Hello! !x b != c !\n": {}, "a: !str b\n": {}, "a: 100%TAG x!!y\n": {}, "a: &x 1\nb: *x\n": {}, "%YAML 1.1\n---\na: b\n": {},
		"%TAG ! x\n---\na\n": {true, false}, "# a\n%TAG ! x\n---\n!!binary aGk=\n": {true, true},
		"!!binary aGk=": {false, true}, "a: !!b%69nary aGk=\n": {false, true}, "[?!<tag:yaml.org,2002:binary> aGk=]": {false, true}, "{\"a\":!!binary aGk=}": {false, true},
	} {
		for form, body := range forms(text) {
			if got := [2]bool{HasDirective(body), HasBinaryTag(body)}; got != want {
				t.Errorf("RED: %q in %s: %v, want %v", text, form, got, want)
			}
		}
	}
}

// UsesAlias says what the library does: the text has the anchor's value once, and an
// alias brings it a second time.
func TestUsesAlias_IsWhatTheLibraryReads(t *testing.T) {
	seen := map[string]int{}
	texts(2, func(before string) {
		for _, frame := range []string{"[%s&a zz,*a]", "[&a zz,%s*a]", "[&a zz,%s*a]]", "[&a zz,b%s*a]", "{b: &a zz,c%s*a}", "[&a zz,\"b\"%s*a]", "b: &a zz\nc%s*a", "b:%s&a zz\nc: *a",
			"- &a zz\n%s*a", "b: &a zz\n%s*a : c", "b: 'zz &a%s*a'", "- |\n zz &a\n %s*a", "- &a zz\n#%s*a", "&a zz\n---\n%s*a", "- &a zz%s- *a\n---\n- b"} {
			text := fmt.Sprintf(frame, before)
			for form, body := range forms(text) {
				got, all := values(body), documents(body)
				if read := strings.Count(got, "\n"); read != all {
					continue // parsed, but no value: a list as a key
				}
				want := strings.Count(got, "zz") > 1
				seen[fmt.Sprint(form, " ", want)]++
				if UsesAlias(body) != want {
					t.Errorf("RED: %q in %s: %v, and the library reads %s", text, form, !want, got)
				}
			}
		}
	})
	for form := range forms("") {
		for _, want := range []bool{true, false} {
			if n := seen[fmt.Sprint(form, " ", want)]; n < 100 {
				t.Errorf("SETUP: %d texts in %s with %v", n, form, want)
			}
		}
	}
	// The library passes over the "x" and the "y".
	for form, body := range forms("\ufeff[\nx&a zz,\ny*a]") {
		if want := strings.Count(values(body), "zz") > 1; UsesAlias(body) != want || want != (form != "UTF-8") {
			t.Errorf("RED: behind a second mark in %s: %v, the library %v", form, UsesAlias(body), want)
		}
	}
	t.Logf("compared: %v", seen)
}
