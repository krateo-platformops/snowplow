package yamlbody

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"
	"unicode/utf16"

	"go.yaml.in/yaml/v2"
)

func inUTF16(order binary.AppendByteOrder, text string) []byte {
	var b []byte
	for _, u := range utf16.Encode([]rune("\ufeff" + text)) {
		b = order.AppendUint16(b, u)
	}
	return b
}

func forms(text string) map[string][]byte {
	return map[string][]byte{
		"UTF-8": []byte(text), "UTF-8 with a mark": []byte("\ufeff" + text),
		"UTF-16LE": inUTF16(binary.LittleEndian, text), "UTF-16BE": inUTF16(binary.BigEndian, text),
	}
}

func TestHasDirectiveOrAlias(t *testing.T) {
	for text, want := range map[string]bool{
		"":                                  false,
		"%":                                 false,
		"%TAG":                              false,
		"metadata: {name: a}\n":             false,
		"%YAML 1.1\n---\na: b\n":            false,
		"a: b # %TAG ! x\n":                 false,
		"a: 100%TAG x\n":                    false,
		"%TAGS ! x\n---\na\n":               false,
		"a: Hello! R&D, a & b, 2*3, *.x\n":  false,
		"a: ?x=1&y=2 *bold*\n":              false,
		"a: !!str 7\nb: !<x> 7\nc: !x 7\n":  false,
		"a: &x 1\n":                         false,
		"a: \"*x\"\n":                       false,
		"a: &x 1\nb: *x\n":                  true,
		"{a: &x 1,b: *x}":                   true,
		"%TAG ! x\n---\na\n":                true,
		"%YAML 1.1\r%TAG\t! x\r---\ra\r":    true,
		"# %TAG ! x\n%TAG ! x\n---\na\n":    true,
		"a: R&D 2*x\nb: &x 1\nc: *x\n":      true,
		"a\n...\n%TAG ! x\n---\nb\n":        true,
		"# a comment\u2028%TAG ! x\n---\na": true,
	} {
		for form, body := range forms(text) {
			if got := HasDirectiveOrAlias(body); got != want {
				t.Errorf("RED: %q in %s: %v, want %v", text, form, got, want)
			}
		}
	}
	// The mark or its half alone, and a UTF-16 text that breaks off.
	for _, body := range []string{"\xff", "\xff\xfe", "\xfe\xff\x00", "\xff\xfe%\x00T"} {
		if HasDirectiveOrAlias([]byte(body)) {
			t.Errorf("RED: %q", body)
		}
	}
	body := []byte("metadata: {name: a}\n# a & b, *c, %TAG x\n")
	if n := testing.AllocsPerRun(10, func() { HasDirectiveOrAlias(body) }); n > 0 {
		t.Errorf("RED: %v allocations for a UTF-8 text", n)
	}
	if n := testing.AllocsPerRun(10, func() { Fits(body) }); n > 0 {
		t.Errorf("RED: Fits: %v allocations for a UTF-8 text", n)
	}
}

// UTF-16 is written once as UTF-8, into one buffer, whatever is broken in it.
func TestUTF16(t *testing.T) {
	units := []uint16{'a', ',', '\n', 0x85, 0xe9, 0x2028, 0xfffd, 0xfeff, 0xd83d, 0xde00, 0xdbff, 0xdfff, 0}
	for _, order := range []binary.AppendByteOrder{binary.LittleEndian, binary.BigEndian} {
		for _, a := range units {
			for _, b := range units {
				for _, c := range units {
					all := []uint16{0xfeff, a, b, c}
					var body []byte
					for _, u := range all {
						body = order.AppendUint16(body, u)
					}
					want := string(utf16.Decode(all))
					for _, body := range [][]byte{body, append(body, 'x')} {
						if got := string(utf8Of(body)); got != want {
							t.Errorf("RED: % x is %q, want %q", body, got, want)
						}
					}
				}
			}
		}
	}
	for _, body := range [][]byte{inUTF16(binary.LittleEndian, strings.Repeat("a\u20ac", 20_000)), inUTF16(binary.BigEndian, strings.Repeat("\U0001f600", 20_000))} {
		if n := testing.AllocsPerRun(10, func() { Readable(body) }); n > 1 {
			t.Errorf("RED: %v allocations for a UTF-16 text, want 1", n)
		}
		if n := cap(utf8Of(body)); n > len(body)*3/2 {
			t.Errorf("RED: a buffer of %d bytes for %d", n, len(body))
		}
	}
}

func TestReadable(t *testing.T) {
	for text, want := range map[string]bool{
		"metadata: {name: a}\n": true, "a: &x 1\nb: *x\n": false, "%TAG ! x\n---\na\n": false,
		strings.Repeat("\n", MaxEntries): true, strings.Repeat("\n", MaxEntries+1): false,
	} {
		for form, body := range forms(text) {
			if got := Readable(body); got != want {
				t.Errorf("RED: %.20q in %s: %v, want %v", text, form, got, want)
			}
		}
	}
	long := bytes.Repeat([]byte("x"), MaxBytes+1)
	if Readable(long) || !Readable(long[1:]) {
		t.Errorf("RED: %d bytes: %v; %d: %v", len(long), Readable(long), MaxBytes, Readable(long[1:]))
	}
}

func TestFits(t *testing.T) {
	// Of each form one that is as long as it may be, and one byte longer.
	for form, body := range forms("a: b\n#") {
		body = append(body, bytes.Repeat([]byte("x"), MaxBytes-len(body))...)
		if !Fits(body) {
			t.Errorf("RED: %d bytes in %s are not read", len(body), form)
		}
		if body = append(body, 'x'); Fits(body) {
			t.Errorf("RED: %d bytes in %s are read", len(body), form)
		}
	}
	for _, end := range []string{",", "[", "{", "\n", "\r", "\r\n", "\u0085", "\u2028", "\u2029"} {
		for _, n := range []int{MaxEntries - 1, MaxEntries, MaxEntries + 1} {
			for form, body := range forms("#" + strings.Repeat(end, n)) {
				if got := Fits(body); got != (n <= MaxEntries) {
					t.Errorf("RED: %d of %q in %s: %v", n, end, form, got)
				}
			}
		}
	}
	// The kinds of line end count together, and the two brackets; commas by themselves.
	for text, want := range map[string]bool{
		strings.Repeat("\n\u0085", MaxEntries/2):                          true,
		strings.Repeat("\n\u0085", MaxEntries/2) + "\u2028":               false,
		strings.Repeat("[{", MaxEntries/2):                                true,
		strings.Repeat("[{", MaxEntries/2) + "[":                          false,
		strings.Repeat("[,\n]}", MaxEntries):                              true,
		strings.Repeat(",\n", MaxEntries):                                 true,
		strings.Repeat("\n\r", MaxEntries/2):                              true, // one LF, then CR LF each time
		strings.Repeat("\n\r", MaxEntries/2) + strings.Repeat("\n", 5001): false,
	} {
		for form, body := range forms(text) {
			if got := Fits(body); got != want {
				t.Errorf("RED: %.12q... in %s: %v, want %v", text, form, got, want)
			}
		}
	}
}

// The library's error names the line it stands in: as many as have ended, and one.
func TestLineEnds_AreTheLibrarys(t *testing.T) {
	ends := []string{"\n", "\r", "\r\n", "\u0085", "\u2028", "\u2029", " ", "# a\u00a0", "# \u2027"}
	compared := 0
	for _, a := range ends {
		for _, b := range ends {
			for _, c := range ends {
				for form, body := range forms("# a" + a + b + c + "\n@") {
					var v any
					err := yaml.Unmarshal(body, &v)
					if err == nil {
						t.Fatalf("SETUP: %q in %s was read", body, form)
					}
					var line int
					if _, scan := fmt.Sscanf(err.Error(), "yaml: line %d:", &line); scan != nil {
						t.Fatalf("SETUP: no line in %q", err)
					}
					compared++
					if got := lineEnds(utf8Of(body)) + 1; got != line {
						t.Errorf("RED: %q in %s: line %d, the library says %d", body, form, got, line)
					}
				}
			}
		}
	}
	if want := 4 * len(ends) * len(ends) * len(ends); compared != want {
		t.Errorf("SETUP: %d texts, want %d", compared, want)
	}
}

// around are characters and marks that can stand before a directive, an anchor or
// an alias; texts are all of up to three of them.
var around = []string{" ", "\t", "\n", "\r", "\u0085", "\u2028", "\u2029", "\ufeff", "\u00a0", "a", "-", "?", ":", ",", "[", "]", "{", "}",
	"\"", "'", "#", "|", ">", "!", "%", "@", "`", "=", ".", "---", "...", "- ", ": ", "? ", "!!str ", "\"a\"", "'a'", "%YAML 1.1\n"}

func texts(upTo int, do func(string)) {
	do("")
	if upTo > 0 {
		for _, a := range around {
			texts(upTo-1, func(rest string) { do(a + rest) })
		}
	}
}

// values are the decoded documents of body, up to the first error.
func values(body []byte) string {
	var out strings.Builder
	dec := yaml.NewDecoder(bytes.NewReader(body))
	for {
		var v any
		if dec.Decode(&v) != nil {
			return out.String()
		}
		fmt.Fprintf(&out, "%#v\n", v)
	}
}

// Whatever the library reads as a directive or as an alias, HasDirectiveOrAlias finds.
func TestHasDirectiveOrAlias_FindsWhatTheLibraryReads(t *testing.T) {
	read := map[string]int{}
	check := func(kind, text string, isRead func(string) bool) {
		for form, body := range forms(text) {
			if !isRead(values(body)) {
				continue
			}
			read[kind+" "+form]++
			if !HasDirectiveOrAlias(body) {
				t.Errorf("RED: the library reads the %s of %q in %s", kind, text, form)
			}
		}
	}
	// With the directive the number is a text, without it the tag is unknown.
	tagged := func(v string) bool { return strings.Contains(v, `"7731"`) }
	texts(3, func(before string) {
		check("directive", before+"%TAG !a! tag:yaml.org,2002:\n--- !a!str 7731", tagged)
	})
	texts(1, func(between string) {
		check("directive", "%TAG"+between+"!a! tag:yaml.org,2002:\n--- !a!str 7731", tagged)
	})
	// The text has the anchor's value once; an alias brings it a second time.
	twice := func(v string) bool { return strings.Count(v, "zz") > 1 }
	texts(2, func(before string) {
		for _, form := range []string{"[%s&a zz,*a]", "[&a zz,%s*a]", "[&a zz,%s*a]]", "[&a zz,%s*a}]", "[&a zz,b%s*a]", "{b: &a zz,c%s*a}", "[&a zz,\"b\"%s*a]", "b: &a zz\nc%s*a", "b:%s&a zz\nc: *a", "- &a zz\n%s*a", "b: &a zz\n%s*a : c"} {
			check("alias", fmt.Sprintf(form, before), twice)
		}
	})
	// Behind a second byte order mark the library passes over the "x" and the "y".
	for form, body := range forms("\ufeff[\nx&a zz,\ny*a]") {
		if form == "UTF-8" {
			continue // it has one mark
		}
		if !twice(values(body)) {
			t.Errorf("SETUP: the library read no alias in %s: %q", form, values(body))
		}
		if !HasDirectiveOrAlias(body) {
			t.Errorf("RED: an alias behind a second mark in %s", form)
		}
	}
	for _, kind := range []string{"directive", "alias"} {
		for form := range forms("") {
			if n := read[kind+" "+form]; n < 10 {
				t.Errorf("SETUP: the library read %d %ss in %s", n, kind, form)
			}
		}
	}
	t.Logf("read by the library: %v", read)
}
