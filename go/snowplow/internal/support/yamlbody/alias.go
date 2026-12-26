package yamlbody

import (
	"bytes"
	"strings"

	"go.yaml.in/yaml/v2"
)

// HasDirective reports whether body has a %TAG directive. A line of a text that is
// not indented can look like one.
func HasDirective(body []byte) bool {
	return hasTagDirective(bytes.TrimPrefix(utf8Of(body), mark))
}

// HasBinaryTag reports whether body may have a value with the tag !!binary, however
// it is written. In a body without a %TAG directive that tag begins with "!!" or "!<".
func HasBinaryTag(body []byte) bool {
	text := bytes.TrimPrefix(utf8Of(body), mark)
	anywhere := bytes.Contains(text, mark)
	for i, b := range text {
		if b == '!' && i+1 < len(text) && (text[i+1] == '!' || text[i+1] == '<') && (anywhere || i == 0 || mayEndToken(text[i-1])) {
			return true
		}
	}
	return false
}

// UsesAlias reports whether a document of body has an alias and the anchor it stands
// for. An "&x" and a "*x" that are part of a text, a quote or a comment are none.
//
// The library looks an alias up while it parses, before it decodes a value. So most
// bodies are told by their text, and the others are parsed once more with other names
// behind "&": if a document can then not be parsed that could be before, it has one.
// No value is decoded. If no other name is left, or one could be read as something
// else, the answer is true.
func UsesAlias(body []byte) bool {
	text := bytes.TrimPrefix(utf8Of(body), mark)
	if !hasMarkedName(text, '&') || !hasMarkedName(text, '*') {
		return false
	}
	other, ok := withOtherNames(body, bytes.Contains(text, mark))
	return !ok || documents(other) < documents(body)
}

// firstLetters can begin a name. "-" can too, but it can also begin a list entry.
const firstLetters = "0123456789_ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"

// withOtherNames is body with another first letter in each name behind "&": one that
// no "*" of body has behind it. Nothing else changes, not even the length. ok is false
// if there is none. secondMark: body has a byte order mark that is not its beginning;
// the library can then pass over a "&" and read a "-" behind it as a list entry.
func withOtherNames(body []byte, secondMark bool) (other []byte, ok bool) {
	size, at := 1, 0 // of a character, and where an ASCII one has its byte
	switch {
	case bytes.HasPrefix(body, []byte("\xff\xfe")):
		size = 2
	case bytes.HasPrefix(body, []byte("\xfe\xff")):
		size, at = 2, 1
	}
	char := func(i int) byte {
		if size == 2 && body[i+1-at] != 0 {
			return 0
		}
		return body[i+at]
	}
	var taken [256]bool
	for i := 0; i+2*size <= len(body); i += size {
		if char(i) == '*' {
			taken[char(i+size)] = true
		}
	}
	free := strings.IndexFunc(firstLetters, func(r rune) bool { return !taken[r] })
	if free < 0 {
		return nil, false
	}
	other = bytes.Clone(body)
	for i := 0; i+2*size <= len(body); i += size {
		if char(i) != '&' || !isNameByte(char(i+size)) {
			continue
		}
		if secondMark && char(i+size) == '-' {
			return nil, false
		}
		other[i+size+at] = firstLetters[free]
	}
	return other, true
}

// documents is how many documents of body can be parsed, up to the first that cannot.
func documents(body []byte) int {
	dec := yaml.NewDecoder(bytes.NewReader(body))
	for n := 0; ; n++ {
		if dec.Decode(new(undecoded)) != nil {
			return n
		}
	}
}

// undecoded is any value, and decodes nothing of it.
type undecoded struct{}

func (*undecoded) UnmarshalYAML(func(any) error) error { return nil }

// UnmarshalText is what the library calls for a quoted "null" and "~".
func (*undecoded) UnmarshalText([]byte) error { return nil }
