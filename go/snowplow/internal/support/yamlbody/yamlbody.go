// Package yamlbody tells from a YAML body, without decoding a value of it, which request
// bodies are read for an audit record and what an endpoint's answer has.
package yamlbody

import (
	"bytes"
	"encoding/binary"
	"strings"
	"unicode/utf16"
	"unicode/utf8"
)

const (
	// MaxBytes is the longest body that is read. A name stands near the start of a
	// body, and bodies longer than this are rarely written by hand.
	MaxBytes = 196_608
	// MaxEntries is the most commas of a body that is read, the most line ends and
	// the most opening brackets: the same holds for it.
	MaxEntries = 10_000
)

// Readable reports whether a YAML body is read for a record: it Fits, and it has
// none of what HasDirectiveOrAlias names.
func Readable(body []byte) bool {
	if len(body) > MaxBytes {
		return false
	}
	text := utf8Of(body)
	return fits(text) && !hasDirectiveOrAlias(text)
}

// Fits reports whether body is short enough to be read: at most MaxBytes, and at
// most MaxEntries commas, as many line ends and as many opening brackets ("[" and
// "{" together). It does not parse body.
//
// Line ends are counted as go.yaml.in/yaml/v2 counts them, in UTF-8 and UTF-16.
func Fits(body []byte) bool {
	return len(body) <= MaxBytes && fits(utf8Of(body))
}

func fits(text []byte) bool {
	return bytes.Count(text, []byte(",")) <= MaxEntries && lineEnds(text) <= MaxEntries &&
		bytes.Count(text, []byte("["))+bytes.Count(text, []byte("{")) <= MaxEntries
}

// lineEnds is how many lines of text end. CR LF ends one.
func lineEnds(text []byte) int {
	n := -bytes.Count(text, []byte("\r\n"))
	for _, b := range lineBreaks {
		n += bytes.Count(text, b)
	}
	return n
}

// HasDirectiveOrAlias reports whether body has a %TAG directive, or an anchor and an
// alias. A YAML body that has is not read for a record. It does not parse body. An
// "!", "&" or "*" that is part of a text is none of them.
//
// Every directive, anchor and alias go.yaml.in/yaml/v2 reads is found, in any
// document of body, in UTF-8 and UTF-16. A line of a quoted text can look like
// one, so true does not say that body has one.
func HasDirectiveOrAlias(body []byte) bool {
	return hasDirectiveOrAlias(utf8Of(body))
}

func hasDirectiveOrAlias(text []byte) bool {
	text = bytes.TrimPrefix(text, mark)
	return hasTagDirective(text) || hasMarkedName(text, '&') && hasMarkedName(text, '*')
}

// mark is the byte order mark.
var mark = []byte("\ufeff")

// utf8Of is body in UTF-8. Its byte order mark says what it is in. Half a pair of
// UTF-16 becomes U+FFFD; half a unit at the end is left out.
func utf8Of(body []byte) []byte {
	var order binary.ByteOrder
	switch {
	case bytes.HasPrefix(body, []byte("\xff\xfe")):
		order = binary.LittleEndian
	case bytes.HasPrefix(body, []byte("\xfe\xff")):
		order = binary.BigEndian
	default:
		return body
	}
	// Two bytes become three at most: a pair, which is four, becomes four.
	text := make([]byte, 0, len(body)/2*3)
	for ; len(body) >= 2; body = body[2:] {
		r := rune(order.Uint16(body))
		if utf16.IsSurrogate(r) && len(body) >= 4 {
			if pair := utf16.DecodeRune(r, rune(order.Uint16(body[2:]))); pair != utf8.RuneError {
				r, body = pair, body[2:]
			}
		}
		text = utf8.AppendRune(text, r)
	}
	return text
}

// hasTagDirective: a "%TAG" with a blank behind it begins a line of text.
func hasTagDirective(text []byte) bool {
	directive := []byte("%TAG")
	for from := 0; ; {
		i := bytes.Index(text[from:], directive)
		if i < 0 {
			return false
		}
		at := from + i
		from = at + len(directive)
		if from < len(text) && (text[from] == ' ' || text[from] == '\t') && beginsLine(text[:at]) {
			return true
		}
	}
}

// lineBreaks are the ones of YAML 1.1.
var lineBreaks = [][]byte{[]byte("\n"), []byte("\r"), []byte("\u0085"), []byte("\u2028"), []byte("\u2029")}

// beginsLine: what follows before is the first character of a line.
func beginsLine(before []byte) bool {
	for _, b := range lineBreaks {
		if bytes.HasSuffix(before, b) {
			return true
		}
	}
	return len(before) == 0
}

// hasMarkedName: text has sign where a value may begin, and a name right behind.
// In a text with a second byte order mark the library can pass over the first
// character of a line, whichever it is, so there a value may begin anywhere.
func hasMarkedName(text []byte, sign byte) bool {
	anywhere := bytes.Contains(text, mark)
	for from := 0; ; {
		i := bytes.IndexByte(text[from:], sign)
		if i < 0 {
			return false
		}
		at := from + i
		from = at + 1
		if from < len(text) && isNameByte(text[from]) && (anywhere || at == 0 || mayEndToken(text[at-1])) {
			return true
		}
	}
}

func isNameByte(b byte) bool {
	return b >= '0' && b <= '9' || b >= 'A' && b <= 'Z' || b >= 'a' && b <= 'z' || b == '_' || b == '-'
}

// mayEndToken: a value may begin right behind b. A byte of a character outside
// ASCII may belong to a line break.
func mayEndToken(b byte) bool {
	return b <= ' ' || b >= utf8.RuneSelf || strings.IndexByte(`"',[]{}:?`, b) >= 0
}
