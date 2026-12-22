package cache

import "bytes"

// requestSameAsInline is an extras value of a widget key that the REQUEST
// supplied although the widget's own inline extras already fold an equal value
// under the same name (#1871).
//
// WHY. A widget key folds the inline extras and the declared request extras into
// one map, request winning. That map tells a request value apart from the inline
// one only when the two differ. When they are equal, a request carrying the name
// and a request not carrying it minted one key, although widgetDataTemplate sees
// the name only in the first. This type records the missing fact in the key.
//
// UNFORGEABLE. canonicaliseExtras writes the value followed by one raw 0x01
// byte. A request supplies names and values as JSON, and encoding/json escapes
// every control character it writes, so no name and no value a request can send
// puts a raw 0x01 byte into the canonical form.
//
// The type is unexported and lives only in key material (ResolvedKeyInputs.
// Extras of a widget cell). A resolve never reads it: a widget resolves with the
// request's own extras (ResolvedKeyInputs.RequestExtras).
type requestSameAsInline struct{ value any }

// sameAsInlineMark is the raw byte canonicaliseExtras writes after a
// requestSameAsInline value.
const sameAsInlineMark = 0x01

// MarkRequestSameAsInline returns v as the key material of a request extra equal
// to the inline extra of the same name (requestSameAsInline).
func MarkRequestSameAsInline(v any) any { return requestSameAsInline{value: v} }

// SameExtrasValue reports whether a and b are one value to a cache key: whether
// they have the same canonical form. The comparison must be the key's own, not a
// Go comparison: an inline 1 read from a CR is an int64 and a request's 1 is a
// float64, and the key writes both as 1. A value with no canonical form equals
// nothing.
func SameExtrasValue(a, b any) bool {
	ab, err := canonicaliseExtrasValue(a)
	if err != nil {
		return false
	}
	bb, err := canonicaliseExtrasValue(b)
	return err == nil && bytes.Equal(ab, bb)
}
