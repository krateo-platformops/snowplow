package credhttp

// documented_causes_1681_test.go (#1681): the set of upstream cause reasons that pass through
// DecodeUpstreamStatus is exactly Kubernetes' 13 documented metav1.CauseType values.

import (
	"sort"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestDocumentedCauseTypes_1681_AreExactlyTheThirteen(t *testing.T) {
	constants := []string{
		string(metav1.CauseTypeFieldValueNotFound), string(metav1.CauseTypeFieldValueRequired),
		string(metav1.CauseTypeFieldValueDuplicate), string(metav1.CauseTypeFieldValueInvalid),
		string(metav1.CauseTypeFieldValueNotSupported), string(metav1.CauseTypeForbidden),
		string(metav1.CauseTypeTooLong), string(metav1.CauseTypeTooMany), string(metav1.CauseTypeInternal),
		string(metav1.CauseTypeTypeInvalid), string(metav1.CauseTypeUnexpectedServerResponse),
		string(metav1.CauseTypeFieldManagerConflict), string(metav1.CauseTypeResourceVersionTooLarge),
	}
	// The literals too: a bump could change a constant, and the ruling names these 13.
	literals := []string{"FieldValueNotFound", "FieldValueRequired", "FieldValueDuplicate", "FieldValueInvalid",
		"FieldValueNotSupported", "FieldValueForbidden", "FieldValueTooLong", "FieldValueTooMany", "InternalError",
		"FieldValueTypeInvalid", "UnexpectedServerResponse", "FieldManagerConflict", "ResourceVersionTooLarge"}
	var got []string
	for k := range documentedCauseTypes {
		got = append(got, k)
	}
	sort.Strings(got)
	for _, want := range [][]string{constants, literals} {
		sort.Strings(want)
		if len(got) != 13 || len(want) != 13 {
			t.Fatalf("got %d, want exactly 13: %v", len(got), got)
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("documented set %v differs from %v at %d", got, want, i)
			}
		}
	}
}
