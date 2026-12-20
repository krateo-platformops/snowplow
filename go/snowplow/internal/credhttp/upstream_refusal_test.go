package credhttp

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// An apiserver 4xx is relayed with its own code, the reason agreeing with it,
// and the status text only: the apiserver's message (which names the user) and
// its details never reach the envelope. Wrapping does not hide it.
func TestRefusalStatus_A4xxIsRelayedWithTheStatusTextOnly(t *testing.T) {
	const who = "someone-refusal@corp.example"
	gr := schema.GroupResource{Resource: "configmaps"}
	for _, c := range []struct {
		err  error
		code int
	}{
		{apierrors.NewUnauthorized("token for " + who + " rejected"), 401},
		{apierrors.NewForbidden(gr, "x", fmt.Errorf("User %q cannot get", who)), 403},
		{apierrors.NewGenericServerResponse(403, "get", schema.GroupResource{}, "", `forbidden: User "`+who+`" cannot get path "/apis"`, 0, true), 403},
		{apierrors.NewNotFound(gr, who), 404},
		{apierrors.NewTooManyRequests("slow down "+who, 3), 429},
		{fmt.Errorf("discovery: %w", apierrors.NewForbidden(gr, "x", errors.New(who))), 403},
	} {
		st, ok := RefusalStatus(c.err)
		if !ok {
			t.Fatalf("%v: not taken for a refusal", c.err)
		}
		want := FailureStatus(c.code, fmt.Errorf("the apiserver answered %d %s", c.code, http.StatusText(c.code)))
		if *st != *want || st.Details != nil {
			t.Fatalf("%v: envelope %+v, want %+v", c.err, *st, *want)
		}
		if strings.Contains(st.Message, who) {
			t.Fatalf("MUST NEVER: the envelope carries the apiserver's text: %q", st.Message)
		}
		rec := httptest.NewRecorder()
		if !WriteRefusal(rec, c.err) || rec.Code != c.code || strings.Contains(rec.Body.String(), who) {
			t.Fatalf("%v: WriteRefusal wrote %d %s", c.err, rec.Code, rec.Body.String())
		}
	}
}

// A 5xx, a non-status error and a nil error are not refusals: nothing is
// written and the handler keeps its own answer.
func TestRefusalStatus_EverythingElseIsNotARefusal(t *testing.T) {
	for _, err := range []error{
		nil,
		errors.New("dial tcp: connection refused"),
		apierrors.NewInternalError(errors.New("boom")),
		apierrors.NewServiceUnavailable("down"),
		apierrors.NewGenericServerResponse(502, "get", schema.GroupResource{}, "", "bad gateway", 0, true),
		&apierrors.StatusError{ErrStatus: metav1.Status{Code: 0}},
	} {
		if st, ok := RefusalStatus(err); ok {
			t.Fatalf("%v: taken for a refusal: %+v", err, st)
		}
		rec := httptest.NewRecorder()
		if WriteRefusal(rec, err) || rec.Body.Len() != 0 {
			t.Fatalf("%v: WriteRefusal wrote %d %s", err, rec.Code, rec.Body.String())
		}
	}
}
