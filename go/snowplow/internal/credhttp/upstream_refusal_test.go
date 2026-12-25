package credhttp

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/http/response"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// An apiserver 401, 403 or 429 is relayed with its own code, the reason agreeing
// with it, the status text and the wait the apiserver asked for: its message
// (which names the user) and the rest of its details never reach the envelope.
// Wrapping does not hide it.
func TestRefusalStatus_ARefusalIsRelayedWithTheStatusTextAndTheWaitOnly(t *testing.T) {
	const who = "someone-refusal@corp.example"
	gr := schema.GroupResource{Resource: "configmaps"}
	for _, c := range []struct {
		err  error
		code int
		wait int32
	}{
		{apierrors.NewUnauthorized("token for " + who + " rejected"), 401, 0},
		{apierrors.NewForbidden(gr, "x", fmt.Errorf("User %q cannot get", who)), 403, 0},
		{apierrors.NewGenericServerResponse(403, "get", schema.GroupResource{}, "", `forbidden: User "`+who+`" cannot get path "/apis"`, 0, true), 403, 0},
		{apierrors.NewTooManyRequests("slow down "+who, 3), 429, 3},
		{apierrors.NewTooManyRequests("slow down "+who, 0), 429, 0},
		{apierrors.NewGenericServerResponse(429, "get", gr, who, who, 5, true), 429, 5},
		{fmt.Errorf("discovery: %w", apierrors.NewForbidden(gr, "x", errors.New(who))), 403, 0},
	} {
		st, ok := RefusalStatus(c.err)
		if !ok {
			t.Fatalf("%v: not taken for a refusal", c.err)
		}
		want := FailureStatus(c.code, fmt.Errorf("the apiserver answered %d %s", c.code, http.StatusText(c.code)))
		if c.wait > 0 {
			want.Details = &response.StatusDetails{RetryAfterSeconds: c.wait}
		}
		if !reflect.DeepEqual(st, want) {
			t.Fatalf("%v: envelope %+v details %+v, want %+v details %+v", c.err, *st, st.Details, *want, want.Details)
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

// Any other 4xx, a 5xx, a non-status error and a nil error are not refusals of
// the caller: nothing is written and the handler keeps its own answer.
func TestRefusalStatus_EverythingElseIsNotARefusal(t *testing.T) {
	for _, err := range []error{
		nil,
		errors.New("dial tcp: connection refused"),
		apierrors.NewNotFound(schema.GroupResource{}, ""),
		apierrors.NewBadRequest("bad"),
		apierrors.NewGenericServerResponse(406, "get", schema.GroupResource{}, "", "not acceptable", 0, true),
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
