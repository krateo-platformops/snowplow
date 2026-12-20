package credhttp

// upstream_refusal.go — a client-go read the apiserver answered with a 4xx is
// the apiserver's answer to the CALLER's request (401 its credential was not
// accepted, 403 it may not, 404 the path is not there, 429 slow down, ...),
// never snowplow failing. A handler that answers such an error directly, as
// GET /list does for its discovery and list reads, gives the caller that code
// here instead of a 500.
//
// THE BODY carries the code, the reason that agrees with it (FailureStatus) and
// the status text: "the apiserver answered 403 Forbidden". Never the
// apiserver's message, which names the requesting user ("User \"...\" cannot
// get path ...") and, from an aggregated API or a webhook, can carry anything;
// never its details. So the answer says nothing a 500 for the same read would
// not, and nothing about who asked. It is a relay of the apiserver's code, not
// a snowplow pre-dispatch refusal: no cause and no WWW-Authenticate challenge
// (#1076), as the /call passthrough relays an upstream 401.
//
// A 5xx, a transport failure, or any error that is not an apiserver status is
// not a refusal: ok is false and the handler keeps its own 5xx.

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/krateo-platformops/plumbing/http/response"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// RefusalStatus shapes an apiserver 4xx carried by err into the envelope a
// handler answers with: that code, a Failure, the reason agreeing with the
// code, and the status text only. ok is false for any other error.
func RefusalStatus(err error) (*response.Status, bool) {
	var st apierrors.APIStatus
	if !errors.As(err, &st) {
		return nil, false
	}
	code := int(st.Status().Code)
	if code < 400 || code > 499 {
		return nil, false
	}
	return FailureStatus(code, fmt.Errorf("the apiserver answered %d %s", code, http.StatusText(code))), true
}

// WriteRefusal writes RefusalStatus's envelope for an apiserver 4xx and
// reports true; false (nothing written) for any other error.
func WriteRefusal(w http.ResponseWriter, err error) bool {
	st, ok := RefusalStatus(err)
	if !ok {
		return false
	}
	_ = response.Encode(w, st)
	return true
}
