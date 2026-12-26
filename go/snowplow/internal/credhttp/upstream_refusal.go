package credhttp

// upstream_refusal.go — a client-go read the apiserver refused to the CALLER:
// 401 its credential was not accepted, 403 it may not, 429 too many requests.
// That is an answer to the caller's request, not snowplow failing. A handler
// that answers such an error directly, as GET /list does for its discovery,
// gives the caller that code here instead of a 500.
//
// ONLY THESE THREE. Any other 4xx says that snowplow's own request was wrong,
// not that the caller was refused: a 404 on /apis means that the server at
// that address is not an apiserver. The handler keeps its own 5xx for those, as
// for an apiserver 5xx, a transport failure, and an error that is not an
// apiserver status.
//
// WHOSE 401. A read that dials with snowplow's ServiceAccount and impersonates
// the caller (the public identity) gets a 401 for the ServiceAccount's token.
// The handler asks that first (cache.RequesterCredentialFor): this file sees
// the error only.
//
// THE BODY carries the code, the reason that agrees with it (FailureStatus) and
// the status text: "the apiserver answered 403 Forbidden". Never the
// apiserver's message, which names the requesting user ("User \"...\" cannot
// get path ...") and, from an aggregated API or a webhook, can carry anything;
// never its details. It is a relay of the apiserver's code, not a snowplow
// pre-dispatch refusal: no cause and no WWW-Authenticate challenge (#1076), as
// the /call passthrough relays an upstream 401.
//
// A 429 NAMES NO WAIT. client-go obeys the Retry-After header itself: it waits
// and repeats the read. It stops when the wait no longer fits the request's
// page budget, because budgetTransport then takes the header away (budget.go),
// and discovery takes the wait from that header only, so its error has none.
// (Another client-go call can decode a wait from a JSON body; none answers here.)

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/krateo-platformops/plumbing/http/response"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// RefusalStatus shapes an apiserver 401, 403 or 429 carried by err into the
// envelope a handler answers with: that code, a Failure, the reason agreeing
// with the code, and the status text only. ok is false for any other error.
func RefusalStatus(err error) (*response.Status, bool) {
	var st apierrors.APIStatus
	if !errors.As(err, &st) {
		return nil, false
	}
	code := int(st.Status().Code)
	switch code {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests:
	default:
		return nil, false
	}
	return FailureStatus(code, fmt.Errorf("the apiserver answered %d %s", code, http.StatusText(code))), true
}

// WriteRefusal writes RefusalStatus's envelope for an apiserver 401, 403 or 429
// and reports true; false (nothing written) for any other error.
func WriteRefusal(w http.ResponseWriter, err error) bool {
	st, ok := RefusalStatus(err)
	if !ok {
		return false
	}
	_ = response.Encode(w, st)
	return true
}
