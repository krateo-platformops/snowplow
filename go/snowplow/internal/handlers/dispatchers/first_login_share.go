package dispatchers

import (
	"context"
	"net/http"
	"strings"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

// withShareOfPerson lets a person's own /call use what the first-login lane computes for them,
// and the lane what the /call computes, while the lane works on them
// (cache/first_login_share.go). Nil or another person's job: ctx unchanged.
//
// Only the plain read that a page makes: a GET by the person themselves. Not one that somebody
// makes on their behalf (a delegated token), a dry run, an export or a read with a body, a
// request that a resolve sends back to snowplow, or the renewal of an answer known to be old.
// And not one that asks for a fresh answer: the only words it may say to caches are the two
// that allow an older response.
func withShareOfPerson(ctx context.Context, req *http.Request, renewal bool) context.Context {
	if renewal || req.Method != http.MethodGet || cache.Inert(ctx) || cache.ExportRead(ctx) ||
		isNestedLoopbackRequest(req) || asksForFresh(req.Header) {
		return ctx
	}
	ui, err := xcontext.UserInfo(ctx)
	if err != nil || ui.Username == "" || ui.Act != nil {
		return ctx
	}
	return cache.WithFirstLoginShare(ctx, cache.FirstLoginShareOf(ui.Username, ui.Groups))
}

// asksForFresh reports a request that says anything to caches but max-stale or stale-if-error.
func asksForFresh(h http.Header) bool {
	if len(h.Values("Pragma")) > 0 {
		return true
	}
	for _, w := range strings.Split(strings.Join(h.Values("Cache-Control"), ","), ",") {
		name, _, _ := strings.Cut(strings.TrimSpace(w), "=")
		switch strings.ToLower(strings.TrimSpace(name)) {
		case "", "max-stale", "stale-if-error":
		default:
			return true
		}
	}
	return false
}
