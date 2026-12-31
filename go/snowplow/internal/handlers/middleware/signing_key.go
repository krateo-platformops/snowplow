// signing_key.go: the 503 for a signing key that cannot be fetched from authn
// names no detail, in both auth middlewares. The error of the key source holds
// what the key's server said ("unexpected status 403 Forbidden") and its
// address, and a client that reads the text could take an outage for a refusal.
package middleware

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"

	"github.com/krateo-platformops/snowplow/internal/credhttp"
)

// The two reasons of the auth.signing_key_unavailable line.
const (
	keySetLacksKey = "the key set does not hold the token's key; it may be older than the token"
	keySetMissing  = "the key set could not be fetched"
)

// keySetLacksKeyNoted is set once a WARN said keySetLacksKey.
var keySetLacksKeyNoted atomic.Bool

// withoutKeyDetail returns the validator's err as it may be answered: for a key
// that cannot be fetched the plain jwtutil.ErrKeyUnavailable. Every other error is
// returned as it is.
//
// Nobody is authenticated yet: a made-up key id ends here too, without any
// outage. So the line holds nothing of the token, and it is a DEBUG but for one
// WARN per pod. An outage has its own WARN, per failed fetch
// (credhttp/key_set.go).
func withoutKeyDetail(ctx context.Context, err error) error {
	if !errors.Is(err, jwtutil.ErrKeyUnavailable) {
		return err
	}
	level, reason := slog.LevelDebug, keySetMissing
	if credhttp.KeySetLacksKey(err) {
		reason = keySetLacksKey
		if !keySetLacksKeyNoted.Swap(true) {
			level = slog.LevelWarn
		}
	}
	xcontext.Logger(ctx).Log(ctx, level, "auth.signing_key_unavailable",
		slog.String("subsystem", "auth"),
		slog.String("reason", reason),
	)
	return jwtutil.ErrKeyUnavailable // without what the key's server said
}
