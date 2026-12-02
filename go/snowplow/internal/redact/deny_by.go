package redact

import (
	"errors"
	"log/slog"
)

// deny_by (#1708): who decided a 401 or 403 that a log line reports. The ONE
// place it is derived, so a call site cannot get it wrong or leave it out: it
// is a field of the err group (err.deny_by), written by statusAttrs for every
// 401 or 403 and for no other status, so a line that carries err.status 401 or
// 403 carries err.deny_by by construction.
//
// The set is closed. DenyBySnowplow: snowplow itself decided the refusal (the
// per-identity re-gate deny, the pre-dial deny, the informer dispatch's
// per-identity RBAC deny, any Forbidden snowplow builds). DenyByApiserver: the
// status came from an apiserver or an upstream (an aggregated API, a
// conversion webhook, an external endpoint). It is derived from the error
// VALUE (the SnowplowDecided method, not the call site): a deny snowplow
// builds implements it, a Status that arrives from a round trip does not. It
// is never identity.
//
// sa_dial is a different fact: which endpoint the call used. It names a stale
// SA-endpoint token only when deny_by is apiserver.
const (
	DenyByKey       = "deny_by"
	DenyBySnowplow  = "snowplow"
	DenyByApiserver = "apiserver"
)

// SnowplowDecider is implemented by an error that is a refusal snowplow
// decided. An apiserver's Status does not implement it.
type SnowplowDecider interface {
	error
	SnowplowDecided() bool
}

type snowplowDenied struct{ err error }

func (e *snowplowDenied) Error() string         { return e.err.Error() }
func (e *snowplowDenied) Unwrap() error         { return e.err }
func (e *snowplowDenied) SnowplowDecided() bool { return true }

// SnowplowDeny marks err as a refusal snowplow decided, for an error that
// carries it across a boundary that rebuilt it from a Status (a objects.Get
// result turned into an error). It unwraps to err; nil stays nil.
func SnowplowDeny(err error) error {
	if err == nil {
		return nil
	}
	return &snowplowDenied{err: err}
}

// DenyBy is DenyBySnowplow when err is, or wraps with %w, a refusal snowplow
// decided, else DenyByApiserver. The one function every site uses.
func DenyBy(err error) string {
	var d SnowplowDecider
	if errors.As(err, &d) && d.SnowplowDecided() {
		return DenyBySnowplow
	}
	return DenyByApiserver
}

// SnowplowDenySample is the sample of a refusal snowplow decided as a code and
// a reason, for a log line that reports it without an error value.
func SnowplowDenySample(code int, reason string) UpstreamSample {
	return UpstreamSample{IsStatus: true, Code: code, Reason: reason, DenyBy: DenyBySnowplow}
}

// DecidedBySnowplow is s marked as a refusal snowplow decided.
func (s UpstreamSample) DecidedBySnowplow() UpstreamSample { s.DenyBy = DenyBySnowplow; return s }

func (s UpstreamSample) decidedBy(by string) UpstreamSample { s.DenyBy = by; return s }

func isDenyStatus(code int) bool { return code == 401 || code == 403 }

// closedDenyBy keeps the field inside its closed set.
func closedDenyBy(by string) string {
	if by == DenyBySnowplow {
		return DenyBySnowplow
	}
	return DenyByApiserver
}

// StatusDenyBy is the top-level deny_by attribute for a line that logs an HTTP
// status of its own key (a transport's response dump, which holds a code and no
// error): deny_by=by for a 401 or 403, the zero Attr (which slog drops) for any
// other status. by is DenyBySnowplow or DenyByApiserver; anything else reads
// DenyByApiserver.
func StatusDenyBy(code int, by string) slog.Attr { return StatusDenyByPrefixed("", code, by) }

// StatusDenyByPrefixed is StatusDenyBy under prefix+"deny_by", for a line whose
// status key is prefixed too, so two prefixes on one line cannot collide.
func StatusDenyByPrefixed(prefix string, code int, by string) slog.Attr {
	if !isDenyStatus(code) {
		return slog.Attr{}
	}
	return slog.String(prefix+DenyByKey, closedDenyBy(by))
}

// SnowplowForbiddenAttr is the err group of a 403 Forbidden snowplow decided
// itself (the dispatch RBAC gate), for a line that reports it with no error
// value: err.status, err.reason and err.deny_by=snowplow, no message.
func SnowplowForbiddenAttr() slog.Attr {
	return SnowplowDenySample(403, "Forbidden").LogAttr()
}
