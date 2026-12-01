package redact

import (
	"errors"
	"log/slog"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ErrKey is the one key an error or an upstream Status has on a log line (#1688):
// observability's alert rules read err.status, err.reason, err.msg_sha256 and
// err.service_accounts, so there is no key parameter.
const ErrKey = "err"

// UpstreamStatus is the one log form of an upstream Status (#1684, after #1682):
// a group attribute named ErrKey holding the HTTP status, the Status reason, the
// message's digest (upstreamText) and the service accounts the message names by
// positive extraction (serviceAccountsAttr, Diego's #1199 ruling). Never the
// message text: an apiserver, conversion-webhook or aggregated-API answer can
// name the requesting user in a shape no pattern lists.
func UpstreamStatus(code int, reason, msg string) slog.Attr {
	attrs := []slog.Attr{slog.Int("status", code), slog.String("reason", reason), upstreamText(msg)}
	if sa := serviceAccountsAttr(msg); sa.Key != "" {
		attrs = append(attrs, sa)
	}
	return slog.GroupAttrs(ErrKey, attrs...)
}

// UpstreamErr is the log attribute of an error returned by an apiserver round
// trip (or by a reflector that talks to one). An error that is, or wraps with
// %w, an apimachinery Status (a StatusError, which is what a conversion webhook
// or an aggregated API answer arrives as) is logged by UpstreamStatus: status,
// reason, digest, service accounts, no text. Any other error is snowplow's own
// (dial, parse, context) and is logged as its scrubbed text (Err).
//
// LIMIT: only the %w chain is inspected. A wrapper that formats the upstream
// text into a plain string with %v hides the Status from this function.
func UpstreamErr(err error) slog.Attr {
	if err == nil {
		return slog.String(ErrKey, "")
	}
	var st interface{ Status() metav1.Status }
	if errors.As(err, &st) {
		s := st.Status()
		return UpstreamStatus(int(s.Code), string(s.Reason), s.Message)
	}
	return slog.String(ErrKey, Err(err))
}
