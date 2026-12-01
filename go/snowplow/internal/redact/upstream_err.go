package redact

import (
	"errors"
	"log/slog"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// UpstreamStatus is the one log form of an upstream Status (#1684, after #1682):
// a group attribute named key holding the HTTP status, the Status reason, the
// message's digest (UpstreamText) and the service accounts the message names by
// positive extraction (ServiceAccountsAttr, Diego's #1199 ruling). Never the
// message text: an apiserver, conversion-webhook or aggregated-API answer can
// name the requesting user in a shape no pattern lists.
func UpstreamStatus(key string, code int, reason, msg string) slog.Attr {
	attrs := []slog.Attr{slog.Int("status", code), slog.String("reason", reason), UpstreamText(msg)}
	if sa := ServiceAccountsAttr(msg); sa.Key != "" {
		attrs = append(attrs, sa)
	}
	return slog.GroupAttrs(key, attrs...)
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
func UpstreamErr(key string, err error) slog.Attr {
	if err == nil {
		return slog.String(key, "")
	}
	var st interface{ Status() metav1.Status }
	if errors.As(err, &st) {
		s := st.Status()
		return UpstreamStatus(key, int(s.Code), string(s.Reason), s.Message)
	}
	return slog.String(key, Err(err))
}
