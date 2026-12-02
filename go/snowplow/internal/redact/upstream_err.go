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

// UpstreamSample is what is kept of an upstream Status, or of a snowplow-own
// fault, once the message is gone: status, reason, the message's digest and the
// service accounts it names, or the scrubbed own text. It holds no message, is
// comparable, and is logged by LogAttr: the group err for a Status, a string for
// an own fault. UpstreamStatus and UpstreamErr are LogAttr of one; the
// stage-error sink records one now and a decline line logs it later (#1688).
type UpstreamSample struct {
	IsStatus        bool
	Code            int
	Reason          string
	Digest          string
	ServiceAccounts string
	Own             string // the scrubbed text of an own fault (IsStatus false)
	// DenyBy is who decided a 401 or 403 (deny_by.go): DenyByApiserver for a
	// Status that came from an apiserver or an upstream, DenyBySnowplow for a
	// refusal snowplow built. Empty for any other status; logged by LogAttr as
	// err.deny_by on a 401 or 403 and only there.
	DenyBy string
}

// StatusSample is the sample of an upstream Status given as a code, a reason and
// a message; the message itself is not kept.
func StatusSample(code int, reason, msg string) UpstreamSample {
	return UpstreamSample{IsStatus: true, Code: code, Reason: reason, Digest: digestOf(msg), ServiceAccounts: serviceAccountsOf(msg), DenyBy: DenyByApiserver}
}

// OwnSample is the sample of a fault snowplow decided (a fixed text of its own).
func OwnSample(text string) UpstreamSample { return UpstreamSample{Own: text} }

// ErrSample is the sample of an error: StatusSample when it is, or wraps with %w
// (also through errors.Join), a Status, else OwnSample of its scrubbed text.
func ErrSample(err error) UpstreamSample {
	if err == nil {
		return UpstreamSample{}
	}
	var st interface{ Status() metav1.Status }
	if errors.As(err, &st) {
		s := st.Status()
		return StatusSample(int(s.Code), string(s.Reason), s.Message).decidedBy(DenyBy(err))
	}
	return OwnSample(Err(err))
}

// LogAttr is the one log form: ErrKey, a group {status, reason, msg_sha256,
// service_accounts} for a Status, a string for an own fault.
func (s UpstreamSample) LogAttr() slog.Attr {
	if !s.IsStatus {
		return slog.String(ErrKey, s.Own)
	}
	return slog.GroupAttrs(ErrKey, statusAttrs(s.Code, s.Reason, s.Digest, s.ServiceAccounts, s.DenyBy)...)
}

// statusAttrs is the one place the group's fields are assembled.
func statusAttrs(code int, reason, digest, accounts, denyBy string) []slog.Attr {
	attrs := []slog.Attr{slog.Int("status", code), slog.String("reason", reason), digestAttr(digest)}
	if isDenyStatus(code) {
		attrs = append(attrs, slog.String(DenyByKey, closedDenyBy(denyBy)))
	}
	if sa := serviceAccountsAttr(accounts); sa.Key != "" {
		attrs = append(attrs, sa)
	}
	return attrs
}

// UpstreamStatus is the one log form of an upstream Status (#1684, after #1682):
// the group err holding the HTTP status, the Status reason, the message's digest
// and the service accounts the message names by positive extraction (Diego's
// #1199 ruling). Never the message text: an apiserver, conversion-webhook or
// aggregated-API answer can name the requesting user in a shape no pattern lists.
func UpstreamStatus(code int, reason, msg string) slog.Attr {
	return StatusSample(code, reason, msg).LogAttr()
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
func UpstreamErr(err error) slog.Attr { return ErrSample(err).LogAttr() }
