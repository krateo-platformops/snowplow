// Package redact keeps identity and data values off snowplow's log lines.
//
// THE RULE (#1192): no username, certificate CN, `<user>-clientconfig[-stepup]`
// or delegated (#1560) Secret name or group string reaches a log line, in
// clear or as a label. The
// audit record is the one place that stores identity on purpose, and a log line
// reaches it through the traceId. That join is also why a per-identity label is
// not allowed on a line (#453 allowed one): a stable label on a request's line
// names everything else carrying that label as soon as one traceId is joined.
//
// Two things are deliberately NOT identity here, by Diego's ruling on #1199. A
// service account's name stays in error text, because it names a workload, not
// a person, and it's what an operator looks for when a grant is missing. And
// key_hash stays on lines: it identifies a cache cell, and one join names only
// the lines of that cell.
//
// Identity reaches a line by three routes, each closed once, within the limits
// #1223 records:
//   - a site's own attribute: the structural guard (log_guard_test.go) fails on
//     an identity key, or a label, on any slog site;
//   - the request logger: middleware.RequestLogger replaces plumbing's
//     use.Logger, which the guard also refuses;
//   - the text of an error, which the apiserver or authn wrote: ScrubLogAttr, in
//     buildLogHandler. It sees every slog record written through that handler,
//     klog's lines too (internal/clientgolog), and it reads strings and errors,
//     by pattern. A context with no logger doesn't pass it, and it doesn't read
//     other values (#1223).
//
// User is the keyed label of a username, for the in-process uses that need one
// (cache.StaleSubject). It is
//
//	user:<12 hex of HMAC-SHA256(processKey, username)>
//
// processKey is 32 random bytes drawn once per process, so the label cannot be
// reversed by hashing a dictionary of tenant usernames, and it is not stable
// across pods or restarts. The same digest serves labels of opaque non-identity
// values (Digest, Prefixed).
//
// DATA VALUES (#487): a resolved stage body, a JQ result or a template dict
// may hold Secret data or per-user rows. It is never logged. ValueAttr /
// DictAttr log its type, JSON size and keyed digest, and DictAttr adds the
// caller's spec-defined stage ids.
//
// SCOPE: a label is never a cache key, a memo key, or a map key that must
// survive a restart, because it changes on every restart.
//
// The package is a stdlib-only leaf, so rbac, cache, objects, the resolvers and
// the handlers can all import it.
package redact

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"strings"
)

// Anonymous is the label of an empty identity. It is a constant, not an
// identity fact.
const Anonymous = "anonymous"

// Redacted stands where ErrorText removed an identity. It is one constant for
// every identity, so two lines cannot be told apart by who they were about.
const Redacted = "[redacted]"

// labelHexLen is the hex length of a label's digest (6 bytes).
const labelHexLen = 12

var processKey = func() []byte {
	k := make([]byte, 32)
	if _, err := rand.Read(k); err != nil {
		// crypto/rand.Read never fails on supported platforms (Go 1.24+ it
		// panics internally instead). Never fall back to an unkeyed digest.
		panic("redact: no entropy for the process label key: " + err.Error())
	}
	return k
}()

// Digest is the keyed digest every label is built from: 12 hex of
// HMAC-SHA256(processKey, s). It is exported for labels of non-identity
// opaque values that must not be logged in clear either.
func Digest(s string) string {
	m := hmac.New(sha256.New, processKey)
	m.Write([]byte(s))
	return hex.EncodeToString(m.Sum(nil))[:labelHexLen]
}

// digestOf is the one way an upstream's free text (an apiserver
// Status.message, a webhook or admission reason, a raw upstream body) may appear
// on a log line or a span (#1682): as a fixed-length digest, never as text.
// Admission messages name the requesting user in shapes no pattern can list
// (`user alice@corp.com`, `requested by alice`, `username=alice`), so the text
// is not scrubbed, it is not logged. The attribute is the first 12 hex of the
// message's plain SHA-256: an operator hashes the message the caller received
// and finds the line. Log the HTTP status and the Status reason beside it.
func digestOf(msg string) string {
	sum := sha256.Sum256([]byte(msg))
	return hex.EncodeToString(sum[:])[:labelHexLen]
}

// TextDigest is digestOf for a text snowplow's own author wrote and an operator
// can hash again to find it (a jq filter, #1692): the first 12 hex of its plain
// SHA-256, never the text. Not for a value read from data or from a caller.
func TextDigest(text string) string { return digestOf(text) }

// digestAttr is the message digest attribute: the one place the key msg_sha256 is written.
func digestAttr(digest string) slog.Attr { return slog.String("msg_sha256", digest) }

// maxServiceAccountsIn caps how many service accounts one message may log.
const maxServiceAccountsIn = 8

// saDelims split a message into candidate tokens: whitespace, quotes (and the
// backslash of an escaped quote), and the punctuation a message puts around a name.
func saDelim(r rune) bool {
	switch r {
	case ' ', '\t', '\n', '\r', '"', '\'', '`', '\\', ',', ';', '(', ')', '[', ']', '{', '}', '<', '>', '=':
		return true
	}
	return false
}

// ServiceAccountsIn extracts, by POSITIVE match, the service accounts an
// upstream message names (#1682, Diego's #1199 ruling: service-account names
// stay on the line). A token counts only when the whole token is exactly
// system:serviceaccount:<namespace>:<name> (isServiceAccount: DNS-1123 label
// and subdomain, length-limited). Anything else, an email-shaped or over-long
// name, `serviceaccount:` without `system:`, a username, is not extracted and
// not logged. Deduplicated, in order of first appearance, at most
// maxServiceAccountsIn. Nothing else of the message is returned.
func ServiceAccountsIn(msg string) []string {
	var out []string
	seen := map[string]bool{}
	for _, tok := range strings.FieldsFunc(msg, saDelim) {
		tok = strings.TrimRight(tok, ".:")
		if !strings.HasPrefix(tok, "system:serviceaccount:") || seen[tok] || !isServiceAccount(tok) {
			continue
		}
		seen[tok] = true
		if out = append(out, tok); len(out) == maxServiceAccountsIn {
			break
		}
	}
	return out
}

// serviceAccountsOf is ServiceAccountsIn as the comma-separated list a log line carries.
func serviceAccountsOf(msg string) string { return strings.Join(ServiceAccountsIn(msg), ",") }

// serviceAccountsAttr is the service_accounts attribute (the zero Attr, which a
// handler drops, when the list is empty): the one place the key is written.
func serviceAccountsAttr(accounts string) slog.Attr {
	if accounts == "" {
		return slog.Attr{}
	}
	return slog.String("service_accounts", accounts)
}

// User labels a username (a JWT subject, a cert CN, a binding subject name).
func User(username string) string {
	if username == "" {
		return Anonymous
	}
	return "user:" + Digest("u\x00"+username)
}

// Prefixed labels an opaque string under a caller-chosen prefix, for a label
// family whose prefix carries meaning on its own (cache.LearnedClassLabel's
// "learned:"). The input is the caller's exact class key.
func Prefixed(prefix, s string) string {
	return prefix + ":" + Digest("p\x00"+prefix+"\x00"+s)
}

// apiserverSubject matches the identity the apiserver names in an error: the
// requester of a Forbidden (`pods is forbidden: User "alice" cannot list ...`)
// and the subject of a refused impersonation (`users "alice" is forbidden`,
// `groups "devs" is forbidden`). clientconfig matches an authn per-user
// credential Secret name quoted in a NotFound: the session `<user>-clientconfig`
// (`secrets "alice-clientconfig" not found`) and, #994, the step-up
// `<user>-clientconfig-stepup`. It matches any quoted name carrying
// `-clientconfig` rather than the two suffixes, because this package stays a
// stdlib-only leaf and cannot import credsecret (which owns the suffixes); a
// scrubber that over-matches costs only a word of the message.
//
// Both accept a backslash before each quote: a Status body folded into an error
// keeps the JSON escaping of its message.
//
// serviceAccount is the one subject ErrorText keeps. It matches the whole name,
// in the exact form Kubernetes gives a service account, so a username that only
// starts like one stays redacted: system:serviceaccount:<namespace>:<name>,
// where the namespace is a DNS-1123 label and the name a DNS-1123 subdomain.
//
// delegated matches a delegated credential Secret name (#1560, authn#167):
// "delegated-" and the 64 hex digits of a SHA-256 of (username, actor, set of groups). It
// names no one in clear, but usernames come from a small known set, so the
// digest is guessable and counts as identity. The shape is fixed, so it is
// matched quoted or not. This leaf cannot import plumbing's
// endpoints.DelegatedSecretName; credsecret's tests pin the two together.
var (
	apiserverSubject = regexp.MustCompile(`\b(User|user|users|groups) (\\?")([^"\\]*)\\?"`)
	clientconfig     = regexp.MustCompile(`(\\?")[^"]*-clientconfig[^"]*"`)
	delegated        = regexp.MustCompile(`\bdelegated-[0-9a-f]{64}\b`)
	serviceAccount   = regexp.MustCompile(`\Asystem:serviceaccount:([a-z0-9](?:[-a-z0-9]*[a-z0-9])?):([a-z0-9](?:[-a-z0-9]*[a-z0-9])?(?:\.[a-z0-9](?:[-a-z0-9]*[a-z0-9])?)*)\z`)
)

// Kubernetes' length limits on a namespace and a service account name.
const (
	maxNamespaceLen      = 63
	maxServiceAccountLen = 253
)

// isServiceAccount reports whether name is a well-formed service account name.
func isServiceAccount(name string) bool {
	m := serviceAccount.FindStringSubmatch(name)
	return m != nil && len(m[1]) <= maxNamespaceLen && len(m[2]) <= maxServiceAccountLen
}

// ErrorText replaces the identity an apiserver or authn error string carries
// (see apiserverSubject, clientconfig, delegated) with Redacted. A service account named
// as a user stays. It keeps the rest of the text, and it is idempotent.
func ErrorText(s string) string {
	s = apiserverSubject.ReplaceAllStringFunc(s, func(match string) string {
		m := apiserverSubject.FindStringSubmatch(match)
		kind, quote, name := m[1], m[2], m[3]
		if kind != "groups" && isServiceAccount(name) {
			return match
		}
		return kind + " " + quote + Redacted + quote
	})
	s = delegated.ReplaceAllLiteralString(s, Redacted)
	return clientconfig.ReplaceAllString(s, "${1}"+Redacted+"$1")
}

// delegatedNameMark is the fixed prefix of a delegated credential Secret
// name: ScrubLogAttr's cheap pre-check for text with no double quote.
const delegatedNameMark = "delegated-"

// Err is ErrorText of err ("" for a nil err).
func Err(err error) string {
	if err == nil {
		return ""
	}
	return ErrorText(err.Error())
}

// ScrubLogAttr is the slog.HandlerOptions.ReplaceAttr of snowplow's log
// handlers: ErrorText over every string and error attribute, and the message.
// Any other value (a map, a struct, a slice, a Stringer) is left as it is (#1223).
// A handler calls it only for a record it renders, so a disabled level costs
// nothing, and only a string holding a double quote, or a delegated Secret
// name's prefix, pays for the regexps.
func ScrubLogAttr(_ []string, a slog.Attr) slog.Attr {
	var text string
	switch a.Value.Kind() {
	case slog.KindString:
		text = a.Value.String()
	case slog.KindAny:
		err, ok := a.Value.Any().(error)
		if !ok {
			return a
		}
		if text, ok = errorString(err); !ok {
			return a
		}
	default:
		return a
	}
	if strings.IndexByte(text, '"') < 0 && !strings.Contains(text, delegatedNameMark) {
		return a
	}
	if scrubbed := ErrorText(text); scrubbed != text {
		a.Value = slog.StringValue(scrubbed)
	}
	return a
}

// errorString is err.Error(), false when it panics: a typed nil pointer in an
// error, which the handler itself renders as <nil>. A log line never takes the
// process down.
func errorString(err error) (s string, ok bool) {
	defer func() {
		if recover() != nil {
			s, ok = "", false
		}
	}()
	return err.Error(), true
}

// ValueDigest summarises a data value (a stage body, a JQ result, a template
// dict) as its JSON size and keyed digest. It is the only form of a value
// that may reach a log line (#487): the value can hold Secret data or per-user
// rows. A value JSON cannot encode reports size -1 and a digest of its Go
// type.
func ValueDigest(v any) (size int, digest string) {
	b, err := json.Marshal(v)
	if err != nil {
		return -1, Digest("unencodable\x00" + fmt.Sprintf("%T", v))
	}
	return len(b), Digest("v\x00" + string(b))
}

// LAZY BY CONSTRUCTION (#490 review). ValueAttr and DictAttr return
// slog.Any(key, ref), where ref is a POINTER-SHAPED slog.LogValuer that holds
// only the reference. slog resolves a LogValuer only when a handler renders
// the record, so at a disabled level building the attr costs nothing: no JSON
// encoding, no HMAC, and no allocation. Boxing a single-pointer value into an
// interface does not allocate. All of the work runs inside LogValue, and
// LogValue renders only {type, bytes, sha256} and key labels, never a value.
// The pre-#490 eager form cost 144 ms / 95 MB per op on a 50K-item dict at
// LOG_LEVEL=warn.

// ValueAttr logs *v as {type, bytes, sha256}: never the value. v is a
// pointer, typically into the slice the value already lives in, so the attr
// is pointer-shaped.
func ValueAttr(key string, v *any) slog.Attr {
	return slog.Any(key, valueRef{p: v})
}

type valueRef struct{ p *any }

// LogValue renders only the redacted summary.
func (r valueRef) LogValue() slog.Value {
	var v any
	if r.p != nil {
		v = *r.p
	}
	return valueSummary(v)
}

func valueSummary(v any) slog.Value {
	n, d := ValueDigest(v)
	return slog.GroupValue(
		slog.String("type", fmt.Sprintf("%T", v)),
		slog.Int("bytes", n),
		slog.String("sha256", d),
	)
}

// DictAttr logs a resolve dict as its key count, total size and digest, plus
// {type, bytes, sha256} for each entry under KeyLabel(key). The key name is
// not logged, because a dict mixes spec-defined stage ids with request-supplied
// extras keys. A caller that knows which keys are spec-defined can log the
// mapping id -> KeyLabel(id) beside it (restactions does). Never a value.
func DictAttr(key string, dict map[string]any) slog.Attr {
	return slog.Any(key, dictRef(dict))
}

type dictRef map[string]any

// LogValue renders only the redacted summary.
func (d dictRef) LogValue() slog.Value {
	n, dg := ValueDigest(map[string]any(d))
	keys := make([]string, 0, len(d))
	for k := range d {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	entries := make([]slog.Attr, 0, len(keys))
	for _, k := range keys {
		entries = append(entries, slog.Attr{Key: KeyLabel(k), Value: valueSummary(d[k])})
	}
	return slog.GroupValue(
		slog.Int("keys", len(d)),
		slog.Int("bytes", n),
		slog.String("sha256", dg),
		slog.Attr{Key: "entries", Value: slog.GroupValue(entries...)},
	)
}

// KeyLabel is the log label of a dict key ("k:<hex>").
func KeyLabel(k string) string { return Prefixed("k", k) }
