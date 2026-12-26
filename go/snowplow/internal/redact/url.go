package redact

import (
	"log/slog"
	"net/url"
	"strings"
)

// URLUnparseable is the rendering of a URL this package will not vouch for.
// A URL is only ever rendered in clear when every credential-bearing part of
// it has been removed with certainty; when that cannot be guaranteed, the URL
// is not rendered at all.
const URLUnparseable = "<unparseable>"

// URLRedactedValue replaces every query VALUE. The KEYS are kept, because the
// shape of a query ("?token=…&page=…") is the diagnostic value of logging a
// URL at all, while the values are where credentials live (a bearer token, an
// api key, the signature of a pre-signed URL).
const URLRedactedValue = "REDACTED"

// URL renders a URL so it may reach a log line or a span attribute: userinfo
// (`user:password@`) is removed, every query value is replaced, and the
// fragment is dropped. It is the single implementation of "a URL is never
// logged or spanned with its credentials" (#499, #489), shared by the
// endpoint log attr and the outbound-span redactor so the two cannot drift.
//
// THE SCHEMELESS TRAP (#499). The obvious implementation — url.Parse, then
// u.User = nil — is silently wrong for a URL with no scheme:
//
//	url.Parse("u:p@host/x")  →  Scheme "u", Opaque "p@host/x", User NIL
//
// "u:" is read as the SCHEME and the rest as an opaque payload, so there is no
// User to clear, clearing it is a no-op, and u.String() reconstructs the input
// VERBATIM — password included. That shape shipped in 1.12.36 (#499): a
// scheme'd URL was stripped correctly while a schemeless one round-tripped its
// credentials into otel_logs, and the arm covering it only ever tested the
// scheme'd form.
//
// So a schemeless or opaque URL is re-parsed as authority-relative ("//" +
// raw), which makes url.Parse populate Host and User and brings it back under
// the same stripping path, rather than being rendered as-is or thrown away.
// A bare "host:port" survives this and still renders, because it is diagnostic
// and carries nothing.
func URL(raw string) string {
	if raw == "" {
		return ""
	}

	u, err := url.Parse(raw)
	if err != nil {
		return URLUnparseable
	}

	// THE TEST IS "DID url.Parse SPLIT AN AUTHORITY", NOT "IS THERE A SCHEME".
	// Any URL that came back without a Host had no authority parsed out of it,
	// so its userinfo — if any — is sitting unrecognised in Opaque or Path and
	// u.User is nil. Keying on `Scheme == "" && Host == ""` instead was the
	// first fix's own version of the #499 bug: `https:/u:p@host/x` (one slash)
	// has a scheme AND no host, satisfied neither branch, skipped the re-parse,
	// and round-tripped the password verbatim. So: Host == "" is the trigger,
	// whatever the scheme says.
	//
	// A protocol-relative "//user:pw@host/x" DOES get its authority split, so
	// it keeps its Host here and needs only the stripping below.
	//
	// What this costs, measured rather than assumed (#502 gate): against the
	// narrower `Scheme == "" && Host == ""` test it changes 241 inputs, ALL of
	// them credential-free one-slash shapes like "https:/h/base", which now
	// render as <unparseable> instead of in clear. It gains no rendering. It is
	// kept because it closes the #499 class independently of the "@" refusal at
	// the end of this function, not because it reads better.
	schemeless := u.Opaque != "" || u.Host == ""
	if schemeless {
		reparsed, rerr := url.Parse("//" + raw)
		// A re-parsed host ending in ":" means the original's own scheme was
		// swallowed into the authority ("jdbc:mysql://u:p@host/db" →
		// Host "jdbc:mysql:", with the real userinfo left in Path). The result
		// would be neither correct nor safe, so it is refused rather than
		// rendered.
		if rerr != nil || reparsed.Host == "" || strings.HasSuffix(reparsed.Host, ":") {
			return URLUnparseable
		}
		u = reparsed
	}

	u.User = nil
	u.Fragment = ""
	u.RawFragment = ""

	if q := u.Query(); len(q) > 0 {
		for k := range q {
			for i := range q[k] {
				q[k][i] = URLRedactedValue
			}
		}
		u.RawQuery = q.Encode()
	} else {
		// A query that failed to parse into pairs is dropped whole rather than
		// carried through unexamined.
		u.RawQuery = ""
		u.ForceQuery = false
	}

	out := u.String()
	if schemeless {
		out = strings.TrimPrefix(out, "//")
	}

	// THE SECOND BARRIER. Measured over 3,000 credential-bearing inputs (#502
	// gate): the authority handling above and this clause EACH close #499 on
	// their own — remove either and there are still 0 leaks; remove both and
	// there are 900. They are kept together deliberately, because this class of
	// bug has now recurred three times (#487 → #499 → the first cut of #502),
	// every time because one mechanism was reasoned about correctly and one
	// shape was not.
	//
	// They fail differently, which is the point: the handling above STRIPS and
	// still renders a usable URL, this one REFUSES. A fix that only refused
	// would hide a stripper that had stopped working — which is why
	// TestS499_CredentialShapesAreSTRIPPEDNotRefused asserts that a
	// credential-bearing URL comes back rendered, not as <unparseable>.
	//
	// Credentials live before an "@", and query values (where a token would
	// otherwise hide) are already replaced above, so nothing returned here may
	// contain an "@" AT ALL. Inspecting u.Host alone was not enough: for an
	// opaque URL the real "@" ends up in Path, where the old guard never looked.
	//
	// The cost is that a URL with a literal "@" in its PATH renders as
	// unparseable. That is deliberate: a lost diagnostic is cheaper than a
	// leaked credential, and it keeps the invariant stated as something a test
	// can assert over any corpus rather than over an enumerated shape list.
	if strings.Contains(out, "@") {
		return URLUnparseable
	}
	return out
}

// URLOrigin is the scheme, host and port of an absolute URL, and nothing else of
// it: the rendering of an endpoint's URL in a log line, an error or a span. It
// reads URL's output, so whatever URL refuses to render it refuses too; a URL
// without a scheme or a host is URLUnparseable, "" is "".
func URLOrigin(raw string) string {
	safe := URL(raw)
	if safe == "" || safe == URLUnparseable {
		return safe
	}
	u, err := url.Parse(safe)
	if err != nil || u.Scheme == "" || u.Hostname() == "" {
		return URLUnparseable
	}
	return u.Scheme + "://" + u.Host
}

// pathOrigin is the placeholder origin Path renders a reference on. .invalid
// is reserved (RFC 2606): it names no host.
const pathOrigin = "https://path.redact.invalid"

// Path renders an origin-relative request reference (a stage's rendered path,
// "/api/v1/namespaces/x/pods?labelSelector=...") so it may reach a log line,
// by URL's rules: every query value is replaced, the fragment is dropped, and
// nothing returned holds an "@" (#1138). URL alone cannot render one: a
// reference with no authority is refused as URLUnparseable, so a logged path
// would lose its shape (the diagnostic) along with its values. Path renders it
// on a fixed placeholder origin, through URL itself so the two cannot drift,
// and returns the reference part. Anything that is not origin-relative (no
// leading "/", or a "//" that names an authority) is URL's to render.
func Path(raw string) string {
	if !strings.HasPrefix(raw, "/") || strings.HasPrefix(raw, "//") {
		return URL(raw)
	}
	rest, ok := strings.CutPrefix(URL(pathOrigin+raw), pathOrigin)
	if !ok || !strings.HasPrefix(rest, "/") {
		return URLUnparseable
	}
	return rest
}

// PathAttr is the log attribute key=Path(raw), rendered only when a record
// that carries it is emitted (#1481): a stage path is logged at DEBUG on every
// dial, and a disabled level then costs no parse. A stage path is the
// RESTAction's own text after templating, so its query can carry a credential
// (an `?apikey=`), and no log line may hold the value.
func PathAttr(key, raw string) slog.Attr {
	return slog.Any(key, pathValue(raw))
}

// pathValue defers Path to the handler that emits the record.
type pathValue string

func (p pathValue) LogValue() slog.Value { return slog.StringValue(Path(string(p))) }
