package api

// target_token.go: a stage that forwards the caller's token (exportJwt) to a target the
// install names (TARGET_TOKENS) presents a token made out to that target instead.
//
// THE TARGET IS AN ADDRESS: scheme, host and port of the endpoint's server-url, compared
// in one spelling (targetAddress). Neither the RESTAction nor the Endpoint's name says
// anything about it.
//
// WHEN. The token is asked for at each send (dispatchOneCall), so a stage with many
// items never presents one that ended on the way. A stage with no caller never gets here
// (no_caller.go).
//
// WITHOUT A TOKEN THE CALL IS NOT SENT. The item records an error under the stage's
// errorKey. The other items of the stage do not ask again: a stage waits once.
//
// The stage is the caller's own in every other respect, as with their own token: its
// answer is never stored and never kept, and a read is shared on the wire only with one
// that carries the same token. Such a call follows no redirect, and an endpoint with a
// proxy-url gets no token.
//
// THE OTHER SERVERS. While the install names a target, every call that carries the
// caller's own token to a server that is neither a target nor snowplow itself is counted,
// and logged once per RESTAction and stage (noteCallerToken).

import (
	"context"
	"encoding/json"
	"errors"
	"expvar"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/plumbing/endpoints"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/authn"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	snowplowaudit "github.com/krateo-platformops/snowplow/internal/support/audit"
)

// AskTargetToken returns the caller's token for an audience (authn.TargetTokens.Token).
type AskTargetToken func(ctx context.Context, caller authn.Caller, audience string) (string, error)

// targetTokens is the install's setting: the audience of each address, and who is asked.
type targetTokens struct {
	audiences map[string]string
	ask       AskTargetToken
}

// configuredTargets is nil when the install names no target.
var configuredTargets atomic.Pointer[targetTokens]

// SetTargetTokens installs what ParseTargetTokens returned. No audience: none.
func SetTargetTokens(audiences map[string]string, ask AskTargetToken) {
	if len(audiences) == 0 {
		configuredTargets.Store(nil)
		return
	}
	configuredTargets.Store(&targetTokens{audiences: audiences, ask: ask})
}

// ParseTargetTokens reads the setting: a JSON list of {"address", "audience"}. Empty is
// none. selfURL and selfAudience are snowplow's own, which cannot be a target. An error
// names the entry and the rule, never the value.
func ParseTargetTokens(raw, selfURL, selfAudience string) (map[string]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var entries []struct {
		Address  string `json:"address"`
		Audience string `json:"audience"`
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&entries) != nil || entries == nil || dec.Decode(new(any)) != io.EOF {
		return nil, errors.New(`not a JSON list of {"address": ..., "audience": ...}`)
	}
	self, _ := targetAddress(selfURL)
	audiences := make(map[string]string, len(entries))
	for i, e := range entries {
		bad := func(why string) (map[string]string, error) { return nil, fmt.Errorf("entry %d: %s", i, why) }
		u, err := url.Parse(e.Address)
		if err != nil || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery || strings.Contains(e.Address, "#") {
			return bad("address must be http or https, a host and an optional port, and nothing else")
		}
		address, ok := targetAddress(e.Address)
		if !ok {
			return bad("address must be http or https, a host and an optional port, and nothing else")
		}
		if !audit.ValidTokenAudience(e.Audience) {
			return bad("audience must be a DNS name such as <service>.<namespace>, or an https URI")
		}
		if address == self || e.Audience == selfAudience {
			return bad("snowplow itself cannot be a target")
		}
		if _, twice := audiences[address]; twice {
			return bad("the address is there twice")
		}
		audiences[address] = e.Audience
	}
	return audiences, nil
}

// targetAddress is the scheme, host and port of rawURL in one spelling: lower case, the
// scheme's port written out, no trailing dot, an IP address in its usual form, and a
// Service by its full name also when "cluster.local" or "svc.cluster.local" is left out. A
// short name with a trailing dot is not completed by DNS, so it is not the Service.
func targetAddress(rawURL string) (string, bool) {
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return "", false
	}
	o, err := url.Parse(credhttp.Origin(u))
	if err != nil || o.Hostname() == "" {
		return "", false
	}
	port, err := strconv.ParseUint(o.Port(), 10, 16)
	if err != nil || port == 0 {
		return "", false
	}
	host := o.Hostname()
	if name, namespace, ok := svcCanonicalKey(host); ok && !strings.HasSuffix(u.Hostname(), ".") {
		host = name + "." + namespace + ".svc.cluster.local"
	} else if ip, err := netip.ParseAddr(host); err == nil {
		host = ip.Unmap().String()
	}
	return o.Scheme + "://" + net.JoinHostPort(host, strconv.FormatUint(port, 10)), true
}

// tokenTarget is what a stage needs to ask for its token.
type tokenTarget struct {
	ask      AskTargetToken
	caller   authn.Caller
	audience string
	// failed is the stage's first failure: its other items do not ask again.
	failed atomic.Pointer[targetTokenError]
	// unsent are the items that were not sent for want of a token.
	mu     sync.Mutex
	unsent []int
}

// errTargetBehindProxy: a token made out to the target goes to no other server.
var errTargetBehindProxy = errors.New("the endpoint of this target names a proxy (proxy-url)")

// tokenTargetOf returns the target of a stage that presents token to ep, nil when there is
// no token or the install does not name ep's address.
func (r *resolveRun) tokenTargetOf(ep endpoints.Endpoint, token string) *tokenTarget {
	set := configuredTargets.Load()
	if set == nil || token == "" {
		return nil
	}
	address, ok := targetAddress(ep.ServerURL)
	if !ok {
		return nil
	}
	audience, ok := set.audiences[address]
	if !ok {
		return nil
	}
	ask := set.ask
	if ep.ProxyURL != "" {
		ask = func(context.Context, authn.Caller, string) (string, error) { return "", errTargetBehindProxy }
	}
	return &tokenTarget{ask: ask, audience: audience,
		caller: authn.Caller{Token: token, Username: r.mapper.username, Groups: r.mapper.groups}}
}

// targetTokenError is why a call was not sent: there is no token for its target.
type targetTokenError struct{ cause error }

func (e *targetTokenError) Error() string { return "not sent: " + e.cause.Error() }
func (e *targetTokenError) Unwrap() error { return e.cause }

// SnowplowDecided makes it a redact.SnowplowDecider: nothing was sent.
func (e *targetTokenError) SnowplowDecided() bool { return true }

// token returns the stage's token. first: err is the stage's first failure.
func (t *tokenTarget) token(ctx context.Context) (token string, first bool, err *targetTokenError) {
	if e := t.failed.Load(); e != nil {
		return "", false, e
	}
	token, cause := t.ask(ctx, t.caller, t.audience)
	if cause != nil {
		e := &targetTokenError{cause}
		return "", t.failed.CompareAndSwap(nil, e), e
	}
	return token, false, nil
}

// presentTargetToken puts the token of the stage's target on call, the caller's own copy
// of item i. It returns false when there is none: the item is recorded as failed and must
// not be sent. A stage without a target is left as it is.
func (r *resolveRun) presentTargetToken(gctx context.Context, sc *stageCtx, i int, call *httpcall.RequestOptions) bool {
	if sc.target == nil {
		return true
	}
	token, first, err := sc.target.token(gctx)
	if err == nil {
		call.Headers = append(slices.Clip(call.Headers), "Authorization: Bearer "+token)
		return true
	}
	sc.target.mu.Lock()
	sc.target.unsent = append(sc.target.unsent, i)
	sc.target.mu.Unlock()
	msg := fmt.Sprintf("stage %q was %s", sc.id, err)
	var accumVal any = msg
	if m, merr := response.AsMap(credhttp.FailureStatus(http.StatusBadGateway, errors.New(msg))); merr == nil {
		accumVal = m
	}
	var itemErr error
	if !call.ContinueOnError {
		itemErr = &causedItemError{text: fmt.Sprintf("api %s item %d failed: %s", sc.id, i, msg), cause: err}
	}
	r.recordItemError(sc.dictMu, sc.itemErrs, sc.id, i, call.ErrorKey, accumVal,
		ownSample(fmt.Sprintf("stage %q was not sent: no token for its target", sc.id)), itemErr)
	if !first {
		return false
	}
	outcome := "proxy"
	if e := (*authn.TargetTokenError)(nil); errors.As(err, &e) {
		outcome = e.Outcome
	} else if !errors.Is(err, errTargetBehindProxy) {
		outcome = "caller_left"
	}
	level := slog.LevelDebug
	if outcome != "caller_left" {
		level = FailureLogLevel(r.ctx, slog.LevelError, stageSiteTarget("stage.targetToken", sc.id, ""), outcome)
	}
	r.log.Log(gctx, level, "stage not sent: no token for its target",
		slog.String("name", sc.id),
		slog.String("outcome", outcome),
		slog.String("restaction_namespace", r.opts.RESTActionNamespace),
		slog.String("restaction_name", r.opts.RESTActionName))
	return false
}

type noRedirectKey struct{}

// withoutRedirects marks a dial that follows no redirect (httpFetchConverting).
func withoutRedirects(ctx context.Context) context.Context {
	return context.WithValue(ctx, noRedirectKey{}, true)
}

// refuseRedirects applies the mark to cli, the fetch's own copy of its client, and reports
// whether it is there.
func refuseRedirects(ctx context.Context, cli *http.Client) bool {
	refuse, _ := ctx.Value(noRedirectKey{}).(bool)
	if refuse {
		cli.CheckRedirect = credhttp.CheckRedirect
		cli.Transport = credhttp.RefuseRedirectHops(cli.Transport)
	}
	return refuse
}

// auditWithoutTargetToken records a write stage whose items, or some of them, were not
// sent for want of a token: one record, as for every write that is not sent
// (auditStageRefusal). It runs after the stage's workers.
func (r *resolveRun) auditWithoutTargetToken(sc *stageCtx) {
	if sc.target == nil || len(sc.target.unsent) == 0 {
		return
	}
	slices.Sort(sc.target.unsent)
	items := make([]httpcall.RequestOptions, 0, len(sc.target.unsent))
	for _, i := range sc.target.unsent {
		items = append(items, sc.calls[i])
	}
	r.auditStageRefusal(r.ctx, stageRefusal{apiCall: sc.apiCall, items: items, ep: &sc.ep, ref: stageEndpointRef(sc.gctx),
		outcome: snowplowaudit.OutcomeFailure, message: snowplowaudit.MessageNoTargetToken})
}

// callerTokenCalls counts the calls that carry the caller's own token to a server that is
// neither a target nor snowplow itself, while the install names a target.
var callerTokenCalls atomic.Uint64

// CallerTokenCalls is that count.
func CallerTokenCalls() uint64 { return callerTokenCalls.Load() }

// callerTokenStages are the stages whose line was logged. What bounds them is what bounds
// the notes of endpoint_ref_failure.go.
var callerTokenStages = newEndpointRefNotes(cache.RESTActionGone)

// Published at package load whatever CACHE_ENABLED says: a stage is sent with the cache off
// too.
func init() {
	expvar.Publish("snowplow_caller_token_calls_total", expvar.Func(func() any { return CallerTokenCalls() }))
}

// carriesCallerToken reports whether the calls of a stage that presents token to serverURL
// are counted. target is the stage's, nil for a server that is not one.
func carriesCallerToken(serverURL, token string, target *tokenTarget) bool {
	return configuredTargets.Load() != nil && token != "" && target == nil && !parsedHostEqualsSelf(serverURL)
}

// noteCallerToken counts one such call, and logs the stage's first. A draft, which no
// watched RESTAction stands for, and a process without the cache are counted only.
func (r *resolveRun) noteCallerToken(sc *stageCtx) {
	if !sc.callerToken {
		return
	}
	callerTokenCalls.Add(1)
	if r.opts.Provenance == ProvenanceCallerSupplied || r.opts.RESTActionName == "" || cache.Inert(r.ctx) || cache.Disabled() ||
		callerTokenStages.failed(r.restAction(), r.opts.Items, sc.id, endpointRefNote{}) {
		return
	}
	r.log.WarnContext(r.ctx, "calls of a stage carry the caller's own token",
		slog.String("name", sc.id),
		slog.String("restaction_namespace", r.opts.RESTActionNamespace),
		slog.String("restaction_name", r.opts.RESTActionName))
}
