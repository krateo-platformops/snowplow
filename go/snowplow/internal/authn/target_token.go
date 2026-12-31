package authn

// target_token.go: a person's token that is made out to one target.
//
// authn's POST /delegate (RFC 8693) takes snowplow's projected ServiceAccount token as the
// bearer and the person's own token in the form, with the audience of the target, and
// answers with a token of that person whose `aud` is that audience.
//
// Kept in memory only, under a digest of the person's token, name and groups and the
// audience. A token is used until shortly before it ends (renewBefore) and is then
// removed: nothing else limits how many there are. The same request by several callers
// at once is one exchange, which none of them can cancel. A failure is not kept.
//
// When authn says how long to wait (Retry-After of a 429 or a 503), the same request is not
// sent before that, but at most for as long as a page may take (pagebudget.PageMaxGoal), and
// who makes it gets an error at once. The wait is held as a token is, under the same digest,
// and removed when it is over. It holds back nobody else and no other target: authn also
// answers so about one person. When authn has reached a limit that it has for everybody,
// each person therefore sends one request per target and wait.
//
// No error, log line or metric of this file holds a token, a name, a group, an audience
// or an address.

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"expvar"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"golang.org/x/sync/singleflight"
)

// TargetTokenTimeout is the longest an exchange takes, and so the longest a caller waits.
const TargetTokenTimeout = 2 * time.Second

const (
	delegatePath = "/delegate"
	// RFC 8693's identifiers, not credentials.
	grantTypeExchange = "urn:ietf:params:oauth:grant-type:token-exchange" // #nosec G101 -- an identifier of RFC 8693
	subjectTypeJWT    = "urn:ietf:params:oauth:token-type:jwt"            // #nosec G101 -- an identifier of RFC 8693
)

// Outcomes of an exchange (closed set).
const (
	TargetTokenIssued      = "issued"
	TargetTokenRefused     = "refused"      // authn answered 4xx
	TargetTokenRateLimited = "rate_limited" // authn answered 429
	TargetTokenUnavailable = "unavailable"  // no answer, or a 5xx
	TargetTokenTimedOut    = "timeout"      // no answer within TargetTokenTimeout
	TargetTokenUnusable    = "unusable"     // an answer that holds no token for this person and target
	TargetTokenDeferred    = "deferred"     // not sent: authn's Retry-After is not over
)

// TargetTokenOutcomes is the closed set, in publication order.
var TargetTokenOutcomes = []string{TargetTokenIssued, TargetTokenRefused, TargetTokenRateLimited,
	TargetTokenUnavailable, TargetTokenTimedOut, TargetTokenUnusable, TargetTokenDeferred}

// TargetTokenError is why there is no token. Its text is snowplow's own.
type TargetTokenError struct {
	Outcome string
	why     string
}

func (e *TargetTokenError) Error() string { return e.why }

// Caller is the person a token is for: their own token, and who it says they are.
type Caller struct {
	Token    string
	Username string
	Groups   []string
}

type targetTokenKey [sha256.Size]byte

// heldToken is a token to use until the given time. An empty one is a wait: authn asked not
// to be asked again before then.
type heldToken struct {
	token string
	until time.Time
}

// TargetTokens gets and holds the tokens.
type TargetTokens struct {
	c       *Client
	flights singleflight.Group

	mu     sync.Mutex
	cached map[targetTokenKey]*heldToken
}

// NewTargetTokens returns an empty TargetTokens that asks through c.
func NewTargetTokens(c *Client) *TargetTokens {
	return &TargetTokens{c: c, cached: map[targetTokenKey]*heldToken{}}
}

// Token returns caller's token for audience. The error is a *TargetTokenError, or ctx's
// when the caller left; the exchange then goes on for the others who wait for it.
func (t *TargetTokens) Token(ctx context.Context, caller Caller, audience string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	k := targetTokenKeyOf(caller, audience)
	if h := t.held(k); h != nil {
		return h.answer()
	}
	done := t.flights.DoChan(string(k[:]), func() (any, error) {
		// An exchange that ended since the look above has left its token, or a wait.
		if h := t.held(k); h != nil {
			return h.answer()
		}
		return t.exchange(k, caller, audience)
	})
	select {
	case r := <-done:
		if r.Err != nil {
			return "", r.Err
		}
		return r.Val.(string), nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// targetTokenKeyOf folds everything a token depends on, each part with its length.
func targetTokenKeyOf(caller Caller, audience string) targetTokenKey {
	h := sha256.New()
	count := func(n int) { _ = binary.Write(h, binary.BigEndian, uint64(n)) }
	put := func(s string) { count(len(s)); _, _ = io.WriteString(h, s) }
	own := sha256.Sum256([]byte(caller.Token))
	_, _ = h.Write(own[:])
	put(caller.Username)
	count(len(caller.Groups))
	for _, g := range caller.Groups {
		put(g)
	}
	put(audience)
	return targetTokenKey(h.Sum(nil))
}

func (t *TargetTokens) held(k targetTokenKey) *heldToken {
	t.mu.Lock()
	defer t.mu.Unlock()
	h := t.cached[k]
	if h == nil || !time.Now().Before(h.until) {
		return nil
	}
	return h
}

func (h *heldToken) answer() (string, error) {
	if h.token == "" {
		targetTokenExchanges[TargetTokenDeferred].Add(1)
		return "", &TargetTokenError{TargetTokenDeferred, "authn asked snowplow to wait, and that time is not over"}
	}
	return h.token, nil
}

// renewBefore is how long before its end a token with this much life is no longer used:
// the longest a page's request may take, so that a call which gets the token now can
// still present it at its last attempt; for a token with a short life, half of that life.
func renewBefore(life time.Duration) time.Duration { return min(pagebudget.PageMaxGoal, life/2) }

// keep holds the token until it is due for renewal.
func (t *TargetTokens) keep(k targetTokenKey, token string, end time.Time) {
	left := time.Until(end)
	left -= renewBefore(left)
	if left > 0 {
		t.hold(k, token, left)
	}
}

// hold holds a token, or a wait (""), for this long and removes it then.
func (t *TargetTokens) hold(k targetTokenKey, token string, left time.Duration) {
	h := &heldToken{token: token, until: time.Now().Add(left)}
	t.mu.Lock()
	t.cached[k] = h
	t.mu.Unlock()
	time.AfterFunc(left, func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.cached[k] == h {
			delete(t.cached, k)
		}
	})
}

// exchange asks authn once, for everybody who waits: no caller's context is on it.
func (t *TargetTokens) exchange(k targetTokenKey, caller Caller, audience string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), TargetTokenTimeout)
	defer cancel()
	sent := time.Now()
	token, life, retryAfter, failure := t.c.delegate(ctx, caller, audience)
	outcome := TargetTokenIssued
	if failure != nil {
		outcome = failure.Outcome
	}
	targetTokenExchanges[outcome].Add(1)
	if rec := targetTokenRecorder.Load(); rec != nil {
		(*rec)(time.Since(sent).Milliseconds(), outcome)
	}
	if failure != nil {
		if retryAfter > 0 {
			t.hold(k, "", min(retryAfter, pagebudget.PageMaxGoal))
		}
		return "", failure
	}
	// The life is counted from before the request, so the end is never after authn's.
	t.keep(k, token, sent.Add(life))
	return token, nil
}

// delegate is the one request to authn. retryAfter is what a 429 or a 503 asks for.
func (c *Client) delegate(ctx context.Context, caller Caller, audience string) (token string, life, retryAfter time.Duration, failure *TargetTokenError) {
	fail := func(outcome, why string) (string, time.Duration, time.Duration, *TargetTokenError) {
		if ctx.Err() != nil {
			outcome, why = TargetTokenTimedOut, fmt.Sprintf("authn did not answer within %s", TargetTokenTimeout)
		}
		return "", 0, retryAfter, &TargetTokenError{outcome, why}
	}
	own, err := os.ReadFile(c.tokenPath)
	if err != nil {
		return fail(TargetTokenUnavailable, "snowplow's own token for authn cannot be read")
	}
	u, err := url.JoinPath(c.server, delegatePath)
	if err != nil {
		return fail(TargetTokenUnavailable, "authn's address is not a URL")
	}
	form := url.Values{
		"grant_type":         {grantTypeExchange},
		"subject_token_type": {subjectTypeJWT},
		"subject_token":      {caller.Token},
		"audience":           {audience},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, strings.NewReader(form.Encode()))
	if err != nil {
		return fail(TargetTokenUnavailable, "authn's address is not a URL")
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(own)))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return fail(TargetTokenUnavailable, "authn cannot be reached")
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if code := resp.StatusCode; code != http.StatusOK {
		if code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable {
			retryAfter, _ = credhttp.RetryAfter(resp)
		}
		switch {
		case code == http.StatusTooManyRequests:
			return fail(TargetTokenRateLimited, "authn asked snowplow to wait (429)")
		case code >= 500:
			return fail(TargetTokenUnavailable, fmt.Sprintf("authn is unavailable (%d)", code))
		case code >= 400:
			return fail(TargetTokenRefused, fmt.Sprintf("authn refused a token for this target (%d)", code))
		}
		return fail(TargetTokenUnusable, fmt.Sprintf("authn answered an unexpected status (%d)", code))
	}
	if err != nil {
		return fail(TargetTokenUnavailable, "authn's answer ended early")
	}
	var out struct {
		AccessToken string `json:"access_token"`
		TokenType   string `json:"token_type"`
		ExpiresIn   int64  `json:"expires_in"`
	}
	if json.Unmarshal(body, &out) != nil || !strings.EqualFold(out.TokenType, "Bearer") ||
		out.ExpiresIn <= 0 || !madeOutTo(out.AccessToken, caller.Username, audience) {
		return fail(TargetTokenUnusable, "authn's answer holds no token for this target")
	}
	return out.AccessToken, time.Duration(out.ExpiresIn) * time.Second, 0, nil
}

// madeOutTo reports whether token names username and audience, and no other audience.
func madeOutTo(token, username, audience string) bool {
	parts := splitJWT(token)
	if len(parts) != 3 {
		return false
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return false
	}
	var claims struct {
		Username string          `json:"username"`
		Audience json.RawMessage `json:"aud"`
	}
	if json.Unmarshal(payload, &claims) != nil || claims.Username != username {
		return false
	}
	// RFC 7519: a list, or one string.
	var list []string
	if json.Unmarshal(claims.Audience, &list) != nil {
		list = make([]string, 1)
		if json.Unmarshal(claims.Audience, &list[0]) != nil {
			return false
		}
	}
	return slices.Equal(list, []string{audience})
}

// targetTokenExchanges counts the exchanges by outcome. The map is never written after init.
var targetTokenExchanges = func() map[string]*atomic.Uint64 {
	m := make(map[string]*atomic.Uint64, len(TargetTokenOutcomes))
	for _, o := range TargetTokenOutcomes {
		m[o] = new(atomic.Uint64)
	}
	return m
}()

// TargetTokenExchanges is the number of exchanges by outcome, every outcome present.
func TargetTokenExchanges() map[string]uint64 {
	m := make(map[string]uint64, len(targetTokenExchanges))
	for o, n := range targetTokenExchanges {
		m[o] = n.Load()
	}
	return m
}

// Published at package load whatever CACHE_ENABLED says: a stage gets its token with the cache
// off too.
func init() {
	expvar.Publish("snowplow_target_token_exchanges_total", expvar.Func(func() any { return TargetTokenExchanges() }))
}

var targetTokenRecorder atomic.Pointer[func(ms int64, outcome string)]

// SetTargetTokenRecorder installs what is told how long each exchange that was sent took.
func SetTargetTokenRecorder(fn func(ms int64, outcome string)) { targetTokenRecorder.Store(&fn) }
