// Package authntest is an authn for tests: it answers POST /delegate with authn's checks of
// the request, in authn's order, and the same claims. A token is good when this Authn made
// it. It knows no sign-out, no blocked person and no chain of delegations.
package authntest

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"mime"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/krateo-platformops/audit"
)

const (
	// Own is the ServiceAccount token that Authn takes.
	Own = "own-serviceaccount-token"
	// Life is the longest that a token of Authn lives.
	Life = 15 * time.Minute

	delegated = "krateo:principal:delegated"
	grantType = "urn:ietf:params:oauth:grant-type:token-exchange"
	tokenType = "urn:ietf:params:oauth:token-type:jwt" // #nosec G101 -- an identifier of RFC 8693
)

// Claims are the claims of a token of Authn.
type Claims struct {
	Username string   `json:"username"`
	Groups   []string `json:"groups,omitempty"`
	Audience []string `json:"aud,omitempty"`
	Expiry   int64    `json:"exp"`
	ID       int      `json:"jti"`
}

// Authn allows the audiences it is made with.
type Authn struct {
	audiences []string

	mu     sync.Mutex
	made   map[string]Claims
	hook   func(http.ResponseWriter, *http.Request) bool
	seen   int
	issued []Claims
}

// New returns an Authn that allows these audiences.
func New(audiences ...string) *Authn {
	return &Authn{audiences: audiences, made: map[string]Claims{}}
}

// Token makes a person's own token.
func (a *Authn) Token(username string, groups []string, expiry time.Time) string {
	return a.make(Claims{Username: username, Groups: groups, Expiry: expiry.Unix()})
}

func (a *Authn) make(c Claims) string {
	a.mu.Lock()
	defer a.mu.Unlock()
	c.ID = len(a.made) + 1
	token := Encode(c)
	a.made[token] = c
	return token
}

// Encode is a token with these claims.
func Encode(claims any) string {
	b, _ := json.Marshal(claims)
	return "eyJhbGciOiJSUzI1NiJ9." + base64.RawURLEncoding.EncodeToString(b) + ".c2lnbmF0dXJl"
}

// Decode is the claims of a token, and whether this Authn made it.
func (a *Authn) Decode(token string) (Claims, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	c, ok := a.made[token]
	return c, ok
}

// Hook runs f before each request is looked at. When f returns true, it has answered.
func (a *Authn) Hook(f func(http.ResponseWriter, *http.Request) bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.hook = f
}

// Seen is how many requests have come.
func (a *Authn) Seen() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.seen
}

// Issued is the claims of every token issued, in order.
func (a *Authn) Issued() []Claims {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.issued)
}

// Refuse answers as authn does when it refuses.
func Refuse(w http.ResponseWriter, code int, cause string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_, _ = fmt.Fprintf(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","code":%d,"message":%q,"details":{"causes":[{"reason":%q}]}}`,
		code, "refused: "+cause, cause)
}

func (a *Authn) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.seen++
	hook := a.hook
	a.mu.Unlock()
	if hook != nil && hook(w, r) {
		return
	}
	if r.URL.Path != "/delegate" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	own, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || own == "" {
		w.Header().Set("WWW-Authenticate", `Bearer realm="krateo"`)
		Refuse(w, http.StatusUnauthorized, "MissingBearer")
		return
	}
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || mt != "application/x-www-form-urlencoded" || r.ParseForm() != nil {
		Refuse(w, http.StatusBadRequest, "InvalidRequestBody")
		return
	}
	form, subject := r.PostForm, r.PostForm.Get("subject_token")
	switch {
	case form.Get("grant_type") != grantType:
		Refuse(w, http.StatusBadRequest, "UnsupportedGrantType")
		return
	case form.Has("policy"):
		Refuse(w, http.StatusForbidden, "PolicyNotAllowed")
		return
	case form.Get("subject_token_type") != tokenType:
		Refuse(w, http.StatusBadRequest, "UnsupportedSubjectToken")
		return
	case subject == "":
		Refuse(w, http.StatusBadRequest, "MissingSubjectToken")
		return
	case own != Own:
		Refuse(w, http.StatusForbidden, "TokenNotAuthenticated")
		return
	}
	audiences := form["audience"]
	if len(audiences) != 1 || !audit.ValidTokenAudience(audiences[0]) {
		Refuse(w, http.StatusBadRequest, "InvalidRequestBody")
		return
	}
	if !slices.Contains(a.audiences, audiences[0]) {
		Refuse(w, http.StatusBadRequest, "InvalidTarget")
		return
	}
	person, ok := a.Decode(subject)
	now := time.Now()
	if !ok || time.Unix(person.Expiry, 0).Sub(now) < time.Second {
		Refuse(w, http.StatusUnauthorized, "SubjectTokenInvalid")
		return
	}
	if len(person.Audience) > 0 {
		Refuse(w, http.StatusForbidden, "SubjectAudienceNotAllowed")
		return
	}
	c := Claims{Username: person.Username, Groups: append(withoutReserved(person.Groups), delegated),
		Audience: audiences, Expiry: min(now.Add(Life).Unix(), person.Expiry)}
	token := a.make(c)
	a.mu.Lock()
	a.issued = append(a.issued, c)
	a.mu.Unlock()
	Issue(w, token, c.Expiry-now.Unix())
}

// withoutReserved leaves out the groups that authn grants itself, as authn does.
func withoutReserved(groups []string) []string {
	return slices.DeleteFunc(slices.Clone(groups), func(g string) bool {
		return strings.HasPrefix(g, "krateo:loa:") || g == "krateo:principal:human" || g == delegated
	})
}

// Issue answers with a token, as authn does.
func Issue(w http.ResponseWriter, token string, seconds int64) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(map[string]any{"access_token": token, "issued_token_type": tokenType, "token_type": "Bearer", "expires_in": seconds})
}
