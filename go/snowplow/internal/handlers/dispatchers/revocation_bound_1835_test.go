// revocation_bound_1835_test.go — #1835, evidence: for a person's session
// token (no `act`), what bounds snowplow's access is the authn JWT's `exp`
// (plumbing jwtutil, 5 s leeway), NOT the clientconfig certificate's NotAfter.
//
// These arms record TODAY's behaviour. They change no production code. They are
// not a bug report:
//
//   - every request validates the JWT first (middleware.UserConfig →
//     jwtutil.ValidateWithKeySource); one past `exp` by more than the leeway is
//     401 TokenExpired before the credential lookup, the dispatcher or L1 run;
//   - the person's Secret is chosen by credsecret.Select and judged by
//     credsecret.Credential.Check, which for a session token is
//     endpoints.OwnsSecret (annotation + certificate CommonName) alone. It
//     never reads NotAfter, so a Secret whose certificate has expired is Held,
//     and the request is served for as long as the JWT is valid, whenever the
//     read does not dial with that certificate: an L1 hit, or a resolve whose
//     stages do not use it. A read that DOES dial with it is refused by the
//     target apiserver's TLS client-certificate check. That is the apiserver's
//     answer, not snowplow's, and it is not exercised here.
//
// Delegated tokens (with `act`) are out of scope: their credential's NotAfter
// IS checked (#1560, userconfig_delegated_1560_test.go in package
// middleware_test).
//
// The chain under test is the production order for GET /call
// (public_identity.go: the caller's identity, the call-generic fallthrough
// scope, then the dispatcher): the real middleware.UserConfig, the real
// cache.FallthroughScopeMiddleware, then the real RESTAction dispatcher with
// a live RBAC snapshot and a warm L1 cell (the credential_deleted_l1_hit_test.go
// harness). A pass-through probe between the middleware and the dispatcher
// records the endpoint the middleware selected, so arm 2 can prove that its
// request really carries the expired certificate (it is not vacuous). The
// person's cluster (the Secret's server-url) fails the test on ANY request: no
// arm dials with the person's certificate.
package dispatchers

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	idynamic "github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	"github.com/krateo-platformops/snowplow/internal/testsupport/delegatedcred"
)

const rbAuthnNS = "krateo-system"

// rbSource is where the middleware finds the person's Secret: the informer
// snapshot, or (informer empty) the apiserver re-read.
type rbSource string

const (
	rbFromInformer  rbSource = "informer"
	rbFromAPIServer rbSource = "apiserver"
)

type rbHarness struct {
	t          *testing.T
	key        *rsa.PrivateKey
	handler    http.Handler
	cellKey    string
	handle     cacheHandle
	inputs     *cache.ResolvedKeyInputs
	secretName string

	mu         sync.Mutex
	asked      []string // Secret names the apiserver re-read asked for
	resolves   int
	reached    bool               // the probe after the middleware ran
	selected   endpoints.Endpoint // the endpoint the middleware put in ctx
	resolverEP endpoints.Endpoint // the endpoint the resolver's ctx carried
	dials      atomic.Int64       // requests to the person's cluster
}

// rbSetup builds the harness. The person's session Secret holds a client
// certificate (CommonName = the user, so endpoints.OwnsSecret holds) valid from
// certNB to certNA, and is served from src.
func rbSetup(t *testing.T, certNB, certNA time.Time, src rbSource) *rbHarness {
	t.Helper()
	h1BuildWatcher(t) // CACHE_ENABLED=true, L1 on, RBAC snapshot granting h1User the RA GVR

	idynamic.ResetServiceAccountRESTConfigForTest()
	t.Cleanup(idynamic.ResetServiceAccountRESTConfigForTest)
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	t.Setenv("TEST_MODE", "true")
	cache.ResetSecretsSnapshotForTest()
	cache.ResetSecretsInformerForTest()
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })

	h := &rbHarness{t: t, secretName: credsecret.SessionNames(h1User)[0]}

	// The person's cluster: nothing in these arms may dial it.
	person := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.dials.Add(1)
		t.Errorf("MUST NEVER: a request was sent to the person's cluster: %s %s", r.Method, r.URL.Path)
		w.WriteHeader(http.StatusTeapot)
	}))
	t.Cleanup(person.Close)

	cert, certKey := delegatedcred.Certificate(t, h1User, []string{"devs"}, certNB, certNA)
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: rbAuthnNS, Name: h.secretName,
			Annotations: map[string]string{endpoints.UsernameAnnotation: h1User}},
		Data: map[string][]byte{
			"server-url":              []byte(person.URL),
			"client-certificate-data": cert,
			"client-key-data":         certKey,
		},
	}
	if !endpoints.OwnsSecret(sec, h1User) {
		t.Fatal("PRE: the fixture Secret must be the user's by endpoints.OwnsSecret")
	}

	var seed []*corev1.Secret
	if src == rbFromInformer {
		seed = append(seed, sec)
	}
	cli := fake.NewSimpleClientset()
	for _, s := range seed {
		if _, err := cli.CoreV1().Secrets(rbAuthnNS).Create(context.Background(), s, metav1.CreateOptions{}); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	t.Cleanup(cache.SetSecretsClientForTest(cli))
	ictx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	if err := cache.StartSecretsInformer(ictx, nil, rbAuthnNS); err != nil {
		t.Fatalf("StartSecretsInformer: %v", err)
	}
	if !cache.SecretsCacheServable() {
		t.Fatal("PRE: the Secrets informer must be servable")
	}

	// The apiserver re-read: serves the Secret only when src is the apiserver.
	prefix := "/api/v1/namespaces/" + rbAuthnNS + "/secrets/"
	apisrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		name := strings.TrimPrefix(r.URL.Path, prefix)
		h.mu.Lock()
		h.asked = append(h.asked, name)
		h.mu.Unlock()
		if src == rbFromAPIServer && strings.HasPrefix(r.URL.Path, prefix) && name == sec.Name {
			out := sec.DeepCopy()
			out.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"}
			_ = json.NewEncoder(w).Encode(out)
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]any{"kind": "Status", "apiVersion": "v1", "status": "Failure",
			"reason": "NotFound", "code": 404, "message": "secrets not found"})
	}))
	t.Cleanup(apisrv.Close)
	t.Cleanup(credhttp.SetInClusterConfigForTest(func() (*rest.Config, error) {
		return &rest.Config{Host: apisrv.URL, BearerToken: "sa"}, nil
	}))

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	h.key = key

	// The L1 key this caller's request derives.
	k, hd, inputs := dispatchCacheLookupKey(h1ReqCtx(h1User), "restactions",
		h1RAGVR.Group, h1RAGVR.Version, h1RAGVR.Resource, h1NS, h1RAName, -1, -1, nil)
	if hd == nil || k == "" || inputs == nil || inputs.BindingUID == "" {
		t.Fatal("setup: no live L1 key for the caller's cohort")
	}
	h.cellKey, h.handle = k, hd
	h.inputs = inputs

	resolved := &templatesv1.RESTAction{}
	resolved.SetName(h1RAName)
	resolved.SetNamespace(h1NS)
	t.Cleanup(installRAFakes(t, h1RAUnstructured(), func() bool { return true },
		func(ctx context.Context, opts restactions.ResolveOptions) (*templatesv1.RESTAction, error) {
			// A resolve that does not dial: its stages would use the service
			// account or the informers. It records what the request carried.
			h.mu.Lock()
			h.resolves++
			h.resolverEP, _ = xcontext.UserConfig(ctx)
			h.mu.Unlock()
			return resolved, nil
		}))

	probe := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.mu.Lock()
			h.reached = true
			h.selected, _ = xcontext.UserConfig(r.Context())
			h.mu.Unlock()
			next.ServeHTTP(w, r)
		})
	}
	h.handler = middleware.UserConfig(jwtutil.NewStaticKeySource(&key.PublicKey), rbAuthnNS)(
		cache.FallthroughScopeMiddleware(cache.ScopeCallGeneric)(
			probe(RESTAction())))
	return h
}

// rbKeyID is the kid the harness signs with.
const rbKeyID = "rb-kid"

// token is a session token (no `act`) for h1User whose `exp` is now+d.
//
// A positive d is minted by jwtutil.CreateToken. A d ≤ 0 (a token already past
// `exp`) is NOT: newer plumbing refuses Duration ≤ 0 there. It takes the
// claims of a token CreateToken minted (so issuer, subject and any claim a
// later plumbing adds stay authn's), sets an explicit past `exp`, with `iat`
// and `nbf` an hour before it, and signs them with the same key and kid.
func (h *rbHarness) token(d time.Duration) string {
	h.t.Helper()
	if d > 0 {
		return h.mint(d)
	}
	var claims jwtutil.KrateoClaims
	if _, _, err := jwt.NewParser().ParseUnverified(h.mint(time.Hour), &claims); err != nil {
		h.t.Fatalf("parse the minted token: %v", err)
	}
	exp := time.Now().Add(d)
	claims.ExpiresAt = jwt.NewNumericDate(exp)
	claims.IssuedAt = jwt.NewNumericDate(exp.Add(-time.Hour))
	claims.NotBefore = jwt.NewNumericDate(exp.Add(-time.Hour))
	tk := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tk.Header["kid"] = rbKeyID
	s, err := tk.SignedString(h.key)
	if err != nil {
		h.t.Fatalf("sign the expired token: %v", err)
	}
	return s
}

func (h *rbHarness) mint(d time.Duration) string {
	h.t.Helper()
	tok, err := jwtutil.CreateToken(jwtutil.CreateTokenOptions{
		Username: h1User, Groups: []string{"devs"}, Duration: d, KeyID: rbKeyID, PrivateKey: h.key,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	return tok
}

type rbAnswer struct {
	code       int
	body       string
	resolves   int
	reached    bool
	selected   endpoints.Endpoint
	resolverEP endpoints.Endpoint
	asked      []string
}

func (h *rbHarness) serve(tok string) rbAnswer {
	h.t.Helper()
	h.mu.Lock()
	h.resolves, h.reached, h.selected, h.resolverEP, h.asked = 0, false, endpoints.Endpoint{}, endpoints.Endpoint{}, nil
	h.mu.Unlock()
	r := httptest.NewRequest(http.MethodGet, "/call", nil)
	r.Header.Set("Authorization", "Bearer "+tok)
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, r)
	b, _ := io.ReadAll(rec.Result().Body)
	h.mu.Lock()
	defer h.mu.Unlock()
	return rbAnswer{code: rec.Code, body: string(b), resolves: h.resolves, reached: h.reached,
		selected: h.selected, resolverEP: h.resolverEP, asked: append([]string(nil), h.asked...)}
}

// warm puts a cell under the caller's L1 key and returns its bytes.
func (h *rbHarness) warm(tag string) []byte {
	h.t.Helper()
	w := []byte(`{"warm":"` + tag + `"}` + "\n")
	putFixture(h.handle, h.cellKey, &cache.ResolvedEntry{RawJSON: w, Inputs: h.inputs})
	return w
}

// rbNotAfter is the NotAfter of the client certificate an endpoint carries
// (authn's storage form: base64 of a PEM block).
func rbNotAfter(t *testing.T, ep endpoints.Endpoint) time.Time {
	t.Helper()
	raw, err := base64.StdEncoding.DecodeString(ep.ClientCertificateData)
	if err != nil {
		raw = []byte(ep.ClientCertificateData)
	}
	blk, _ := pem.Decode(raw)
	if blk == nil {
		t.Fatalf("the selected endpoint carries no PEM client certificate (len %d)", len(ep.ClientCertificateData))
	}
	c, err := x509.ParseCertificate(blk.Bytes)
	if err != nil {
		t.Fatalf("the selected endpoint's client certificate does not parse: %v", err)
	}
	return c.NotAfter
}

// rbMissThenHit drives the same session-token request twice through h: an L1
// MISS (a resolve that does not dial) and then an L1 HIT on a warm cell. Both
// must be served. It returns the NotAfter of the certificate the middleware
// selected on each.
func rbMissThenHit(t *testing.T, h *rbHarness, src rbSource, tok string) (missNA, hitNA time.Time) {
	t.Helper()
	if _, ok := h.handle.Get(h.cellKey); ok {
		t.Fatal("PRE: the caller's L1 key must be cold before the miss")
	}
	miss := h.serve(tok)
	if miss.code != http.StatusOK || miss.resolves != 1 || !miss.reached {
		t.Fatalf("L1 miss: want 200 after one resolve; code=%d resolves=%d reached=%v body=%q",
			miss.code, miss.resolves, miss.reached, miss.body)
	}
	if rbNotAfter(t, miss.resolverEP) != rbNotAfter(t, miss.selected) {
		t.Fatal("L1 miss: the resolver's ctx must carry the endpoint the middleware selected")
	}
	missNA = rbNotAfter(t, miss.selected)
	rbAssertSource(t, src, miss.asked, h.secretName)

	w := h.warm("rb-cell")
	hit := h.serve(tok)
	if hit.code != http.StatusOK || !bytes.Equal([]byte(hit.body), w) || hit.resolves != 0 {
		t.Fatalf("L1 hit: want 200 with the warm cell and no resolve; code=%d resolves=%d body=%q",
			hit.code, hit.resolves, hit.body)
	}
	hitNA = rbNotAfter(t, hit.selected)
	rbAssertSource(t, src, hit.asked, h.secretName)
	if n := h.dials.Load(); n != 0 {
		t.Fatalf("%d requests were sent to the person's cluster", n)
	}
	return missNA, hitNA
}

// rbAssertSource checks that the Secret came from where the arm put it: no
// apiserver re-read on an informer hit; exactly one re-read of the session name
// on an informer miss.
func rbAssertSource(t *testing.T, src rbSource, asked []string, name string) {
	t.Helper()
	switch src {
	case rbFromInformer:
		if len(asked) != 0 {
			t.Fatalf("an informer hit must not re-read the apiserver; asked %d names", len(asked))
		}
	case rbFromAPIServer:
		if len(asked) != 1 || asked[0] != name {
			t.Fatalf("an informer miss must re-read the session Secret exactly once; asked %d names", len(asked))
		}
	}
}

// Arm 1 — the reference: a certificate valid now and a valid JWT are served,
// on an L1 miss and on an L1 hit, with the Secret from the informer or the
// apiserver.
func TestRevocationBound_FreshCertificateServedWhileJWTValid(t *testing.T) {
	for _, src := range []rbSource{rbFromInformer, rbFromAPIServer} {
		t.Run(string(src), func(t *testing.T) {
			now := time.Now()
			h := rbSetup(t, now.Add(-time.Minute), now.Add(time.Hour), src)
			missNA, hitNA := rbMissThenHit(t, h, src, h.token(time.Hour))
			if !missNA.After(time.Now()) || !hitNA.After(time.Now()) {
				t.Fatalf("PRE: arm 1's certificate must be valid now; selected NotAfter miss=%v hit=%v", missNA, hitNA)
			}
		})
	}
}

// Arm 2 — today's behaviour: the person's certificate is past its NotAfter and
// the JWT is still valid. The request is SERVED, on an L1 hit and on an L1 miss
// whose resolve does not dial with the certificate, because the session
// credential check is ownership only (endpoints.OwnsSecret), never NotAfter.
//
// Non-vacuity: the endpoint the middleware selected for each request is parsed
// and its certificate's NotAfter must be in the past. It really is the expired
// certificate that was carried, not a fresh one or none.
func TestRevocationBound_ExpiredCertificateStillServedWhileJWTValid(t *testing.T) {
	for _, src := range []rbSource{rbFromInformer, rbFromAPIServer} {
		t.Run(string(src), func(t *testing.T) {
			now := time.Now()
			expiredAt := now.Add(-10 * time.Minute)
			h := rbSetup(t, now.Add(-2*time.Hour), expiredAt, src)
			missNA, hitNA := rbMissThenHit(t, h, src, h.token(time.Hour))
			for name, na := range map[string]time.Time{"miss": missNA, "hit": hitNA} {
				if !na.Before(time.Now()) || !na.Equal(expiredAt.Truncate(time.Second)) {
					t.Fatalf("CONTROL (%s): the selected endpoint must carry the EXPIRED certificate (NotAfter %v); got NotAfter %v",
						name, expiredAt, na)
				}
			}
		})
	}
}

// Arm 3 — the bound: the JWT is past `exp` by more than plumbing's 5 s leeway
// and the certificate is valid now. The answer is 401 TokenExpired. The probe
// after the middleware is never reached, nothing is resolved, and the warm cell,
// still in L1, is never served.
//
// Non-vacuity: on the same harness, a valid JWT is served that very cell, so a
// bypass of the JWT check would serve it too (the one-time mutation in the PR
// for #1835 confirms the assertion catches that).
func TestRevocationBound_ExpiredJWTRefusedNeverServedFromCache(t *testing.T) {
	now := time.Now()
	h := rbSetup(t, now.Add(-time.Minute), now.Add(time.Hour), rbFromInformer)
	w := h.warm("rb-cell")

	ctl := h.serve(h.token(time.Hour))
	if ctl.code != http.StatusOK || !bytes.Equal([]byte(ctl.body), w) || ctl.resolves != 0 {
		t.Fatalf("CONTROL: a valid JWT must be served the warm cell; code=%d resolves=%d body=%q", ctl.code, ctl.resolves, ctl.body)
	}

	got := h.serve(h.token(-30 * time.Second))
	if got.code != http.StatusUnauthorized || got.reached || got.resolves != 0 ||
		strings.Contains(got.body, "rb-cell") || !strings.Contains(got.body, `"reason":"`+middleware.CauseTokenExpired+`"`) {
		t.Fatalf("JWT past exp+leeway: want 401 %s, not reached, no resolve, no cell; code=%d reached=%v resolves=%d body=%q",
			middleware.CauseTokenExpired, got.code, got.reached, got.resolves, got.body)
	}
	if len(got.asked) != 0 {
		t.Fatalf("an expired JWT must be refused before the credential lookup; the apiserver was asked %d names", len(got.asked))
	}
	if e, ok := h.handle.Get(h.cellKey); !ok || !bytes.Equal(e.RawJSON, w) {
		t.Fatal("CONTROL: the warm cell must still be in L1 (the refusal is not a cold cache)")
	}
	if n := h.dials.Load(); n != 0 {
		t.Fatalf("%d requests were sent to the person's cluster", n)
	}
}

// Arm 3b — the leeway: a JWT 2 s past `exp` is inside plumbing's 5 s
// validationLeeway and is still served (the warm cell). The bound is `exp`
// plus the leeway.
func TestRevocationBound_JWTInsideLeewayStillServed(t *testing.T) {
	now := time.Now()
	h := rbSetup(t, now.Add(-time.Minute), now.Add(time.Hour), rbFromInformer)
	w := h.warm("rb-cell")

	got := h.serve(h.token(-2 * time.Second))
	if got.code != http.StatusOK || !bytes.Equal([]byte(got.body), w) || got.resolves != 0 {
		t.Fatalf("JWT 2 s past exp (inside the 5 s leeway): want 200 with the warm cell; code=%d resolves=%d body=%q",
			got.code, got.resolves, got.body)
	}
}
