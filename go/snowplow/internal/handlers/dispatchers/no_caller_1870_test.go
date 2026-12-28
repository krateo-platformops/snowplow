//go:build unit

package dispatchers

// no_caller_1870_test.go — #1870 on the real writers: a RESTAction with a stage
// that forwards the caller's token (exportJwt), resolved by the background and by
// a person.
//
//   - every background driver's own context: the stage is not sent;
//   - the refresher: an older answer goes away, no error to try again;
//   - the widget seed and the engine: nothing stored, no error, no further round;
//   - a request marked as carrying snowplow's own token: it forwards no token;
//   - the stage plans nothing: the answer is complete and is stored.
//
// A failure of the rule starts with "RED:".

import (
	"context"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

const (
	n1870Own    = "own-token-1870"
	n1870Header = "X-Snowplow-No-Caller"
	// n1870Filter cannot be evaluated without the forwarding stage's answer, and
	// leaves a complete answer as it is.
	n1870Filter = `{feed: {value: (.feed.value | split("-") | join("-"))}}`
)

// n1870Shapes are the two ways a RESTAction can depend on the stage: it says that
// it goes on without it, or it doesn't. Its filter fails without it in both.
var n1870Shapes = map[string]bool{"continueOnError": true, "stops": false}

func n1870Feed(continues bool) map[string]any {
	s := k1221FeedStage()
	s["exportJwt"] = true
	s["continueOnError"] = continues
	return s
}

func n1870RA(filter string, stages ...map[string]any) *unstructured.Unstructured {
	ra := k1221RA(stages...)
	if filter != "" {
		_ = unstructured.SetNestedField(ra.Object, filter, "spec", "filter")
	}
	return ra
}

// n1870Provider wires snowplow's own token as main.go does; nil is no provider.
func n1870Provider(t *testing.T, fn func(context.Context) (string, error)) {
	t.Helper()
	SetSeedLoopbackTokenProvider(fn)
	t.Cleanup(func() { SetSeedLoopbackTokenProvider(nil) })
}

func n1870Owns(context.Context) (string, error) { return n1870Own, nil }

// n1870NoToken fails in a way that is not tried again.
func n1870NoToken(context.Context) (string, error) {
	return "", fmt.Errorf("token file: %w", fs.ErrNotExist)
}

// n1870Edit replaces the RESTAction and waits until the change is observed.
func n1870Edit(t *testing.T, e *n1255Env, ra *unstructured.Unstructured) {
	t.Helper()
	ri := e.dyn.Resource(h1RAGVR).Namespace(h1NS)
	cur, err := ri.Get(context.Background(), psRAName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("SETUP: get the RESTAction: %v", err)
	}
	ra.SetResourceVersion(cur.GetResourceVersion())
	seq := cache.DepEventSeqForTest()
	if _, err := ri.Update(context.Background(), ra, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("SETUP: edit the RESTAction: %v", err)
	}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cache.ContentCoordinateMovedSince(h1RAGVR, h1NS, psRAName, seq) {
			return
		}
	}
	t.Fatal("SETUP: the change of the RESTAction was never observed")
}

// n1870Refresh is the refresher's body on key; its error is the caller's.
func n1870Refresh(t *testing.T, e *n1255Env, key string) error {
	t.Helper()
	entry, ok := e.store.GetNoTouch(key)
	if !ok || entry == nil || entry.Inputs == nil {
		t.Fatal("SETUP: the widget must be stored before its refresh")
	}
	saEP := &endpoints.Endpoint{ServerURL: e.saURL, Token: "tok-" + psAlice}
	return resolveAndPopulateL1(context.Background(), *entry.Inputs, saEP, &rest.Config{Host: e.saURL})
}

// n1870NothingOut: the other host was never called for nobody.
func n1870NothingOut(t *testing.T, e *n1255Env) {
	t.Helper()
	if named, person, other := e.wire.named.Load(), e.wire.aliceJWT.Load(), e.wire.other.Load(); named+person+other != 0 {
		t.Fatalf("RED: the stage was sent without a caller (stored credential %d, a person's token %d, none or another %d)",
			named, person, other)
	}
}

// n1870PersonIsServed: a person's own call sends their token and gets the whole
// answer, which nobody else can be given.
func n1870PersonIsServed(t *testing.T, e *n1255Env) {
	t.Helper()
	for i := int64(1); i <= 2; i++ {
		rec := e.serve(e.aliceCtx)
		if rec.Code != http.StatusOK || n1255Title(t, rec.Body.Bytes()) != psSentinel+k1221Mark || e.wire.aliceJWT.Load() != i {
			t.Fatalf("RED: call %d of a person must send their token and bring their answer (code=%d, sent %d time(s))",
				i, rec.Code, e.wire.aliceJWT.Load())
		}
		if held := e.cellsHoldingTheDial(); len(held) != 0 {
			t.Fatalf("RED: the person's answer was stored for others in %v", held)
		}
	}
}

func TestIssue1870_NoBackgroundDriverSendsAStageThatNeedsACaller(t *testing.T) {
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	providers := map[string]func(context.Context) (string, error){}
	providers["own token"], providers["no token"], providers["no provider"] = n1870Owns, n1870NoToken, nil
	for name, provider := range providers {
		n1870Provider(t, provider)
		for driver, arm := range driverCtxArms720 {
			for i, dctx := range arm(t) {
				e := newB903Env(t)
				stage := func(name string, export bool) *templatesv1.API {
					return &templatesv1.API{Name: name, Path: "/things/" + name, Verb: ptr.To(http.MethodGet), ExportJWT: ptr.To(export),
						EndpointRef: &templatesv1.Reference{Name: b903ExtEP, Namespace: b903AuthnNS}, ContinueOnError: ptr.To(true)}
				}
				stages := []*templatesv1.API{stage("fwd", true), stage("plain", false)}
				ctx := dctx
				if _, err := xcontext.UserInfo(ctx); err != nil {
					ctx = xcontext.BuildContext(ctx, xcontext.WithUserInfo(jwtutil.UserInfo{Username: b903User, Groups: []string{"devs"}}))
				}
				restactionsapi.Resolve(context.WithoutCancel(ctx), restactionsapi.ResolveOptions{
					RC: &rest.Config{Host: e.apiserver.URL}, AuthnNS: b903AuthnNS, Items: stages,
					RESTActionNamespace: "ns-1870", RESTActionName: "ra-1870"})
				if _, seen := e.ext.headerSeen("GET /things/plain"); !seen && driver != "refresher" { // it asks no other host at all
					t.Fatalf("SETUP: driver %s context %d (%s) never sent the plain stage", driver, i, name)
				}
				if _, seen := e.ext.headerSeen("GET /things/fwd"); seen {
					t.Errorf("RED: driver %s context %d (%s) sent a stage that needs a caller's token", driver, i, name)
				}
			}
		}
	}
}

func TestIssue1870_ARefreshDropsTheOldAnswerAndDoesNotTryAgain(t *testing.T) {
	for shape, continues := range n1870Shapes {
		t.Run(shape, func(t *testing.T) {
			cache.ResetRefresherForTest()
			t.Cleanup(cache.ResetRefresherForTest)
			a := k1221Shapes[0]
			// The widget opted in to a stored answer of another host: not for this one.
			e := n1255SetupWith(t, k1221RA(k1221TargetStage(a)), true)
			key := e.warm(t)
			n1870Edit(t, e, n1870RA(n1870Filter, n1870Feed(continues)))
			err := n1870Refresh(t, e, key)
			n1870NothingOut(t, e)
			if err != nil {
				t.Fatalf("RED: the refresh reports a failure, which is tried again and has no caller then either: %v", err)
			}
			if _, ok := e.store.GetNoTouch(key); ok {
				t.Fatal("RED: an answer that lacks the stage, or the one from before the change, is still stored")
			}
			n1870PersonIsServed(t, e)
		})
	}
}

// A renewal without a failing filter: the answer lacks the stage and would be a
// whole page to look at. It isn't stored either.
func TestIssue1870_ARefreshStoresNoAnswerThatLacksTheStage(t *testing.T) {
	cache.ResetRefresherForTest()
	t.Cleanup(cache.ResetRefresherForTest)
	a := k1221Shapes[0]
	e := n1255SetupWith(t, k1221RA(k1221TargetStage(a)), true)
	key := e.warm(t)
	n1870Edit(t, e, n1870RA("", k1221TargetStage(a), n1870Feed(true)))
	err := n1870Refresh(t, e, key)
	n1870NothingOut(t, e)
	if _, ok := e.store.GetNoTouch(key); ok || err != nil {
		t.Fatalf("RED: want nothing stored and no error, got stored=%v err=%v", ok, err)
	}
	n1870PersonIsServed(t, e)
}

// Nothing to send is not something missing: the answer is whole and is stored.
func TestIssue1870_AStageThatPlansNoCallDoesNotHoldTheAnswerBack(t *testing.T) {
	cache.ResetRefresherForTest()
	t.Cleanup(cache.ResetRefresherForTest)
	a := k1221Shapes[0]
	e := n1255SetupWith(t, k1221RA(k1221TargetStage(a)), false)
	key := e.warm(t)
	feed := n1870Feed(false)
	feed["dependsOn"] = map[string]any{"name": "target", "iterator": "[]"}
	n1870Edit(t, e, n1870RA(`{feed: {value: "whole"}}`, k1221TargetStage(a), feed))
	if err := n1870Refresh(t, e, key); err != nil {
		t.Fatalf("RED: a refresh with nothing to forward failed: %v", err)
	}
	n1870NothingOut(t, e)
	c, ok := e.store.GetNoTouch(key)
	if !ok || n1255Title(t, c.Raw()) != "whole" {
		t.Fatalf("RED: a whole answer must be stored (stored=%v)", ok)
	}
}

func TestIssue1870_AWidgetSeedStoresNothingAndIsNoFailure(t *testing.T) {
	for shape, continues := range n1870Shapes {
		t.Run(shape, func(t *testing.T) {
			e := n1255SetupWith(t, n1870RA(n1870Filter, n1870Feed(continues)), true)
			saEP := endpoints.Endpoint{ServerURL: e.saURL, Token: "tok-" + psAlice}
			ctx := withCohortSeedContext(context.Background(), seedTarget{Username: psAlice, Groups: psGroups(e.a)},
				saEP, &rest.Config{Host: e.saURL, BearerToken: saEP.Token})
			err := seedOneWidget(ctx, liveEntry(e.cr, h1WidgetGVR, unpaginatedPrewarm), psAuthnNS, seedModeBoot)
			n1870NothingOut(t, e)
			if err != nil {
				t.Fatalf("RED: the seed reports a failure (class %d): %v", classifySeedErr(context.Background(), err), err)
			}
			for _, k := range e.store.KeysForTest() {
				if c, ok := e.store.GetNoTouch(k); ok && c.Inputs != nil && c.Inputs.CacheEntryClass == "widgets" {
					t.Fatal("RED: the seed stored a widget that lacks the stage")
				}
			}
			n1870PersonIsServed(t, e)
		})
	}
}

// The engine, end to end: a pass with such a RESTAction ends, and starts no other.
func TestIssue1870_NoFurtherWarmUpRoundStarts(t *testing.T) {
	providers := map[string]func(context.Context) (string, error){
		"own token":   n1870Owns,
		"no token":    n1870NoToken,
		"no provider": nil,
	}
	const name = "ra-1870"
	for shape, continues := range n1870Shapes {
		for prov, fn := range providers {
			t.Run(shape+"/"+prov, func(t *testing.T) {
				n1870Provider(t, fn)
				cache.ResetEngineDeclinedExternalSetForTest()
				t.Cleanup(cache.ResetEngineDeclinedExternalSetForTest)
				w := &k1221Wire{}
				out := k1221Endpoint(t, w)
				ra := t1858RA(name, n1870Filter, n1870Feed(continues))
				seeded := 0
				run := t1858Engine(t, []string{t1858HealthyRA, name},
					[]prewarmScopeKind{scopeKindGVRDiscovered, scopeKindBoot}, 12,
					func(t *testing.T, _ *prewarmEngine, pass int, _ prewarmScopeKind) {
						if pass != 1 {
							return
						}
						n1870Secret(t, out.URL)
						inner := seedObjectsGetFn
						seedObjectsGetFn = func(ctx context.Context, ref templatesv1.ObjectReference) objects.Result {
							if ref.Name == name {
								seeded++
								return objects.Result{GVR: h1RAGVR, Unstructured: ra.DeepCopy()}
							}
							return inner(ctx, ref)
						}
					})
				if seeded == 0 {
					t.Fatalf("SETUP: the RESTAction was never seeded\n%s", run)
				}
				if n := w.other.Load() + w.named.Load(); n != 0 {
					t.Errorf("RED: the stage was sent %d time(s) without a caller", n)
				}
				if len(run.kinds) != 2 || run.singletonBoots != 0 || t1858Sum(run.opFail) != 0 {
					t.Fatalf("RED: want the two passes that were asked for, no other and no failure\n%s", run)
				}
				if strings.Contains(run.logText, n1870Own) {
					t.Fatal("RED: snowplow's own token is in the log")
				}
			})
		}
	}
}

// n1870Secret publishes the endpointRef Secret of k1221FeedStage, pointing at url.
func n1870Secret(t *testing.T, url string) {
	t.Helper()
	prev := env.TestMode()
	env.SetTestMode(true) // keep the server-url as it is
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		k1221EP: {
			ObjectMeta: metav1.ObjectMeta{Namespace: psAuthnNS, Name: k1221EP},
			Data:       map[string][]byte{"server-url": []byte(url)},
		},
	}})
	cache.ForceSecretsCacheReadyForTest(psAuthnNS)
	t.Cleanup(func() {
		env.SetTestMode(prev)
		cache.ResetSecretsSnapshotForTest()
		cache.ResetSecretsInformerForTest()
	})
}

// A request that says its token is snowplow's own does not forward it to another
// server, at both handlers. Any other value, or no header, is a person's request.
func TestIssue1870_AMarkedRequestForwardsNoToken(t *testing.T) {
	ra := n1870RA("", n1870Feed(true))
	handlers := map[string]func(e *n1255Env, req *http.Request) *httptest.ResponseRecorder{
		"widgets": func(e *n1255Env, req *http.Request) *httptest.ResponseRecorder {
			defer setFetchObjectForTest(func(*http.Request) objects.Result {
				return objects.Result{GVR: h1WidgetGVR, Unstructured: e.cr.DeepCopy()}
			})()
			rec := httptest.NewRecorder()
			(&widgetsHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: e.saURL}}).ServeHTTP(rec, req)
			return rec
		},
		"restactions": func(e *n1255Env, req *http.Request) *httptest.ResponseRecorder {
			defer setFetchObjectForTest(func(*http.Request) objects.Result {
				return objects.Result{GVR: h1RAGVR, Unstructured: ra.DeepCopy()}
			})()
			rec := httptest.NewRecorder()
			(&restActionHandler{authnNS: psAuthnNS, saRC: &rest.Config{Host: e.saURL}}).ServeHTTP(rec, req)
			return rec
		},
	}
	for name, serve := range handlers {
		t.Run(name, func(t *testing.T) {
			e := n1255SetupWith(t, ra.DeepCopy(), true)
			call := func(mark string) {
				t.Helper()
				req := httptest.NewRequest(http.MethodGet, "/call", nil).WithContext(e.aliceCtx)
				if mark != "" {
					req.Header.Set(n1870Header, mark)
				}
				if rec := serve(e, req); rec.Code != http.StatusOK {
					t.Fatalf("SETUP: the call must be answered, got %d", rec.Code)
				}
			}
			call("1")
			n1870NothingOut(t, e)
			for _, k := range e.store.KeysForTest() {
				c, ok := e.store.GetNoTouch(k)
				if ok && c.Inputs != nil && (c.Inputs.CacheEntryClass == "widgets" || c.Inputs.CacheEntryClass == "restactions") {
					t.Fatalf("RED: the marked request stored its answer (%s)", c.Inputs.CacheEntryClass)
				}
			}
			for i, mark := range []string{"", "0", "true"} {
				call(mark)
				if got := e.wire.aliceJWT.Load(); got != int64(i+1) {
					t.Fatalf("RED: with %s=%q the person's token must be sent, %d of %d sent", n1870Header, mark, got, i+1)
				}
			}
		})
	}
}
