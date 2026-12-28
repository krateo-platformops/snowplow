//go:build unit

package dispatchers

// refresh_not_asked_test.go: the refresher asks no third party (api/refresh_not_asked.go).
// The real refresh of a widget whose RESTAction reads a named endpoint, whatever that
// endpoint would say:
//
//   - an answer that was stored before the RESTAction read outside goes away, the open page
//     is told, and the next person's read asks;
//   - an answer that its widget lets be stored for a time stays for that time;
//   - it is no failure: no error, nothing above DEBUG, one more "not stored because external";
//   - a RESTAction that asks outside for nothing gives a whole answer, which is stored.
//
// A failure of the rule starts with "RED:".

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/client-go/rest"
)

// naSource is an endpoint outside. "hangs" never answers until it is released.
type naSource struct {
	url     string
	asked   atomic.Int64
	release func()
}

func naServe(t *testing.T, answer string) *naSource {
	t.Helper()
	s, free := &naSource{}, make(chan struct{})
	s.release = sync.OnceFunc(func() { close(free) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.asked.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch answer {
		case "good":
			_, _ = w.Write([]byte(`{"value":"fresh-from-outside"}`))
		case "404":
			w.WriteHeader(http.StatusNotFound)
		case "429":
			w.WriteHeader(http.StatusTooManyRequests)
		case "503":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "unreadable":
			_, _ = w.Write([]byte(`{"value":`))
		case "hangs":
			select {
			case <-free:
			case <-r.Context().Done():
			}
		}
	}))
	s.url = srv.URL
	switch answer {
	case "refuses the connection":
		srv.Close()
	case "is not allowed":
		srv.Close()
		s.url = "http://169.254.169.254"
	default:
		t.Cleanup(srv.Close)
	}
	t.Cleanup(s.release) // before the server closes: Close waits for open requests
	return s
}

// naAnswers is everything that an endpoint outside can do to a request.
var naAnswers = []string{"good", "404", "429", "503", "unreadable", "refuses the connection", "is not allowed", "hangs"}

// pointTo has the widget's endpoint answer from src.
func (e *n1255Env) pointTo(src *naSource) {
	byName := maps.Clone(e.secrets)
	ep := e.secrets[k1221EP].DeepCopy()
	ep.Data["server-url"] = []byte(src.url)
	byName[k1221EP] = ep
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: byName})
}

// naRefresh is the refresher's body on key. A refresh that waits for the source is released
// and reported.
func naRefresh(t *testing.T, ctx context.Context, e *n1255Env, key string, src *naSource) error {
	t.Helper()
	entry, ok := e.store.GetNoTouch(key)
	if !ok || entry.Inputs == nil {
		t.Fatal("SETUP: the widget must be stored before its refresh")
	}
	in, saEP := *entry.Inputs, &endpoints.Endpoint{ServerURL: e.saURL, Token: "tok-" + psAlice}
	done := make(chan error, 1)
	go func() { done <- resolveAndPopulateL1(ctx, in, saEP, &rest.Config{Host: e.saURL}) }()
	select {
	case err := <-done:
		return err
	case <-time.After(20 * time.Second):
		src.release()
		<-done
		t.Fatal("RED: the refresh waits for a server outside")
		return nil
	}
}

func naReset(t *testing.T) {
	t.Helper()
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	cache.ResetRefresherForTest()
	t.Cleanup(cache.ResetRefresherForTest)
}

func naFeed(continues bool) map[string]any {
	s := k1221FeedStage()
	s["continueOnError"] = continues
	return s
}

// naFilters: a RESTAction that copes without the answer from outside, and one that doesn't.
var naFilters = map[string]string{"copes": "", "needs it": n1870Filter}

func TestRefreshNotAsked_AnOldAnswerGoesWhateverTheSourceSays(t *testing.T) {
	for _, answer := range naAnswers {
		for filter, jq := range naFilters {
			for _, continues := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/%s/continueOnError=%v", answer, filter, continues), func(t *testing.T) {
					naReset(t)
					e := n1255Setup(t)
					key := e.warm(t)
					src := naServe(t, answer)
					e.pointTo(src)
					page, unsub := cache.SubscribeRefresh(map[string]struct{}{key: {}})
					defer unsub()
					n1870Edit(t, e, n1870RA(jq, k1221TargetStage(e.a), naFeed(continues)))
					err := naRefresh(t, context.Background(), e, key, src)
					if n := src.asked.Load(); n != 0 {
						t.Errorf("RED: the refresh sent %d request(s) outside", n)
					}
					if err != nil {
						t.Errorf("RED: the refresh reports a failure, which is tried again: %v", err)
					}
					if e.store.Has(key) {
						t.Fatal("RED: the answer from before the change is still stored")
					}
					select {
					case <-page:
					case <-time.After(5 * time.Second):
						t.Fatal("RED: the open page is not told")
					}
					if answer != "good" {
						return
					}
					rec := e.serve(e.aliceCtx)
					if rec.Code != http.StatusOK || n1255Title(t, rec.Body.Bytes()) != "fresh-from-outside" || src.asked.Load() != 1 {
						t.Fatalf("RED: a person's read must ask and get the answer (code %d, asked %d time(s))", rec.Code, src.asked.Load())
					}
				})
			}
		}
	}
}

func TestRefreshNotAsked_AnAnswerKeptForATimeStaysForThatTime(t *testing.T) {
	for _, answer := range naAnswers {
		for filter, jq := range naFilters {
			t.Run(answer+"/"+filter, func(t *testing.T) {
				naReset(t)
				e := n1255SetupWith(t, n1870RA(jq, k1221TargetStage(k1221Shapes[0]), k1221FeedStage()), true)
				if rec := e.serve(e.aliceCtx); rec.Code != http.StatusOK {
					t.Fatalf("SETUP: the first read gives %d", rec.Code)
				}
				key := e.key(e.aliceCtx)
				prior, ok := e.store.GetNoTouch(key)
				if !ok || !prior.ExternalTTL {
					t.Fatalf("SETUP: the answer must be stored for a time (stored=%v)", ok)
				}
				src := naServe(t, answer)
				e.pointTo(src)
				cache.BumpCoordinateForTest(e.a.target, psTargetNS, psTargetObj) // the object beside it changed
				if err := naRefresh(t, context.Background(), e, key, src); err != nil {
					t.Errorf("RED: the refresh reports a failure: %v", err)
				}
				if n := src.asked.Load(); n != 0 {
					t.Errorf("RED: the refresh sent %d request(s) outside", n)
				}
				if got, ok := e.store.GetNoTouch(key); !ok || got != prior {
					t.Fatalf("RED: the answer must stay as it is until its time is over (stored=%v)", ok)
				}
			})
		}
	}
}

// Edited meanwhile: a stage that forwards the caller's token to what the source names. Its
// answer may not be stored, but the refresh never gets to it, so the old answer stays for
// its time (at most 120 s). The one case in which less goes away than when the source is asked.
func TestRefreshNotAsked_WhatOnlyTheSourceLeadsToIsNotSeen(t *testing.T) {
	naReset(t)
	e := n1255SetupWith(t, k1221RA(k1221TargetStage(k1221Shapes[0]), k1221FeedStage()), true)
	e.serve(e.aliceCtx)
	key := e.key(e.aliceCtx)
	src := naServe(t, "good")
	e.pointTo(src)
	then := n1870Feed(true)
	then["name"], then["dependsOn"] = "then", map[string]any{"name": "feed", "iterator": "[.feed.value | values]"}
	n1870Edit(t, e, n1870RA("", k1221TargetStage(e.a), k1221FeedStage(), then))
	if err := naRefresh(t, context.Background(), e, key, src); err != nil || src.asked.Load() != 0 {
		t.Fatalf("RED: want no request and no error, got %d and %v", src.asked.Load(), err)
	}
	if !e.store.Has(key) {
		t.Fatal("the answer is gone at once: better than expected, correct this test and the documentation")
	}
}

// Nothing to ask is not something left out.
func TestRefreshNotAsked_AStageThatPlansNoCallDoesNotHoldTheAnswerBack(t *testing.T) {
	naReset(t)
	e := n1255Setup(t)
	key := e.warm(t)
	src := naServe(t, "good")
	e.pointTo(src)
	feed := naFeed(false)
	feed["dependsOn"] = map[string]any{"name": "target", "iterator": "[]"}
	n1870Edit(t, e, n1870RA(`{feed: {value: "whole"}}`, k1221TargetStage(e.a), feed))
	if err := naRefresh(t, context.Background(), e, key, src); err != nil {
		t.Fatalf("RED: a refresh with nothing to ask failed: %v", err)
	}
	if c, ok := e.store.GetNoTouch(key); !ok || n1255Title(t, c.Raw()) != "whole" {
		t.Fatalf("RED: a whole answer must be stored (stored=%v)", ok)
	}
}

// The guard against empty lists gives no answer and no error. It keeps the old list, which
// is right when the list is empty for a moment, not when the refresh has left something out.
func TestRefreshNotAsked_AnEmptyListDoesNotKeepTheOldOne(t *testing.T) {
	naReset(t)
	e := n1255Setup(t)
	key := e.warm(t)
	src := naServe(t, "good")
	e.pointTo(src)
	n1870Edit(t, e, n1870RA("", k1221TargetStage(e.a), naFeed(true)))
	defer setResolveOnceForTest(func(ctx context.Context, in cache.ResolvedKeyInputs) ([]byte, error) {
		_, err := resolveOnceProd(ctx, in)
		return nil, err
	})()
	if err := naRefresh(t, context.Background(), e, key, src); err != nil || e.store.Has(key) {
		t.Fatalf("RED: the old answer must go, without an error (stored=%v, err=%v)", e.store.Has(key), err)
	}
}

type naBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (n *naBuffer) Write(p []byte) (int, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.b.Write(p)
}

func (n *naBuffer) take() string {
	n.mu.Lock()
	defer n.mu.Unlock()
	s := n.b.String()
	n.b.Reset()
	return s
}

func naFetches() (refresher, all uint64) {
	for _, c := range restactionsapi.ExternalFetchByDriverSnapshot() {
		all += c.Count
		if c.Driver == cache.BackgroundOriginRefresher {
			refresher += c.Count
		}
	}
	return refresher, all
}

func TestRefreshNotAsked_IsCountedAsExternalAndIsNoFailure(t *testing.T) {
	for _, keptForATime := range []bool{false, true} {
		for filter, jq := range naFilters {
			t.Run(fmt.Sprintf("%s/kept for a time=%v", filter, keptForATime), func(t *testing.T) {
				naReset(t)
				e := n1255SetupWith(t, k1221RA(k1221TargetStage(k1221Shapes[0])), keptForATime)
				if keptForATime {
					n1870Edit(t, e, n1870RA(jq, k1221TargetStage(e.a), k1221FeedStage()))
					e.serve(e.aliceCtx)
				} else {
					e.warm(t)
				}
				key := e.key(e.aliceCtx)
				src := naServe(t, "503")
				e.pointTo(src)
				if keptForATime {
					cache.BumpCoordinateForTest(e.a.target, psTargetNS, psTargetObj)
				} else {
					n1870Edit(t, e, n1870RA(jq, k1221TargetStage(e.a), k1221FeedStage()))
				}
				loud := &naBuffer{}
				log := slog.New(slog.NewTextHandler(loud, &slog.HandlerOptions{Level: slog.LevelWarn}))
				external, failed := cache.ExternalSkippedPut(), cache.RefresherSkippedStageError()
				byRefresher, _ := naFetches()
				if err := naRefresh(t, xcontext.BuildContext(context.Background(), xcontext.WithLogger(log)), e, key, src); err != nil {
					t.Fatalf("RED: the refresh reports a failure: %v", err)
				}
				if said := loud.take(); said != "" {
					t.Errorf("RED: a refresh that asked nobody is logged as a problem:\n%s", said)
				}
				if d := cache.ExternalSkippedPut() - external; d != 1 {
					t.Errorf("RED: \"not stored because external\" went up by %d, want 1", d)
				}
				if d := cache.RefresherSkippedStageError() - failed; d != 0 {
					t.Errorf("RED: %d stage error(s) counted, and nothing failed", d)
				}
				if now, _ := naFetches(); now != byRefresher {
					t.Errorf("RED: %d request(s) of the refresher counted", now-byRefresher)
				}
				// CONTROL: a person's read of the same source logs the failure and is counted.
				_, all := naFetches()
				e.store.DeleteForTest(key)
				e.serve(xcontext.BuildContext(e.aliceCtx, xcontext.WithLogger(log)))
				if _, now := naFetches(); loud.take() == "" || now != all+1 || src.asked.Load() != 1 {
					t.Fatalf("CONTROL: a person's failed read must be logged and counted (counted %d, asked %d)", now-all, src.asked.Load())
				}
			})
		}
	}
}
