//go:build unit

package dispatchers

// older_answer_ends_test.go: an answer handed to the openings that wait for its build
// (older_answer_shared_test.go) is taken only while the kept responses in it could still be
// used. Between the build's reading and its end somebody writes to the service, or the
// service refuses the login, or its Secret changes. A failure of the rule starts with "RED:".

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/types"
)

func TestOlderAnswer_WhatEndsAKeptResponseDuringTheBuildEndsTheAnswer(t *testing.T) {
	const other = "older-answer-other-endpoint"
	stage := func(verb, endpoint string) map[string]any {
		s := owStage(verb)
		s["endpointRef"] = map[string]any{"name": endpoint, "namespace": psAuthnNS}
		return s
	}
	// one is one request of somebody through snowplow, which the service answers so.
	one := func(verb, endpoint string, code int) func(e *osEnv) {
		return func(e *osEnv) {
			e.src.says(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/items/1" && code != http.StatusOK {
					w.WriteHeader(code)
					return
				}
				orGood("fig-two")(w, r)
			})
			e.send(stage(verb, endpoint), 2)
		}
	}
	for _, c := range []struct {
		name string
		do   func(e *osEnv)
		ends bool
	}{
		{"a write", one(http.MethodDelete, k1221EP, http.StatusOK), true},
		{"a write that failed", one(http.MethodPatch, k1221EP, http.StatusInternalServerError), true},
		{"a 401", one(http.MethodGet, k1221EP, http.StatusUnauthorized), true},
		{"a 403", one(http.MethodGet, k1221EP, http.StatusForbidden), true},
		{"a new version of the Secret", func(e *osEnv) { e.secret("v2", "") }, true},
		{"nothing", func(*osEnv) {}, false},
		{"a read there", one(http.MethodGet, k1221EP, http.StatusOK), false},
		{"a write to another endpoint", one(http.MethodDelete, other, http.StatusOK), false},
		{"a 401 from another endpoint", one(http.MethodGet, other, http.StatusUnauthorized), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := osSetup(t, "20")
			ep := e.secrets[k1221EP].DeepCopy()
			ep.Name, ep.UID, ep.ResourceVersion = other, types.UID(t.Name()+"/other"), "v1"
			ep.Data["server-url"] = []byte(e.src.url)
			e.secrets[other] = ep
			e.secret("v1", "")
			later := make(chan *httptest.ResponseRecorder, 1)
			recs := e.together(e.aliceCtx, func() {
				c.do(e)
				// Somebody opens the widget when that has ended, and waits too.
				waiting := buildJoinWaiting.Load()
				go func() { later <- e.call(e.aliceCtx, orOpening) }()
				l1646WaitFor(t, "the later opening to wait too", func() bool { return buildJoinWaiting.Load() == waiting+1 })
			}, orOpening)
			if !strings.Contains(recs[0].Body.String(), `"title":"fig-one|`) {
				t.Fatalf("SETUP: the first opening must have the kept response: %s", psTrunc(recs[0].Body.String(), 400))
			}
			var last *httptest.ResponseRecorder
			select {
			case last = <-later:
			case <-time.After(20 * time.Second):
				t.Fatal("RED: the later opening still waits although the first computation has ended")
			}
			for who, rec := range map[string]*httptest.ResponseRecorder{"who waited before it": recs[1], "who came after it": last} {
				figure := "fig-one"
				if c.ends {
					figure = "fig-two"
				}
				if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"title":"`+figure+`|`) {
					t.Errorf("RED: %s: want a 200 with %q, got %d: %s", who, figure, rec.Code, psTrunc(rec.Body.String(), 400))
				}
				// Two that compute it one after the other: the second has the first one's response.
				if age, _ := strconv.Atoi(rec.Header().Get("Age")); (age >= 90) == c.ends {
					t.Errorf("RED: %s: Age %q", who, rec.Header().Get("Age"))
				}
			}
			if n := e.computed.Load(); (n > 1) != c.ends {
				t.Errorf("RED: computed %d time(s)", n)
			}
		})
	}
}

// Who comes when the build has asked a service and just ends sees both at once. The answer
// can hold what the service said before a write.
func TestOlderAnswer_NotFromABuildThatHasAskedAService(t *testing.T) {
	resetBuildFlightForTest()
	t.Cleanup(resetBuildFlightForTest)
	ctx := api.WithOlderResponses(context.Background(), http.Header{"Cache-Control": {orOpening}})
	for _, asked := range []bool{false, true} {
		t.Run(fmt.Sprintf("asked=%v", asked), func(t *testing.T) {
			for range 200 {
				f := &buildFlight{done: make(chan struct{}), outside: make(chan struct{}), key: "older-answer-both"}
				f.handOver(&olderAnswer{})
				if asked {
					close(f.outside)
				}
				close(f.done)
				builds.m.Store(f.key, f)
				if got := joinBuild(ctx, f.key, true).older != nil; got == asked {
					t.Fatalf("RED: it gets the answer: %v", got)
				}
			}
		})
	}
}
