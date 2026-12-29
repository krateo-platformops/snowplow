//go:build unit

package api

// external_response_ends_test.go: a finished answer is taken only while each kept response
// in it could still be used (TakeOlder). A failure of the rule starts with "RED:".

import (
	"context"
	"crypto/sha256"
	"net/http"
	"testing"
	"time"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestKeptResponse_AFinishedAnswerEndsWithAnyOfItsResponses(t *testing.T) {
	first, second := secretVersion{"ns", "first", "uid-1", "1"}, secretVersion{"ns", "second", "uid-2", "1"}
	publish := func(secrets ...secretVersion) {
		byName := map[string]*corev1.Secret{}
		for _, s := range secrets {
			sec := mkSecret(s.namespace, s.name, map[string]string{"server-url": "http://service.invalid"})
			sec.UID, sec.ResourceVersion = types.UID(s.uid), s.resourceVersion
			byName[s.name] = sec
		}
		cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: byName})
	}
	newer := func(s secretVersion) secretVersion { s.resourceVersion = "2"; return s }
	written := func(name string) func() {
		return func() { externalFetches.noteWritten(&templates.Reference{Name: name, Namespace: "ns"}) }
	}
	refused := func(name string, ago time.Duration) func() {
		return func() {
			externalFetches.noteRefused(&outsideRead{secret: "ns/" + name, sent: time.Now().Add(-ago), status: http.StatusUnauthorized})
		}
	}
	for _, c := range []struct {
		name  string
		do    func()
		takes bool
	}{
		{"nothing", func() {}, true},
		{"a write with the first Secret", written("first"), false},
		{"a write with the second Secret", written("second"), false},
		{"a write with a third Secret", written("third"), true},
		{"a refusal of the first Secret", refused("first", 0), false},
		{"a refusal of the second Secret", refused("second", 0), false},
		{"a refusal between two responses of the first Secret", refused("first", time.Minute), false},
		{"a refusal before all of them", refused("first", 2*time.Minute), true},
		{"a new version of the first Secret", func() { publish(newer(first), second) }, false},
		{"a new version of the second Secret", func() { publish(first, newer(second)) }, false},
		{"the second Secret is gone", func() { publish(first) }, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			prev := externalFetches
			externalFetches = testExternalFetchCache(t, 1<<20)
			cache.ResetSecretsSnapshotForTest()
			cache.ForceSecretsCacheReadyForTest("ns")
			t.Cleanup(func() {
				externalFetches = prev
				cache.ResetSecretsSnapshotForTest()
				cache.ResetSecretsInformerForTest()
			})
			publish(first, second)
			words := http.Header{"Cache-Control": {"max-stale"}}
			build := WithOlderResponses(context.Background(), words)
			for _, r := range []struct {
				sec  secretVersion
				path string
				age  time.Duration
			}{{first, "/a", 90 * time.Second}, {first, "/b", 30 * time.Second}, {second, "/a", 80 * time.Second}} {
				read := outsideReadOf(build, r.sec, httpcall.RequestOptions{RequestInfo: httpcall.RequestInfo{Path: r.path, Verb: ptr.To(http.MethodGet)}})
				read.sent, read.status, read.header = time.Now().Add(-r.age), http.StatusOK, http.Header{}
				read.body, read.content = []byte(`"v"`), sha256.Sum256([]byte(r.sec.name+r.path))
				externalFetches.keep(read)
				if !feedLastGood(build, read, false, func([]byte) error { return nil }) {
					t.Fatalf("SETUP: the kept response to %s with %s must be used", r.path, r.sec.name)
				}
			}
			c.do()
			if got := TakeOlder(WithOlderResponses(context.Background(), words), OldestUsed(build), KeptUsed(build)); got != c.takes {
				t.Errorf("RED: taken=%v, want %v", got, c.takes)
			}
		})
	}
}
