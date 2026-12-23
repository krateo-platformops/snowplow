// not_served.go — #1858 (item 1a): a stage read whose RESOURCE TYPE the
// apiserver does not serve is a permanent answer, told from a missing object by
// discovery — asked only by a reader that consumes the answer.
//
// THE DEFECT. A LIST (or GET) of a group/version the cluster does not serve is
// answered by the apiserver with a plain 404, the same status as a missing
// object of a served type. The seed classified both as an operational failure
// (phase1_seed_classify.go's fail-loud default): it was re-queued, re-dialled
// and logged at ERROR on every pass of every kind, although nothing can change
// the answer until the type is installed (#1843, #1858).
//
// THE CANDIDATE (free). A NotFound on branch C (the internal rest config: the
// background drivers, the refresher's re-resolve, and live token-less public
// requests, middleware/public_identity.go) records a notServedCandidate beside
// the apiserver's error: the read's GVR and rest config, nothing else. Recording
// it sends nothing. The error renders the same text and unwraps to the same
// apiserver StatusError, so every status mapping, errorKey value, failure
// class, sink bump and Put gate reads it as before.
//
// THE DECISION (lazy, by a consumer). Discovery is asked only by a reader that
// uses the answer, at most once per read:
//   - NotServedAnswer: the seed classifier (dispatchers), on the unit's error;
//   - the stage's failure line, ONLY when the resolve's ctx declares that its
//     caller consumes the answer (WithNotServedConsumer: the prewarm seed). A
//     resolve whose caller does not (a live request, the refresher) asks
//     nothing: its line keeps its level, and it pays no request.
// The decision is cache.InstallStateOf when snowplow watches what installs a type
// (#1882), and otherwise cache.KindForGVR, the existing #1564 typed answer: a built-in
// type or one discovery already listed in this process is answered from memory;
// otherwise one discovery read of the group/version's document. Only its
// *cache.KindNotServedError (the document is a 404, or does not list the
// resource) is "not served"; a served type (the OBJECT is missing: it may
// appear later) or a discovery that could not answer is not. Never inferred
// from the 404's body, message or details.
//
// EVERY FAILURE, NOT THE FIRST (review F6). A resolve's StageFailure carries
// the candidates only when EVERY failure that can fail the resolve is one (the
// resolveRun counts them, resolve.go); one other failure (a 503, a refusal, a
// truncation) and the unit stays operational. NotServedAnswer then requires
// discovery to say not served for every candidate.

package api

import (
	"context"
	"errors"
	"sync"

	"github.com/krateo-platformops/snowplow/internal/cache"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// notServedCandidate is a branch-C read's NotFound for gvr: what discovery
// needs to tell an unserved type from a missing object, and the decision once
// a consumer asked for it.
type notServedCandidate struct {
	gvr schema.GroupVersionResource
	rc  *rest.Config

	mu        sync.Mutex
	decided   bool
	notServed bool
}

// knownNotServed is the candidate of a read answered "not installed" (not_installed.go):
// decided, so nobody asks discovery.
func knownNotServed(gvr schema.GroupVersionResource) *notServedCandidate {
	return &notServedCandidate{gvr: gvr, decided: true, notServed: true}
}

// decide asks discovery once (a consumer's ctx), and remembers a KNOWN answer
// only: a cut or failed discovery decides nothing, so a later consumer asks
// again.
func (c *notServedCandidate) decide(ctx context.Context) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.decided {
		return c.notServed
	}
	// #1882 — the one answer first: from what snowplow watches, with no request.
	switch cache.InstallStateOf(c.gvr) {
	case cache.NotInstalled:
		c.decided, c.notServed = true, true
		return true
	case cache.Installed:
		c.decided = true // the object is missing, or the apiserver is a moment behind
		return false
	}
	_, err := cache.KindForGVR(ctx, c.gvr, c.rc)
	var kns *cache.KindNotServedError
	switch {
	case err == nil:
		c.decided, c.notServed = true, false // served: the object is missing
	case errors.As(err, &kns):
		c.decided, c.notServed = true, true
	}
	return c.notServed
}

// notServedCandidates is an error together with the not-served candidates
// behind it. Its text is the error's, unchanged; it unwraps to the error only.
type notServedCandidates struct {
	err   error
	cands []*notServedCandidate
}

func (e *notServedCandidates) Error() string { return e.err.Error() }
func (e *notServedCandidates) Unwrap() error { return e.err }

// withCandidates returns err carrying cands, or err unchanged when either is
// empty.
func withCandidates(err error, cands []*notServedCandidate) error {
	if err == nil || len(cands) == 0 {
		return err
	}
	return &notServedCandidates{err: err, cands: cands}
}

// candidatesOf is the candidates err carries (nil: none).
func candidatesOf(err error) []*notServedCandidate {
	var c *notServedCandidates
	if errors.As(err, &c) {
		return c.cands
	}
	return nil
}

// notServedCandidateOf returns readErr carrying a not-served candidate when it
// is an apiserver NotFound for a read of gvr through rc, else readErr
// unchanged. It sends nothing.
func notServedCandidateOf(rc *rest.Config, gvr schema.GroupVersionResource, readErr error) error {
	if !apierrors.IsNotFound(readErr) || rc == nil || gvr.Version == "" || gvr.Resource == "" {
		return readErr
	}
	return withCandidates(readErr, []*notServedCandidate{{gvr: gvr, rc: rc}})
}

// NotServedAnswer reports whether err is a resolve's answer that the resource
// types it read are not served: it carries not-served candidates (every
// failure of the resolve was a NotFound on branch C) and discovery says not
// served for each. Discovery is asked here, under ctx, at most once per
// distinct type and once per read. The seed classifier's question
// (dispatchers/phase1_seed_classify.go).
func NotServedAnswer(ctx context.Context, err error) bool {
	cands := candidatesOf(err)
	if len(cands) == 0 {
		return false
	}
	known := map[schema.GroupVersionResource]bool{}
	for _, c := range cands {
		ns, ok := known[c.gvr]
		if !ok {
			ns = c.decide(ctx)
			known[c.gvr] = ns
		}
		if !ns {
			return false
		}
	}
	return true
}

type notServedConsumerKey struct{}

// WithNotServedConsumer returns ctx declaring that the caller of a resolve
// under it consumes the not-served answer (the prewarm seed classifies its
// units by it), so a stage's failure line may ask discovery for it (once per
// read, shared with the caller's own question). Without it nothing is asked.
func WithNotServedConsumer(ctx context.Context) context.Context {
	return context.WithValue(ctx, notServedConsumerKey{}, true)
}

func notServedConsumed(ctx context.Context) bool {
	v, _ := ctx.Value(notServedConsumerKey{}).(bool)
	return v
}

// stageReadNotServed is the stage failure line's question: true only when the
// resolve's caller consumes the answer and discovery says the read's type is
// not served.
func stageReadNotServed(ctx context.Context, err error) bool {
	if !notServedConsumed(ctx) {
		return false
	}
	cands := candidatesOf(err)
	return len(cands) == 1 && cands[0].decide(ctx)
}
