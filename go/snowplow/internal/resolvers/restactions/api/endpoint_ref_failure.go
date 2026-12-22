// endpoint_ref_failure.go — a stage's endpointRef Secret that cannot be read logs
// once at ERROR, then at DEBUG while the failure is unchanged (#1882).
//
// WHY NOT failure_log.go. That dedupe follows the cell: a repeat is DEBUG only
// for a stored one. A resolve whose endpointRef cannot be read is never stored
// (#1902: the stages after it did not run), so each visit was a first one, and a
// Secret that is missing for good wrote an ERROR line per visit.
//
// THE NOTE. A named endpointRef of a stored RESTAction is read through the
// ServiceAccount, so its failure is the same for every requester and every cell:
// it is noted once, for the RESTAction and the stage. The line is DEBUG while the
// stage's endpointRef, as written, fails with the class that is noted. It logs at
// ERROR again when:
//   - the Secret was read in between (endpointRefResolved forgets the note);
//   - the class changed (a 404 becomes a 403 or a timeout);
//   - the endpointRef in the spec changed.
//
// Only the log level reads the note. Every occurrence is still a stage error, an
// outcome and an audit record, and the answer stays unstored: snowplow is not
// told when the Secret appears, so a missing one is never a definite answer.
//
// WHAT BOUNDS IT. One note per stage that fails now, of the RESTActions that
// exist: no request can add a key.
//   - A templated endpointRef.name is noted by its template, not by the names it
//     renders, which a request's extras can choose. While one of its names is
//     noted, another that fails the same way is DEBUG too: the line names neither.
//     The note is forgotten when the noted name can be read, not when another can.
//   - A failure that is new for its RESTAction first drops the notes of the
//     stages its spec no longer has.
//   - The first note of a RESTAction first drops the notes of the RESTActions the
//     watcher no longer holds.
//
// NOT HERE, and as before (failure_log.go, the cell's round): the caller's own
// credential (a nil ref: one person's missing Secret must not silence another's),
// a caller-supplied draft (its Secret is read as the caller), a dry run, and a
// process without the cache, which cannot tell a deleted RESTAction.

package api

import (
	"crypto/sha256"
	"errors"
	"log/slog"
	"net/url"
	"sync"
	"sync/atomic"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/types"
)

// endpointRefNote is the failure noted for one stage. It holds digests, never a
// Secret's name or namespace.
type endpointRefNote struct {
	written failureTarget // the endpointRef as the spec has it
	secret  failureTarget // the Secret it named when it was noted
	class   string        // FailureClassOf
}

// endpointRefNotes holds the notes by RESTAction, then stage.
type endpointRefNotes struct {
	mu   sync.Mutex
	held map[types.NamespacedName]map[string]endpointRefNote
	// size is the number of notes held: a resolve that reads its Secret takes mu
	// only when there is one.
	size atomic.Int64
	// gone reports that a RESTAction no longer exists (cache.RESTActionGone).
	gone func(namespace, name string) bool
}

func newEndpointRefNotes(gone func(namespace, name string) bool) *endpointRefNotes {
	return &endpointRefNotes{held: map[types.NamespacedName]map[string]endpointRefNote{}, gone: gone}
}

var endpointRefFailures = newEndpointRefNotes(cache.RESTActionGone)

// failed notes n for the stage and reports whether the same failure was noted
// already. stages is the RESTAction's current spec.
func (e *endpointRefNotes) failed(ra types.NamespacedName, stages []*templates.API, stage string, n endpointRefNote) (repeat bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	notes, known := e.held[ra]
	if prev, ok := notes[stage]; ok && prev.written == n.written && prev.class == n.class {
		return true // keeps the name noted first
	}
	if !known {
		for other := range e.held {
			if e.gone(other.Namespace, other.Name) {
				delete(e.held, other)
			}
		}
		notes = map[string]endpointRefNote{}
		e.held[ra] = notes
	}
	for held := range notes {
		if !hasStage(stages, held) {
			delete(notes, held)
		}
	}
	notes[stage] = n
	size := 0
	for _, m := range e.held {
		size += len(m)
	}
	e.size.Store(int64(size))
	return false
}

// resolved forgets the stage's note once its Secret can be read: the noted one,
// or any when the endpointRef in the spec is no longer the noted one.
func (e *endpointRefNotes) resolved(ra types.NamespacedName, stage string, written, secret failureTarget) {
	if e.size.Load() == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	notes := e.held[ra]
	n, ok := notes[stage]
	if !ok || (n.written == written && n.secret != secret) {
		return
	}
	delete(notes, stage)
	if len(notes) == 0 {
		delete(e.held, ra)
	}
	e.size.Add(-1)
}

func hasStage(stages []*templates.API, id string) bool {
	for _, s := range stages {
		if s != nil && s.Name == id {
			return true
		}
	}
	return false
}

func referenceDigest(ref *templates.Reference) failureTarget {
	return sha256.Sum256([]byte(ref.Namespace + "\x00" + ref.Name))
}

// followsEndpointRef reports whether the stage's endpointRef failure is noted
// here ("NOT HERE" above). ref is the rendered one.
func (r *resolveRun) followsEndpointRef(apiCall *templates.API, ref *templates.Reference) bool {
	return ref != nil && apiCall != nil && apiCall.EndpointRef != nil &&
		r.opts.Provenance != ProvenanceCallerSupplied && r.opts.RESTActionName != "" &&
		!cache.Inert(r.ctx) && !cache.Disabled()
}

// endpointRefFailureLevel notes that the stage's endpointRef could not be read
// and returns the level of its failure line.
func (r *resolveRun) endpointRefFailureLevel(id string, apiCall *templates.API, ref *templates.Reference, err error) slog.Level {
	if !r.followsEndpointRef(apiCall, ref) {
		return FailureLevelOf(r.ctx, slog.LevelError, endpointRefTarget(id, ref), err)
	}
	// #1705 — a cancelled request's error is no failure, and never noted.
	if ClientCanceled(r.ctx, err) {
		return slog.LevelDebug
	}
	if endpointRefFailures.failed(r.restAction(), r.opts.Items, id, endpointRefNote{
		written: referenceDigest(apiCall.EndpointRef), secret: referenceDigest(ref), class: FailureClassOf(err),
	}) {
		return slog.LevelDebug
	}
	return slog.LevelError
}

// endpointRefResolved forgets the stage's noted failure: its Secret was read.
func (r *resolveRun) endpointRefResolved(id string, apiCall *templates.API, ref *templates.Reference) {
	if r.followsEndpointRef(apiCall, ref) {
		endpointRefFailures.resolved(r.restAction(), id, referenceDigest(apiCall.EndpointRef), referenceDigest(ref))
	}
}

func (r *resolveRun) restAction() types.NamespacedName {
	return types.NamespacedName{Namespace: r.opts.RESTActionNamespace, Name: r.opts.RESTActionName}
}

// withoutRequestURL is the cause of a request that got no answer, without the
// request: the URL of a Secret read ends in the Secret's namespace and name. Any
// other error is returned as it is.
func withoutRequestURL(err error) error {
	for {
		var ue *url.Error
		if !errors.As(err, &ue) || ue.Err == nil {
			return err
		}
		err = ue.Err
	}
}

// ResetEndpointRefFailuresForTest forgets every noted failure. Tests only.
func ResetEndpointRefFailuresForTest() {
	endpointRefFailures.mu.Lock()
	defer endpointRefFailures.mu.Unlock()
	clear(endpointRefFailures.held)
	endpointRefFailures.size.Store(0)
}
