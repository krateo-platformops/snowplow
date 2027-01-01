package apiref

import (
	"context"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
)

// serveStoredFn makes an answer that another resolve has computed this one's.
type serveStoredFn func(body map[string]any, deps []cache.DepKey, states []cache.EdgeNarrowState, stamp uint64,
	layers cache.LayeredSources, effects cache.PutGateEffects) map[string]any

// joinShare asks the memory of the person whose first page is being prepared
// (cache/first_login_share.go), if ctx has one, for the answer of the RESTAction res. shared:
// the answer, computed by somebody else, perhaps while this call waited. Else run, if not
// nil, is this caller's computation, and others may wait for it: the caller ends it, and
// asks sameRights when it has its answer. Neither: the caller computes for itself alone.
func joinShare(ctx context.Context, res objects.Result, opts ResolveOptions, serveStored serveStoredFn) (
	run *cache.ShareRun, shared map[string]any, sameRights func() bool) {
	share := cache.FirstLoginShareFromContext(ctx)
	username, groups := identityForMemo(ctx)
	// The key has no place for a cursor (#874), and a memory is somebody's.
	if share == nil || opts.Cursor != "" || username == "" || res.Unstructured == nil {
		return nil, nil, nil
	}
	extras := cache.HashExtras(opts.Extras)
	keyNow := func() string {
		return share.Key(res.GVR, res.Unstructured.GetResourceVersion(), opts.ApiRef.Namespace, opts.ApiRef.Name,
			username, groups, rbacClassForMemo(username, groups), extras, opts.PerPage, opts.Page)
	}
	take := func(key string) map[string]any {
		body, deps, states, stamp, layers, effects, ok := share.Load(ctx, key)
		if !ok {
			return nil
		}
		cache.NoteFirstLoginLane(cache.LaneSharedTakenOver)
		return serveStored(body, deps, states, stamp, layers, effects)
	}
	for again := true; ; {
		key := keyNow()
		if body := take(key); body != nil {
			return nil, body, nil
		}
		if !again {
			return nil, nil, nil // nobody could pass this answer on: not waited for twice
		}
		r, first := share.Begin(ctx, key)
		if r == nil {
			return nil, nil, nil
		}
		if first {
			// Somebody may have stored it between the look and the begin.
			if body := take(key); body != nil {
				r.Leave()
				return nil, body, nil
			}
			cache.NoteFirstLoginLane(cache.LaneSharedComputed)
			return r, nil, func() bool { return keyNow() == key }
		}
		again = r.Wait(ctx)
	}
}
