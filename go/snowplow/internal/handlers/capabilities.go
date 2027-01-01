package handlers

import (
	"encoding/json"
	"net/http"
	"sort"
)

// Capability tokens advertised on GET /capabilities (#443). A client gates a
// behaviour on the PRESENCE of its token, never on a version number; a 404
// from /capabilities means none of them.
const (
	// CapCallDryRun: POST|PUT|PATCH /call/dry-run sends the apiserver
	// dryRun=All and echoes X-Snowplow-Dry-Run.
	CapCallDryRun = "call.dryRun"
	// CapCallFieldValidation: fieldValidation=Ignore|Strict is forwarded on
	// /call and /call/dry-run write verbs and echoed in
	// X-Snowplow-Field-Validation.
	CapCallFieldValidation = "call.fieldValidation"
	// CapCallRaw: raw=true on GET /call and POST /call/read returns the stored
	// restactions / widgets object, read as the caller, and echoes
	// X-Snowplow-Raw.
	CapCallRaw = "call.raw"
	// CapCallReadInline: POST /call/read on a RESTAction with body
	// {"extras":{...},"object":{<RESTAction>}} resolves the body instead of
	// the stored CR, as the caller, persisting nothing, and echoes
	// X-Snowplow-Dry-Run: All and X-Snowplow-Resolve-Source: request-body.
	CapCallReadInline = "call.read.inline"
	// CapCallProvenance: a /call write or /call/dry-run reads the
	// X-Krateo-Provenance header (#1333) into its audit record's
	// krateo.audit.client.* keys (docs/howto-frontend-call-provenance.md). An
	// older snowplow ignores the header, so a client that has no other record
	// of its provenance sends it only where this token is advertised.
	CapCallProvenance = "call.provenance"
	// CapCallOlderResponse: GET /call and POST /call/read read max-stale and
	// stale-if-error in the request's Cache-Control and answer with Age when a kept
	// response of a service outside Kubernetes is in the answer
	// (docs/howto-frontend-call-older-response.md). An older snowplow doesn't allow a
	// browser to send Cache-Control, so a client sends it only where this token is.
	CapCallOlderResponse = "call.olderResponse"
	// CapRefreshesKey: a part of a /refreshes subscription may carry the
	// optional field key, the name the page knows the part by, and its events
	// carry it (docs/howto-frontend-live-refresh-sse.md, section 2.7). The
	// same is said by X-Snowplow-Refreshes-Accepts: key, which a page whose
	// reads were all refused never sees.
	CapRefreshesKey = "refreshes.key"
)

// capabilities is the static advertised set. A token is added here only in the
// change that ships its behaviour (call.warnings lands with the plumbing
// warning passthrough).
var capabilities = []string{
	CapCallDryRun,
	CapCallFieldValidation,
	CapCallRaw,
	CapCallReadInline,
	CapCallProvenance,
	CapCallOlderResponse,
	CapRefreshesKey,
}

// Capabilities returns a sorted copy of the advertised capability tokens.
func Capabilities() []string {
	out := append([]string(nil), capabilities...)
	sort.Strings(out)
	return out
}

// CapabilitiesHandler serves GET /capabilities: a static list of tokens, the
// same for everybody who is signed in. It makes no apiserver call; the sign-in
// is checked by the route's middleware.
//
// @Summary Capability tokens
// @Description The behaviours this snowplow supports, as tokens a client gates on by presence, never on a version (call.dryRun, call.fieldValidation, call.raw, call.read.inline, call.provenance, call.olderResponse, refreshes.key). A 404 means none of them. Contract: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-call-dryrun-raw.md.
// @Tags capabilities
// @ID capabilities
// @Produce json
// @Success 200 {object} map[string][]string "An object with one field, capabilities: the tokens, sorted"
// @Failure 401 {object} response.Status
// @Failure 500 {object} response.Status
// @Failure 503 {object} response.Status "authn's keys cannot be fetched"
// @Security Bearer
// @Router /capabilities [get]
func CapabilitiesHandler() http.Handler {
	body, err := json.Marshal(map[string][]string{"capabilities": Capabilities()})
	if err != nil {
		// A []string always marshals; this is unreachable.
		panic(err)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	})
}
