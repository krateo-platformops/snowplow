// own_credential.go — #1382: the requester's own credential Secret, read
// exact-then-legacy and used only once it is proven the requester's.
//
// authn#140 names a user's session Secret after the EXACT username whenever
// that is a valid Secret name, and after the username made DNS-1123
// compatible (the legacy name) otherwise and before it. Through the migration
// a reader tries every name plumbing gives (credsecret.For: the exact name,
// then the legacy one where it differs; the step-up names likewise). A name
// is not proof of ownership: john.doe and johndoe share the legacy name
// johndoe-clientconfig, and a legacy name can be another username's exact
// name. So every Secret found, under any name and from either source, is used
// only when endpoints.OwnsSecret(sec, requester) holds; anything else is a
// miss, never another user's credential.
//
// #1560 — the names and the proof come from credsecret.Select, the one
// selector: for a token with `act` the single name is its delegated
// credential's, and the proof is endpoints.CheckDelegatedCredential
// (credsecret.Credential.Check).
//
// Two sources, in this order:
//
//  1. The AUTHN_NAMESPACE Secrets informer (FromInformerOwnSecret): every
//     name, in order. The first Secret the requester owns is the answer. A
//     name absent from the snapshot, or present but not the requester's, is
//     passed over.
//  2. The apiserver (FromAPIServerOwnSecret), only when the informer answered
//     nothing: every name, in order, one GET each until one returns a Secret
//     the requester owns. That is the extra lookup a miss costs: a second GET
//     when the username's exact and legacy names differ and the first is
//     absent (BenchmarkIssue1382_*).
//
// The informer is consulted for EVERY name before the apiserver for any: a
// user who has only a legacy Secret (every user whose exact and legacy names
// differ, until authn writes exact names) is served from memory, as today,
// rather than paying an apiserver GET for the absent exact name on every
// request.
//
// #1934 — before either source is used for a credential, the informer half asks
// whether the person's sign-in was ended after the token was issued
// (CheckSignIn), from memory. The apiserver half asks it again of the Secret it
// reads (cred.Check). Either refusal is a *credsecret.RefusedError and ends the
// read: no other name and no other source is tried.
package api

import (
	"context"
	"errors"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

// CheckSignIn (#1934) is the refusal of a token issued before the person's
// sign-in was ended, from what is in memory: nil, or a *credsecret.RefusedError.
// It reads the published Secrets snapshot only: no lock, no apiserver call, and
// nil when there is no snapshot of namespace (cache off, not yet synced), where
// the apiserver half decides. It does not ask whether the watch is healthy: an
// end that was seen is final, so an old snapshot can only miss one, never
// invent one.
func CheckSignIn(namespace string, cred credsecret.Credential) error {
	if cache.Disabled() || namespace != cache.SecretsCacheNamespace() {
		return nil
	}
	return signInOf(cache.SecretsSnapshotLoad(), cred)
}

// signInOf is what snap says about the sign-in behind cred: nil, also when there
// is no snapshot, or a *credsecret.RefusedError.
func signInOf(snap *cache.SecretsSnapshot, cred credsecret.Credential) error {
	if snap == nil {
		return nil
	}
	return refusedBy(cred.SignIn(snap.ByName))
}

func refusedBy(o credsecret.Outcome) error {
	if o != credsecret.Held {
		return &credsecret.RefusedError{Outcome: o}
	}
	return nil
}

// ErrSignInUnknown: the Secrets are to be read and have not been read
// completely yet, so nobody can say from memory whether a sign-in still stands.
var ErrSignInUnknown = errors.New("snowplow cannot tell yet whether the sign-in still stands")

// CheckSignInFromMemory is CheckSignIn for a route with no apiserver half behind
// it (middleware.RefreshAuth): it says ErrSignInUnknown until the Secrets have
// been read. With the cache off, or without a namespace to read, there is nothing
// to wait for and it is nil, as CheckSignIn is. An end that was already read is
// final, so it is a refusal also before the whole list is there. One snapshot
// answers both questions.
func CheckSignInFromMemory(cred credsecret.Credential) error {
	if cache.Disabled() || cache.SecretsCacheNamespace() == "" {
		return nil
	}
	snap := cache.SecretsSnapshotLoad()
	if err := signInOf(snap, cred); err != nil {
		return err
	}
	if snap == nil || !snap.Synced {
		return ErrSignInUnknown
	}
	return nil
}

// AskSignIn puts CheckSignIn's question to the apiserver, over rc: nil, a
// *credsecret.RefusedError, or the first read's error that is not a NotFound. It
// reads every Secret an end can be written on, so its answer is the one memory
// gives once it has read them: a person without a Secret has nothing against
// them.
func AskSignIn(ctx context.Context, rc *rest.Config, cred credsecret.Credential) error {
	byName, err := getSignInSecrets(ctx, rc, cred)
	if err != nil {
		return err
	}
	return refusedBy(cred.SignIn(byName))
}

// getSignInSecrets reads every Secret an end can be written on, over rc: those that are
// there, whoever's they are, or the first read's error that is not a NotFound.
func getSignInSecrets(ctx context.Context, rc *rest.Config, cred credsecret.Credential) (map[string]*corev1.Secret, error) {
	byName := map[string]*corev1.Secret{}
	for _, name := range cred.SignInNames() {
		sec, err := credhttp.GetSecret(ctx, rc, name, cache.SecretsCacheNamespace())
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		byName[name] = sec
	}
	return byName, nil
}

// CheckRequestSignIn is CheckSignIn for the person and the token on ctx (their
// UserInfo and credsecret.IssuedAt, both put there by an auth middleware). It is
// for whoever keeps a request, or a stream, longer than the middleware's own
// check: before each later use.
func CheckRequestSignIn(ctx context.Context) error {
	ui, err := xcontext.UserInfo(ctx)
	if err != nil {
		return nil // nobody's: no Secret says anything about it
	}
	return CheckSignIn(cache.SecretsCacheNamespace(), credsecret.Select(ui, credsecret.IssuedAt(ctx)))
}

// SignInDenialReason is krateo.audit.denial_reason for a request or a stage
// refused with o (o.EndsSignIn()), at every place that records one. Only
// credsecret.SessionEnded, a token with an `iat` before a moment that was read,
// is session_ended (audit v0.31.0); a token without an `iat` and a moment that
// can't be read are session_credential_missing, as the schema says.
func SignInDenialReason(o credsecret.Outcome) string {
	if o == credsecret.SessionEnded {
		return audit.DenialSessionEnded
	}
	return audit.DenialSessionCredentialMissing
}

// sessionSignIn (#1934) asks the apiserver whether the sign-in behind a
// delegated token was ended: nil, a *credsecret.RefusedError, or the read's own
// error. It reads nothing while the Secrets cache is servable: memory is asked
// again then, because the cache may have become servable, with a newer copy,
// since the caller asked it. The person's
// session names are read in order until one is theirs; that one decides, as
// authn asks of a reader that reads one name only. A person with no session
// Secret has no limit to compare: the token is then judged by its own Secret.
func sessionSignIn(ctx context.Context, rc *rest.Config, namespace string, cred credsecret.Credential) error {
	if cache.SecretsCacheServable() && namespace == cache.SecretsCacheNamespace() {
		return CheckSignIn(namespace, cred)
	}
	for _, name := range cred.SessionNames() {
		sec, err := credhttp.GetSecret(ctx, rc, name, namespace)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		if !cred.Owns(sec) {
			continue
		}
		if o := cred.SignIn(map[string]*corev1.Secret{name: sec}); o != credsecret.Held {
			return &credsecret.RefusedError{Outcome: o}
		}
		return nil
	}
	return nil
}

// FromInformerOwnSecret is the informer half of the own-credential read: the
// first of cred.Names whose Secret is in the snapshot and Held for the token
// (cred.Check: endpoints.OwnsSecret for a session or step-up credential,
// endpoints.CheckDelegatedCredential for a delegated one, #1560), as an
// Endpoint.
//
// Returns, like FromInformerSecret:
//   - (endpoint, true,  nil) — a Held Secret, content extracted;
//   - (zero,     false, nil) — nothing servable: cache off, informer not
//     servable, another namespace, or no name holds a Secret Held for the
//     token (absent, someone else's, the token's own but holding no
//     credential material — credsecret.NoCredential, #1801 — or a delegated
//     credential that is expired or a mismatch in the snapshot, which may lag
//     a newer exchange). The caller asks the apiserver
//     (FromAPIServerOwnSecret), which decides;
//   - (zero,     false, err) — the first Held Secret is malformed (no
//     server-url): upstream's verbatim error; or, #1934, the person's sign-in
//     was ended after the token was issued (CheckSignIn): a
//     *credsecret.RefusedError, which is final. The caller refuses, and does not
//     ask the apiserver.
func FromInformerOwnSecret(ctx context.Context, namespace string, cred credsecret.Credential) (endpoints.Endpoint, bool, error) {
	_ = ctx
	if err := CheckSignIn(namespace, cred); err != nil {
		return endpoints.Endpoint{}, false, err
	}
	snap := ownSecretSnapshot(namespace)
	if snap == nil {
		return endpoints.Endpoint{}, false, nil
	}
	now := time.Now()
	for _, name := range cred.Names {
		sec, ok := snap.ByName[name]
		if !ok || sec == nil || cred.Check(sec, now) != credsecret.Held {
			continue
		}
		ep, err := extractEndpointFromSecret(sec)
		if err != nil {
			return endpoints.Endpoint{}, false, err
		}
		return ep, true, nil
	}
	return endpoints.Endpoint{}, false, nil
}

// ownSecretSnapshot is the Secrets snapshot when it can serve namespace, nil
// otherwise: the same gates as FromInformerSecret.
func ownSecretSnapshot(namespace string) *cache.SecretsSnapshot {
	if cache.Disabled() || !cache.SecretsCacheServable() || namespace != cache.SecretsCacheNamespace() {
		return nil
	}
	return cache.SecretsSnapshotLoad()
}

// FromAPIServerOwnSecret is the apiserver half: cred.Names in order, one GET
// each over rc (credhttp.GetSecret), until one returns a Secret Held for the
// token (cred.Check). A NotFound, a Secret the token does not own, or one it
// owns that holds no credential material (credsecret.NoCredential, #1801: an
// endpoint with no credential would dial as the anonymous user) moves to the
// next name; any other error is returned at once, unwrapped (a 403 or a
// 500 is not a miss, and a spent page budget is the caller's to answer). A
// Secret of the token's person that says the sign-in was ended (#1934) is a
// *credsecret.RefusedError at once: no later name is read.
//
// #1934 — a delegated token's own Secret is no proof that the person's sign-in
// still stands: authn deletes it, but a new exchange writes it again under the
// same name. Memory answers that (CheckSignIn, asked by every caller before
// this) while the Secrets cache can vouch for it; when it cannot, the person's
// session Secret is read as well (sessionSignIn). When
// no name holds a Held Secret:
//   - #1560 — if a name held the token's delegated credential but its
//     certificate is Expired or a Mismatch, the error is a
//     *credsecret.RefusedError with that outcome (the client exchanges
//     again);
//   - otherwise it is a NotFound for the first, preferred name: the
//     apiserver's own when that name was absent, else the same NotFound built
//     here, so a Secret that exists but is someone else's, or holds no
//     credential, is reported exactly as a missing one and never named.
func FromAPIServerOwnSecret(ctx context.Context, rc *rest.Config, namespace string, cred credsecret.Credential) (endpoints.Endpoint, error) {
	var firstMissing error
	var refused *credsecret.RefusedError
	now := time.Now()
	for i, name := range cred.Names {
		sec, err := credhttp.GetSecret(ctx, rc, name, namespace)
		if err != nil {
			if !apierrors.IsNotFound(err) {
				return endpoints.Endpoint{}, err
			}
			if i == 0 {
				firstMissing = err
			}
			continue
		}
		switch o := cred.Check(sec, now); o {
		case credsecret.Held:
			if cred.Kind == credsecret.KindDelegated {
				if err := sessionSignIn(ctx, rc, namespace, cred); err != nil {
					return endpoints.Endpoint{}, err
				}
			}
			return extractEndpointFromSecret(sec)
		case credsecret.SessionEnded, credsecret.SignInUndated, credsecret.SignInUnreadable:
			return endpoints.Endpoint{}, &credsecret.RefusedError{Outcome: o}
		case credsecret.Expired, credsecret.Mismatch:
			if refused == nil {
				refused = &credsecret.RefusedError{Outcome: o}
			}
		}
	}
	if refused != nil {
		return endpoints.Endpoint{}, refused
	}
	if firstMissing != nil {
		return endpoints.Endpoint{}, firstMissing
	}
	first := ""
	if len(cred.Names) > 0 {
		first = cred.Names[0]
	}
	return endpoints.Endpoint{}, apierrors.NewNotFound(corev1.Resource("secrets"), first)
}
