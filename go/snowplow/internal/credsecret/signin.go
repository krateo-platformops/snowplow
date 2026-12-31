// signin.go — #1934 (authn#260): a token issued before the person's sign-in was
// ended is refused.
//
// authn ends a sign-in by writing endpoints.ValidAfterAnnotation, the moment
// before which nothing counts any more, on every Secret of the person: the
// session Secret under each of its names and the step-up Secret, in the same
// update that takes the credential out. The annotation stays there at every
// later sign-in and never moves back. Without comparing it, an older token
// would work again as soon as the person signs in, with the groups it was
// issued with.
//
// The comparison is plumbing's (endpoints.CheckValidAfter): the token counts
// only if its `iat` is not before the limit. Two questions are asked with it:
//
//   - Credential.Check asks it of the ONE Secret a reader is about to use;
//   - Credential.SignIn asks it of EVERY session and step-up Secret of the
//     person that is in memory, so the later of two limits counts, and so a
//     delegated token is judged by the person's own Secrets: authn deletes the
//     delegated Secret, but a new exchange after a new sign-in writes one under
//     the same name (the name folds person, actor and groups, not the sign-in).
package credsecret

import (
	"context"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/jwtutil"
	corev1 "k8s.io/api/core/v1"
)

// SignIn is what the person's Secrets in byName say about the token c was
// selected for: SessionEnded when one of them carries a limit the token was
// issued before, else SignInUndated or SignInUnreadable when one carries a
// limit the token cannot be compared with, else Held. byName is a snapshot of AUTHN_NAMESPACE by Secret name; a
// name that is absent, or is not the person's, says nothing.
//
// SessionEnded is final even from an old snapshot: a limit never moves back,
// and the token's `iat` does not change. Ownership, which may parse a
// certificate, is asked only of a Secret that would refuse the token, so a
// person whose sign-in was never ended, or whose token is newer, costs a few
// map reads.
func (c Credential) SignIn(byName map[string]*corev1.Secret) Outcome {
	out := Held
	for _, name := range c.signInNames {
		sec := byName[name]
		if sec == nil {
			continue
		}
		o := c.validAfter(sec)
		if o == Held || !endpoints.OwnsSecret(sec, c.username) {
			continue
		}
		if o == SessionEnded {
			return SessionEnded
		}
		out = o
	}
	return out
}

// validAfter is endpoints.CheckValidAfter as an Outcome. Only
// endpoints.ValidAfterCurrent is Held: every other answer, one a later plumbing
// may add included, is a refusal.
func (c Credential) validAfter(sec *corev1.Secret) Outcome {
	switch endpoints.CheckValidAfter(sec, c.issuedAt) {
	case endpoints.ValidAfterCurrent:
		return Held
	case endpoints.ValidAfterEnded:
		if c.issuedAt.IsZero() {
			return SignInUndated
		}
		return SessionEnded
	}
	return SignInUnreadable
}

// blockedAnnotation is authn's mark, with the moment, on the Secrets of a person who is
// blocked. It says nothing about the end of the sign-in, which is a mark of its own
// (endpoints.ValidAfterAnnotation).
const blockedAnnotation = "authn.krateo.io/blocked"

// Known reports whether byName holds a session or step-up Secret of the person at all,
// and whether one of them says that the person is blocked. A Secret whose credential was
// taken out counts: it keeps what it says. A delegated Secret doesn't: authn deletes those
// when it ends a sign-in. Known says nothing about the end: that is SignIn's.
func (c Credential) Known(byName map[string]*corev1.Secret) (found, blocked bool) {
	for _, name := range c.signInNames {
		if sec := byName[name]; sec != nil && endpoints.OwnsSecret(sec, c.username) {
			found = true
			blocked = blocked || sec.Annotations[blockedAnnotation] != ""
		}
	}
	return found, blocked
}

// EndsSignIn reports whether o refuses the token because the person's sign-in
// was ended, or because nobody can tell whether it was.
func (o Outcome) EndsSignIn() bool {
	return o == SessionEnded || o == SignInUndated || o == SignInUnreadable
}

// SessionNames is the names of the person's session Secret, whatever kind c is.
func (c Credential) SessionNames() []string { return SessionNames(c.username) }

// Username is the person's.
func (c Credential) Username() string { return c.username }

// SignInNames is every name an end of the person's sign-in can be written on,
// the names SignIn looks at. The caller must not change it.
func (c Credential) SignInNames() []string { return c.signInNames }

// Owns reports whether sec is the person's session or step-up Secret.
func (c Credential) Owns(sec *corev1.Secret) bool { return endpoints.OwnsSecret(sec, c.username) }

type issuedAtKey struct{}

// WithIssuedAt puts the validated token's `iat` on ctx, beside the UserInfo the
// auth middleware puts there: xcontext.UserInfo does not carry it, and a
// RESTAction stage that dials the caller's own credential needs it (#1934).
func WithIssuedAt(ctx context.Context, iat time.Time) context.Context {
	return context.WithValue(ctx, issuedAtKey{}, iat)
}

// IssuedAt is the `iat` WithIssuedAt put on ctx, or the zero time. The zero
// time is a token without an `iat`: void as soon as the person has a limit, so
// a caller that forgot WithIssuedAt refuses rather than serves.
func IssuedAt(ctx context.Context) time.Time {
	iat, _ := ctx.Value(issuedAtKey{}).(time.Time)
	return iat
}

// ClaimedIssuedAt is the `iat` of validated claims, the zero time when the token
// has none.
func ClaimedIssuedAt(claims jwtutil.KrateoClaims) time.Time {
	if claims.IssuedAt == nil {
		return time.Time{}
	}
	return claims.IssuedAt.Time
}
