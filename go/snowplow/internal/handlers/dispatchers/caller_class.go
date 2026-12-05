package dispatchers

// caller_class.go — #1725: WHO a counted customer serve was for, from what the
// request PROVES, never from what it claims.
//
// THE PROOF. The caller class is the signed `principal` claim of the verified
// authn token (jwtutil.UserInfo.ActorPrincipal(): the outermost actor's kind on
// a delegated token, else the token's own). authn sets it from how the token
// was obtained, never from anything the client sends, and the userConfig
// middleware (internal/handlers/middleware/userconfig.go) puts the verified
// claims on ctx before any dispatcher runs. The audit actor_class reads the
// same value (internal/support/audit/audit.go setActor).
//
//   human                       -> browser
//   agent | controller | service -> machine
//   "" (no claim: a token from before authn 0.39.0, or an unknown kind) or no
//   verified user on ctx         -> unknown
//
// unknown is never folded into either side (the audit ruling of #1291: never
// defaulted to human). Nothing else classifies: not the User-Agent, not a
// header, not a group name (a group is configurable), not a list of resource
// names. A machine caller that presents a human credential reads browser, and
// one with no claim reads unknown; the fix for either belongs to its credential
// owner, and the series shows it.
//
// MEASUREMENT ONLY. The class is a label and a span attribute. It is not an
// input of any cache key and no serve, read or write decision reads it. Only
// the closed class enum is kept: no username, group or subject.

import (
	"context"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
)

type callerClass uint8

const (
	// callerUnknown is the zero value: no verified principal kind.
	callerUnknown callerClass = iota
	callerBrowser
	callerMachine
	numCallerClasses
)

var callerClassNames = [numCallerClasses]string{
	callerUnknown: "unknown",
	callerBrowser: "browser",
	callerMachine: "machine",
}

// CallerClasses is the closed class set, in emit order.
var CallerClasses = []string{"browser", "machine", "unknown"}

// callerClassOfPrincipal maps a signed principal kind onto the class.
func callerClassOfPrincipal(p jwtutil.Principal) callerClass {
	switch p {
	case jwtutil.PrincipalHuman:
		return callerBrowser
	case jwtutil.PrincipalAgent, jwtutil.PrincipalController, jwtutil.PrincipalService:
		return callerMachine
	}
	return callerUnknown
}

// callerClassOf is the class of the verified caller on ctx.
func callerClassOf(ctx context.Context) callerClass {
	ui, err := xcontext.UserInfo(ctx)
	if err != nil {
		return callerUnknown
	}
	return callerClassOfPrincipal(ui.ActorPrincipal())
}
