// access.go: the role and the recipients of a binding write, what a write to a
// role changed, the groups of a local account, the object's scope, and how the
// caller signed in, as the fields of the shared writer's Event. Every entry of a list is handed over: the shared
// writer sorts, cuts and counts them, leaves out what is too long or what the schema
// cannot hold, and marks that and what is not known (a nil list; an empty one says
// "none").
package audit

import (
	"context"
	"log/slog"
	"runtime/debug"
	"slices"
	"sync"

	krateoaudit "github.com/krateo-platformops/audit"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/credsecret"
	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
)

// Where role and recipients come from.
const (
	basisResult    = "result"    // the API server's answer
	basisRequested = "requested" // the body of a write not known to be accepted
	basisCached    = "cached"    // the copy from before the call
)

// approvalNone: snowplow has no approval step for a binding write.
const approvalNone = "no_approval_step"

// setAccess sets those fields of ev, whose Action has no dry-run suffix yet.
//
// A panic in it costs the record the rights, which it then marks as not known,
// and neither the record nor the process: the write was made or refused all the
// same, and the record can be emitted where nobody recovers (a stage's goroutine)
// or while the request ends (OpenRecord). The first one of the process is logged,
// with where it happened and nothing of its value; every such record is marked.
func setAccess(ctx context.Context, ev *Event) {
	defer recoverRights(ctx, func() { forgetRights(ev) })
	if IsRoleBinding(ev.Group, ev.Resource) && (isWriteOfOne(*ev) || ev.Verb == "deletecollection") {
		ev.ApprovalState = approvalNone
	}
	if ev.Action == "call" || ev.Action == "restaction" {
		setSignIn(ctx, ev)
	}
	ev.ObjectScope = scopeOf(*ev)
	if w, ok := ctx.Value(writesKey{}).(writes); ok {
		setCommonRights(ctx, ev, w)
	} else {
		setRights(ctx, ev)
	}
}

const messageRightsPanicked = "audit.rights.panic: the record of a write says that its rights are not known"

var rightsPanicked sync.Once

// recoverRights is deferred where rights are read for a record: a panic there ends
// with forget, which makes them not known.
func recoverRights(ctx context.Context, forget func()) {
	if p := recover(); p != nil {
		forget()
		rightsPanicked.Do(func() {
			slog.ErrorContext(ctx, messageRightsPanicked, slog.String("stack", string(debug.Stack())))
		})
	}
}

// forgetRights makes what ev says about a role, its recipients and its permissions,
// and about the groups of an account, not known.
func forgetRights(ev *Event) {
	ev.AccessRoleKind, ev.AccessRoleName, ev.AccessBasis, ev.AffectedUser = "", "", "", ""
	ev.AccessRecipients, ev.AccessRecipientsBefore = nil, nil
	ev.AccessRulesAdded, ev.AccessRulesRemoved, ev.AccessRuleNamesChanged = nil, nil, false
	ev.AccountGroups, ev.AccountGroupsBefore = nil, nil
}

// SaysRights reports whether the record of a write to ev's object says what the write
// gives, takes or changes, so that it needs what was sent and the copy from before (Write).
func SaysRights(ev Event) bool {
	return IsRoleBinding(ev.Group, ev.Resource) || IsRole(ev.Group, ev.Resource) || IsAccount(ev.Group, ev.Resource)
}

// setRights sets the role and the recipients, the permissions, or the groups, of one write. The
// lists are whole and sorted, so that two writes can be compared. For a role it returns
// RoleWrite.namesKey.
func setRights(ctx context.Context, ev *Event) (namesKey func() string) {
	if IsRoleBinding(ev.Group, ev.Resource) && isWriteOfOne(*ev) {
		setBinding(ev, readBinding(ctx, *ev))
	}
	if IsRole(ev.Group, ev.Resource) && isWriteOfOne(*ev) {
		w := readRole(ctx, *ev)
		if w.Known {
			ev.AccessRulesAdded, ev.AccessRulesRemoved = distinct(w.Added), distinct(w.Removed)
			ev.AccessBasis = basisOf(w.Source)
		}
		ev.AccessRuleNamesChanged = w.NamesChanged
		return w.namesKey
	}
	if IsAccount(ev.Group, ev.Resource) && isWriteOfOne(*ev) {
		setAccount(ev, readAccount(ctx, *ev))
	}
	return nil
}

// messageGroupsBefore is in the body of the record of an accepted change of an account
// when it is not proved which groups it had: the schema has no marker for that.
const messageGroupsBefore = "incomplete: the groups the account had before are not known"

func setAccount(ev *Event, a AccountWrite) {
	if a.Groups.Known {
		ev.AccountGroups, ev.AccessBasis = distinct(a.Groups.List), basisOf(a.Groups.Source)
	}
	if a.Previous.Known {
		ev.AccountGroupsBefore = distinct(a.Previous.List)
	}
	if a.PreviousUnknown {
		if ev.Message != "" {
			ev.Message += "; "
		}
		ev.Message += messageGroupsBefore
	}
}

// messageRightsDiffer ends the body of a record that stands for several writes
// whose rights are not the same.
const messageRightsDiffer = "; what they would give or take is not the same for all"

// setCommonRights sets on ev, the one record of several writes that were not sent,
// what holds for every one of them. What is not the same for all is left out: the
// shared writer marks it as not known, and the body says why. The body says it too
// when only the names differ that permissions are limited to, which no record names.
//
// It is one record, so what is read for it has the limit of one request: the bodies
// of the items have yamlbody.MaxBytes together, which is 300 bindings of 650 bytes.
// Items beyond that are not read, nor is any more once the client has left. What is
// so for all is then not known: nothing is said of it, also not that it differs. The
// number of the items is in the body all the same: who emits the record counts them.
func setCommonRights(ctx context.Context, ev *Event, w writes) {
	var all Event
	var names string
	same, size := true, 0
	for i := 0; i < w.n && (same || hasRights(all)); i++ {
		if i > 0 && ctx.Err() != nil {
			return
		}
		one, sent := w.at(i)
		if size += len(sent.Body); i > 0 && size > yamlbody.MaxBytes {
			return
		}
		others := ""
		if key := setRights(WithWrite(ctx, sent), &one); key != nil {
			others = key()
		}
		if i == 0 {
			all, names = one, others
			continue
		}
		// "get /secrets (1 named)" is so for both, whichever the names are: it stays.
		same = keepCommonRights(&all, one) && names == others && same
	}
	ev.AccessRoleKind, ev.AccessRoleName, ev.AccessBasis = all.AccessRoleKind, all.AccessRoleName, all.AccessBasis
	ev.AccessRecipients, ev.AccessRecipientsBefore = all.AccessRecipients, all.AccessRecipientsBefore
	ev.AccessRulesAdded, ev.AccessRulesRemoved = all.AccessRulesAdded, all.AccessRulesRemoved
	ev.AccessRuleNamesChanged, ev.AffectedUser = all.AccessRuleNamesChanged, all.AffectedUser
	ev.AccountGroups = all.AccountGroups // never any from before: nothing was sent
	if !same {
		ev.Message += messageRightsDiffer
	}
}

// hasRights reports whether ev says anything about a role, its recipients, its
// permissions or the groups of an account.
func hasRights(ev Event) bool {
	return ev.AccessRoleName != "" || ev.AccessRecipients != nil || ev.AccessRecipientsBefore != nil ||
		ev.AccessRulesAdded != nil || ev.AccessRulesRemoved != nil || ev.AccountGroups != nil
}

// keepCommonRights takes from a what b does not say too, and reports whether that
// was nothing. A Role of one name in two namespaces is two roles. Values from two
// different sources have nothing in common.
func keepCommonRights(a *Event, b Event) bool {
	same := true
	if a.AccessBasis != b.AccessBasis {
		b, same = Event{}, false
	}
	if a.AccessRoleKind != b.AccessRoleKind || a.AccessRoleName != b.AccessRoleName || a.AccessRoleKind == "Role" && a.Namespace != b.Namespace {
		a.AccessRoleKind, a.AccessRoleName, same = "", "", false
	}
	for _, l := range []struct {
		a *[]string
		b []string
	}{{&a.AccessRecipients, b.AccessRecipients}, {&a.AccessRecipientsBefore, b.AccessRecipientsBefore},
		{&a.AccessRulesAdded, b.AccessRulesAdded}, {&a.AccessRulesRemoved, b.AccessRulesRemoved},
		{&a.AccountGroups, b.AccountGroups}} {
		if (*l.a == nil) != (l.b == nil) || !slices.Equal(*l.a, l.b) { // nil is "not known", empty is "none"
			*l.a, same = nil, false
		}
	}
	if a.AffectedUser != b.AffectedUser {
		a.AffectedUser, same = "", false
	}
	if a.AccessRuleNamesChanged != b.AccessRuleNamesChanged {
		a.AccessRuleNamesChanged, same = false, false
	}
	if !hasRights(*a) {
		a.AccessBasis = ""
	}
	return same
}

func setBinding(ev *Event, b RoleBindingWrite) {
	ev.AccessRoleKind, ev.AccessRoleName = b.Role.Kind, b.Role.Name
	ev.AccessBasis = basisOf(b.Role.Source)
	if b.Subjects.Known {
		ev.AccessRecipients = distinct(b.Subjects.List)
		ev.AccessBasis = basisOf(b.Subjects.Source)
		if person, ok := b.Subjects.OnePerson(); ok && len("User/"+person) <= krateoaudit.MaxAccessEntryBytes && krateoaudit.ValidPrintableText(person) {
			ev.AffectedUser = person
		}
	}
	if b.Previous.Known { // the write changed a binding that was there
		ev.AccessRecipientsBefore = distinct(b.Previous.List)
	}
}

// distinct is list sorted, each entry once, and never nil.
func distinct(list []string) []string {
	out := append([]string{}, list...)
	slices.Sort(out)
	return slices.Compact(out)
}

// setSignIn sets how the caller signed in, as their own verified token says it.
// A delegated token, one with an `act` claim, says nothing about how the person
// was signed in while somebody else acts for them: the shared writer writes none
// of it beside a delegation (setActor), whatever else the token carries. Its
// `aud` decides nothing: a token exchanged by the person for one service has an
// `aud`, no `act`, and is their own sign-in. A value that is not set means "not
// known", never "no second factor".
func setSignIn(ctx context.Context, ev *Event) {
	ui, err := xcontext.UserInfo(ctx)
	if err != nil {
		return
	}
	ev.AuthenticationStepUp = credsecret.IsStepUp(ui.Groups)
	s, _ := ctx.Value(signInKey{}).(signIn)
	ev.AuthenticationTime = s.at
	ev.AuthenticationMethods = s.methods.Methods()
	ev.AuthenticationMethodsUnreadable = s.methods.Unreadable()
}

func isWriteOfOne(ev Event) bool {
	switch ev.Verb {
	case "create", "update", "patch", "delete":
		return true
	}
	return false
}

func basisOf(s BindingSource) string {
	switch s {
	case BindingFromAnswer:
		return basisResult
	case BindingFromRequest:
		return basisRequested
	case BindingFromCopy:
		return basisCached
	}
	return ""
}
