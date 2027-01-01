// binding_write.go: what an emit site hands over beside its Event so that a
// record can say which role a binding gives and to whom (role_binding.go), what
// a role allows now and did not before (role_rules.go), which groups a local
// account has and had (account_groups.go), and how the caller signed in. Which
// keys come of it is access.go's.
//
// NOTHING IS READ FROM THE API SERVER FOR A RECORD. What the call sent and what
// came back are the call's own; the object as it was before is the copy the
// process already holds in memory, or not known.
package audit

import (
	"context"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/krateo-platformops/plumbing/jwtutil"
)

// Write is what one write sent and what came back.
type Write struct {
	ContentType string // of Body
	Body        []byte
	Answer      []byte // the body of a 2xx
	// Before is the binding as it was, BeforeRole the role, BeforeAccount the local
	// account: WithBefore takes them, before the call is sent.
	Before        *BindingCopy
	BeforeRole    *RoleCopy
	BeforeAccount *AccountCopy
}

// WithBefore is w with the copy of the binding, role or account ev is about to change
// or delete. Call it before the write is sent: later the copy may already show the
// change. A panic in it leaves w without a copy, and the write is sent all the same.
func (w Write) WithBefore(ctx context.Context, ev Event) (with Write) {
	defer recoverRights(ctx, func() { with = w })
	with = w
	with.Before, with.BeforeRole, with.BeforeAccount = BindingBefore(ctx, ev), RoleBefore(ctx, ev), AccountBefore(ctx, ev)
	return with
}

type writeKey struct{}

// WithWrite puts w on the ctx a record is emitted with (Emit, EmitRoute,
// SetAsked). Without it the record of a write to a binding, a role or an account says that
// what it changed is not known.
func WithWrite(ctx context.Context, w Write) context.Context {
	return context.WithValue(ctx, writeKey{}, w)
}

// WithWriteAnswer adds the body of a 2xx to the Write on ctx, if there is one.
func WithWriteAnswer(ctx context.Context, answer []byte) context.Context {
	w, ok := writeFrom(ctx)
	if !ok {
		return ctx
	}
	w.Answer = answer
	return WithWrite(ctx, w)
}

type writesKey struct{}

// writes are several writes that one record stands for: their number, and each
// with its own Event.
type writes struct {
	n  int
	at func(i int) (Event, Write)
}

// WithWrites is WithWrite for the one record of n writes, at least one, that were
// not sent: the record says of the rights what holds for all of them.
func WithWrites(ctx context.Context, n int, at func(i int) (Event, Write)) context.Context {
	return context.WithValue(ctx, writesKey{}, writes{n, at})
}

func writeFrom(ctx context.Context) (Write, bool) {
	w, ok := ctx.Value(writeKey{}).(Write)
	return w, ok
}

// BindingReader returns the process's copy of a binding from memory, nil when
// it holds none it can read as a whole. It never asks the API server. namespace
// is "" for a ClusterRoleBinding.
type BindingReader func(ctx context.Context, resource, namespace, name string) *BindingCopy

var bindingReader atomic.Pointer[BindingReader]

// SetBindingReader installs the process-wide reader (main). With none, or nil,
// what a binding was before a write is not known.
func SetBindingReader(r BindingReader) {
	if r == nil {
		bindingReader.Store(nil)
		return
	}
	bindingReader.Store(&r)
}

// RoleReader is BindingReader for a Role or ClusterRole.
type RoleReader func(ctx context.Context, resource, namespace, name string) *RoleCopy

var roleReader atomic.Pointer[RoleReader]

// SetRoleReader installs the process-wide reader (main).
func SetRoleReader(r RoleReader) {
	if r == nil {
		roleReader.Store(nil)
		return
	}
	roleReader.Store(&r)
}

// AccountReader is BindingReader for a local account, of the API version named.
type AccountReader func(ctx context.Context, version, namespace, name string) *AccountCopy

var accountReader atomic.Pointer[AccountReader]

// SetAccountReader installs the process-wide reader (main).
func SetAccountReader(r AccountReader) {
	if r == nil {
		accountReader.Store(nil)
		return
	}
	accountReader.Store(&r)
}

// BindingBefore is the copy of the binding ev is about to change or delete, nil
// when ev does neither or there is none.
func BindingBefore(ctx context.Context, ev Event) *BindingCopy {
	r := bindingReader.Load()
	if r == nil || !IsRoleBinding(ev.Group, ev.Resource) || !changesOne(ev) {
		return nil
	}
	return (*r)(ctx, ev.Resource, ev.Namespace, ev.ObjectName)
}

// RoleBefore is BindingBefore for a role.
func RoleBefore(ctx context.Context, ev Event) *RoleCopy {
	r := roleReader.Load()
	if r == nil || !IsRole(ev.Group, ev.Resource) || !changesOne(ev) {
		return nil
	}
	return (*r)(ctx, ev.Resource, ev.Namespace, ev.ObjectName)
}

// AccountBefore is BindingBefore for a local account.
func AccountBefore(ctx context.Context, ev Event) *AccountCopy {
	r := accountReader.Load()
	if r == nil || !IsAccount(ev.Group, ev.Resource) || !changesOne(ev) {
		return nil
	}
	return (*r)(ctx, ev.Version, ev.Namespace, ev.ObjectName)
}

// changesOne reports whether ev is a write to one object that is there.
func changesOne(ev Event) bool {
	switch ev.HTTPMethod {
	case http.MethodPut, http.MethodPatch, http.MethodDelete:
		return ev.ObjectName != "" && ev.Subresource == ""
	}
	return false
}

// readBinding reads the binding of ev's record. A record with no Write on ctx
// is of a request refused before anything was sent, so the copy held now is
// still the one a delete asked to remove.
func readBinding(ctx context.Context, ev Event) RoleBindingWrite {
	w, ok := writeFrom(ctx)
	if !ok {
		w.Before = BindingBefore(ctx, ev)
	}
	return ReadRoleBindingWrite(RoleBindingRequest{
		Resource:    ev.Resource,
		Namespace:   ev.Namespace,
		Method:      ev.HTTPMethod,
		ContentType: w.ContentType,
		Body:        w.Body,
		Code:        ev.StatusCode,
		Answer:      w.Answer,
		Before:      w.Before,
	})
}

// readRole is readBinding for a role.
func readRole(ctx context.Context, ev Event) RoleWrite {
	w, ok := writeFrom(ctx)
	if !ok {
		w.BeforeRole = RoleBefore(ctx, ev)
	}
	return ReadRoleWrite(RoleRequest{
		Resource:    ev.Resource,
		Method:      ev.HTTPMethod,
		ContentType: w.ContentType,
		Body:        w.Body,
		Code:        ev.StatusCode,
		Answer:      w.Answer,
		Before:      w.BeforeRole,
	})
}

// readAccount is readBinding for a local account.
func readAccount(ctx context.Context, ev Event) AccountWrite {
	w, ok := writeFrom(ctx)
	if !ok {
		w.BeforeAccount = AccountBefore(ctx, ev)
	}
	return ReadAccountWrite(AccountRequest{
		Method:      ev.HTTPMethod,
		Subresource: ev.Subresource,
		ContentType: w.ContentType,
		Body:        w.Body,
		Code:        ev.StatusCode,
		Answer:      w.Answer,
		Before:      w.BeforeAccount,
	})
}

// signIn is what a verified token says about the sign-in it comes from.
type signIn struct {
	at      time.Time // auth_time; zero when the token does not say
	methods jwtutil.AuthenticationMethods
}

type signInKey struct{}

// WithSignIn puts what claims say about the sign-in on ctx, beside the UserInfo
// the auth middleware puts there, which does not carry it.
func WithSignIn(ctx context.Context, claims jwtutil.KrateoClaims) context.Context {
	s := signIn{methods: claims.AuthenticationMethods}
	if claims.AuthTime != nil {
		s.at = claims.AuthTime.Time
	}
	return context.WithValue(ctx, signInKey{}, s)
}
