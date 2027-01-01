// account_groups.go: reads the groups of a local account (a User of
// basic.authn.krateo.io) from a write to it. Pure functions, with the rules of
// role_binding.go: what cannot be read is "not known", never guessed.
//
// WHERE THE GROUPS COME FROM.
//   - create, update, patch that the API server accepted (a dry run included):
//     its answer.
//   - the same, not accepted: the request body. A patch says it only when it
//     holds the list.
//   - delete: the copy from before the call, proved by its uid to be the same
//     account, and not to be its latest version.
//
// THE GROUPS BEFORE an accepted update or patch are those of the copy, and only
// when it is proved that the write replaced exactly them (AccountCopy.replacedBy).
// A binding's record takes a copy that may be a moment behind; this one does not.
//
// Only the groups and what identifies the version are ever taken from an account. It
// also refers to the Secret with its password: nothing of that is kept or returned.
package audit

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
)

const (
	// AccountAPIGroup and AccountResource name the local accounts.
	AccountAPIGroup = "basic.authn.krateo.io"
	AccountResource = "users"

	accountKind = "User"
)

// IsAccount reports whether group and resource name the local accounts.
func IsAccount(group, resource string) bool {
	return group == AccountAPIGroup && resource == AccountResource
}

// AccountCopy is an account as the caller held it before the call.
type AccountCopy struct {
	UID, ResourceVersion string
	Generation           int64
	// Groups nil means that the account has none. A caller that could not read
	// them must pass no copy at all.
	Groups []string
}

// AccountRequest is one write to an account and what came of it. Code, Answer and
// Before are those of a RoleBindingRequest.
type AccountRequest struct {
	Method      string // POST, PUT, PATCH or DELETE
	Subresource string // "" for the account itself
	ContentType string // of Body; "" is application/json
	Body        []byte
	Code        int
	Answer      []byte
	Before      *AccountCopy
}

// AccountGroups are an account's groups. Known tells an empty list, which is an
// account without groups, from one that was not read.
type AccountGroups struct {
	Known  bool
	List   []string
	Source BindingSource
}

// AccountWrite is what an AccountRequest says about its account.
type AccountWrite struct {
	Groups AccountGroups
	// Previous are the groups an accepted update or patch replaced, or would have
	// (a dry run), when that is proved.
	Previous AccountGroups
	// PreviousUnknown is true for an accepted update or patch of an account that
	// was there, when it is not proved which groups it had.
	PreviousUnknown bool
}

func (r AccountRequest) accepted() bool { return r.Code >= 200 && r.Code < 300 }

// ReadAccountWrite reads the groups of one write.
func ReadAccountWrite(r AccountRequest) AccountWrite {
	var out AccountWrite
	switch r.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
		if !r.accepted() {
			out.Groups = requestedGroups(r)
			return out
		}
		a, ok := answeredAccount(r.Answer)
		if ok {
			out.Groups = a.groups(BindingFromAnswer)
		}
		// 201: there was no account before, whatever the method. A subresource
		// leaves the groups as they are.
		if r.Method == http.MethodPost || r.Code == http.StatusCreated || r.Subresource != "" {
			return out
		}
		if ok && r.Before != nil && r.Before.replacedBy(r, a) {
			out.Previous = AccountGroups{Known: true, List: r.Before.Groups, Source: BindingFromCopy}
		} else {
			out.PreviousUnknown = true
		}
	case http.MethodDelete:
		out.Groups = deletedGroups(r)
	}
	return out
}

// accountVersion is what an account says about its version. Kubernetes counts
// generation up by one with every change of the content and with none of the
// metadata or the status, and once when the object is marked for deletion. No client can
// set it.
type accountVersion struct {
	objectVersion
	Generation int64 `json:"generation"`
}

// accountBody is the part of an account, or of a patch of one, read here.
type accountBody struct {
	APIVersion string         `json:"apiVersion"`
	Kind       string         `json:"kind"`
	Metadata   accountVersion `json:"metadata"`
	Spec       *struct {
		Groups []string `json:"groups"`
	} `json:"spec"`
}

func (a accountBody) groups(from BindingSource) AccountGroups {
	return AccountGroups{Known: true, List: a.Spec.Groups, Source: from}
}

// replacedBy reports whether it is proved that r, accepted and answered with a,
// replaced exactly the groups of c. The copy is from before r was sent, so what r
// replaced is the copy's version or a later one. It is proved when
//   - the generation is still the copy's: the content is the same before the write,
//     after it and in the copy; or
//   - the generation is exactly one higher and a has the copy's groups: there was one
//     change of the content at most between the copy and a, r's own or somebody else's,
//     so what r replaced has the content of the one or of the other; or
//   - the version is still the copy's (nothing was stored: a dry run, or no change),
//     or the body names the copy's version and was accepted (replaced).
//
// One higher with other groups proves nothing: somebody else can have changed them
// after the copy, and r only a label, or given the same groups again. The copy's groups
// would then be told as what r replaced.
func (c *AccountCopy) replacedBy(r AccountRequest, a accountBody) bool {
	answered := a.Metadata
	if c.UID == "" || c.UID != answered.UID {
		return false
	}
	if c.Generation > 0 && c.Generation == answered.Generation {
		return true
	}
	if c.Generation > 0 && answered.Generation == c.Generation+1 && slices.Equal(distinct(c.Groups), distinct(a.Spec.Groups)) {
		return true
	}
	_, proved := replaced(r.Method, r.ContentType, r.Body, objectVersion{c.UID, c.ResourceVersion}, answered.objectVersion)
	return proved
}

// answeredAccount reads the object of a 2xx answer.
func answeredAccount(answer []byte) (accountBody, bool) {
	a, ok := decodeObject[accountBody](answer)
	if !ok || a.Kind != accountKind || !isAccountVersion(a.APIVersion) || a.Spec == nil {
		return accountBody{}, false
	}
	return a, true
}

// requestedGroups reads the body of a call that was not accepted. What was sent to
// a subresource would not have changed the groups.
//
// The API server reads an account into a map, so of a key that is there twice only the
// last one counts. Decoded into a struct, the last one would be laid over the first.
func requestedGroups(r AccountRequest) AccountGroups {
	if r.Subresource != "" {
		return AccountGroups{}
	}
	body, ok := requestJSON(r.Method, r.ContentType, r.Body)
	if !ok {
		return AccountGroups{}
	}
	keys, ok := decodeObject[map[string]any](body)
	if !ok {
		return AccountGroups{}
	}
	once, err := json.Marshal(keys)
	if err != nil {
		return AccountGroups{}
	}
	a, ok := decodeObject[accountBody](once)
	if !ok || a.Spec == nil || a.Kind != "" && a.Kind != accountKind || a.APIVersion != "" && !isAccountVersion(a.APIVersion) {
		return AccountGroups{}
	}
	if r.Method == http.MethodPatch {
		// A merge patch and an apply replace the list as a whole; null empties it.
		// A patch that does not mention it says nothing of it.
		if hasDirective(keys, "spec") {
			return AccountGroups{}
		}
		spec, _ := keys["spec"].(map[string]any)
		if _, stated := spec["groups"]; !stated {
			return AccountGroups{}
		}
	}
	return a.groups(BindingFromRequest)
}

// deletedGroups reads the groups of an account that was deleted, or was asked to be,
// by the rules of deletedBinding.
func deletedGroups(r AccountRequest) AccountGroups {
	if r.Subresource != "" {
		return AccountGroups{}
	}
	if r.accepted() {
		// An account with finalizers is only marked: the answer is the object.
		if a, ok := answeredAccount(r.Answer); ok {
			return a.groups(BindingFromAnswer)
		}
		if uid := deletedUID(r.Answer); r.Before == nil || uid == "" || uid != r.Before.UID {
			return AccountGroups{}
		}
	}
	// 404: there was no such account, so this call removed nothing.
	if r.Before == nil || r.Code == http.StatusNotFound {
		return AccountGroups{}
	}
	return AccountGroups{Known: true, List: r.Before.Groups, Source: BindingFromCopy}
}

func isAccountVersion(apiVersion string) bool {
	return strings.HasPrefix(apiVersion, AccountAPIGroup+"/")
}
