package audit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/krateo-platformops/audit/audittest"
	"github.com/krateo-platformops/plumbing/jwtutil"
)

const acSecret = "zz-secret"

// acObject is an account as the API server answers it, or as it is sent: version is
// what its metadata says.
func acObject(version, groups string) []byte {
	return []byte(`{"apiVersion":"basic.authn.krateo.io/v1alpha1","kind":"User","metadata":{"name":"one"` + version + `},` +
		`"spec":{"displayName":"One","avatarURL":"","password":"` + acSecret + `-value","passwordRef":{"name":"` + acSecret + `-name","key":"k","namespace":"n"}` + groups + `}}`)
}

func acVersion(uid, version string, generation int) string {
	return fmt.Sprintf(`,"uid":%q,"resourceVersion":%q,"generation":%d`, uid, version, generation)
}

// acCopy has the groups old-a and old-b, in version 7 of generation 3.
func acCopy() *AccountCopy {
	return &AccountCopy{UID: "u1", ResourceVersion: "7", Generation: 3, Groups: []string{"old-b", "old-a"}}
}

func acEvent(method, verb, outcome string, code int) Event {
	return Event{Action: "call", HTTPMethod: method, Verb: verb, Outcome: outcome, StatusCode: code,
		Group: AccountAPIGroup, Version: "v1alpha1", Resource: AccountResource, ObjectName: "one", Namespace: "team-a"}
}

// The groups before are told only when it is proved that they were replaced.
func TestReadAccountWrite_TheGroupsBeforeAreProvedOrLeftOut(t *testing.T) {
	const (
		object = "application/json"
		merge  = "application/merge-patch+json"
		list   = "application/json-patch+json"
		apply  = "application/apply-patch+yaml"
		now    = `,"groups":["new"]`
	)
	named := acObject(`,"resourceVersion":"7"`, now)
	for _, c := range []struct {
		name, method, contentType string
		body                      []byte
		answer                    string // what its metadata says
		copy                      *AccountCopy
		proved                    bool
	}{
		{"the body names the copy's version", http.MethodPut, object, named, acVersion("u1", "8", 4), acCopy(), true},
		{"the body names another version", http.MethodPut, object, acObject(`,"resourceVersion":"6"`, now), acVersion("u1", "8", 4), acCopy(), false},
		{"a merge patch names it", http.MethodPatch, merge, []byte(`{"metadata":{"resourceVersion":"7"},"spec":{"groups":["new"]}}`), acVersion("u1", "8", 4), acCopy(), true},
		{"an apply in YAML names it", http.MethodPatch, apply, []byte("metadata:\n  resourceVersion: \"7\"\nspec:\n  groups: [new]\n"), acVersion("u1", "8", 4), acCopy(), true},
		{"the copy is one behind: somebody else can have changed the groups, and this write a label", http.MethodPatch, merge, []byte(`{"spec":{"groups":["new"]}}`), acVersion("u1", "8", 4), acCopy(), false},
		{"the same, a JSON patch", http.MethodPatch, list, []byte(`[]`), acVersion("u1", "8", 4), acCopy(), false},
		{"two behind", http.MethodPatch, merge, []byte(`{"spec":{"groups":["new"]}}`), acVersion("u1", "9", 5), acCopy(), false},
		{"the generation is the copy's: a label", http.MethodPatch, merge, []byte(`{"metadata":{"labels":{"x":"y"}}}`), acVersion("u1", "12", 3), acCopy(), true},
		{"the version is the copy's: a dry run", http.MethodPatch, list, []byte(`[]`), acVersion("u1", "7", 4), acCopy(), true},
		{"another account of that name, in the same generation", http.MethodPatch, merge, []byte(`{}`), acVersion("u2", "12", 3), acCopy(), false},
		{"another account of that name, in the same version", http.MethodPut, object, named, acVersion("u2", "7", 3), acCopy(), false},
		{"the answer names no account", http.MethodPut, object, named, `,"resourceVersion":"8","generation":4`, &AccountCopy{ResourceVersion: "7", Generation: 3}, false},
		{"no generation on either side", http.MethodPatch, merge, []byte(`{}`), `,"uid":"u1","resourceVersion":"8"`, &AccountCopy{UID: "u1", ResourceVersion: "7"}, false},
		{"no version on either side", http.MethodPatch, merge, []byte(`{}`), `,"uid":"u1","generation":4`, &AccountCopy{UID: "u1", Generation: 3}, false},
		{"no copy", http.MethodPut, object, named, acVersion("u1", "8", 4), nil, false},
	} {
		got := ReadAccountWrite(AccountRequest{Method: c.method, ContentType: c.contentType, Body: c.body, Code: http.StatusOK, Answer: acObject(c.answer, now), Before: c.copy})
		want := AccountWrite{Groups: AccountGroups{Known: true, List: []string{"new"}, Source: BindingFromAnswer}, PreviousUnknown: !c.proved}
		if c.proved {
			want.Previous = AccountGroups{Known: true, List: c.copy.Groups, Source: BindingFromCopy}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("RED: %s: proved %v, want %v\ngot  %+v\nwant %+v", c.name, got.Previous.Known, c.proved, got, want)
		}
	}
}

// A generation that is one higher is a proof when the answer has the copy's groups: what
// was replaced has the content of the one or of the other.
func TestReadAccountWrite_OneHigherWithTheSameGroups(t *testing.T) {
	disabled := `{"apiVersion":"basic.authn.krateo.io/v1alpha1","kind":"User","metadata":{"name":"one","namespace":"team-a"},"spec":{"disabled":true}}`
	for _, c := range []struct {
		name, answer, groups string
		copy                 *AccountCopy
		proved               bool
	}{
		{"another field", acVersion("u1", "8", 4), `,"groups":["old-b","old-a"]`, acCopy(), true},
		{"another field, and somebody else's label before it", acVersion("u1", "12", 4), `,"groups":["old-b","old-a"]`, acCopy(), true},
		{"the groups in another order, one of them twice", acVersion("u1", "8", 4), `,"groups":["old-a","old-b","old-a"]`, acCopy(), true},
		{"none before and after", acVersion("u1", "8", 4), "", &AccountCopy{UID: "u1", ResourceVersion: "7", Generation: 3}, true},
		{"one group more", acVersion("u1", "8", 4), `,"groups":["old-a","old-b","new"]`, acCopy(), false},
		{"one group less", acVersion("u1", "8", 4), `,"groups":["old-a"]`, acCopy(), false},
		{"no groups left", acVersion("u1", "8", 4), "", acCopy(), false},
		{"two higher: there can have been others in between", acVersion("u1", "9", 5), `,"groups":["old-b","old-a"]`, acCopy(), false},
		{"one lower", acVersion("u1", "6", 2), `,"groups":["old-b","old-a"]`, acCopy(), false},
		{"another account of that name", acVersion("u2", "8", 4), `,"groups":["old-b","old-a"]`, acCopy(), false},
		{"a copy without a generation", acVersion("u1", "8", 1), `,"groups":["old-b","old-a"]`, &AccountCopy{UID: "u1", ResourceVersion: "7", Groups: []string{"old-a", "old-b"}}, false},
	} {
		got := ReadAccountWrite(AccountRequest{Method: http.MethodPatch, ContentType: "application/merge-patch+json", Body: []byte(disabled), Code: http.StatusOK, Answer: acObject(c.answer, c.groups), Before: c.copy})
		want := AccountGroups{}
		if c.proved {
			want = AccountGroups{Known: true, List: c.copy.Groups, Source: BindingFromCopy}
		}
		if !reflect.DeepEqual(got.Previous, want) || got.PreviousUnknown == c.proved || !got.Groups.Known {
			t.Errorf("RED: %s: proved %v, want %v: %+v", c.name, got.Previous.Known, c.proved, got)
		}
	}
}

// Of a key that is twice in a body only the last one counts where the API server reads the
// body into a map: every patch, and every account.
func TestReadAccountWrite_AKeyThatIsThereTwice(t *testing.T) {
	const merge, yaml = "application/merge-patch+json", "application/apply-patch+yaml"
	for _, c := range []struct {
		name, method, contentType, body string
		same, confirmed                 bool
	}{
		{"the first metadata names the version", http.MethodPatch, merge, `{"metadata":{"resourceVersion":"7"},"metadata":{"labels":{"x":"y"}}}`, true, false},
		{"the first one, and the second is null", http.MethodPatch, merge, `{"metadata":{"resourceVersion":"7"},"metadata":null}`, true, false},
		{"the second metadata names it", http.MethodPatch, merge, `{"metadata":{"labels":{"x":"y"}},"metadata":{"resourceVersion":"7"}}`, true, true},
		{"the second one names another", http.MethodPatch, merge, `{"metadata":{"resourceVersion":"7"},"metadata":{"resourceVersion":"6"}}`, false, false},
		{"the version twice, the second is null", http.MethodPatch, merge, `{"metadata":{"resourceVersion":"7","resourceVersion":null}}`, true, false},
		{"an apply in YAML", http.MethodPatch, yaml, "metadata:\n  labels:\n    x: y\n  resourceVersion: \"7\"\n", true, true},
		// A binding sent whole is read into a struct: the version of the first one stays.
		{"a whole object, the first metadata names another", http.MethodPut, "", `{"metadata":{"resourceVersion":"6"},"metadata":{"name":"one"}}`, false, false},
	} {
		same, confirmed := replaced(c.method, c.contentType, []byte(c.body), objectVersion{UID: "u1", ResourceVersion: "7"}, objectVersion{UID: "u1", ResourceVersion: "9"})
		if same != c.same || confirmed != c.confirmed {
			t.Errorf("RED: version, %s: same %v, confirmed %v, want %v, %v", c.name, same, confirmed, c.same, c.confirmed)
		}
	}
	// Somebody else gave other groups after the copy, and this label names its version only in the metadata that does not count.
	got := ReadAccountWrite(AccountRequest{Method: http.MethodPatch, ContentType: merge, Body: []byte(`{"metadata":{"resourceVersion":"7"},"metadata":{"labels":{"x":"y"}}}`),
		Code: http.StatusOK, Answer: acObject(acVersion("u1", "9", 4), `,"groups":["new"]`), Before: acCopy()})
	if got.Previous.Known || !got.PreviousUnknown {
		t.Errorf("RED: the groups of an old copy are told as proved: %+v", got)
	}
	for _, c := range []struct {
		name, method, contentType, body string
		known                           bool
		groups                          []string
	}{
		{"the first spec has the list", http.MethodPut, "", `{"spec":{"groups":["a"]},"spec":{}}`, true, nil},
		{"the same of a create", http.MethodPost, "", `{"spec":{"groups":["a"]},"spec":{"displayName":"x"}}`, true, nil},
		{"the same of a patch: it says nothing of them", http.MethodPatch, merge, `{"spec":{"groups":["a"]},"spec":{"displayName":"x"}}`, false, nil},
		{"both have one", http.MethodPut, "", `{"spec":{"groups":["a","b"]},"spec":{"groups":["c"]}}`, true, []string{"c"}},
		{"the list twice", http.MethodPatch, merge, `{"spec":{"groups":["a","b"],"groups":["c"]}}`, true, []string{"c"}},
		{"the second spec is null", http.MethodPut, "", `{"spec":{"groups":["a"]},"spec":null}`, false, nil},
		{"the second kind is another", http.MethodPut, "", `{"kind":"User","kind":"Group","spec":{"groups":["a"]}}`, false, nil},
	} {
		got := ReadAccountWrite(AccountRequest{Method: c.method, ContentType: c.contentType, Body: []byte(c.body), Code: http.StatusForbidden}).Groups
		if got.Known != c.known || !slices.Equal(got.List, c.groups) {
			t.Errorf("RED: asked for, %s: %+v, want known %v and %v", c.name, got, c.known, c.groups)
		}
	}
}

// "None" is an answer, and never stands for "not known".
func TestReadAccountWrite_NoneIsNotUnknown(t *testing.T) {
	version := acVersion("u1", "8", 4)
	for _, c := range []struct {
		name, method, contentType string
		code                      int
		body, answer              string
		known                     bool
	}{
		{"answer, no list", http.MethodPost, "", 201, `{}`, string(acObject(version, "")), true},
		{"answer, an empty list", http.MethodPost, "", 201, `{}`, string(acObject(version, `,"groups":[]`)), true},
		{"answer, null", http.MethodPost, "", 201, `{}`, string(acObject(version, `,"groups":null`)), true},
		{"answer, another type", http.MethodPost, "", 201, `{}`, string(acObject(version, `,"groups":"admins"`)), false},
		{"answer, another kind", http.MethodPost, "", 201, `{}`, `{"kind":"Status","apiVersion":"v1","status":"Success"}`, false},
		{"answer, another group", http.MethodPost, "", 201, `{}`, strings.Replace(string(acObject(version, "")), "basic.authn", "other", 1), false},
		{"answer, no spec", http.MethodPost, "", 201, `{}`, `{"apiVersion":"basic.authn.krateo.io/v1alpha1","kind":"User","metadata":{"uid":"u1"}}`, false},
		{"answer, nothing", http.MethodPost, "", 201, string(acObject("", "")), "", false},
		{"body, no list", http.MethodPut, "", 403, string(acObject("", "")), "", true},
		{"body, another type", http.MethodPut, "", 422, string(acObject("", `,"groups":{"a":"b"}`)), "", false},
		{"body, no spec", http.MethodPut, "", 422, `{"kind":"User"}`, "", false},
		{"body, another kind", http.MethodPut, "", 422, `{"kind":"Group","spec":{}}`, "", false},
		{"merge patch empties it", http.MethodPatch, "application/merge-patch+json", 403, `{"spec":{"groups":null}}`, "", true},
		{"merge patch of something else", http.MethodPatch, "application/merge-patch+json", 403, `{"spec":{"displayName":"x"}}`, "", false},
		{"merge patch of the metadata", http.MethodPatch, "application/merge-patch+json", 403, `{"metadata":{"labels":{}}}`, "", false},
		{"merge patch of no spec", http.MethodPatch, "application/merge-patch+json", 403, `{"spec":null}`, "", false},
		{"a list of operations", http.MethodPatch, "application/json-patch+json", 403, `[{"op":"remove","path":"/spec/groups"}]`, "", false},
		{"an instruction beside the list", http.MethodPatch, "application/strategic-merge-patch+json", 415, `{"spec":{"$patch":"replace","groups":[]}}`, "", false},
		{"no body", http.MethodPost, "", 0, ``, "", false},
	} {
		got := ReadAccountWrite(AccountRequest{Method: c.method, ContentType: c.contentType, Body: []byte(c.body), Code: c.code, Answer: []byte(c.answer)}).Groups
		if got.Known != c.known || len(got.List) != 0 {
			t.Errorf("RED: %s: %+v, want known %v and none", c.name, got, c.known)
		}
	}
}

// acKeys are the keys of an account's groups on a record, without the prefix, the body,
// and whether the groups are marked.
func acKeys(t *testing.T, r *audittest.Recorder) (map[string]string, bool) {
	t.Helper()
	out, marked := map[string]string{}, false
	for _, kv := range audittest.Attributes(r.Only(t)) {
		k := strings.TrimPrefix(string(kv.Key), "krateo.audit.")
		if k == "incomplete" {
			marked = slices.Contains(strings.Split(kv.Value.AsString(), ","), "account_groups")
		}
		if strings.HasPrefix(k, "account.") || strings.HasPrefix(k, "access.") || strings.HasPrefix(k, "approval.") || k == "affected_user.name" {
			out[k] = kv.Value.Emit()
		}
		if strings.Contains(kv.Value.Emit(), acSecret) {
			t.Errorf("RED: %s says something of the password", k)
		}
	}
	record := r.Only(t)
	body := record.Body()
	if body.AsString() != "" {
		out["body"] = body.AsString()
	}
	return out, marked
}

func TestAccountRecord(t *testing.T) {
	const unknown = "incomplete: the groups the account had before are not known"
	now := acObject(acVersion("u1", "8", 4), `,"groups":["new","also","new"]`)
	sent := acObject(`,"resourceVersion":"7"`, `,"groups":["asked"]`)
	gone := []byte(fmt.Sprintf(rbStatus, "u1"))
	groups := func(basis, list, count string) map[string]string {
		return map[string]string{"access.basis": basis, "account.groups": list, "account.groups_count": count}
	}
	with := func(m map[string]string, more ...string) map[string]string {
		for i := 0; i < len(more); i += 2 {
			m[more[i]] = more[i+1]
		}
		return m
	}
	const held, asked, stored = `["old-a","old-b"]`, `["asked"]`, `["also","new"]`
	dry := acEvent("PUT", "update", OutcomeSuccess, 200)
	dry.DryRun = true
	status := func(outcome string, code int) Event {
		ev := acEvent("PATCH", "patch", outcome, code)
		ev.Subresource = "status"
		return ev
	}
	collection := acEvent("DELETE", "deletecollection", OutcomeSuccess, 200)
	collection.ObjectName = ""
	other := acEvent("PUT", "update", OutcomeSuccess, 200)
	other.Group = "example.org"
	for _, c := range []struct {
		name   string
		ev     Event
		write  *Write // nil: refused before the handler
		copy   *AccountCopy
		want   map[string]string
		marked bool
	}{
		{"create", acEvent("POST", "create", OutcomeSuccess, 201), &Write{Body: sent, Answer: now}, nil, groups("result", stored, "2"), false},
		{"create, the answer cannot be read: not the body", acEvent("POST", "create", OutcomeSuccess, 201), &Write{Body: sent}, nil, map[string]string{}, true},
		{"create, refused", acEvent("POST", "create", OutcomeFailure, 403), &Write{Body: sent}, nil, groups("requested", asked, "1"), false},
		{"create, nothing answered", acEvent("POST", "create", OutcomeFailure, 0), &Write{Body: sent}, nil, groups("requested", asked, "1"), false},
		{"create, refused before the body was read", acEvent("POST", "create", OutcomeDenied, 0), nil, nil, map[string]string{}, true},
		{"update, proved", acEvent("PUT", "update", OutcomeSuccess, 200), &Write{Body: sent, Answer: now, BeforeAccount: acCopy()}, nil,
			with(groups("result", stored, "2"), "account.groups_before", held, "account.groups_before_count", "2"), false},
		{"update, dry run", dry, &Write{Body: sent, Answer: now, BeforeAccount: acCopy()}, nil,
			with(groups("result", stored, "2"), "account.groups_before", held, "account.groups_before_count", "2"), false},
		{"update, it had none", acEvent("PUT", "update", OutcomeSuccess, 200), &Write{Body: sent, Answer: now, BeforeAccount: &AccountCopy{UID: "u1", ResourceVersion: "7", Generation: 3}}, nil,
			with(groups("result", stored, "2"), "account.groups_before", `[]`, "account.groups_before_count", "0"), false},
		{"all groups removed", acEvent("PUT", "update", OutcomeSuccess, 200), &Write{Body: sent, Answer: acObject(acVersion("u1", "8", 4), ""), BeforeAccount: acCopy()}, nil,
			with(groups("result", `[]`, "0"), "account.groups_before", held, "account.groups_before_count", "2"), false},
		{"update, no copy", acEvent("PUT", "update", OutcomeSuccess, 200), &Write{Body: sent, Answer: now}, acCopy(), with(groups("result", stored, "2"), "body", unknown), false},
		{"patch, not proved", acEvent("PATCH", "patch", OutcomeSuccess, 200), &Write{ContentType: "application/merge-patch+json", Body: []byte(`{}`), Answer: now, BeforeAccount: acCopy()}, nil,
			with(groups("result", stored, "2"), "body", unknown), false},
		{"patch of another field", acEvent("PATCH", "patch", OutcomeSuccess, 200), &Write{ContentType: "application/merge-patch+json", Body: []byte(`{"spec":{"disabled":true}}`),
			Answer: acObject(acVersion("u1", "8", 4), `,"groups":["old-a","old-b"]`), BeforeAccount: acCopy()}, nil,
			with(groups("result", held, "2"), "account.groups_before", held, "account.groups_before_count", "2"), false},
		{"update, the answer cannot be read", acEvent("PUT", "update", OutcomeSuccess, 200), &Write{Body: sent, BeforeAccount: acCopy()}, nil, map[string]string{"body": unknown}, true},
		{"apply that created", acEvent("PATCH", "patch", OutcomeSuccess, 201), &Write{Body: sent, Answer: now, BeforeAccount: acCopy()}, nil, groups("result", stored, "2"), false},
		{"update, refused", acEvent("PUT", "update", OutcomeFailure, 403), &Write{Body: sent, BeforeAccount: acCopy()}, nil, groups("requested", asked, "1"), false},
		{"delete", acEvent("DELETE", "delete", OutcomeSuccess, 200), &Write{Answer: gone, BeforeAccount: acCopy()}, nil, groups("cached", held, "2"), false},
		{"delete, it waits for a finalizer", acEvent("DELETE", "delete", OutcomeSuccess, 200), &Write{Answer: now, BeforeAccount: acCopy()}, nil, groups("result", stored, "2"), false},
		{"delete, another account than the copy", acEvent("DELETE", "delete", OutcomeSuccess, 200), &Write{Answer: []byte(fmt.Sprintf(rbStatus, "u2")), BeforeAccount: acCopy()}, nil, map[string]string{}, true},
		{"delete, no copy", acEvent("DELETE", "delete", OutcomeSuccess, 200), &Write{Answer: gone}, acCopy(), map[string]string{}, true},
		{"delete, refused", acEvent("DELETE", "delete", OutcomeFailure, 403), &Write{BeforeAccount: acCopy()}, nil, groups("cached", held, "2"), false},
		{"delete, answered 404", acEvent("DELETE", "delete", OutcomeFailure, 404), &Write{BeforeAccount: acCopy()}, nil, map[string]string{}, true},
		{"delete, refused before the handler: the copy held now", acEvent("DELETE", "delete", OutcomeDenied, 0), nil, acCopy(), groups("cached", held, "2"), false},
		{"many at once", collection, &Write{Answer: gone, BeforeAccount: acCopy()}, acCopy(), map[string]string{}, true},
		{"the status", status(OutcomeSuccess, 200), &Write{ContentType: "application/merge-patch+json", Body: []byte(`{"spec":{"groups":["asked"]}}`), Answer: now}, acCopy(), groups("result", stored, "2"), false},
		{"the status, refused", status(OutcomeFailure, 403), &Write{ContentType: "application/merge-patch+json", Body: []byte(`{"spec":{"groups":["asked"]}}`)}, acCopy(), map[string]string{}, true},
		{"users of another group", other, &Write{Body: sent, Answer: now, BeforeAccount: acCopy()}, acCopy(), map[string]string{}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			SetAccountReader(func(_ context.Context, version, namespace, name string) *AccountCopy {
				if version != "v1alpha1" || namespace != "team-a" || name != "one" {
					t.Errorf("RED: asked for %s %s/%s", version, namespace, name)
				}
				return c.copy
			})
			t.Cleanup(func() { SetAccountReader(nil) })
			ctx := served1291(userCtx(jwtutil.UserInfo{Username: "alice", Principal: jwtutil.PrincipalHuman}))
			if c.write != nil {
				ctx = WithWrite(ctx, *c.write)
			}
			r := record1291(t, ctx, c.ev)
			conforms(t, r)
			got, marked := acKeys(t, r)
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("RED: got  %v\nwant %v", got, c.want)
			}
			if marked != c.marked {
				t.Errorf("RED: marked as not known %v, want %v", marked, c.marked)
			}
		})
	}
}

// A body that is there stays, with the sentence behind it.
func TestAccountRecord_TheSentenceFollowsTheBody(t *testing.T) {
	ev := acEvent("PUT", "update", OutcomeSuccess, 200)
	ev.Message = "said before"
	got, _ := acKeys(t, record1291(t, WithWrite(userCtx(jwtutil.UserInfo{Username: "alice"}), Write{Answer: acObject(acVersion("u1", "8", 4), "")}), ev))
	if want := "said before; incomplete: the groups the account had before are not known"; got["body"] != want {
		t.Errorf("RED: the body is %q, want %q", got["body"], want)
	}
}

// More groups than a record holds: sorted, cut, with the real count and the mark, and
// never an entry that is too long; the record stays below its limit.
func TestAccountRecord_LongLists(t *testing.T) {
	long := func(prefix string, n, length int) []string {
		return numbered(n, func(i int) string {
			s := fmt.Sprintf("%s-%04d", prefix, i)
			return s + strings.Repeat("x", max(0, length-len(s)))
		})
	}
	for _, c := range []struct {
		name            string
		groups, before  []string
		written, counts string
		marker          string
	}{
		{"5,000 short ones", long("new", 5000, 0), long("old", 5000, 0), "50 50", "5000 5000", markerValueLeftOut},
		// The list has 8,192 bytes, each entry counted with 6 more than its text: 15 of 518 fit.
		{"60 of 512 bytes", long("new", 60, 512), long("old", 60, 512), "15 15", "60 60", markerValueLeftOut},
		{"one of 513 bytes beside a short one", append(long("new", 1, 513), "a"), []string{"b"}, "1 1", "2 1", "access_list_entry"},
		{"one that cannot be written beside a short one", []string{"line\nbreak", "a"}, []string{"b"}, "1 1", "2 1", "access_list_entry"},
	} {
		t.Run(c.name, func(t *testing.T) {
			list, _ := json.Marshal(c.groups)
			held := acCopy()
			held.Groups = c.before
			ev := acEvent("PUT", "update", OutcomeSuccess, 200)
			req := httptest.NewRequest(http.MethodPut, "/call?name=one", nil)
			ctx := WithWrite(withReceivedRequest(userCtx(jwtutil.UserInfo{Username: "alice", Principal: jwtutil.PrincipalHuman}), req),
				Write{Body: acObject(`,"resourceVersion":"7"`, ""), Answer: acObject(acVersion("u1", "8", 4), `,"groups":`+string(list)), BeforeAccount: held})
			if size := exportedSize(t, ctx, ev); size > 120_000 {
				t.Errorf("RED: a record of %d bytes", size)
			}
			r := record1291(t, ctx, ev)
			conforms(t, r)
			attrs := attrMap1291(t, r)
			now, before := attrs["krateo.audit.account.groups"].AsStringSlice(), attrs["krateo.audit.account.groups_before"].AsStringSlice()
			if got := fmt.Sprint(len(now), len(before)); got != c.written {
				t.Errorf("RED: %s written, want %s", got, c.written)
			}
			if got := fmt.Sprint(attrs["krateo.audit.account.groups_count"].AsInt64(), attrs["krateo.audit.account.groups_before_count"].AsInt64()); got != c.counts {
				t.Errorf("RED: %s counted, want %s", got, c.counts)
			}
			if !slices.IsSorted(now) || !slices.IsSorted(before) {
				t.Error("RED: not sorted")
			}
			if marks := strings.Split(attrs["krateo.audit.incomplete"].AsString(), ","); !slices.Contains(marks, c.marker) {
				t.Errorf("RED: marked %v, want %s", marks, c.marker)
			}
		})
	}
}

// The copy is read for a change of one named account only.
func TestAccountBefore(t *testing.T) {
	asked := 0
	SetAccountReader(func(context.Context, string, string, string) *AccountCopy { asked++; return acCopy() })
	t.Cleanup(func() { SetAccountReader(nil) })
	named := acEvent("PUT", "update", "", 0)
	nameless, create, status, other := named, named, named, named
	nameless.ObjectName, create.HTTPMethod, status.Subresource, other.Group = "", http.MethodPost, "status", "example.org"
	if AccountBefore(context.Background(), named) == nil {
		t.Error("RED: no copy of the named account")
	}
	for i, ev := range []Event{nameless, create, status, other} {
		if AccountBefore(context.Background(), ev) != nil {
			t.Errorf("RED: a copy for event %d", i)
		}
	}
	if asked != 1 {
		t.Errorf("RED: read %d times, want once", asked)
	}
	SetAccountReader(nil)
	if AccountBefore(context.Background(), named) != nil {
		t.Error("RED: a copy without a reader")
	}
}
