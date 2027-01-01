//go:build integration

// account_records_kind_test.go: writes to local accounts on a REAL API server (this
// package's kind cluster), with the CustomResourceDefinition authn publishes
// (testdata/account_crd names its version).
//
// TestAccountGeneration_Kind comes first: a record says which groups an account had
// before a write only when the copy held in memory is proved to be what the write
// replaced. Here that proof is compared with what was really replaced, for every kind
// of write, with a second writer in between, and with six writers at once.
// TestAccountRecords_Kind compares whole records with the cluster.
package handlers_test

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/e2e"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/dynamic"
	"github.com/krateo-platformops/snowplow/internal/handlers"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	k8sdynamic "k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
	"sigs.k8s.io/yaml"
)

const (
	accountsURI    = "/apis/basic.authn.krateo.io/v1alpha1/namespaces/demo-system/users"
	accountObject  = "application/json"
	accountMerge   = "application/merge-patch+json"
	accountJSON    = "application/json-patch+json"
	accountApply   = "application/apply-patch+yaml"
	accountApplyAs = "?fieldManager=other&force=true"
	// accountSecret is in everything of an account that says something of its password.
	accountSecret = "zz-secret"
)

var accountsGVR = schema.GroupVersionResource{Group: audit.AccountAPIGroup, Version: "v1alpha1", Resource: audit.AccountResource}

// accountBody is a whole account; meta and more start with a comma when they say something.
func accountBody(meta, display, groups, more string) string {
	return fmt.Sprintf(`{"apiVersion":"basic.authn.krateo.io/v1alpha1","kind":"User","metadata":{"name":"$NAME"%s},"spec":{"displayName":%q,"avatarURL":"",`+
		`"groups":[%s],"password":"%s-value","passwordRef":{"name":"%s-name","key":"%s-key","namespace":"%s-ns"}}%s}`,
		meta, display, groups, accountSecret, accountSecret, accountSecret, accountSecret, more)
}

// accountPortal is the merge patch of one field of an account as the portal's forms send
// it; meta starts with a comma when it says something.
func accountPortal(meta, field string) string {
	return `{"apiVersion":"basic.authn.krateo.io/v1alpha1","kind":"User","metadata":{"name":"$NAME","namespace":"demo-system"` + meta + `},"spec":{` + field + `}}`
}

// applied is body without the field the type does not know: the API server drops it from
// an object, and refuses an apply that has it.
func applied(body string) string {
	return strings.Replace(body, `"password":"`+accountSecret+`-value",`, "", 1)
}

// accountState is an account as the API server says it.
type accountState struct {
	Metadata struct {
		UID             string `json:"uid"`
		ResourceVersion string `json:"resourceVersion"`
		Generation      int64  `json:"generation"`
	} `json:"metadata"`
	Spec struct {
		Groups []string `json:"groups"`
	} `json:"spec"`
}

func (s *accountState) groups() string { return listOf(slices.Clone(s.Spec.Groups)...) }

func (s *accountState) asCopy() *audit.AccountCopy {
	return &audit.AccountCopy{UID: s.Metadata.UID, ResourceVersion: s.Metadata.ResourceVersion, Generation: s.Metadata.Generation, Groups: s.Spec.Groups}
}

// accountAPI asks the API server itself, as the cluster's administrator.
type accountAPI struct {
	cs  *kubernetes.Clientset
	dyn k8sdynamic.Interface
}

func newAccountAPI(ctx context.Context, t *testing.T, rc *rest.Config) *accountAPI {
	t.Helper()
	rc = rest.CopyConfig(rc)
	rc.QPS = -1 // no waiting of its own
	a := &accountAPI{}
	var err error
	if a.cs, err = kubernetes.NewForConfig(rc); err != nil {
		t.Fatal(err)
	}
	if a.dyn, err = k8sdynamic.NewForConfig(rc); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("testdata/account_crd/basic.authn.krateo.io_users.yaml")
	if err != nil {
		t.Fatal(err)
	}
	crd := &unstructured.Unstructured{}
	if err := yaml.Unmarshal(raw, &crd.Object); err != nil {
		t.Fatal(err)
	}
	crds := a.dyn.Resource(schema.GroupVersionResource{Group: "apiextensions.k8s.io", Version: "v1", Resource: "customresourcedefinitions"})
	if _, err := crds.Create(ctx, crd, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	copyIsCurrent(t, "the type of the accounts", func() bool {
		_, err := a.dyn.Resource(accountsGVR).Namespace(namespace).List(ctx, metav1.ListOptions{})
		return err == nil
	})
	return a
}

// send makes one request; code 0 says that nothing answered.
func (a *accountAPI) send(ctx context.Context, method, uri, ctype, body string) (code int, answer []byte) {
	r := a.cs.RbacV1().RESTClient().Verb(method).RequestURI(uri).SetHeader("Accept", "application/json")
	if body != "" {
		r = r.SetHeader("Content-Type", ctype).Body([]byte(body))
	}
	answer, _ = r.Do(ctx).StatusCode(&code).Raw()
	return code, answer
}

// read is the account as it is stored now, nil when there is none.
func (a *accountAPI) read(ctx context.Context, t *testing.T, name string) *accountState {
	t.Helper()
	code, raw := a.send(ctx, http.MethodGet, accountsURI+"/"+name, "", "")
	if code == http.StatusNotFound {
		return nil
	}
	s := &accountState{}
	if code != http.StatusOK || json.Unmarshal(raw, s) != nil || s.Metadata.UID == "" {
		t.Fatalf("SETUP: reading %s: %d %s", name, code, raw)
	}
	return s
}

// accountWrite is a request; $NAME, $COPY and $LIVE stand for the account's name, and
// for the version of the copy and of what is stored when it is sent.
type accountWrite struct{ method, suffix, ctype, body string }

func TestAccountGeneration_Kind(t *testing.T) {
	f := features.New("account-generation").
		Assess("one write, and one of somebody else before it", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			accountProof(ctx, t, newAccountAPI(ctx, t, cfg.Client().RESTConfig()))
			return ctx
		}).
		Assess("six writers at once", func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			accountRace(ctx, t, newAccountAPI(ctx, t, cfg.Client().RESTConfig()))
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func accountProof(ctx context.Context, t *testing.T, api *accountAPI) {
	const (
		same     = `"a","b"`
		other    = `"c"`
		ofCopy   = `,"resourceVersion":"$COPY"`
		ofLive   = `,"resourceVersion":"$LIVE"`
		label    = `,"labels":{"x":"y"}`
		dry      = "?dryRun=All"
		waits    = `,"finalizers":["example.org/wait"]`
		statusOf = `,"status":{"conditions":[]}`
	)
	put := func(suffix, body string) accountWrite {
		return accountWrite{http.MethodPut, suffix, accountObject, body}
	}
	merge := func(suffix, body string) accountWrite {
		return accountWrite{http.MethodPatch, suffix, accountMerge, body}
	}
	list := func(suffix, body string) accountWrite {
		return accountWrite{http.MethodPatch, suffix, accountJSON, body}
	}
	apply := func(suffix, body string) accountWrite {
		return accountWrite{http.MethodPatch, accountApplyAs + suffix, accountApply, applied(body)}
	}
	groupsTo := func(groups string) accountWrite { return merge("", `{"spec":{"groups":[`+groups+`]}}`) }
	labelled := merge("", `{"metadata":{"labels":{"x":"y"}}}`)
	otherLabel := merge("", `{"metadata":{"labels":{"somebody":"else"}}}`)
	disable := merge("", accountPortal("", `"disabled":true`))
	remove := accountWrite{method: http.MethodDelete}
	create := func(groups string) accountWrite {
		return accountWrite{http.MethodPost, "", accountObject, accountBody("", "one", groups, "")}
	}

	misleading := 0
	for i, c := range []struct {
		name    string
		first   string         // of the new account's metadata; its groups are a and b
		between []accountWrite // somebody else's, after the copy was taken
		write   accountWrite
		code    int
		up      int64 // by how much the write raises the generation of what it replaces
		proved  bool  // the copy is proved to have the groups it replaced
		// misled: the answer's generation is the copy's or one more, and still the
		// write did not replace the copy's groups.
		misled bool
	}{
		{"PUT, other groups", "", nil, put("", accountBody(ofCopy, "one", other, "")), 200, 1, true, false},
		{"PUT, nothing else", "", nil, put("", accountBody(ofCopy, "one", same, "")), 200, 0, true, false},
		{"PUT, a label", "", nil, put("", accountBody(ofCopy+label, "one", same, "")), 200, 0, true, false},
		{"PUT, another display name", "", nil, put("", accountBody(ofCopy, "two", same, "")), 200, 1, true, false},
		{"PUT, a generation of its own", "", nil, put("", accountBody(ofCopy+`,"generation":99`, "one", other, "")), 200, 1, true, false},
		{"PUT, a status beside it", "", nil, put("", accountBody(ofCopy, "one", same, statusOf)), 200, 0, true, false},
		{"PUT, dry run", "", nil, put(dry, accountBody(ofCopy, "one", other, "")), 200, 1, true, false},
		{"PUT, no version", "", nil, put("", accountBody("", "one", other, "")), 422, 0, false, false},
		{"PUT, the copy's version, which is not the latest", "", []accountWrite{groupsTo(other)}, put("", accountBody(ofCopy, "one", `"d"`, "")), 409, 0, false, false},
		{"PUT, other groups, after another label", "", []accountWrite{otherLabel}, put("", accountBody(ofLive, "one", other, "")), 200, 1, false, false},
		{"PUT, other groups, after other groups", "", []accountWrite{groupsTo(other)}, put("", accountBody(ofLive, "one", `"d"`, "")), 200, 1, false, false},
		{"PUT, a label, after other groups", "", []accountWrite{groupsTo(other)}, put("", accountBody(ofLive+label, "one", other, "")), 200, 0, false, true},

		{"merge patch, other groups", "", nil, groupsTo(other), 200, 1, false, false},
		{"merge patch, other groups, naming the version", "", nil, merge("", `{"metadata":{"resourceVersion":"$COPY"},"spec":{"groups":["c"]}}`), 200, 1, true, false},
		{"merge patch, naming a version that is not the latest", "", []accountWrite{otherLabel}, merge("", `{"metadata":{"resourceVersion":"$COPY"},"spec":{"groups":["c"]}}`), 409, 0, false, false},
		{"merge patch, no groups", "", nil, merge("", `{"spec":{"groups":null}}`), 200, 1, false, false},
		{"merge patch, the same groups", "", nil, groupsTo(same), 200, 0, true, false},
		{"merge patch, a label", "", nil, labelled, 200, 0, true, false},
		{"merge patch, dry run", "", nil, merge(dry, `{"spec":{"groups":["c"]}}`), 200, 1, true, false},
		{"merge patch, a label, after another label", "", []accountWrite{otherLabel}, labelled, 200, 0, true, false},
		{"merge patch, other groups, after another label", "", []accountWrite{otherLabel}, groupsTo(other), 200, 1, false, false},
		{"merge patch, a label, after other groups", "", []accountWrite{groupsTo(other)}, labelled, 200, 0, false, true},
		{"merge patch, the groups somebody else just gave", "", []accountWrite{groupsTo(other)}, groupsTo(other), 200, 0, false, true},
		{"merge patch, dry run of a label, after other groups", "", []accountWrite{groupsTo(other)}, merge(dry, labelled.body), 200, 0, false, true},
		{"merge patch, dry run, after other groups", "", []accountWrite{groupsTo(other)}, merge(dry, `{"spec":{"groups":["d"]}}`), 200, 1, false, false},
		{"merge patch, a label, after other groups and back", "", []accountWrite{groupsTo(other), groupsTo(same)}, labelled, 200, 0, false, false},
		{"merge patch, a label, after it was deleted and created", "", []accountWrite{remove, create(other)}, labelled, 200, 0, false, false},
		{"merge patch, a label, while it is being deleted", waits, []accountWrite{remove}, labelled, 200, 0, true, false},
		{"strategic merge patch", "", nil, accountWrite{http.MethodPatch, "", "application/strategic-merge-patch+json", `{"spec":{"groups":["c"]}}`}, 415, 0, false, false},

		{"JSON patch, other groups", "", nil, list("", `[{"op":"replace","path":"/spec/groups","value":["c"]}]`), 200, 1, false, false},
		{"JSON patch, a label", "", nil, list("", `[{"op":"add","path":"/metadata/labels","value":{"x":"y"}}]`), 200, 0, true, false},
		{"JSON patch, dry run", "", nil, list(dry, `[{"op":"replace","path":"/spec/groups","value":["c"]}]`), 200, 1, true, false},
		{"JSON patch, a label, after other groups", "", []accountWrite{groupsTo(other)}, list("", `[{"op":"add","path":"/metadata/labels","value":{"x":"y"}}]`), 200, 0, false, true},

		{"apply, other groups", "", nil, apply("", accountBody("", "one", other, "")), 200, 1, false, false},
		{"apply, other groups, naming the version", "", nil, apply("", accountBody(ofCopy, "one", other, "")), 200, 1, true, false},
		{"apply, naming a version that is not the latest", "", []accountWrite{otherLabel}, apply("", accountBody(ofCopy, "one", other, "")), 409, 0, false, false},
		{"apply, the same content", "", nil, apply("", accountBody("", "one", same, "")), 200, 0, true, false},
		{"apply, a label", "", nil, apply("", accountBody(label, "one", same, "")), 200, 0, true, false},
		{"apply, dry run", "", nil, apply("&dryRun=All", accountBody("", "one", other, "")), 200, 1, true, false},
		{"apply, a label, after other groups", "", []accountWrite{groupsTo(other)}, apply("", accountBody(label, "one", other, "")), 200, 0, false, true},

		{"status", "", nil, merge("/status", `{"status":{"conditions":[]},"spec":{"groups":["c"]}}`), 200, 0, true, false},
		{"status, after other groups", "", []accountWrite{groupsTo(other)}, merge("/status", `{"status":{"conditions":[]}}`), 200, 0, false, true},
		{"a label, after a status", "", []accountWrite{merge("/status", `{"status":{"conditions":[]}}`)}, labelled, 200, 0, true, false},

		// One higher, and the same groups as the copy.
		{"portal, Disable", "", nil, disable, 200, 1, true, false},
		{"portal, Disable, after another label", "", []accountWrite{otherLabel}, disable, 200, 1, true, false},
		{"portal, Disable, after other groups", "", []accountWrite{groupsTo(other)}, disable, 200, 1, false, false},
		{"portal, Disable, repeated after a lost answer", "", []accountWrite{disable}, disable, 200, 0, true, false},
		{"portal, Enable, after somebody else's Disable", "", []accountWrite{disable}, merge("", accountPortal("", `"disabled":false`)), 200, 1, false, false},
		{"portal, Disable, while it is being deleted", waits, []accountWrite{remove}, disable, 200, 1, false, false},
		{"portal, Disable, after it was deleted and created", "", []accountWrite{remove, create(same)}, disable, 200, 1, false, false},
		{"a label, after somebody else's Disable", "", []accountWrite{disable}, labelled, 200, 0, true, false},
		{"dry run of a label, after somebody else's Disable", "", []accountWrite{disable}, merge(dry, labelled.body), 200, 0, true, false},
		{"the same groups in another order", "", nil, groupsTo(`"b","a"`), 200, 1, true, false},
		{"a label, after the same groups in another order", "", []accountWrite{groupsTo(`"b","a"`)}, labelled, 200, 0, true, false},
		{"PUT, another display name, after another label", "", []accountWrite{otherLabel}, put("", accountBody(ofLive, "two", same, "")), 200, 1, true, false},
		{"JSON patch, another field", "", nil, list("", `[{"op":"add","path":"/spec/disabled","value":true}]`), 200, 1, true, false},
		{"portal, Change group", "", nil, merge("", accountPortal("", `"groups":["c"]`)), 200, 1, false, false},
		{"portal, Change group, naming the version", "", nil, merge("", accountPortal(ofCopy, `"groups":["c"]`)), 200, 1, true, false},

		// Of two "metadata" only the last one counts.
		{"the first of two names the version, a label, after other groups", "", []accountWrite{groupsTo(other)}, merge("", `{"metadata":{"resourceVersion":"$COPY"},"metadata":{"labels":{"x":"y"}}}`), 200, 0, false, true},
		{"the first of two names the version, other groups", "", nil, merge("", `{"metadata":{"resourceVersion":"$COPY"},"metadata":{"labels":{"x":"y"}},"spec":{"groups":["c"]}}`), 200, 1, false, false},
		{"the second of two names the version, other groups", "", nil, merge("", `{"metadata":{"labels":{"x":"y"}},"metadata":{"resourceVersion":"$COPY"},"spec":{"groups":["c"]}}`), 200, 1, true, false},
		{"the second of two names a version that is not the latest", "", []accountWrite{otherLabel}, merge("", `{"metadata":{"labels":{"x":"y"}},"metadata":{"resourceVersion":"$COPY"},"spec":{"groups":["c"]}}`), 409, 0, false, false},
		{"PUT, the first of two names the version", "", nil, put("", `{"metadata":{"resourceVersion":"$COPY"},`+accountBody("", "one", other, "")[1:]), 422, 0, false, false},
	} {
		name := fmt.Sprintf("proof-%02d", i)
		var held, live *accountState
		send := func(w accountWrite) (int, accountWrite, []byte) {
			pairs := []string{"$NAME", name}
			if held != nil && live != nil {
				pairs = append(pairs, "$COPY", held.Metadata.ResourceVersion, "$LIVE", live.Metadata.ResourceVersion)
			}
			w.body = strings.NewReplacer(pairs...).Replace(w.body)
			uri := accountsURI
			if w.method != http.MethodPost {
				uri += "/" + name
			}
			code, answer := api.send(ctx, w.method, uri+w.suffix, w.ctype, w.body)
			return code, w, answer
		}
		if code, _, answer := send(accountWrite{http.MethodPost, "", accountObject, accountBody(c.first, "one", same, "")}); code != http.StatusCreated {
			t.Fatalf("SETUP: %s: the account was not created: %d %s", c.name, code, answer)
		}
		held = api.read(ctx, t, name)
		live = held
		for _, w := range c.between {
			if code, _, answer := send(w); code >= 300 || code == 0 {
				t.Fatalf("SETUP: %s: somebody else's write was answered %d %s", c.name, code, answer)
			}
		}
		if live = api.read(ctx, t, name); live == nil {
			t.Fatalf("SETUP: %s: there is no account", c.name)
		}
		code, sent, raw := send(c.write)
		stored := api.read(ctx, t, name)

		var bad []string
		if code != c.code {
			bad = append(bad, fmt.Sprintf("answered %d, want %d: %.300s", code, c.code, raw))
		}
		says := fmt.Sprintf("answered %d", code)
		if code == http.StatusOK {
			answer := &accountState{}
			if err := json.Unmarshal(raw, answer); err != nil {
				t.Fatal(err)
			}
			// A write to the status is read as one to the account here: it is the proof that is tested.
			w := audit.ReadAccountWrite(audit.AccountRequest{Method: sent.method, ContentType: sent.ctype, Body: []byte(sent.body), Code: code, Answer: raw, Before: held.asCopy()})
			says = fmt.Sprintf("generation %d in the copy, %d replaced, %d answered; proved %v", held.Metadata.Generation, live.Metadata.Generation, answer.Metadata.Generation, w.Previous.Known)
			if w.Previous.Known && listOf(slices.Clone(w.Previous.List)...) != live.groups() {
				bad = append(bad, fmt.Sprintf("WRONG GROUPS: it says %v, and the write replaced %s", w.Previous.List, live.groups()))
			}
			if w.Previous.Known != c.proved || w.PreviousUnknown == w.Previous.Known {
				bad = append(bad, fmt.Sprintf("proved %v, not known %v, want proved %v", w.Previous.Known, w.PreviousUnknown, c.proved))
			}
			if up := answer.Metadata.Generation - live.Metadata.Generation; up != c.up {
				bad = append(bad, fmt.Sprintf("the generation went up by %d, want %d", up, c.up))
			}
			near := answer.Metadata.UID == held.Metadata.UID && answer.Metadata.Generation-held.Metadata.Generation <= 1
			if misled := near && held.groups() != live.groups(); misled != c.misled {
				bad = append(bad, fmt.Sprintf("misled by a generation that is at most one higher: %v, want %v", misled, c.misled))
			} else if misled {
				misleading++
				says += "; AT MOST ONE HIGHER, AND NOT THE COPY'S GROUPS"
			}
			if !w.Groups.Known || listOf(slices.Clone(w.Groups.List)...) != answer.groups() {
				bad = append(bad, fmt.Sprintf("the groups now: %v, want %s", w.Groups.List, answer.groups()))
			}
			if !strings.Contains(sent.suffix, "dryRun") && stored.groups() != answer.groups() {
				bad = append(bad, "the cluster holds "+stored.groups()+", the answer says "+answer.groups())
			}
		} else if fmt.Sprint(stored) != fmt.Sprint(live) {
			bad = append(bad, "a refused write changed the account")
		}
		if len(bad) == 0 {
			t.Logf("PROOF ok  %s: %s", c.name, says)
		} else {
			t.Errorf("RED: PROOF *** %s: %s: %s", c.name, says, strings.Join(bad, "; "))
		}
		if c.first != "" {
			send(merge("", `{"metadata":{"finalizers":null}}`))
		} else {
			send(remove)
		}
	}
	t.Logf("PROOF sum %d cases in which the generation is at most one higher and the copy's groups are not what was replaced", misleading)

	// Only a create and an apply make an account: a PUT does not.
	for _, c := range []struct {
		name string
		w    accountWrite
		code int
	}{
		{"PUT of one that is not there", put("", accountBody("", "one", same, "")), 404},
		{"apply of one that is not there", apply("", accountBody("", "one", same, "")), 201},
	} {
		body := strings.ReplaceAll(c.w.body, "$NAME", "proof-none")
		code, raw := api.send(ctx, c.w.method, accountsURI+"/proof-none"+c.w.suffix, c.w.ctype, body)
		w := audit.ReadAccountWrite(audit.AccountRequest{Method: c.w.method, ContentType: c.w.ctype, Body: []byte(body), Code: code, Answer: raw})
		if code != c.code || w.Previous.Known || w.PreviousUnknown || !w.Groups.Known {
			t.Errorf("RED: PROOF *** %s: answered %d, want %d; %+v", c.name, code, c.code, w)
			continue
		}
		t.Logf("PROOF ok  %s: answered %d", c.name, code)
	}
	api.send(ctx, http.MethodDelete, accountsURI+"/proof-none", "", "")

	// Of two "spec" the API server takes the last one, and so does the record of a write that was not accepted.
	content := `"displayName":"one","avatarURL":"","passwordRef":{"name":"n","key":"k","namespace":"ns"}`
	twice := `{"spec":{"groups":["a"],` + content + `},"apiVersion":"basic.authn.krateo.io/v1alpha1","kind":"User","metadata":{"name":"proof-twice"},"spec":{` + content + `}}`
	code, raw := api.send(ctx, http.MethodPost, accountsURI+"?dryRun=All", accountObject, twice)
	stored := audit.ReadAccountWrite(audit.AccountRequest{Method: http.MethodPost, ContentType: accountObject, Body: []byte(twice), Code: code, Answer: raw}).Groups
	asked := audit.ReadAccountWrite(audit.AccountRequest{Method: http.MethodPost, ContentType: accountObject, Body: []byte(twice), Code: http.StatusForbidden}).Groups
	if code != http.StatusCreated || !stored.Known || !asked.Known || len(stored.List) != 0 || len(asked.List) != 0 {
		t.Errorf("RED: PROOF *** create with two specs: answered %d %.300s; stored %+v, asked for %+v", code, raw, stored, asked)
	} else {
		t.Logf("PROOF ok  create with two specs: the last one counts")
	}
}

// accountRace has six writers change one account at once, each with a copy that is up
// to three reads old. A watch keeps every version, so that it is known afterwards what
// each write replaced. Every write that is no dry run has a label of its own: each
// accepted one made a version.
func accountRace(ctx context.Context, t *testing.T, api *accountAPI) {
	const name, writers, each = "proof-race", 6, 150
	named := func(body string) string { return strings.ReplaceAll(body, "$NAME", name) }
	code, raw := api.send(ctx, http.MethodPost, accountsURI, accountObject, named(accountBody("", "one", `"first"`, "")))
	start := &accountState{}
	if code != http.StatusCreated || json.Unmarshal(raw, start) != nil {
		t.Fatalf("SETUP: %d %s", code, raw)
	}
	defer api.send(ctx, http.MethodDelete, accountsURI+"/"+name, "", "")
	wctx, stop := context.WithTimeout(ctx, 10*time.Minute)
	defer stop()
	events, err := api.dyn.Resource(accountsGVR).Namespace(namespace).Watch(wctx, metav1.ListOptions{FieldSelector: "metadata.name=" + name, ResourceVersion: start.Metadata.ResourceVersion})
	if err != nil {
		t.Fatal(err)
	}
	defer events.Stop()
	seen := make(chan watch.Event, 2*writers*each) // read at once: a slow watch is ended
	go func() {
		defer close(seen)
		for e := range events.ResultChan() {
			seen <- e
		}
	}()

	type done struct {
		r    audit.AccountRequest
		dry  bool
		back accountState
	}
	var mu sync.Mutex
	var all []done
	codes := map[int]int{}
	var wg sync.WaitGroup
	for n := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			random := rand.New(rand.NewPCG(uint64(n), 20270101))
			reads := []*accountState{start}
			for i := range each {
				time.Sleep(time.Duration(random.IntN(40)) * time.Millisecond) // so that some copies are still current
				s := &accountState{}
				if code, raw := api.send(ctx, http.MethodGet, accountsURI+"/"+name, "", ""); code == http.StatusOK && json.Unmarshal(raw, s) == nil {
					reads = append(reads, s)
				}
				held := reads[len(reads)-1-random.IntN(min(3, len(reads)))]
				label := fmt.Sprintf(`"labels":{"write":"w-%d-%d"}`, n, i)
				version := `"resourceVersion":"` + held.Metadata.ResourceVersion + `"`
				own, shared := fmt.Sprintf(`"g-%d-%d"`, n, i), fmt.Sprintf(`"shared-%d"`, random.IntN(2))
				w := []accountWrite{
					{http.MethodPatch, "", accountMerge, `{"metadata":{` + label + `},"spec":{"groups":[` + own + `]}}`},
					{http.MethodPatch, "", accountMerge, `{"metadata":{` + label + `}}`},
					{http.MethodPut, "", accountObject, named(accountBody(","+version+","+label, "one", shared, ""))},
					{http.MethodPatch, "", accountMerge, `{"metadata":{` + label + `},"spec":{"groups":[` + shared + `]}}`},
					{http.MethodPatch, "", accountMerge, `{"metadata":{` + version + `,` + label + `},"spec":{"groups":[` + own + `]}}`},
					{http.MethodPatch, "?dryRun=All", accountMerge, `{"metadata":{` + label + `}}`},
					{http.MethodPatch, "/status", accountMerge, `{"metadata":{` + label + `},"status":{"conditions":[{"type":"Seen","status":"True","reason":"R","message":"` + fmt.Sprintf("w-%d-%d", n, i) + `","lastTransitionTime":"2027-01-01T00:00:00Z"}]}}`},
					{http.MethodPatch, "", accountMerge, `{"metadata":{` + label + `},"spec":{"displayName":"w-` + fmt.Sprintf("%d-%d", n, i) + `"}}`},
					{http.MethodPatch, "", accountMerge, `{"metadata":{` + label + `},"spec":{"disabled":` + fmt.Sprint(random.IntN(2) == 0) + `}}`},
				}[random.IntN(9)]
				code, raw := api.send(ctx, w.method, accountsURI+"/"+name+w.suffix, w.ctype, w.body)
				d := done{r: audit.AccountRequest{Method: w.method, ContentType: w.ctype, Body: []byte(w.body), Code: code, Answer: raw, Before: held.asCopy()}, dry: w.suffix == "?dryRun=All"}
				mu.Lock()
				codes[code]++
				if code == http.StatusOK && json.Unmarshal(raw, &d.back) == nil {
					all = append(all, d)
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	last := api.read(ctx, t, name).Metadata.ResourceVersion
	at := map[string]int{start.Metadata.ResourceVersion: 0}
	versions := []*accountState{start}
	for versions[len(versions)-1].Metadata.ResourceVersion != last {
		e, open := <-seen
		if !open {
			t.Fatal("SETUP: the watch ended before the last version")
		}
		raw, err := json.Marshal(e.Object)
		s := &accountState{}
		if err != nil || json.Unmarshal(raw, s) != nil || s.Metadata.UID != start.Metadata.UID {
			t.Fatalf("SETUP: the watch says %s", raw)
		}
		if up := s.Metadata.Generation - versions[len(versions)-1].Metadata.Generation; up != 0 && up != 1 {
			t.Errorf("RED: one version raised the generation by %d", up)
		}
		at[s.Metadata.ResourceVersion] = len(versions)
		versions = append(versions, s)
	}

	proved, sameGroups, unknown, misled := 0, 0, 0, 0
	for _, d := range all {
		i, known := at[d.back.Metadata.ResourceVersion]
		if !d.dry { // it made that version
			i--
		}
		if !known || i < 0 {
			t.Fatalf("SETUP: version %s is not among those the watch gave", d.back.Metadata.ResourceVersion)
		}
		replaced := versions[i].groups()
		w := audit.ReadAccountWrite(d.r)
		if d.back.Metadata.Generation-d.r.Before.Generation <= 1 && listOf(slices.Clone(d.r.Before.Groups)...) != replaced {
			misled++
		}
		if !w.Previous.Known {
			unknown++
			continue
		}
		proved++
		if d.back.Metadata.Generation == d.r.Before.Generation+1 && !strings.Contains(string(d.r.Body), `"resourceVersion"`) {
			sameGroups++ // nothing but the groups proves it
		}
		if got := listOf(slices.Clone(w.Previous.List)...); got != replaced {
			t.Errorf("RED: PROOF *** WRONG GROUPS: %s, and %s %s replaced %s (generation %d in the copy, %d answered)", got, d.r.Method, d.r.Body, replaced, d.r.Before.Generation, d.back.Metadata.Generation)
		}
	}
	t.Logf("PROOF race %d writes, answers %v, %d versions: %d proved, all compared, %d of them one higher with the same groups, %d not proved; the generation alone would have been wrong %d times", writers*each, codes, len(versions), proved, sameGroups, unknown, misled)
	if proved < 10 || unknown < 10 || sameGroups < 5 || len(versions) < 50 {
		t.Errorf("SETUP: too little to compare: %d proved, %d of them by the same groups, %d not, %d versions", proved, sameGroups, unknown, len(versions))
	}
}

func TestAccountRecords_Kind(t *testing.T) {
	os.Setenv("DEBUG", "0")
	t.Setenv("AUTHN_NAMESPACE", namespace)
	t.Setenv("CACHE_ENABLED", "true")
	const admins = "account-records-admins"
	var admin, dev context.Context
	save := func(dst *context.Context) features.Func {
		return func(ctx context.Context, _ *testing.T, _ *envconf.Config) context.Context {
			*dst = ctx
			return ctx
		}
	}
	w := &rbacWorld{}
	var direct *accountAPI
	f := features.New("account-records").
		Setup(e2e.Logger("test")).
		Setup(func(ctx context.Context, t *testing.T, cfg *envconf.Config) context.Context {
			w.cfg = cfg
			rc := cfg.Client().RESTConfig()
			direct = newAccountAPI(ctx, t, rc)
			w.cs = direct.cs
			if _, err := w.cs.RbacV1().ClusterRoleBindings().Create(ctx, &rbacv1.ClusterRoleBinding{ObjectMeta: metav1.ObjectMeta{Name: admins},
				RoleRef:  rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "cluster-admin"},
				Subjects: []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "Group", Name: admins}}}, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			rw, err := cache.NewResourceWatcher(context.Background(), direct.dyn)
			if err != nil || rw == nil {
				t.Fatalf("NewResourceWatcher: %v", err)
			}
			t.Cleanup(rw.Stop)
			if err := rw.WaitForCacheSync(ctx, time.Minute); err != nil {
				t.Fatal(err)
			}
			cache.SetGlobal(rw)
			t.Cleanup(func() { cache.SetGlobal(nil) })
			rw.EnsureResourceType(accountsGVR) // as a first read of the accounts does
			copyIsCurrent(t, "the watch of the accounts", func() bool { return rw.IsServable(accountsGVR) })
			audit.SetAccountReader(handlers.CachedAccount)
			t.Cleanup(func() { audit.SetAccountReader(nil) })
			scope, err := dynamic.ScopeResolverForConfig(rc)
			if err != nil {
				t.Fatal(err)
			}
			w.calls = map[bool]http.Handler{false: handlers.CallWithScopeResolver(scope), true: handlers.CallDryRunWithScopeResolver(scope)}
			return ctx
		}).
		Setup(e2e.SignUp(e2e.SignUpOptions{Username: "accountadmin", Groups: []string{admins}, Namespace: namespace,
			JWTSignKey: signKeyPEM282(t), JWTKeyID: "test-kid-account-a"})).
		Setup(save(&admin)).
		Setup(e2e.SignUp(e2e.SignUpOptions{Username: "accountdev", Groups: []string{"devs"}, Namespace: namespace,
			JWTSignKey: signKeyPEM282(t), JWTKeyID: "test-kid-account-d"})).
		Setup(save(&dev)).
		Assess("records", func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			accountRecords(ctx, t, w, direct, admin, dev)
			return ctx
		}).
		Teardown(func(ctx context.Context, t *testing.T, _ *envconf.Config) context.Context {
			if err := w.cs.RbacV1().ClusterRoleBindings().Delete(ctx, admins, metav1.DeleteOptions{}); err != nil {
				t.Log(err)
			}
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

func accountRecords(ctx context.Context, t *testing.T, w *rbacWorld, direct *accountAPI, admin, dev context.Context) {
	const (
		name  = "one"
		query = "?apiVersion=basic.authn.krateo.io/v1alpha1&resource=users&namespace=demo-system&name=" + name
	)
	one, two := listOf("a", "b"), listOf("c")
	version := `,"resourceVersion":"$LIVE"`
	for _, c := range []struct {
		name, method, ctype string
		who                 context.Context
		dryRun              bool
		body                string
		code                int
		basis               string // "": the groups are not known
		groups              string // "live" and "held": what the cluster holds after and before
		before              string // the same; "" when the record does not say
	}{
		{"dry run of a create", "POST", accountObject, admin, true, accountBody("", "one", `"a","b"`, ""), 201, "result", one, ""},
		{"create refused", "POST", accountObject, dev, false, accountBody("", "one", `"a","b"`, ""), 403, "requested", one, ""},
		{"create", "POST", accountObject, admin, false, accountBody("", "one", `"b","a","b"`, ""), 201, "result", "live", ""},
		{"create of one that is there", "POST", accountObject, admin, false, accountBody("", "one", `"c"`, ""), 409, "requested", two, ""},
		{"dry run of an update", "PUT", accountObject, admin, true, accountBody(version, "one", `"c"`, ""), 200, "result", two, "held"},
		{"update refused", "PUT", accountObject, dev, false, accountBody(version, "one", `"c"`, ""), 403, "requested", two, ""},
		{"update", "PUT", accountObject, admin, false, accountBody(version, "one", `"c"`, ""), 200, "result", "live", "held"},
		{"update of a version that is gone", "PUT", accountObject, admin, false, accountBody(`,"resourceVersion":"1"`, "one", `"a"`, ""), 409, "requested", listOf("a"), ""},
		{"merge patch, no version", "PATCH", accountMerge, admin, false, `{"spec":{"groups":["a","b"]}}`, 200, "result", "live", ""}, // not proved
		{"merge patch, the version", "PATCH", accountMerge, admin, false, `{"metadata":{"resourceVersion":"$LIVE"},"spec":{"groups":["c"]}}`, 200, "result", "live", "held"},
		{"merge patch of a label", "PATCH", accountMerge, admin, false, `{"metadata":{"labels":{"x":"y"}}}`, 200, "result", "live", "held"},
		{"merge patch refused", "PATCH", accountMerge, dev, false, `{"spec":{"groups":["a","b"]}}`, 403, "requested", one, ""},
		{"merge patch refused, of something else", "PATCH", accountMerge, dev, false, `{"spec":{"displayName":"x"}}`, 403, "", "", ""},
		{"dry run of a JSON patch", "PATCH", accountJSON, admin, true, `[{"op":"add","path":"/spec/groups/-","value":"d"}]`, 200, "result", listOf("c", "d"), "held"},
		{"JSON patch refused", "PATCH", accountJSON, dev, false, `[{"op":"remove","path":"/spec/groups"}]`, 403, "", "", ""},
		{"no groups left", "PATCH", accountMerge, admin, false, `{"metadata":{"resourceVersion":"$LIVE"},"spec":{"groups":null}}`, 200, "result", "live", "held"},
		{"groups where there were none", "PUT", accountObject, admin, false, accountBody(version, "one", `"a"`, ""), 200, "result", "live", "held"},
		{"portal, the group changed", "PATCH", accountMerge, admin, false, accountPortal("", `"groups":["b"]`), 200, "result", "live", ""}, // not proved: it names no version
		{"portal, the group changed, naming the version", "PATCH", accountMerge, admin, false, accountPortal(version, `"groups":["c"]`), 200, "result", "live", "held"},
		{"portal, the same group saved again", "PATCH", accountMerge, admin, false, accountPortal("", `"groups":["c"]`), 200, "result", "live", "held"},
		{"portal, Disable", "PATCH", accountMerge, admin, false, accountPortal("", `"disabled":true`), 200, "result", "live", "held"},
		{"portal, Enable", "PATCH", accountMerge, admin, false, accountPortal("", `"disabled":false`), 200, "result", "live", "held"},
		{"portal, Disable refused", "PATCH", accountMerge, dev, false, accountPortal("", `"disabled":true`), 403, "", "", ""},
		{"portal, no group left", "PATCH", accountMerge, admin, false, accountPortal("", `"groups":null`), 200, "result", "live", ""},
		{"merge patch, the version only in the metadata that does not count", "PATCH", accountMerge, admin, false, `{"metadata":{"resourceVersion":"$LIVE"},` + accountPortal("", `"groups":["a"]`)[1:], 200, "result", "live", ""},
		{"delete refused", "DELETE", "", dev, false, "", 403, "cached", "held", ""},
		{"delete", "DELETE", "", admin, false, "", 200, "cached", "held", ""},
		{"delete of one that is gone", "DELETE", "", admin, false, "", 404, "", "", ""},
	} {
		held := direct.read(ctx, t, name)
		copyIsCurrent(t, c.name, func() bool {
			a := handlers.CachedAccount(ctx, "v1alpha1", namespace, name)
			return held == nil && a == nil || held != nil && a != nil && a.ResourceVersion == held.Metadata.ResourceVersion
		})
		body := strings.ReplaceAll(c.body, "$NAME", name)
		if held != nil {
			body = strings.ReplaceAll(body, "$LIVE", held.Metadata.ResourceVersion)
		}
		recs := w.send(t, c.who, c.dryRun, c.method, c.ctype, query, body)
		live := direct.read(ctx, t, name)
		if len(recs) != 1 {
			report(t, "account: "+c.name, []string{fmt.Sprintf("%d records, want 1", len(recs))})
			continue
		}
		stored := func(what string) string {
			s := map[string]*accountState{"live": live, "held": held}[what]
			if what != "live" && what != "held" {
				return what
			}
			if s == nil {
				return "(the cluster holds no such account)"
			}
			return s.groups()
		}
		count := func(list string) string {
			if list == "" {
				return ""
			}
			var l []string
			_ = json.Unmarshal([]byte(list), &l)
			return strconv.Itoa(len(l))
		}
		outcome := "success"
		if c.code >= 300 {
			outcome = "failure"
		}
		a := recs[0]
		got := []string{a["outcome"], a["http.response.status_code"], a["dry_run"], a["access.basis"], a["account.groups"], a["account.groups_count"], a["account.groups_before"], a["account.groups_before_count"]}
		groups, before := stored(c.groups), stored(c.before)
		want := []string{outcome, strconv.Itoa(c.code), fmt.Sprint(c.dryRun), c.basis, groups, count(groups), before, count(before)}
		var bad []string
		if !slices.Equal(got, want) {
			bad = append(bad, fmt.Sprintf("the record says %q, want %q", got, want))
		}
		if marked := strings.Contains(","+a["incomplete"]+",", ",account_groups,"); marked != (c.basis == "") {
			bad = append(bad, "marked: "+a["incomplete"])
		}
		for _, k := range slices.Sorted(maps.Keys(a)) {
			if strings.Contains(a[k], accountSecret) {
				bad = append(bad, k+" says something of the password")
			}
		}
		report(t, "account: "+c.name, bad)
	}
	direct.send(ctx, http.MethodDelete, accountsURI+"/"+name, "", "")
}
