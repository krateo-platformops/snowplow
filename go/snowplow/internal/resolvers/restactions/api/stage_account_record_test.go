package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
)

// A step that writes a local account has a record with its groups, as a /call has. The
// items of a step that is not sent are one record, with the groups all of them have.
func TestStage_AnAccountsRecordsSayItsGroups(t *testing.T) {
	const (
		accounts = "/apis/basic.authn.krateo.io/v1alpha1/namespaces/team-a/users"
		merge    = "Content-Type: application/merge-patch+json"
		unknown  = "incomplete: the groups the account had before are not known"
		each     = `${ {apiVersion:"basic.authn.krateo.io/v1alpha1",kind:"User",metadata:{name:.name},spec:{groups:.groups,passwordRef:{name:"zz-secret"}}} | tojson }`
	)
	whole := func(version, group string) string {
		return `{"apiVersion":"basic.authn.krateo.io/v1alpha1","kind":"User","metadata":{"name":"one"` + version + `},"spec":{"groups":["` + group + `"],"passwordRef":{"name":"zz-secret"}}}`
	}
	one := accounts + "/one"
	for _, c := range []struct {
		name   string
		mark   func(context.Context) context.Context
		stages []*templates.API
		writes int32
		want   []string // per record: outcome, basis, groups, groups before, body
	}{
		{"create", nil, []*templates.API{grantStage(http.MethodPost, accounts, whole("", "a"))}, 1, []string{`success result ["a"]  `}},
		{"create, refused", nil, []*templates.API{grantStage(http.MethodPost, accounts, whole("", "person-two"))}, 1, []string{`failure requested ["person-two"]  *`}},
		{"update", nil, []*templates.API{grantStage(http.MethodPut, one, whole(`,"resourceVersion":"7"`, "a"))}, 1, []string{`success result ["a"] ["held"] `}},
		{"update of another version than the copy", nil, []*templates.API{grantStage(http.MethodPut, one, whole(`,"resourceVersion":"6"`, "a"))}, 1, []string{`success result ["a"]  ` + unknown}},
		{"delete", nil, []*templates.API{grantStage(http.MethodDelete, one, "")}, 1, []string{`success cached ["held"]  `}},
		{"not sent: one record, the same groups", cache.WithInert, eachItem(grantStage(http.MethodPost, accounts, each), `[{name:"x",groups:["a","b"]},{name:"y",groups:["b","a"]}]`), 0,
			[]string{`denied requested ["a","b"]  *`}},
		{"not sent: one record, the groups are not the same", cache.WithInert, eachItem(grantStage(http.MethodPost, accounts, each), `[{name:"x",groups:["a"]},{name:"y",groups:["b"]}]`), 0,
			[]string{`denied    *`}},
		{"not sent: one record, nobody has any", cache.WithInert, eachItem(grantStage(http.MethodPost, accounts, each), `[{name:"x",groups:[]},{name:"y",groups:[]}]`), 0,
			[]string{`denied requested []  *`}},
		{"merge patch, refused", nil, []*templates.API{grantStage(http.MethodPatch, one, `{"spec":{"groups":["person-two"]}}`, merge)}, 1, []string{`failure requested ["person-two"]  *`}},
	} {
		t.Run(c.name, func(t *testing.T) {
			api, writes := grantsAPI(t)
			env410(t, api.URL, api.URL)
			audit.SetAccountReader(func(_ context.Context, version, namespace, name string) *audit.AccountCopy {
				if version != "v1alpha1" || namespace != "team-a" || name != "one" {
					return nil
				}
				if writes.Load() > 0 { // the write is in the copy already
					return &audit.AccountCopy{UID: "u1", ResourceVersion: "7", Groups: []string{"late"}}
				}
				return &audit.AccountCopy{UID: "u1", ResourceVersion: "7", Groups: []string{"held"}}
			})
			t.Cleanup(func() { audit.SetAccountReader(nil) })
			rec := records410(t)
			ctx := requestCtx1251(t, httptest.NewRequest(http.MethodGet, "/call?name=demo", nil))
			if c.mark != nil {
				ctx = c.mark(ctx)
			}
			resolve410(ctx, api.URL, c.stages...)
			if n := writes.Load(); n != c.writes {
				t.Errorf("RED: %d writes reached the API server, want %d", n, c.writes)
			}
			conform(t, rec)
			var got []string
			for _, recs := range rec.Result() {
				for _, r := range recs {
					a := map[string]string{}
					for _, kv := range r.Attributes {
						a[string(kv.Key)] = kv.Value.String()
					}
					body := r.Body.AsString()
					if a["outcome"] != "success" && !strings.Contains(body, unknown) {
						body = "*"
					}
					got = append(got, fmt.Sprintf("%s %s %s %s %s", a["outcome"], a["krateo.audit.access.basis"], a["krateo.audit.account.groups"], a["krateo.audit.account.groups_before"], body))
					if all := fmt.Sprint(a, r.Body.AsString()); strings.Contains(all, "zz-secret") {
						t.Errorf("RED: the record says something of the password: %s", all)
					}
				}
			}
			if !slices.Equal(got, c.want) {
				t.Errorf("RED: records\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(c.want, "\n"))
			}
		})
	}
}
