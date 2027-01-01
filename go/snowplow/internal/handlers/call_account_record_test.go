package handlers

// call_account_record_test.go: a write to a local account through /call. Its record
// says the groups the account has and had; no request is added for it, and the caller's
// answer is what it is without a record. What the account says of its password is in no
// record, log line or span, and the groups are in the record only.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"go.opentelemetry.io/otel/trace"
)

const (
	accountQuery   = "apiVersion=basic.authn.krateo.io/v1alpha1&resource=users&namespace=team-a&name=one"
	accountPlanted = "zz-secret"
	accountNotSaid = "incomplete: the groups the account had before are not known"
)

// accountJSONOf is an account; meta starts with a comma when it says something.
func accountJSONOf(meta, group string) string {
	return `{"apiVersion":"basic.authn.krateo.io/v1alpha1","kind":"User","metadata":{"name":"one","namespace":"team-a"` + meta + `},` +
		`"spec":{"displayName":"One","avatarURL":"","groups":["zz-group-` + group + `"],"password":"` + accountPlanted + `-value",` +
		`"passwordRef":{"name":"` + accountPlanted + `-name","key":"` + accountPlanted + `-key","namespace":"` + accountPlanted + `-ns"}}}`
}

// accountPortalPatch is the merge patch of one field of an account as the portal's forms
// send it; meta starts with a comma when it says something.
func accountPortalPatch(meta, field string) string {
	return `{"apiVersion":"basic.authn.krateo.io/v1alpha1","kind":"User","metadata":{"name":"one","namespace":"team-a"` + meta + `},"spec":{` + field + `}}`
}

func TestCall_AnAccountsRecordSaysItsGroups(t *testing.T) {
	const (
		object = "application/json"
		merge  = "application/merge-patch+json"
		now    = `["zz-group-now"]`
		asked  = `["zz-group-asked"]`
		held   = `["zz-group-held"]`
	)
	answered := accountJSONOf(`,"uid":"u1","resourceVersion":"8","generation":4`, "now")
	refused := `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Forbidden","code":403,"message":` +
		`"zz-group-asked may not have ` + accountPlanted + `-name"}`
	gone := `{"kind":"Status","apiVersion":"v1","status":"Success","details":{"name":"one","uid":"u1"}}`
	named := accountJSONOf(`,"resourceVersion":"7"`, "asked")
	for _, c := range []struct {
		name, method, contentType string
		dryRun                    bool
		body                      string
		code                      int
		answer                    string
		groups, before, basis     string
		says                      string
	}{
		{"create", http.MethodPost, object, false, accountJSONOf("", "asked"), 201, answered, now, "", "result", ""},
		{"create, dry run", http.MethodPost, object, true, accountJSONOf("", "asked"), 201, answered, now, "", "result", ""},
		{"create, refused", http.MethodPost, object, false, accountJSONOf("", "asked"), 403, refused, asked, "", "requested", "x"},
		{"update", http.MethodPut, object, false, named, 200, answered, now, held, "result", ""},
		{"update, dry run", http.MethodPut, object, true, named, 200, answered, now, held, "result", ""},
		{"update, refused", http.MethodPut, object, false, named, 403, refused, asked, "", "requested", "x"},
		{"update, failed", http.MethodPut, object, false, named, 500, refused, asked, "", "requested", "x"},
		{"merge patch, not proved", http.MethodPatch, merge, false, `{"spec":{"groups":["zz-group-asked"]}}`, 200, answered, now, "", "result", accountNotSaid},
		{"merge patch of another field, as the portal's Disable sends it", http.MethodPatch, merge, false, accountPortalPatch("", `"disabled":true`), 200,
			accountJSONOf(`,"uid":"u1","resourceVersion":"8","generation":4`, "held"), held, held, "result", ""},
		{"merge patch of the groups, as the portal sends it", http.MethodPatch, merge, false, accountPortalPatch("", `"groups":["zz-group-asked"]`), 200, answered, now, "", "result", accountNotSaid},
		{"the same, naming the version", http.MethodPatch, merge, false, accountPortalPatch(`,"resourceVersion":"7"`, `"groups":["zz-group-asked"]`), 200, answered, now, held, "result", ""},
		{"the same, the version only in the metadata that does not count", http.MethodPatch, merge, false,
			`{"metadata":{"resourceVersion":"7"},` + accountPortalPatch("", `"groups":["zz-group-asked"]`)[1:], 200, answered, now, "", "result", accountNotSaid},
		{"apply that created", http.MethodPatch, "application/apply-patch+yaml", false, named, 201, answered, now, "", "result", ""},
		{"delete", http.MethodDelete, "", false, "", 200, gone, held, "", "cached", ""},
		{"delete, refused", http.MethodDelete, "", false, "", 403, refused, held, "", "cached", "x"},
		{"delete, not there", http.MethodDelete, "", false, "", 404, refused, "", "", "", "x"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Setenv("CLIENT_MAX_RETRIES", "0")
			log, tracer, outputs := captureOutputs(t)
			serve := func() (int, string, int) {
				api, ep := newFakeAPI443(t)
				api.respond(c.code, c.answer)
				audit.SetAccountReader(func(_ context.Context, version, namespace, name string) *audit.AccountCopy {
					if version != "v1alpha1" || namespace != "team-a" || name != "one" {
						return nil
					}
					if len(api.requests()) > 0 { // the write is in the copy already
						return &audit.AccountCopy{UID: "u1", ResourceVersion: "8", Generation: 4, Groups: []string{"zz-group-late"}}
					}
					return &audit.AccountCopy{UID: "u1", ResourceVersion: "7", Generation: 3, Groups: []string{"zz-group-held"}}
				})
				t.Cleanup(func() { audit.SetAccountReader(nil) })
				h, target := Call().(*callHandler), "/call?"
				if c.dryRun {
					h, target = CallDryRun().(*callHandler), "/call/dry-run?"
				}
				h.verbose = true // the wire dump is on
				var body io.Reader = http.NoBody
				if c.body != "" {
					body = strings.NewReader(c.body)
				}
				req := withCaller443(httptest.NewRequest(c.method, target+accountQuery, body), ep)
				req.Header.Set("Content-Type", c.contentType)
				ctx, span := tracer.Start(req.Context(), "server", trace.WithSpanKind(trace.SpanKindServer))
				defer span.End()
				w := httptest.NewRecorder()
				audit.Middleware()(h).ServeHTTP(w, req.WithContext(xcontext.BuildContext(ctx, xcontext.WithLogger(log))))
				return w.Code, w.Body.String(), len(api.requests())
			}
			audit.SetDefault(nil)
			code, answer, _ := serve() // no record is written
			rec := recorder957(t)
			gotCode, gotAnswer, sent := serve()
			if gotCode != code || gotAnswer != answer {
				t.Errorf("RED: the caller got %d %s, without a record %d %s", gotCode, gotAnswer, code, answer)
			}
			if sent != 1 {
				t.Errorf("RED: %d requests reached the API server, want the write alone", sent)
			}
			conform(t, rec)
			r := oneRecord1298(t, rec)
			for k, want := range map[string]string{
				"krateo.audit.account.groups":        c.groups,
				"krateo.audit.account.groups_before": c.before,
				"krateo.audit.access.basis":          c.basis,
			} {
				if r.attrs[k] != want {
					t.Errorf("RED: %s = %q, want %q", k, r.attrs[k], want)
				}
			}
			if c.says != "x" && r.body != c.says {
				t.Errorf("RED: the body is %q, want %q", r.body, c.says)
			}
			if strings.Contains(r.body, accountNotSaid) != (c.says == accountNotSaid) {
				t.Errorf("RED: the body is %q", r.body)
			}
			if marked := strings.Contains(","+r.attrs["krateo.audit.incomplete"]+",", ",account_groups,"); marked != (c.groups == "") {
				t.Errorf("RED: krateo.audit.incomplete = %q", r.attrs["krateo.audit.incomplete"])
			}
			for k, v := range r.attrs {
				if strings.Contains(v, accountPlanted) {
					t.Errorf("RED: %s says something of the password: %q", k, v)
				}
			}
			if strings.Contains(r.body, accountPlanted) {
				t.Errorf("RED: the body says something of the password: %q", r.body)
			}
			for _, s := range []string{accountPlanted, "zz-group-"} {
				if out := outputs(); strings.Contains(out, s) {
					t.Errorf("RED: %q reached a log line or a span:\n%s", s, out)
				}
			}
		})
	}
}

// The API server made a change and its answer was lost. snowplow does not send a write
// again, so the record of the first says what was asked for. A person, or a client, sends
// the same again: its record has the groups before only when they are proved, whether the
// copy has the first change by then or not.
func TestCall_AnAccountWriteRepeatedAfterALostAnswer(t *testing.T) {
	const asked, held = `["zz-group-asked"]`, `["zz-group-held"]`
	disable := accountPortalPatch("", `"disabled":true`)
	toAsked := accountPortalPatch("", `"groups":["zz-group-asked"]`)
	named := accountPortalPatch(`,"resourceVersion":"7"`, `"groups":["zz-group-asked"]`)
	for _, c := range []struct {
		name, body            string
		late                  bool // the copy still is from before the first
		first                 string
		code                  int
		groups, before, basis string
		says                  string
	}{
		{"another field, the copy is late", disable, true, "", 200, held, held, "result", ""},
		{"another field", disable, false, "", 200, held, held, "result", ""},
		{"the groups, the copy is late", toAsked, true, asked, 200, asked, "", "result", accountNotSaid},
		{"the groups", toAsked, false, asked, 200, asked, asked, "result", ""},
		{"the groups, naming the version, the copy is late", named, true, asked, 409, asked, "", "requested", "x"},
		{"the groups, naming the version", named, false, asked, 409, asked, "", "requested", "x"},
	} {
		t.Run(c.name, func(t *testing.T) {
			prev := xenv.TestMode()
			xenv.SetTestMode(true)
			t.Cleanup(func() { xenv.SetTestMode(prev) })
			var mu sync.Mutex
			start := audit.AccountCopy{UID: "u1", ResourceVersion: "7", Generation: 3, Groups: []string{"zz-group-held"}}
			stored, group, disabled, sent := start, "held", false, 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var patch struct {
					Metadata struct {
						ResourceVersion string `json:"resourceVersion"`
					} `json:"metadata"`
					Spec struct {
						Groups   []string `json:"groups"`
						Disabled bool     `json:"disabled"`
					} `json:"spec"`
				}
				mu.Lock()
				defer mu.Unlock()
				sent++
				if err := json.NewDecoder(r.Body).Decode(&patch); err != nil || r.Method != http.MethodPatch {
					t.Errorf("SETUP: %s: %v", r.Method, err)
				}
				w.Header().Set("Content-Type", "application/json")
				if v := patch.Metadata.ResourceVersion; v != "" && v != stored.ResourceVersion {
					w.WriteHeader(http.StatusConflict)
					_, _ = io.WriteString(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Conflict","code":409}`)
					return
				}
				if patch.Spec.Groups != nil && group != "asked" || patch.Spec.Disabled && !disabled {
					if patch.Spec.Groups != nil {
						group = "asked"
					}
					disabled = disabled || patch.Spec.Disabled
					stored = audit.AccountCopy{UID: "u1", ResourceVersion: "8", Generation: 4, Groups: []string{"zz-group-" + group}}
				}
				if sent == 1 {
					panic(http.ErrAbortHandler) // the change is made, and the connection ends without an answer
				}
				_, _ = io.WriteString(w, accountJSONOf(fmt.Sprintf(`,"uid":"u1","resourceVersion":%q,"generation":%d`, stored.ResourceVersion, stored.Generation), group))
			}))
			t.Cleanup(srv.Close)
			audit.SetAccountReader(func(context.Context, string, string, string) *audit.AccountCopy {
				mu.Lock()
				defer mu.Unlock()
				copied := stored
				if c.late {
					copied = start
				}
				return &copied
			})
			t.Cleanup(func() { audit.SetAccountReader(nil) })
			send := func(n int) recorded1298 {
				rec := recorder957(t)
				req := withCaller443(httptest.NewRequest(http.MethodPatch, "/call?"+accountQuery, strings.NewReader(c.body)), endpoints.Endpoint{ServerURL: srv.URL})
				req.Header.Set("Content-Type", "application/merge-patch+json")
				audit.Middleware()(Call()).ServeHTTP(httptest.NewRecorder(), req)
				conform(t, rec)
				mu.Lock()
				defer mu.Unlock()
				if sent != n {
					t.Errorf("RED: %d writes reached the API server, want %d", sent, n)
				}
				return oneRecord1298(t, rec)
			}
			check := func(which string, r recorded1298, want map[string]string) {
				for k, v := range want {
					if r.attrs[k] != v {
						t.Errorf("RED: the %s record: %s = %q, want %q", which, k, r.attrs[k], v)
					}
				}
			}
			first := send(1)
			basis := "requested"
			if c.first == "" {
				basis = "" // the patch does not mention the groups
			}
			check("first", first, map[string]string{"outcome": "failure", "http.response.status_code": "", "krateo.audit.account.groups": c.first,
				"krateo.audit.account.groups_before": "", "krateo.audit.access.basis": basis})
			outcome := "success"
			if c.code >= 300 {
				outcome = "failure"
			}
			second := send(2)
			check("second", second, map[string]string{"outcome": outcome, "http.response.status_code": fmt.Sprint(c.code), "krateo.audit.account.groups": c.groups,
				"krateo.audit.account.groups_before": c.before, "krateo.audit.access.basis": c.basis})
			if c.says != "x" && second.body != c.says {
				t.Errorf("RED: the second record's body is %q, want %q", second.body, c.says)
			}
			for _, r := range []recorded1298{first, second} {
				if strings.Contains(r.body, accountNotSaid) != (c.says == accountNotSaid && r.attrs["outcome"] == "success") {
					t.Errorf("RED: the body is %q", r.body)
				}
			}
		})
	}
}
