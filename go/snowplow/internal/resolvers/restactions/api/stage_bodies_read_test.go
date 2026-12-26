package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
	rbacv1 "k8s.io/api/rbac/v1"
)

// The one record of items that were not sent reads no more of their bodies than one
// request may have, and none of the others once the client has left: whether they were
// dry runs is then not known. The object is known all the same.
func TestStage_BodiesReadForOneRecord(t *testing.T) {
	audit.SetBindingReader(func(context.Context, string, string, string) *audit.BindingCopy {
		return &audit.BindingCopy{UID: "u1", RoleRef: rbacv1.RoleRef{Kind: "ClusterRole", Name: "role-a"}, Subjects: []rbacv1.Subject{{Kind: "Group", Name: "held"}}}
	})
	t.Cleanup(func() { audit.SetBindingReader(nil) })
	const binding = grantsPath + "/grant"
	const eviction = "/api/v1/namespaces/team-a/pods/one/eviction"
	options := func(size int) string {
		b := `{"dryRun":["All"],"x":""}`
		return b[:len(b)-2] + strings.Repeat("x", size-len(b)) + b[len(b)-2:]
	}
	for _, c := range []struct {
		name, method, path, body string
		n                        int
		left                     bool
		dryRun                   string // "" is not known
	}{
		{"as many as fit", http.MethodDelete, binding, options(yamlbody.MaxBytes / 4), 4, false, "true"},
		{"one more", http.MethodDelete, binding, options(yamlbody.MaxBytes / 4), 5, false, ""},
		{"one that is too long", http.MethodDelete, binding, options(yamlbody.MaxBytes + 1), 1, false, ""},
		{"the client has left", http.MethodDelete, binding, `{"dryRun":["All"]}`, 2, true, ""},
		{"the client has left, one item", http.MethodDelete, binding, `{"dryRun":["All"]}`, 1, true, "true"},
		{"the client has left, no body to read", http.MethodDelete, binding + "?dryRun=All", "", 2, true, "true"},
		{"the client has left, evictions", http.MethodPost, eviction, `{}`, 2, true, ""},
		{"the client has left, evictions without a body", http.MethodPost, eviction, "", 2, true, "false"},
		{"evictions, as many as fit", http.MethodPost, eviction, `{"deleteOptions":` + options(yamlbody.MaxBytes/4-20) + `}`, 4, false, "true"},
		{"evictions, more", http.MethodPost, eviction, `{"deleteOptions":` + options(yamlbody.MaxBytes/4) + `}`, 4, false, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			rec := records410(t)
			ctx, leave := context.WithCancel(requestCtx1251(t, httptest.NewRequest(http.MethodGet, "/call?name=demo", nil)))
			defer leave()
			if c.left {
				leave()
			}
			items := make([]httpcall.RequestOptions, c.n)
			for i := range items {
				items[i].Path = c.path
				if c.body != "" {
					items[i].Payload = ptr.To(c.body)
				}
			}
			r := &resolveRun{ctx: ctx, opts: ResolveOptions{RESTActionNamespace: raNS410, RESTActionName: "demo"}}
			r.auditStageRefusal(ctx, stageRefusal{apiCall: &templates.API{Name: "w", Verb: ptr.To(c.method)}, items: items, outcome: audit.OutcomeDenied, reason: audit.DenialWriteRefused})
			got := attrs410(rec)
			if len(got) != 1 {
				t.Fatalf("RED: %d records, want 1", len(got))
			}
			if dry := got[0]["krateo.audit.dry_run"]; dry != c.dryRun {
				t.Errorf("RED: dry_run %q, want %q", dry, c.dryRun)
			}
			if marked := strings.Contains(","+got[0]["krateo.audit.incomplete"]+",", ",dry_run,"); marked != (c.dryRun == "") {
				t.Errorf("RED: marked dry_run: %v, in %q", marked, got[0]["krateo.audit.incomplete"])
			}
			if got[0]["krateo.audit.object_ref.name"] == "" {
				t.Error("RED: the record does not name the object")
			}
		})
	}
}

// A body that is not read for the record is not copied either.
func TestStage_ABodyThatIsNotReadIsNotCopied(t *testing.T) {
	const n = 64
	items := make([]httpcall.RequestOptions, n)
	payload := strings.Repeat("x", 1<<20)
	for i := range items {
		items[i].Path, items[i].Payload = grantsPath+"/grant", &payload
	}
	rec := records410(t)
	ctx := requestCtx1251(t, httptest.NewRequest(http.MethodGet, "/call?name=demo", nil))
	r := &resolveRun{ctx: ctx, opts: ResolveOptions{RESTActionNamespace: raNS410, RESTActionName: "demo"}}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	r.auditStageRefusal(ctx, stageRefusal{apiCall: &templates.API{Name: "w", Verb: ptr.To(http.MethodDelete)}, items: items, outcome: audit.OutcomeDenied, reason: audit.DenialWriteRefused})
	runtime.ReadMemStats(&after)
	if got := (after.TotalAlloc - before.TotalAlloc) >> 20; got > n/2 {
		t.Errorf("RED: %d MiB allocated for the record of %d bodies of 1 MiB that are too long to be read", got, n)
	}
	if got := attrs410(rec); len(got) != 1 || !strings.Contains(got[0]["krateo.audit.incomplete"], "dry_run") {
		t.Errorf("RED: records %v, want one that is marked dry_run", got)
	}
}

// A panic while the copy from before a write is read does not stop the write.
func TestStage_APanicInTheCopyStopsNoWrite(t *testing.T) {
	api, writes := grantsAPI(t)
	env410(t, api.URL, api.URL)
	audit.SetBindingReader(func(context.Context, string, string, string) *audit.BindingCopy { panic("zz-value") })
	t.Cleanup(func() { audit.SetBindingReader(nil) })
	rec := records410(t)
	resolve410(requestCtx1251(t, httptest.NewRequest(http.MethodGet, "/call?name=demo", nil)), api.URL, grantStage(http.MethodDelete, grantsPath+"/grant", ""))
	if n := writes.Load(); n != 1 {
		t.Errorf("RED: %d writes reached the API server, want 1", n)
	}
	got := attrs410(rec)
	if len(got) != 1 || got[0]["outcome"] != audit.OutcomeSuccess || !strings.Contains(got[0]["krateo.audit.incomplete"], "access_recipients") {
		t.Errorf("RED: records %v, want one, successful, its recipients marked", got)
	}
}
