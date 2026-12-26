package logging

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	krateoaudit "github.com/krateo-platformops/audit"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/support/audit"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	sdklog "go.opentelemetry.io/otel/sdk/log"
	collogs "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	logspb "go.opentelemetry.io/proto/otlp/logs/v1"
	"google.golang.org/protobuf/proto"
)

const collectorLimit = 8 << 20

// collector is an OTLP/HTTP endpoint that refuses a request above collectorLimit
// as a whole, as Krateo's collectors do: 400, counted after decompression.
type collector struct {
	*httptest.Server
	mu      sync.Mutex
	records []*logspb.LogRecord
	counts  []int // the records of each request it took
	bytes   []int // the size of each request it was sent
	refused int
	// answer, when set, may answer a request itself; false leaves it to the collector.
	answer func(w http.ResponseWriter, r *http.Request, raw []byte) bool
}

func newCollector(t *testing.T) *collector {
	t.Helper()
	c := unstartedCollector(t)
	c.Start()
	return c
}

func unstartedCollector(t *testing.T) *collector {
	t.Helper()
	c := &collector{}
	c.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in io.Reader = r.Body
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			in = gz
		}
		raw, err := io.ReadAll(in)
		if c.answer != nil && c.answer(w, r, raw) {
			return
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		c.bytes = append(c.bytes, len(raw))
		if len(raw) > collectorLimit {
			c.refused++
			http.Error(w, "http: request body too large", http.StatusBadRequest)
			return
		}
		var req collogs.ExportLogsServiceRequest
		if err == nil {
			err = proto.Unmarshal(raw, &req)
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		n := len(c.records)
		for _, rl := range req.GetResourceLogs() {
			for _, sl := range rl.GetScopeLogs() {
				c.records = append(c.records, sl.GetLogRecords()...)
			}
		}
		c.counts = append(c.counts, len(c.records)-n)
		w.Header().Set("Content-Type", "application/x-protobuf")
		out, _ := proto.Marshal(&collogs.ExportLogsServiceResponse{})
		_, _ = w.Write(out)
	}))
	t.Cleanup(c.Close)
	return c
}

// pipeline is what main builds: Setup's provider, sending to c.
func pipeline(t *testing.T, c *collector) (*sdklog.LoggerProvider, ShutdownFunc) {
	t.Helper()
	t.Setenv(EnvLogsEnabled, "true")
	t.Setenv(EnvOTLPEndpoint, c.URL)
	lp, shutdown, err := Setup(context.Background(), "")
	if err != nil || lp == nil {
		t.Fatalf("Setup: provider %v, error %v", lp, err)
	}
	return lp, shutdown
}

// holdFirst sends one record through lp and keeps c from answering it until the returned
// function is called. What is emitted before that waits in the queue, so what is in a
// request does not depend on the time. The exporter waits 10 seconds for an answer.
func holdFirst(t *testing.T, c *collector, lp *sdklog.LoggerProvider) (release func()) {
	t.Helper()
	seen, held := make(chan struct{}), make(chan struct{})
	release = sync.OnceFunc(func() { close(held) })
	t.Cleanup(release)
	first, next := sync.OnceFunc(func() { close(seen); <-held }), c.answer
	c.answer = func(w http.ResponseWriter, r *http.Request, raw []byte) bool {
		first()
		return next != nil && next(w, r, raw)
	}
	var r log.Record
	r.SetBody(attribute.StringValue("first"))
	lp.Logger("test").Emit(context.Background(), r)
	select {
	case <-seen:
	case <-time.After(time.Minute):
		t.Fatal("SETUP: the first record was not sent")
	}
	return release
}

// auditedServer is an HTTP server as main's, with Go's limit for the request line
// and headers, that makes one audit record of each request.
func auditedServer(t *testing.T, lp *sdklog.LoggerProvider) *httptest.Server {
	t.Helper()
	e := audit.New(lp.Logger(audit.Scope))
	srv := httptest.NewServer(audit.Middleware()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		ctx := xcontext.BuildContext(r.Context(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: "alice", Groups: []string{"devs"}, Principal: jwtutil.PrincipalHuman}))
		e.Emit(ctx, audit.Event{Action: "call", HTTPMethod: http.MethodPost, Verb: "create", Version: "v1", Resource: "configmaps",
			ObjectName: r.URL.Query().Get("name"), Outcome: audit.OutcomeSuccess, StatusCode: http.StatusCreated, Message: "done"})
	})))
	t.Cleanup(srv.Close)
	return srv
}

func post(t *testing.T, srv *httptest.Server, uri string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, srv.URL+uri, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("the server answered %d to a request of %d bytes, so it made no record", resp.StatusCode, len(uri))
	}
}

func attr(r *logspb.LogRecord, key string) string {
	for _, kv := range r.GetAttributes() {
		if kv.GetKey() == key {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}

// list is the list of texts at key, and whether the record has the key.
func list(r *logspb.LogRecord, key string) (texts []string, has bool) {
	for _, kv := range r.GetAttributes() {
		if kv.GetKey() == key {
			for _, v := range kv.GetValue().GetArrayValue().GetValues() {
				texts = append(texts, v.GetStringValue())
			}
			return texts, true
		}
	}
	return nil, false
}

// number is the number at key, 0 when there is none.
func number(r *logspb.LogRecord, key string) int64 {
	for _, kv := range r.GetAttributes() {
		if kv.GetKey() == key {
			return kv.GetValue().GetIntValue()
		}
	}
	return 0
}

const (
	keyRolesCount  = "krateo.audit.user.roles_count"
	markerRolesCut = "roles_cut"
)

// isMarked says whether r names marker in krateo.audit.incomplete.
func isMarked(r *logspb.LogRecord, marker string) bool {
	return slices.Contains(strings.Split(attr(r, krateoaudit.KeyIncomplete), ","), marker)
}

func names(records []*logspb.LogRecord) []string {
	var out []string
	for _, r := range records {
		out = append(out, attr(r, "krateo.audit.object_ref.name"))
	}
	return out
}

// uriOf is a write's URI of n bytes that names the object name.
func uriOf(name string, n int) string {
	u := "/call?name=" + name + "&note="
	return u + strings.Repeat("x", max(0, n-len(u)))
}

// 60 ordinary writes and ten with a long URL: nine as long as a client inside the
// cluster can send, one as long as the gateway lets through; and a name of
// characters of four bytes. All arrive once, in order; the long values are cut and
// the record says so.
func TestExportSize_WritesWithLongURLs(t *testing.T) {
	const inCluster, throughGateway = 1_000_000, 65_500
	c := newCollector(t)
	lp, shutdown := pipeline(t, c)
	srv := auditedServer(t, lp)

	uris := map[string]string{} // object name: what was sent
	var sent []string
	send := func(name, uri string) {
		uris[name] = uri
		sent = append(sent, name)
		post(t, srv, uri)
	}
	for i := range 60 {
		if i%6 == 0 {
			n := inCluster
			if i == 0 {
				n = throughGateway
			}
			name := fmt.Sprintf("long-%02d", i)
			send(name, uriOf(name, n))
		}
		name := fmt.Sprintf("small-%02d", i)
		send(name, uriOf(name, 0))
	}
	emoji := "a" + strings.Repeat("😀", 1500) // 6001 bytes, 18 kB in the URL
	post(t, srv, "/call?name=a"+strings.Repeat("%F0%9F%98%80", 1500))
	sent = append(sent, emoji[:4093])
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: an export failed: %v", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if got := names(c.records); !slices.Equal(got, sent) {
		t.Fatalf("RED: %d records arrived, want the %d sent, once and in order (requests of %v bytes, %d refused)", len(got), len(sent), c.bytes, c.refused)
	}
	for i, r := range c.records {
		uri, body := attr(r, "krateo.request.uri"), r.GetBody().GetStringValue()
		for _, kv := range r.GetAttributes() {
			if s := kv.GetValue().GetStringValue(); len(s) > 4096 || !utf8.ValidString(s) {
				t.Errorf("RED: %s of record %d has %d bytes, valid UTF-8: %t", kv.GetKey(), i, len(s), utf8.ValidString(s))
			}
		}
		want, known := uris[sent[i]]
		text, name := isMarked(r, krateoaudit.MarkerValueLength), isMarked(r, krateoaudit.MarkerNameCut)
		switch {
		case !known: // the name of four-byte characters
			if !name {
				t.Errorf("RED: the record with the long name does not say so: %q", attr(r, krateoaudit.KeyIncomplete))
			}
		case len(want) > 4096:
			if uri != want[:4096] || !text || name {
				t.Errorf("RED: %s: the record has %d bytes of the URI and is marked %q, want the first 4096 of %d and value_length", sent[i], len(uri), attr(r, krateoaudit.KeyIncomplete), len(want))
			}
		case uri != want || text || name:
			t.Errorf("RED: %s: the record of an ordinary write changed: %q, marked %q", sent[i], uri, attr(r, krateoaudit.KeyIncomplete))
		}
		if body != "done" {
			t.Errorf("RED: record %d: the body is %q, want it as it was", i, body[:min(len(body), 200)])
		}
	}
}

// emitted is the one record of ev for the caller ui, on a request with a long URI, a long
// User-Agent and a long X-Forwarded-For, as the collector gets it.
func emitted(t *testing.T, ui jwtutil.UserInfo, ev audit.Event) *logspb.LogRecord {
	t.Helper()
	c := newCollector(t)
	lp, shutdown := pipeline(t, c)
	e := audit.New(lp.Logger(audit.Scope))
	req := httptest.NewRequest(http.MethodPost, "/call", nil)
	req.URL.RawQuery = strings.Repeat("x", 1_000_000)
	req.Header.Set("User-Agent", strings.Repeat("u", 100_000))
	req.Header.Set("X-Forwarded-For", strings.Repeat("::1,", 102_500))
	audit.Middleware()(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		e.Emit(xcontext.BuildContext(r.Context(), xcontext.WithUserInfo(ui)), ev)
	})).ServeHTTP(httptest.NewRecorder(), req)
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: an export failed: %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.records) != 1 {
		t.Fatalf("RED: %d records arrived, want 1", len(c.records))
	}
	return c.records[0]
}

func createConfigMap() audit.Event {
	return audit.Event{Action: "call", HTTPMethod: http.MethodPost, Verb: "create", Version: "v1", Resource: "configmaps", ObjectName: "cm",
		Outcome: audit.OutcomeSuccess, StatusCode: http.StatusCreated, Message: "done"}
}

// A write with every value a caller or a request can choose too long at once, and one
// whose caller is in 100,000 groups: each record arrives with at most 120,000 bytes, and
// is marked. Who, what, the target, the outcome and 32 addresses are as in any record.
func TestExportSize_ARecordWithEveryValueTooLong(t *testing.T) {
	long := "a" + strings.Repeat("😀", 2000)
	kept := long[:4093]
	groups := make([]string, 100_000)
	for i := range groups {
		groups[i] = fmt.Sprintf("group-%06d", i)
	}
	caller := jwtutil.UserInfo{Username: long, Groups: groups, Principal: jwtutil.PrincipalHuman}
	all := caller
	for range jwtutil.MaxActorDepth {
		all.Act = &jwtutil.Actor{Sub: long, Principal: jwtutil.PrincipalAgent, Act: all.Act}
	}
	caller.Username = "alice"
	object := createConfigMap()
	object.Group, object.Version, object.Resource, object.Subresource, object.Namespace, object.ObjectName, object.Message = long, long, long, long, long, long, long
	object.RESTActionName, object.RESTActionNamespace, object.RESTActionStage = long, long, long
	endpoint := audit.Event{Action: "restaction", HTTPMethod: http.MethodPost, Verb: "post", Outcome: audit.OutcomeSuccess, StatusCode: http.StatusOK,
		ServerAddress: long, URLPath: long, Message: long, RESTActionName: long, RESTActionNamespace: long, RESTActionStage: long}
	const name, text, ips = krateoaudit.MarkerNameCut, krateoaudit.MarkerValueLength, krateoaudit.MarkerSourceIPsCut
	// Of the target's other words a record keeps a beginning to know them by.
	parts := map[string][]string{"an object": {"k8s.namespace.name", "krateo.audit.object_ref.api_group", "krateo.audit.object_ref.resource"}}
	for what, c := range map[string]struct {
		ui    jwtutil.UserInfo
		ev    audit.Event
		least int // so that the values really are long
		marks []string
		want  map[string]string
	}{
		"an object": {all, object, 60_000, []string{name, text, ips, markerRolesCut}, map[string]string{"user.name": kept, "krateo.audit.on_behalf_of.user.name": kept, "krateo.action": "call", "krateo.audit.verb": "create",
			"krateo.audit.object_ref.name": kept, "krateo.audit.outcome": "success"}},
		"an endpoint": {all, endpoint, 40_000, []string{name, text, ips, markerRolesCut}, map[string]string{"user.name": kept, "krateo.audit.on_behalf_of.user.name": kept, "krateo.action": "restaction",
			"server.address": kept, "url.path": kept, "krateo.audit.outcome": "success"}},
		"100,000 groups": {caller, createConfigMap(), 0, []string{text, ips, markerRolesCut}, map[string]string{"user.name": "alice", "krateo.action": "call", "krateo.audit.verb": "create", "krateo.audit.object_ref.resource": "configmaps",
			"krateo.audit.object_ref.name": "cm", "krateo.audit.outcome": "success", "krateo.request.uri": ("/call?" + strings.Repeat("x", 4096))[:4096]}},
	} {
		r := emitted(t, c.ui, c.ev)
		n := proto.Size(r)
		t.Logf("MEASURED every value too long, %s: %d bytes", what, n)
		if n > krateoaudit.MaxRecordBytes || n < c.least {
			t.Errorf("RED: %s: the record has %d bytes, want at most %d and at least %d", what, n, krateoaudit.MaxRecordBytes, c.least)
		}
		for k, v := range c.want {
			if s := attr(r, k); s != v {
				t.Errorf("RED: %s: %s has %d bytes, want the %d a record always keeps", what, k, len(s), len(v))
			}
		}
		for _, k := range parts[what] {
			if s := attr(r, k); len(s) < 253 || !strings.HasPrefix(long, s) {
				t.Errorf("RED: %s: %s has %d bytes, want a beginning to know it by", what, k, len(s))
			}
		}
		if got, _ := list(r, krateoaudit.KeyUserRoles); len(got) == 0 || number(r, keyRolesCount) != 100_000 {
			t.Errorf("RED: %s: %d groups and the count %d, want some of the 100,000 and their number", what, len(got), number(r, keyRolesCount))
		}
		for _, m := range []string{name, text, ips, markerRolesCut} {
			if isMarked(r, m) != slices.Contains(c.marks, m) {
				t.Errorf("RED: %s: the record is marked %q, want %v of the size marks", what, attr(r, krateoaudit.KeyIncomplete), c.marks)
			}
		}
		if got, _ := list(r, krateoaudit.KeySourceIPs); len(got) != 32 {
			t.Errorf("RED: %s: %d source addresses, want 32", what, len(got))
		}
		if chain, has := list(r, krateoaudit.KeyDelegation); has != (c.ui.Act != nil) || has && len(chain) != jwtutil.MaxActorDepth+1 {
			t.Errorf("RED: %s: %d names in the delegation, want %d", what, len(chain), jwtutil.MaxActorDepth+1)
		}
		for _, kv := range r.GetAttributes() {
			s := kv.GetValue().GetStringValue()
			if !utf8.ValidString(s) {
				t.Errorf("RED: %s: %s ends inside a character", what, kv.GetKey())
			}
			if spec, ok := krateoaudit.LookupKey(kv.GetKey()); ok && spec.ReplacedBy != "" && s != attr(r, spec.ReplacedBy) {
				t.Errorf("RED: %s: %s and %s are no longer equal", what, spec.Name, spec.ReplacedBy)
			}
		}
	}
}

// Every text field of the Event too long at once, also those snowplow never sets, with a
// caller and a request as long: the record has at most 120,000 bytes, says who, what, the
// target, the outcome and 32 addresses, and is marked.
func TestExportSize_ARecordWithEveryFieldTooLong(t *testing.T) {
	long := "a" + strings.Repeat("😀", 2000)
	kept := long[:4093]
	ev := audit.Event{Outcome: audit.OutcomeSuccess}
	for f, v := 0, reflect.ValueOf(&ev).Elem(); f < v.NumField(); f++ {
		if p, ok := v.Field(f).Addr().Interface().(*string); ok && v.Type().Field(f).Name != "Outcome" {
			*p = long
		}
	}
	ev.ImpersonatedRoles = slices.Repeat([]string{long}, 50)
	ui := jwtutil.UserInfo{Username: long, Groups: slices.Repeat([]string{"a"}, 100_000), Principal: jwtutil.PrincipalHuman}
	for range jwtutil.MaxActorDepth {
		ui.Act = &jwtutil.Actor{Sub: long, Principal: jwtutil.PrincipalAgent, Act: ui.Act}
	}
	r := emitted(t, ui, ev)
	n := proto.Size(r)
	t.Logf("MEASURED every field too long: %d bytes", n)
	if n > 120_000 || n < 50_000 {
		t.Errorf("RED: the record has %d bytes, want at most 120000, and long values", n)
	}
	for _, k := range []string{"user.name", "krateo.audit.on_behalf_of.user.name", "krateo.audit.object_ref.name", "server.address", "url.path"} {
		if s := attr(r, k); s != kept {
			t.Errorf("RED: %s has %d bytes, want the %d a record always keeps", k, len(s), len(kept))
		}
	}
	for _, k := range []string{"krateo.action", "krateo.audit.verb", "k8s.namespace.name", "krateo.audit.object_ref.api_group", "krateo.audit.object_ref.resource"} {
		if s := attr(r, k); len(s) < 253 || !strings.HasPrefix(long, s) {
			t.Errorf("RED: %s has %d bytes, want a beginning to know it by", k, len(s))
		}
	}
	if s := attr(r, "krateo.audit.outcome"); s != "success" {
		t.Errorf("RED: the outcome is %.20q", s)
	}
	for _, m := range []string{krateoaudit.MarkerNameCut, krateoaudit.MarkerValueLength, krateoaudit.MarkerSourceIPsCut, markerRolesCut} {
		if !isMarked(r, m) {
			t.Errorf("RED: the record is marked %q, without %s", attr(r, krateoaudit.KeyIncomplete), m)
		}
	}
	if ips, _ := list(r, krateoaudit.KeySourceIPs); len(ips) != 32 {
		t.Errorf("RED: %d source addresses, want 32", len(ips))
	}
	if chain, _ := list(r, krateoaudit.KeyDelegation); len(chain) != jwtutil.MaxActorDepth+1 {
		t.Errorf("RED: %d names in the delegation, want %d", len(chain), jwtutil.MaxActorDepth+1)
	}
	for _, kv := range r.GetAttributes() {
		s := kv.GetValue().GetStringValue()
		if !utf8.ValidString(s) {
			t.Errorf("RED: %s ends inside a character", kv.GetKey())
		}
		if spec, ok := krateoaudit.LookupKey(kv.GetKey()); ok && spec.ReplacedBy != "" && s != attr(r, spec.ReplacedBy) {
			t.Errorf("RED: %s and %s are no longer equal", spec.Name, spec.ReplacedBy)
		}
	}
}

// Every name of a delegation is on the record, also one that is too long for its entry:
// that entry has the beginning of the name, and the record is marked name_cut.
func TestExport_ADelegationNameAbove512Bytes(t *testing.T) {
	person := strings.Repeat("名", 255) // 255 characters, as an identity provider allows: 765 bytes
	service := strings.Repeat("s", 506)
	ui := jwtutil.UserInfo{Username: person, Principal: jwtutil.PrincipalHuman,
		Act: &jwtutil.Actor{Sub: "agent-x", Principal: jwtutil.PrincipalAgent,
			Act: &jwtutil.Actor{Sub: service, Principal: jwtutil.PrincipalAgent,
				Act: &jwtutil.Actor{Sub: service + "s", Principal: jwtutil.PrincipalAgent}}}}
	r := emitted(t, ui, createConfigMap())
	want := []string{"agent:agent-x", "agent:" + service, "agent:" + service, "human:" + strings.Repeat("名", 168)}
	got, _ := list(r, krateoaudit.KeyDelegation)
	if !slices.Equal(got, want) {
		t.Errorf("RED: the delegation has %d entries %.60q, want %d: each name whole or its beginning", len(got), got, len(want))
	}
	if !isMarked(r, krateoaudit.MarkerNameCut) {
		t.Errorf("RED: two names are not whole, and the record is marked %q", attr(r, krateoaudit.KeyIncomplete))
	}
	for _, one := range got {
		if len(one) > krateoaudit.MaxAccessEntryBytes || !krateoaudit.ValidDelegationLink(one) {
			t.Errorf("RED: an entry of %d bytes, %.40q, is none of a delegation", len(one), one)
		}
	}
	if s := attr(r, krateoaudit.KeyOnBehalfOf); s != person {
		t.Errorf("RED: the person's name has %d bytes, want all %d", len(s), len(person))
	}
}

// Every group of a person is on their records, with no mark and no count. 120 groups are
// nothing unusual in a large company.
func TestExport_APersonIn120Groups(t *testing.T) {
	groups := make([]string, 120)
	for i := range groups {
		groups[i] = fmt.Sprintf("company:department-%03d:project-members", i)
	}
	r := emitted(t, jwtutil.UserInfo{Username: "alice", Groups: groups, Principal: jwtutil.PrincipalHuman}, createConfigMap())
	if got, _ := list(r, krateoaudit.KeyUserRoles); !slices.Equal(got, groups) {
		t.Errorf("RED: the record has %d of the person's %d groups", len(got), len(groups))
	}
	if n := number(r, keyRolesCount); n != 0 || isMarked(r, markerRolesCut) {
		t.Errorf("RED: the list is whole, and the record has the count %d and the marks %q", n, attr(r, krateoaudit.KeyIncomplete))
	}
}

// A batch above the limit as a whole, its records large by their number of values,
// is sent in as few parts as it takes. An audit record is never that large; the
// pipeline takes any record.
func TestExportSize_ABatchAboveTheLimitIsSentInParts(t *testing.T) {
	const entries = 250_000
	c := newCollector(t)
	lp, shutdown := pipeline(t, c)
	l := lp.Logger("test")
	list := slices.Repeat([]string{"::1"}, entries)
	release := holdFirst(t, c, lp)
	sent := []string{""} // the first record has no name
	for i := range 46 {
		var r log.Record
		name := fmt.Sprintf("small-%02d", i)
		if i%8 == 3 {
			name = fmt.Sprintf("list-%02d", i)
			r.AddAttributes(attribute.StringSlice("list", list))
		}
		sent = append(sent, name)
		r.AddAttributes(attribute.String("krateo.audit.object_ref.name", name))
		l.Emit(context.Background(), r)
	}
	release()
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: an export failed: %v", err)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if got := names(c.records); !slices.Equal(got, sent) {
		t.Fatalf("RED: %d records arrived, want the %d sent, once and in order (requests of %v bytes, %d refused)", len(got), len(sent), c.bytes, c.refused)
	}
	total := 0
	for _, n := range c.bytes {
		total += n
		if n > krateoaudit.QueueMaxRequestBytes {
			t.Errorf("RED: a request had %d bytes, want at most %d", n, krateoaudit.QueueMaxRequestBytes)
		}
	}
	if total <= collectorLimit {
		t.Fatalf("the records were %d bytes together, so one request could have held them all", total)
	}
	if len(c.bytes) != 3 {
		t.Errorf("RED: %d requests (%v bytes), want the first and 2", len(c.bytes), c.bytes)
	}
}

// Full requests of the largest records snowplow makes, whose lists have long entries: the
// queue counts a record's size without encoding it, and still no request passes what the
// collector takes.
func TestExportSize_FullRequestsOfLargeRecords(t *testing.T) {
	const records = 250
	c := newCollector(t)
	counts := metricsOf(t)
	lp, shutdown := pipeline(t, c)
	release := holdFirst(t, c, lp)
	long := func(s string) string { return s + strings.Repeat("n", krateoaudit.MaxValueBytes) }
	ui := jwtutil.UserInfo{Username: long("user"), Principal: jwtutil.PrincipalHuman}
	for i := range 400 {
		ui.Groups = append(ui.Groups, fmt.Sprintf("%04d", i)+strings.Repeat("g", 200))
	}
	for i := range jwtutil.MaxActorDepth {
		ui.Act = &jwtutil.Actor{Sub: long(fmt.Sprintf("act%d", i)), Principal: jwtutil.PrincipalAgent, Act: ui.Act}
	}
	e := audit.New(lp.Logger(audit.Scope))
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(ui))
	for i := range records {
		e.Emit(ctx, audit.Event{Action: "restaction", HTTPMethod: http.MethodPut, Verb: "update", Outcome: audit.OutcomeSuccess, StatusCode: http.StatusOK,
			Message: long("message"), Group: long("group"), Version: long("v"), Resource: long("resource"), Subresource: long("sub"), Namespace: long("ns"),
			ObjectName: fmt.Sprintf("object-%03d", i), RESTActionName: long("ra"), RESTActionNamespace: long("rans"), RESTActionStage: long("stage")})
	}
	release()
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: the end: %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	total := 0
	for _, n := range c.bytes {
		total += n
	}
	t.Logf("MEASURED %d large records: requests of %v bytes with %v records; the queue's limit is %d, the collector's %d", records, c.bytes, c.counts, krateoaudit.QueueMaxRequestBytes, collectorLimit)
	if total <= collectorLimit || len(c.bytes) < 3 {
		t.Fatalf("SETUP: %d bytes in %d requests: no request was full", total, len(c.bytes))
	}
	if slices.Max(c.bytes) > collectorLimit || c.refused != 0 {
		t.Errorf("RED: the largest request has %d bytes and %d were refused, want at most %d and none", slices.Max(c.bytes), c.refused, collectorLimit)
	}
	if len(c.records) != records+1 {
		t.Errorf("RED: %d records arrived, want %d", len(c.records), records+1)
	}
	if got := counts(); len(got) != 0 {
		t.Errorf("RED: %v were counted as not sent, want none", got)
	}
}

// A request has at most 512 records; 512 usual ones are one request.
func TestExportSize_HowManyRecordsARequestHolds(t *testing.T) {
	c := newCollector(t)
	lp, shutdown := pipeline(t, c)
	release := holdFirst(t, c, lp)
	for range 600 {
		var r log.Record
		r.SetBody(attribute.StringValue(strings.Repeat("x", 3000)))
		lp.Logger("test").Emit(context.Background(), r)
	}
	release()
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: an export failed: %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if want := []int{1, 512, 88}; !slices.Equal(c.counts, want) {
		t.Errorf("RED: requests of %v records, want %v", c.counts, want)
	}
}

// A record that is above the limit by itself is refused alone, and counted. The records
// before and after it arrive.
func TestExportSize_ARefusedRecordTakesNoOtherWithIt(t *testing.T) {
	c := newCollector(t)
	counts := metricsOf(t)
	lp, shutdown := pipeline(t, c)
	release := holdFirst(t, c, lp)
	for _, body := range []string{"1", "2", strings.Repeat("x", collectorLimit), "4", "5"} {
		var r log.Record
		r.SetBody(attribute.StringValue(body))
		lp.Logger("test").Emit(context.Background(), r)
	}
	release()
	if err := shutdown(context.Background()); err != nil {
		t.Errorf("RED: the end: %v", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	others, _ := split(t, c.records)
	if got, want := bodies(others), []string{"first", "1", "2", "4", "5"}; !slices.Equal(got, want) || c.refused != 1 {
		t.Errorf("RED: %d records arrived and %d requests were refused, want first, 1, 2, 4 and 5, and one refusal", len(got), c.refused)
	}
	if got := counts(); !maps.Equal(got, map[string]int64{"too_large": 1}) {
		t.Errorf("RED: counted as not sent: %v, want the one as too_large", got)
	}
}
