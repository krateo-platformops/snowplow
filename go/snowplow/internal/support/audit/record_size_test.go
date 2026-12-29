package audit

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/plumbing/jwtutil"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

func numbered[T any](n int, one func(i int) T) []T {
	out := make([]T, n)
	for i := range out {
		out[i] = one(i)
	}
	return out
}

// exportedSize is the size of the export request with the one record of ev, as
// the real exporter sends it, and the record.
func exportedSize(t *testing.T, ctx context.Context, ev Event) int64 {
	t.Helper()
	var size atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		in := io.Reader(r.Body)
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			in = gz
		}
		n, _ := io.Copy(io.Discard, in)
		size.Add(n)
	}))
	defer srv.Close()
	exp, err := otlploghttp.New(context.Background(), otlploghttp.WithEndpointURL(srv.URL+"/v1/logs"))
	if err != nil {
		t.Fatal(err)
	}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(exp)))
	New(lp.Logger(Scope)).Emit(ctx, ev)
	if err := lp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if size.Load() == 0 {
		t.Fatal("SETUP: nothing was exported")
	}
	return size.Load()
}

// A record stays below 120,000 bytes: with the fullest lists, the longest
// entries, the most entries, the shortest ones, and a name and a request of 4,096
// bytes; and when a request holds more than a list takes. A count above the entries
// and value_left_out say that a list ends early; access_list_entry, that one was too long
// for it.
func TestRecord_Size(t *testing.T) {
	const limit = 120_000
	const wide = "\U00020000" // 4 bytes in UTF-8
	asJSON := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	people := func(first, characters int) string {
		var all []map[string]string
		for i := range 60 {
			all = append(all, map[string]string{"kind": "User", "name": fmt.Sprintf("%04d", first+i) + strings.Repeat(wide, characters)})
		}
		return asJSON(all)
	}
	paths := func(first int) string {
		return asJSON([]map[string]any{{"verbs": []string{"get"}, "nonResourceURLs": numbered(300, func(i int) string {
			return "/" + fmt.Sprintf("%04d", first+i) + strings.Repeat(wide, 124)
		})}})
	}
	// 200 of these fill a list: the most entries it can have when it is full.
	many := func(first, length int) string {
		return asJSON([]map[string]any{{"verbs": []string{"get"}, "nonResourceURLs": numbered(200, func(i int) string {
			return "/" + fmt.Sprintf("%04d", first+i) + strings.Repeat("x", length-len("get url:/0000"))
		})}})
	}
	longVerb := asJSON([]map[string]any{{"verbs": []string{strings.Repeat("v", 12_000)}, "apiGroups": []string{""},
		"resources": numbered(200, func(i int) string { return fmt.Sprintf("r%d", i) })}})
	role := func(rules string) []byte {
		return []byte(`{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"Role","metadata":{"uid":"u1"},"rules":` + rules + `}`)
	}
	copyOf := func(rules string) *RoleCopy {
		c := &RoleCopy{UID: "u1"}
		if err := json.Unmarshal([]byte(rules), &c.Rules); err != nil {
			t.Fatal(err)
		}
		return c
	}
	before := rbCopy()
	if err := json.Unmarshal([]byte(people(5000, 125)), &before.Subjects); err != nil {
		t.Fatal(err)
	}
	const longRole = `"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"%s"}`
	for _, c := range []struct {
		name, resource, method, verb string
		code                         int
		write                        Write
		want                         map[string]string // of the record, lists as their length
		marked                       string
	}{
		{"the longest recipients, before and after, and the longest role name", "rolebindings", http.MethodPut, "update", 200,
			Write{Body: []byte(`{}`), Answer: rbObject("u1", fmt.Sprintf(longRole, strings.Repeat("r", 253))+`,"subjects":`+people(0, 125)), Before: before},
			map[string]string{"access.recipients": "50", "access.recipients_count": "60", "access.recipients_before": "50", "access.recipients_before_count": "60"}, markerValueLeftOut},
		{"the longest permissions, added and removed", "roles", http.MethodPut, "update", 200,
			Write{Body: []byte(`{}`), Answer: role(paths(0)), BeforeRole: copyOf(paths(5000))},
			map[string]string{"access.rules_added": "63", "access.rules_added_count": "300", "access.rules_removed": "63", "access.rules_removed_count": "300"}, markerValueLeftOut},
		{"the most permissions that fill both lists", "roles", http.MethodPut, "update", 200,
			Write{Body: []byte(`{}`), Answer: role(many(0, 157)), BeforeRole: copyOf(many(5000, 157))},
			map[string]string{"access.rules_added": "200", "access.rules_added_count": "200", "access.rules_removed": "200", "access.rules_removed_count": "200"}, ""},
		{"the shortest permissions, the most of them", "roles", http.MethodPut, "update", 200,
			Write{Body: []byte(`{}`), Answer: role(many(0, 13)), BeforeRole: copyOf(many(5000, 13))},
			map[string]string{"access.rules_added": "200", "access.rules_added_count": "200", "access.rules_removed": "200", "access.rules_removed_count": "200"}, ""},
		{"200 permissions with a verb of 12,000 letters, refused", "roles", http.MethodPost, "create", 403,
			Write{Body: role(longVerb)}, map[string]string{"access.rules_added": "0", "access.rules_added_count": "200"}, "access_list_entry"},
		{"60 recipients of 2,800 bytes, refused", "rolebindings", http.MethodPost, "create", 403,
			Write{Body: []byte(`{` + rbHead + `,` + rbRole + `,"subjects":` + people(0, 700) + `}`)},
			map[string]string{"access.recipients": "0", "access.recipients_count": "60"}, "access_list_entry"},
		{"a role name of 100,000 bytes, refused", "rolebindings", http.MethodPost, "create", 403,
			Write{Body: []byte(`{` + rbHead + `,` + fmt.Sprintf(longRole, strings.Repeat("r", 100_000)) + `,` + rbOne + `}`)},
			map[string]string{"access.recipients": "1"}, "access_role"},
	} {
		t.Run(c.name, func(t *testing.T) {
			outcome := OutcomeSuccess
			if c.code >= 400 {
				outcome = OutcomeFailure
			}
			ev := bindingEvent(c.method, c.verb, outcome, c.code)
			ev.Resource = c.resource
			ev.ObjectName = strings.Repeat("o", 4_096)
			req := httptest.NewRequest(http.MethodPost, "/call?name="+strings.Repeat("q", 4_096-len("/call?name=")), nil)
			ctx := WithWrite(withReceivedRequest(WithSessionID(userCtx(jwtutil.UserInfo{Username: "alice", Principal: jwtutil.PrincipalHuman}), "s-size"), req), c.write)
			size := exportedSize(t, ctx, ev)
			t.Logf("MEASURED record, %s: %d bytes", c.name, size)
			if size > limit {
				t.Errorf("RED: a record of %d bytes, want at most %d", size, limit)
			}
			attrs := attrMap1291(t, record1291(t, ctx, ev))
			for k, want := range c.want {
				v := attrs["krateo.audit."+k]
				got := v.Emit()
				if !strings.HasSuffix(k, "_count") {
					got = fmt.Sprint(len(v.AsStringSlice()))
				}
				if got != want {
					t.Errorf("RED: %s: %s, want %s", k, got, want)
				}
			}
			marks := strings.Split(attrs["krateo.audit.incomplete"].AsString(), ",")
			for _, m := range []string{"access_list_entry", "access_role", markerValueLeftOut} {
				if slices.Contains(marks, m) != (m == c.marked) {
					t.Errorf("RED: marked %v, want %q of these three", marks, c.marked)
				}
			}
		})
	}
}
