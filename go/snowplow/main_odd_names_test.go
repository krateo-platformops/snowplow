//go:build !(js && wasm)

package main

// main_odd_names_test.go — a name that Kubernetes can't take is a 400, at every
// address that takes a name or a namespace.
//
// The requests go through the route table that main mounts and the handler that
// the pod serves (noStoreServerOn). The rule is Kubernetes' own
// (content.IsPathSegmentName): not "." or "..", no "/" and no "%".
//
//   - EveryAddress: each address and verb, for a kind in memory, one that isn't
//     and one without a resolver, as somebody who may read, somebody who may not
//     and somebody whose every question the apiserver answers with a 500: the same
//     400, which names the parameter and the reason. Nothing is sent, and no log
//     line and no metric has the value.
//   - GoodNamesGoOn: names that Kubernetes takes are asked for as before.
//   - ACreateTakesItsNameFromTheBody: the query's name of a create is not sent, so
//     it is not checked, as before.
//   - TheOtherParameters: no other parameter makes a 500, and a type that is none
//     isn't logged.

import (
	"encoding/json"
	"expvar"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// oddMark is in every odd value that can hold it, and nowhere else.
const oddMark = "zq-odd"

var oddNames = []struct{ value, reason string }{
	{oddMark + "/b", "may not contain '/'"},
	{oddMark + "%b", "may not contain '%'"},
	{oddMark + "%2Fb", "may not contain '%'"},
	{"../" + oddMark + "%", "may not contain '/', may not contain '%'"},
	{".", "may not be '.'"},
	{"..", "may not be '..'"},
}

// goodNames are names that Kubernetes takes as one part of an address.
var goodNames = []string{"system:node", "a.b.c", "UPPER", "a:b", "a b", "a?b", "a#b", "ü", "...", "a..b", ".a"}

// oddAddress is one way to name an object: param is the parameter that the test
// fills in, query has the others.
type oddAddress struct {
	method, path, body, param string
	query                     url.Values
}

func (a oddAddress) String() string {
	return a.method + " " + a.path + " " + a.query.Get("resource") + " " + a.param
}

func (a oddAddress) target(value string) string {
	q := url.Values{a.param: {value}}
	for k, v := range a.query {
		if k != a.param {
			q[k] = v
		}
	}
	return a.path + "?" + q.Encode()
}

// oddAddresses are all addresses that take a name or a namespace. A create's name
// is left out.
func oddAddresses() []oddAddress {
	var out []oddAddress
	for _, rt := range slices.Concat(noStoreRoutes, noStoreExports) {
		for _, kind := range []struct{ apiVersion, resource, namespace string }{
			{"templates.krateo.io/v1", "restactions", "pub"},           // in memory
			{"widgets.templates.krateo.io/v1beta1", "buttons", "s404"}, // not in memory
			{"v1", "configmaps", "s200"},                               // no resolver
		} {
			q := url.Values{"apiVersion": {kind.apiVersion}, "resource": {kind.resource}, "namespace": {kind.namespace}, "name": {"cm"}}
			if strings.HasPrefix(rt.path, "/export") {
				q.Set("format", "json")
				q.Set("page", "1")
				q.Set("perPage", "5")
			}
			out = append(out, oddAddress{rt.method, rt.path, rt.body, "namespace", q})
			if rt.method != http.MethodPost || rt.path == "/call/read" || rt.path == "/export" {
				out = append(out, oddAddress{rt.method, rt.path, rt.body, "name", q})
			}
		}
	}
	ra := url.Values{"apiRefName": {"ra"}, "apiRefNamespace": {"pub"}}
	return append(out,
		oddAddress{http.MethodGet, "/list", "", "ns", url.Values{"category": {"nostore"}}},
		oddAddress{http.MethodGet, "/rbac", "", "apiRefName", ra},
		oddAddress{http.MethodGet, "/rbac", "", "apiRefNamespace", ra})
}

// oddServer is the pod with its log in logs, at every level, and the paths that
// reached the apiserver in sent.
func oddServer(t *testing.T) (send func(user, method, target, body string) *httptest.ResponseRecorder, sent func() []string, logs func() string) {
	t.Helper()
	sink := &lines1184{}
	log := slog.New(buildLogHandler(false, slog.LevelDebug, sink))
	prev := slog.Default()
	slog.SetDefault(log)
	t.Cleanup(func() { slog.SetDefault(prev) })

	var mu sync.Mutex
	var paths []string
	serve := noStoreServerOn(t, newRequestChain(log), func(r *http.Request) {
		if strings.Contains(r.URL.Path, "/secrets/") {
			return // a person's own credentials, read at the sign-in
		}
		mu.Lock()
		defer mu.Unlock()
		paths = append(paths, r.Method+" "+r.URL.Path)
	})
	send = func(user, method, target, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		serve(rec, user, method, target, body)
		return rec
	}
	sent = func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(paths)
	}
	logs = func() string {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return sink.b.String()
	}
	return send, sent, logs
}

// oddNotLogged fails for the first log line, and for each metric, that has the mark.
func oddNotLogged(t *testing.T, logs string) {
	t.Helper()
	for _, line := range strings.Split(logs, "\n") {
		if strings.Contains(line, oddMark) {
			t.Errorf("RED: a log line has the value: %.600s", line)
			break
		}
	}
	expvar.Do(func(kv expvar.KeyValue) {
		if strings.Contains(kv.Value.String(), oddMark) {
			t.Errorf("RED: the metric %s has the value", kv.Key)
		}
	})
}

func TestOddNames_EveryAddress(t *testing.T) {
	send, sent, logs := oddServer(t)
	for _, a := range oddAddresses() {
		for _, odd := range oddNames {
			want := `invalid "` + a.param + `" query parameter: ` + odd.reason
			for _, user := range []string{noStoreReader, noStoreOther, noStoreBroken} {
				rec := send(user, a.method, a.target(odd.value), a.body)
				var st metav1.Status
				if err := json.Unmarshal(rec.Body.Bytes(), &st); err != nil {
					t.Errorf("RED: %s=%q as %s: answered %d, and it is no Status: %.300s", a, odd.value, user, rec.Code, rec.Body.String())
					continue
				}
				if rec.Code != http.StatusBadRequest || st.Kind != "Status" || st.Status != metav1.StatusFailure ||
					st.Code != http.StatusBadRequest || st.Reason != metav1.StatusReasonBadRequest || st.Message != want {
					t.Errorf("RED: %s=%q as %s: answered %d %s %q, want 400 BadRequest %q", a, odd.value, user, rec.Code, st.Reason, st.Message, want)
				}
				if strings.Contains(rec.Body.String(), oddMark) {
					t.Errorf("RED: %s as %s: the answer has the value: %.300s", a, user, rec.Body.String())
				}
			}
		}
	}
	if got := sent(); len(got) != 0 {
		t.Errorf("RED: %d requests reached the apiserver, the first is %s", len(got), got[0])
	}
	if cache.Global().IsRegistered(schema.GroupVersionResource{Group: "widgets.templates.krateo.io", Version: "v1beta1", Resource: "buttons"}) {
		t.Error("RED: a refused request made snowplow watch the type")
	}
	oddNotLogged(t, logs())
}

func TestOddNames_GoodNamesGoOn(t *testing.T) {
	send, _, _ := oddServer(t)
	for _, a := range oddAddresses() {
		want := http.StatusNotFound // there is no such object, or no such namespace
		switch {
		case a.query.Get("resource") == "buttons":
			continue // the answer for a kind that gets into memory on the way depends on the moment
		case a.path == "/list":
			want = http.StatusOK // an empty list
		case a.query.Get("resource") == "configmaps" && a.param == "name":
			want = http.StatusOK // s200 has every object
		}
		for _, name := range goodNames {
			if rec := send(noStoreReader, a.method, a.target(name), a.body); rec.Code != want {
				t.Errorf("RED: %s=%q: answered %d, want %d: %.300s", a, name, rec.Code, want, rec.Body.String())
			}
		}
	}
}

func TestOddNames_ACreateTakesItsNameFromTheBody(t *testing.T) {
	send, sent, _ := oddServer(t)
	for _, path := range []string{"/call", "/call/dry-run"} {
		rec := send(noStoreReader, http.MethodPost, path+"?apiVersion=v1&resource=configmaps&namespace=s200&name="+url.QueryEscape(oddMark+"/b"), noStoreObject)
		if rec.Code != http.StatusOK {
			t.Errorf("RED: POST %s: answered %d, want 200: %.300s", path, rec.Code, rec.Body.String())
		}
	}
	const create = "POST /api/v1/namespaces/s200/configmaps"
	if got := sent(); !slices.Equal(got, []string{create, create}) {
		t.Errorf("RED: the apiserver got %v, want the two creates", got)
	}
}

func TestOddNames_TheOtherParameters(t *testing.T) {
	send, _, logs := oddServer(t)
	const (
		cm     = "apiVersion=v1&resource=configmaps&namespace=s200&name=cm"
		ra     = "apiVersion=templates.krateo.io/v1&resource=restactions&namespace=pub&name=ra"
		object = "&namespace=pub&name=ra"
	)
	for _, c := range []struct {
		target string
		want   int
	}{
		{"/call?apiVersion=v1&resource=" + oddMark + "%2Fb" + object, 400},
		{"/call?apiVersion=widgets.templates.krateo.io/v1beta1&resource=" + oddMark + "%25b" + object, 400},
		{"/call?resource=" + oddMark + "%2Fb" + object, 400},
		{"/call?apiVersion=" + oddMark + "/v1/x&resource=configmaps" + object, 400},
		{"/call?apiVersion=" + oddMark + "%25/v1&resource=configmaps" + object, 400},
		{"/call?" + cm + "&subresource=" + oddMark + "%2Fb", 400},
		{"/call?" + ra + "&subresource=" + oddMark + "%25b", 400},
		{"/call?" + cm + "&page=abc", 400},
		{"/call?" + cm + "&perPage=abc", 400},
		{"/call?" + ra + "&page=abc", 200}, // not a number: no page, as before
		{"/call?" + ra + "&page=3&perPage=9223372036854775807", 200},
		{"/call?" + ra + "&extras=abc", 400},
		{"/call?" + ra + "&extras=null", 200},
		{"/call?" + cm + "&labelSelector=%25&fieldSelector=%2F", 200}, // /call has no selectors
		{"/rbac?apiRefNamespace=pub&apiRefName=ra&extras=abc", 400},
	} {
		if rec := send(noStoreReader, http.MethodGet, c.target, ""); rec.Code != c.want {
			t.Errorf("RED: GET %s: answered %d, want %d: %.300s", c.target, rec.Code, c.want, rec.Body.String())
		}
	}
	oddNotLogged(t, logs())
}
