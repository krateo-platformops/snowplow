//go:build !(js && wasm)

package main

// main_openapi_document_only_test.go: snowplow serves the OpenAPI document only,
// without the page.
//
//   - TheAnswers: /swagger/doc.json is the generated document, with the headers it
//     always had; every other path under /swagger/ is 404; without a sign-in all of
//     them get the same 401, so it does not say which one is there.
//   - TheProgram: the server is built, and neither its packages nor its bytes have a
//     page in them. That the document is found in the same bytes is the control.
//   - GoesRed: a page in the packages, or in the bytes, is reported.

import (
	"bytes"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func TestOpenAPIDocumentOnly_TheAnswers(t *testing.T) {
	document, err := os.ReadFile(filepath.Join("docs", "swagger.json"))
	if err != nil {
		t.Fatal(err)
	}
	const (
		theDocument = "application/json; charset=utf-8"
		notThere    = `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"snowplow serves the OpenAPI document only, at /swagger/doc.json","reason":"NotFound","code":404}` + "\n"
	)
	send := noStoreServer(t)
	refused := send("", http.MethodGet, "/swagger/doc.json", "").Body.String()
	for _, c := range []struct {
		method, target    string
		code              int
		contentType, body string
	}{
		{http.MethodGet, "/swagger/doc.json", http.StatusOK, theDocument, string(document)},
		{http.MethodGet, "/swagger/doc.json?zq=1", http.StatusOK, theDocument, string(document)},
		{http.MethodHead, "/swagger/doc.json", http.StatusMethodNotAllowed, "text/plain; charset=utf-8", "Method not allowed\n"},
		{http.MethodGet, "/swagger/", http.StatusNotFound, "application/json", notThere},
		{http.MethodHead, "/swagger/", http.StatusNotFound, "application/json", notThere},
		{http.MethodGet, "/swagger/index.html", http.StatusNotFound, "application/json", notThere},
		{http.MethodGet, "/swagger/swagger-ui.css", http.StatusNotFound, "application/json", notThere},
		{http.MethodGet, "/swagger/swagger-ui-bundle.js", http.StatusNotFound, "application/json", notThere},
		{http.MethodGet, "/swagger/swagger.json", http.StatusNotFound, "application/json", notThere},
		{http.MethodGet, "/swagger/doc.json/", http.StatusNotFound, "application/json", notThere},
		{http.MethodGet, "/swagger/zq/doc.json", http.StatusNotFound, "application/json", notThere},
	} {
		at := c.method + " " + c.target
		in := send(noStoreOther, c.method, c.target, "")
		sent := in.Result().Header
		if in.Code != c.code || sent.Get("Content-Type") != c.contentType {
			t.Errorf("RED: %s is answered %d as %q, want %d as %q", at, in.Code, sent.Get("Content-Type"), c.code, c.contentType)
		}
		if got := in.Body.String(); got != c.body {
			t.Errorf("RED: %s: another body (%d bytes, want %d): %.200s", at, len(got), len(c.body), got)
		}
		if got := sent.Values("Cache-Control"); !slices.Equal(got, []string{"no-store"}) {
			t.Errorf("RED: %s: Cache-Control %q, want no-store", at, got)
		}
		out := send("", c.method, c.target, "")
		if out.Code != http.StatusUnauthorized || causeOf1334(out.Body.Bytes()) != "TokenMissing" || out.Body.String() != refused {
			t.Errorf("RED: %s without a sign-in: %d %.200s, want the 401 of the document: %.200s", at, out.Code, out.Body.String(), refused)
		}
	}
}

// openAPIPageGaps returns what of a page that shows an OpenAPI document is in a
// program: in deps, the packages it is built from, and in its bytes. The module
// that generates the document is for the tests only, so it is reported too.
func openAPIPageGaps(deps []string, program []byte) []string {
	var gaps []string
	for _, d := range deps {
		if strings.HasPrefix(d, "github.com/swaggo/") {
			gaps = append(gaps, "the package "+d)
		}
	}
	for _, text := range []string{"swagger-ui", "SwaggerUIBundle"} {
		if bytes.Contains(program, []byte(text)) {
			gaps = append(gaps, "the text "+text)
		}
	}
	return gaps
}

func TestOpenAPIDocumentOnly_TheProgram(t *testing.T) {
	document, err := os.ReadFile(filepath.Join("docs", "swagger.json"))
	if err != nil {
		t.Fatal(err)
	}
	deps := goList(t, runtime.GOOS, runtime.GOARCH, "-deps", ".")
	if !slices.Contains(deps, "github.com/krateo-platformops/snowplow/docs") {
		t.Fatalf("CONTROL: the document's package is not among the %d packages", len(deps))
	}
	bin := filepath.Join(t.TempDir(), "snowplow")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("SETUP: go build: %v\n%s", err, out)
	}
	program, err := os.ReadFile(bin)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(program, document) {
		t.Fatalf("CONTROL: the document is not in the %d bytes of the program, so a page would not be found either", len(program))
	}
	for _, gap := range openAPIPageGaps(deps, program) {
		t.Error("RED: the program contains " + gap)
	}
}

func TestOpenAPIDocumentOnly_GoesRed(t *testing.T) {
	for _, c := range []struct {
		deps    []string
		program string
		want    []string
	}{
		{[]string{"net/http", "github.com/krateo-platformops/snowplow/docs"}, `{"swagger": "2.0"}`, nil},
		{[]string{"net/http", "github.com/swaggo/files"}, "", []string{"the package github.com/swaggo/files"}},
		{nil, "\x00<div id=\"swagger-ui\"></div>\x00", []string{"the text swagger-ui"}},
		{nil, "\x00const ui = SwaggerUIBundle({\x00", []string{"the text SwaggerUIBundle"}},
	} {
		if got := openAPIPageGaps(c.deps, []byte(c.program)); !slices.Equal(got, c.want) {
			t.Errorf("RED: %q %q: reported %q, want %q", c.deps, c.program, got, c.want)
		}
	}
}
