//go:build !(js && wasm)

package main

// main_openapi_valid_test.go: the OpenAPI document snowplow serves is valid, and
// it is the generated docs/swagger.json that main_openapi_1831_test.go checks.
//
// It is held against the OpenAPI 2.0 schema, the one openapi-spec-validator uses,
// and against the rules a schema cannot say: every $ref leads somewhere, no
// parameter is there twice, and the parameters of an address are those it names.
// Arm I of main_openapi_1831_test.go checks the operation ids. Not checked: that a
// default value has the type of its parameter; the document has no default.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	openapispec "github.com/go-openapi/spec"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

var openAPIAddressParameter = regexp.MustCompile(`\{([^{}]+)\}`)

// openAPI20Schema is the schema of an OpenAPI 2.0 document.
func openAPI20Schema(t *testing.T) *jsonschema.Schema {
	t.Helper()
	raw, err := json.Marshal(openapispec.MustLoadSwagger20Schema())
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	const url = "http://swagger.io/v2/schema.json"
	c := jsonschema.NewCompiler()
	if err := c.AddResource(url, doc); err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	schema, err := c.Compile(url)
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	return schema
}

// openAPIDocumentGaps returns what makes the document raw invalid.
func openAPIDocumentGaps(t *testing.T, raw []byte) []string {
	t.Helper()
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return []string{"not JSON: " + err.Error()}
	}
	var gaps []string
	if err := openAPI20Schema(t).Validate(doc); err != nil {
		gaps = append(gaps, err.Error())
	}

	root, _ := doc.(map[string]any)
	definitions, _ := root["definitions"].(map[string]any)
	var refs func(at string, v any)
	refs = func(at string, v any) {
		switch v := v.(type) {
		case map[string]any:
			for k, c := range v {
				if ref, ok := c.(string); ok && k == "$ref" {
					name, local := strings.CutPrefix(ref, "#/definitions/")
					if _, known := definitions[name]; !local || !known {
						gaps = append(gaps, at+": "+ref+" leads nowhere")
					}
				}
				refs(at+"/"+k, c)
			}
		case []any:
			for i, c := range v {
				refs(fmt.Sprintf("%s/%d", at, i), c)
			}
		}
	}
	refs("", doc)

	paths, _ := root["paths"].(map[string]any)
	for path, item := range paths {
		operations, _ := item.(map[string]any)
		for method, o := range operations {
			operation, _ := o.(map[string]any)
			parameters, _ := operation["parameters"].([]any)
			at := strings.ToUpper(method) + " " + path
			times := map[string]int{}
			for _, p := range parameters {
				parameter, _ := p.(map[string]any)
				times[fmt.Sprintf("%v %v", parameter["in"], parameter["name"])]++
			}
			named := map[string]bool{}
			for _, m := range openAPIAddressParameter.FindAllStringSubmatch(path, -1) {
				named["path "+m[1]] = true
				if times["path "+m[1]] == 0 {
					gaps = append(gaps, at+": no parameter for {"+m[1]+"}")
				}
			}
			bodies := 0
			for p, n := range times {
				if n > 1 {
					gaps = append(gaps, fmt.Sprintf("%s: the parameter %s is there %d times", at, p, n))
				}
				if strings.HasPrefix(p, "path ") && !named[p] {
					gaps = append(gaps, at+": the address does not name the parameter "+p)
				}
				if strings.HasPrefix(p, "body ") {
					bodies += n
				}
			}
			if bodies > 1 {
				gaps = append(gaps, fmt.Sprintf("%s: %d bodies", at, bodies))
			}
		}
	}
	slices.Sort(gaps)
	return gaps
}

func TestOpenAPIValid_TheServedDocument(t *testing.T) {
	rec := noStoreServer(t)(noStoreOther, http.MethodGet, "/swagger/doc.json", "")
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "application/json") {
		t.Fatalf("RED: the document is answered %d as %q: %.200s", rec.Code, rec.Header().Get("Content-Type"), rec.Body.String())
	}
	for _, gap := range openAPIDocumentGaps(t, rec.Body.Bytes()) {
		t.Error("RED: the served document is not valid: " + gap)
	}
	generated, err := os.ReadFile(filepath.Join("docs", "swagger.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rec.Body.Bytes(), generated) {
		line, served, want := firstDifferentLine(rec.Body.Bytes(), generated)
		t.Errorf("RED: the served document is not docs/swagger.json; line %d:\n  served:    %s\n  generated: %s", line, served, want)
	}
}

func TestOpenAPIValid_GoesRed(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("docs", "swagger.json"))
	if err != nil {
		t.Fatal(err)
	}
	if gaps := openAPIDocumentGaps(t, raw); len(gaps) != 0 {
		t.Fatalf("PRECONDITION: docs/swagger.json is not valid: %q", gaps)
	}
	for _, c := range []struct{ what, old, new, want string }{
		{"an empty host", `"basePath": "/"`, `"host": "", "basePath": "/"`, `at '/host'`},
		{"an empty base path", `"basePath": "/"`, `"basePath": ""`, `at '/basePath'`},
		{"an unknown scheme", `"basePath": "/"`, `"schemes": ["gopher"], "basePath": "/"`, `at '/schemes/0'`},
		{"an answer without a description", `"description": "Bad Request",`, ``, `/get/responses/400'`},
		{"a field nobody knows", `"operationId": "names"`, `"zq": 1, "operationId": "names"`, `zq`},
		{"a reference that leads nowhere", `"#/definitions/response.Status"`, `"#/definitions/response.Gone"`, `#/definitions/response.Gone leads nowhere`},
		{"a parameter that is there twice", `"name": "kind"`, `"name": "apiVersion"`, `GET /api-info/names: the parameter query apiVersion is there 2 times`},
		{"an address without its parameter", `"/api-info/names": {`, `"/api-info/{zq}": {`, `GET /api-info/{zq}: no parameter for {zq}`},
		{"a parameter that is not in the address", `"in": "query"`, `"in": "path"`, `GET /api-info/names: the address does not name the parameter path apiVersion`},
	} {
		if !bytes.Contains(raw, []byte(c.old)) {
			t.Fatalf("SETUP: %s: docs/swagger.json has no %s", c.what, c.old)
		}
		gaps := openAPIDocumentGaps(t, bytes.Replace(raw, []byte(c.old), []byte(c.new), 1))
		if !strings.Contains(strings.Join(gaps, "\n"), c.want) {
			t.Errorf("RED: %s: reported %q, want %s", c.what, gaps, c.want)
		}
	}
}
