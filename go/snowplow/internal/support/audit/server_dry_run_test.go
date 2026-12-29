package audit

import (
	"net/http"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestServerDryRun(t *testing.T) {
	proto := func(o metav1.DeleteOptions) string {
		raw, err := o.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	options := func(size int) string {
		b := `{"dryRun":["All"],"x":""}`
		return b[:len(b)-2] + strings.Repeat("x", size-len(b)) + b[len(b)-2:]
	}
	del, collection := Event{HTTPMethod: http.MethodDelete, Verb: "delete"}, Event{HTTPMethod: http.MethodDelete, Verb: "deletecollection"}
	evict := Event{HTTPMethod: http.MethodPost, Resource: "pods", Subresource: "eviction"}
	for name, c := range map[string]struct {
		ev         Event
		query      bool
		media      string
		body       string
		dry, known bool
	}{
		"delete, no body":                         {del, true, "", "", true, true},
		"delete, empty options":                   {del, true, "", "{}", false, true},
		"delete, no value":                        {del, true, "", `{"dryRun":[]}`, false, true},
		"delete, another version":                 {del, false, "application/json; charset=utf-8", `{"apiVersion":"v1","kind":"DeleteOptions","dryRun":["All"]}`, true, true},
		"delete, a field in another case":         {del, false, "", `{"dryrun":["All"]}`, false, true},
		"delete, YAML":                            {del, false, "application/yaml", "dryRun: [All]", true, true},
		"delete, YAML that is not plain":          {del, true, "application/yaml", "dryRun: [&a All, *a]", false, false},
		"delete, YAML with a prefix for its tags": {del, true, "application/yaml", "%TAG !e! tag:x\n---\ndryRun: [All]\n", false, false},
		"delete, an anchor that nothing uses":     {del, false, "application/yaml", "dryRun: &a [All]", true, true},
		"delete, as long as it may be":            {del, false, "", options(yamlbody.MaxBytes), true, true},
		"delete, one byte longer":                 {del, false, "", options(yamlbody.MaxBytes + 1), false, false},
		"delete, 10,001 entries":                  {del, false, "", `{"dryRun":["All"` + strings.Repeat(`,"All"`, 10_001) + `]}`, false, false},
		"delete, YAML, one byte longer":           {del, false, "application/yaml", options(yamlbody.MaxBytes + 1), false, false},
		"eviction, one byte longer":               {evict, false, "", `{"deleteOptions":` + options(yamlbody.MaxBytes+1-len(`{"deleteOptions":}`)) + `}`, false, false},
		"update, longer: its body says nothing":   {Event{HTTPMethod: http.MethodPut}, true, "", options(yamlbody.MaxBytes + 1), true, true},
		"delete, not JSON":                        {del, true, "", "{", false, false},
		"delete, another object":                  {del, true, "", `{"apiVersion":"v1","kind":"Status"}`, false, false},
		"delete, a type the server refuses":       {del, true, "text/plain", "{}", false, false},
		"delete, protobuf without its envelope":   {del, true, "application/vnd.kubernetes.protobuf", proto(metav1.DeleteOptions{DryRun: []string{"All"}}), false, false},
		"collection":                              {collection, true, "", `{"propagationPolicy":"Orphan"}`, false, true},
		"update":                                  {Event{HTTPMethod: http.MethodPut}, false, "", `{"dryRun":["All"]}`, false, true},
		"patch, the query":                        {Event{HTTPMethod: http.MethodPatch}, true, "", `{}`, true, true},
		"eviction, the body":                      {evict, false, "", `{"deleteOptions":{"dryRun":["All"]}}`, true, true},
		"eviction, the query":                     {evict, true, "", `{"deleteOptions":{}}`, true, true},
		"eviction, neither":                       {evict, false, "", `{"metadata":{"name":"x"}}`, false, true},
		"eviction, not JSON":                      {evict, false, "", `{`, false, false},
	} {
		if dry, known := ServerDryRun(c.ev, c.query, c.media, []byte(c.body), false); dry != c.dry || known != c.known {
			t.Errorf("RED: %s: dry run %v, known %v, want %v and %v", name, dry, known, c.dry, c.known)
		}
	}
	// There is one that is not read: only what does not depend on it is known.
	for name, c := range map[string]struct {
		ev         Event
		query      bool
		dry, known bool
	}{
		"delete":              {del, true, false, false},
		"eviction":            {evict, false, false, false},
		"eviction, the query": {evict, true, true, true},
		"create":              {Event{HTTPMethod: http.MethodPost}, false, false, true},
	} {
		for _, media := range []string{"", "application/yaml"} { // no text is an object in YAML
			if dry, known := ServerDryRun(c.ev, c.query, media, nil, true); dry != c.dry || known != c.known {
				t.Errorf("RED: %s, %q, not read: dry run %v, known %v, want %v and %v", name, media, dry, known, c.dry, c.known)
			}
		}
	}
}
