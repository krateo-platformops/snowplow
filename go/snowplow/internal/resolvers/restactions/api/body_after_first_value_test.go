//go:build unit
// +build unit

package api

import (
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"

	"github.com/krateo-platformops/plumbing/http/response"
)

// body_after_first_value_test.go — a 2xx body is used whole or not at all. The
// YAML library decodes the first document of its input and says nothing about
// the rest, so a body that goes on after its first value (one JSON object per
// line, an answer cut short with an error text behind it, several YAML
// documents) became a stage value that held only the first one: wrong data,
// reported as a success.

// bodyContentTypes are both ways into the conversion: a YAML content type, and
// the ones without it, where the body is tried as JSON first.
var bodyContentTypes = []string{"text/yaml", "application/x-yaml", "application/json", "application/x-ndjson", "text/plain", ""}

func TestBodyAfterFirstValue_IsAFailure(t *testing.T) {
	for _, body := range []struct{ name, text string }{
		{"one JSON object per line", "{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n"},
		{"one JSON array per line", "[1]\n[2]\n[3]\n"},
		{"a complete JSON object, then an error text", "{\"rows\":[1,2]}\n\nerror: the query ran out of time\n"},
		{"a complete JSON array, then an error text of several lines", "[1,2]\r\n__exception__\r\nabcdefgh\r\nCode: 159. Timeout exceeded: elapsed 1.0 seconds.\r\n"},
		{"two YAML documents", "id: 1\n---\nid: 2\n"},
		{"two YAML documents, the first one ended", "id: 1\n...\n---\nid: 2\n"},
		{"two YAML documents, the second one broken", "id: 1\n---\nid: [2,\n"},
		{"a third YAML document after an empty one", "id: 1\n---\n---\nid: 3\n"},
	} {
		for _, ct := range bodyContentTypes {
			t.Run(body.name+"/"+ct, func(t *testing.T) {
				st, out, _, _, err := fetchAgainst(t, http.StatusOK, ct, body.text, noAuth)
				if err != nil {
					t.Fatalf("a body that cannot be used is no go error (it would cut the resolve short): %v", err)
				}
				if st.Status != response.StatusFailure || out != nil {
					t.Fatalf("RED body: the stage succeeded with %s, and the rest of the body is lost without a word", out)
				}
				if st.Code != http.StatusUnprocessableEntity {
					t.Errorf("code %d, want 422 like every body that cannot be used", st.Code)
				}
				if !strings.Contains(st.Message, "after its first value") {
					t.Errorf("message %q does not say that the body goes on after its first value", st.Message)
				}
				for _, part := range []string{"exception", "ran out of time", "159"} {
					if strings.Contains(st.Message, part) {
						t.Errorf("message %q quotes the body", st.Message)
					}
				}
			})
		}
	}
}

// The same through a whole resolve, where the conversion is memoised by the
// body's bytes: the stage has an error and no value, on the first visit and on
// the next one, and the stage after it still runs.
func TestBodyAfterFirstValue_AStageOfAResolve(t *testing.T) {
	ac6FailFast(t)
	f := newAC6Fixture(t, http.StatusOK, "application/x-ndjson", "{\"id\":\"resolve-1\"}\n{\"id\":\"resolve-2\"}\n")
	for visit := 1; visit <= 2; visit++ {
		dict := runAC6Resolve(f, []*templates.API{badStage(true), goodDownstream()})
		if v, ok := dict["bad"]; ok {
			t.Fatalf("RED body: visit %d: the stage's value is %v, want none: the second row is lost", visit, v)
		}
		l, _ := dict["badErr"].([]any)
		if len(l) != 1 {
			t.Fatalf("visit %d: errorKey = %v, want one Status", visit, dict["badErr"])
		}
		if m, _ := l[0].(map[string]any); statusCodeOf(m["code"]) != http.StatusUnprocessableEntity {
			t.Errorf("visit %d: errorKey = %v, want code 422", visit, l[0])
		}
		if _, ok := dict["good"]; !ok {
			t.Errorf("visit %d: the stage after it did not run", visit)
		}
	}
}

// The library decodes the first document, so a value behind an empty one is lost.
// Such a body never succeeded (its value was null); now the message says why.
func TestBodyAfterFirstValue_AnEmptyDocumentFirst(t *testing.T) {
	for _, text := range []string{"null\n---\nid: 1\n", "---\n---\nid: 1\n", "~\n---\n[1]\n"} {
		for _, ct := range bodyContentTypes {
			st, out, _, _, err := fetchAgainst(t, http.StatusOK, ct, text, noAuth)
			if err != nil {
				t.Fatal(err)
			}
			if st.Status != response.StatusFailure || out != nil || st.Code != http.StatusUnprocessableEntity ||
				!strings.Contains(st.Message, "after its first value") {
				t.Errorf("%q as %q: %d %q, value %s; want 422, and that the body goes on after its first value", text, ct, st.Code, st.Message, out)
			}
		}
	}
}

// What holds exactly one value stays as it was, whatever stands around it.
func TestBodyAfterFirstValue_OneValueIsUnchanged(t *testing.T) {
	_, index, _, _, err := fetchAgainst(t, http.StatusOK, "text/yaml", helmIndexYAML, noAuth)
	if err != nil || !strings.Contains(string(index), `"17.0.0"`) {
		t.Fatalf("SETUP: the index converts to %s (%v)", index, err)
	}
	const object = `{"rows":[1,{"a":"b"}]}`
	for _, body := range []struct{ name, text, want string }{
		{"an index.yaml", helmIndexYAML, string(index)},
		{"beginning with ---", "---\n" + helmIndexYAML, string(index)},
		{"beginning with a directive", "%YAML 1.1\n---\n" + helmIndexYAML, string(index)},
		{"ending with ...", helmIndexYAML + "...\n", string(index)},
		{"ending with --- and nothing behind it", helmIndexYAML + "---\n", string(index)},
		{"comments and blank lines around it", "\n# before\n\n" + helmIndexYAML + "\n\n# after\n\n", string(index)},
		{"--- inside a text value", "text: |\n  one\n  ---\n  two\n", `{"text":"one\n---\ntwo\n"}`},
		{"JSON", object, object},
		{"JSON with space at the end", object + " \r\n\n  \n", object},
		{"JSON over several lines", "{\n  \"rows\": [\n    1,\n    {\"a\": \"b\"}\n  ]\n}\n", object},
		{"an empty body", "", "null"},
		{"a body of blank lines", "\n \n", "null"},
	} {
		for _, ct := range bodyContentTypes {
			t.Run(body.name+"/"+ct, func(t *testing.T) {
				st, out, _, _, err := fetchAgainst(t, http.StatusOK, ct, body.text, noAuth)
				if err != nil || st.Status == response.StatusFailure {
					t.Fatalf("refused: %+v (%v)", st, err)
				}
				var got, want any
				if err := json.Unmarshal(out, &got); err != nil {
					t.Fatalf("%s: %v", out, err)
				}
				if err := json.Unmarshal([]byte(body.want), &want); err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("value %s, want %s", out, body.want)
				}
			})
		}
	}
}
