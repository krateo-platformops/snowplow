package audit

import (
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
	rbacv1 "k8s.io/api/rbac/v1"
)

const (
	rbHead   = `"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBinding"`
	rbRole   = `"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"ClusterRole","name":"role-a"}`
	rbOne    = `"subjects":[{"kind":"User","name":"person-a"}]`
	rbNew    = `"subjects":[{"kind":"Group","name":"/org/team"},{"kind":"ServiceAccount","namespace":"ns-a","name":"sa-a"}]`
	rbStatus = `{"kind":"Status","apiVersion":"v1","status":"Success","details":{"uid":"%s"}}`
)

func rbObject(uid, rest string) []byte {
	return []byte(fmt.Sprintf(`{%s,"metadata":{"uid":%q,"resourceVersion":"8"},%s}`, rbHead, uid, rest))
}

func rbCopy() *BindingCopy {
	return &BindingCopy{
		UID: "u1", ResourceVersion: "7",
		RoleRef:  rbacv1.RoleRef{Kind: "ClusterRole", Name: "role-a"},
		Subjects: []rbacv1.Subject{{Kind: "User", Name: "person-a"}},
	}
}

func rbSubjects(from BindingSource, list ...string) BindingSubjects {
	if list == nil {
		list = []string{}
	}
	return BindingSubjects{Known: true, List: list, Source: from}
}

func confirmed(s BindingSubjects) BindingSubjects {
	s.Confirmed = true
	return s
}

func TestReadRoleBindingWrite(t *testing.T) {
	role := func(from BindingSource) BindingRole {
		return BindingRole{Kind: "ClusterRole", Name: "role-a", Source: from}
	}
	newSubjects := []string{"Group//org/team", "ServiceAccount/ns-a/sa-a"}
	object := func(rest string) []byte { return []byte(`{` + rbHead + `,` + rest + `}`) }
	const merge = "application/merge-patch+json"
	yamlVersion := func(version string) string { return "metadata: {resourceVersion: \"" + version + "\"}\n" }

	for name, tc := range map[string]struct {
		in   RoleBindingRequest
		want RoleBindingWrite
	}{
		"create, accepted: the answer, not the body": {
			RoleBindingRequest{Method: http.MethodPost, Code: 201, Body: object(rbRole + "," + rbOne), Answer: rbObject("u1", rbRole+","+rbNew)},
			RoleBindingWrite{Created: true, Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer, newSubjects...)},
		},
		"create, accepted, answer unreadable: not known": {
			RoleBindingRequest{Method: http.MethodPost, Code: 201, Body: object(rbRole + "," + rbOne), Answer: []byte(`{`)},
			RoleBindingWrite{Created: true},
		},
		"create, accepted, answer of another kind: not known": {
			RoleBindingRequest{Method: http.MethodPost, Code: 201, Answer: []byte(`{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRoleBinding",` + rbRole + `}`)},
			RoleBindingWrite{Created: true},
		},
		"create, accepted, no subjects: an empty list, known": {
			RoleBindingRequest{Method: http.MethodPost, Code: 201, Answer: rbObject("u1", rbRole)},
			RoleBindingWrite{Created: true, Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer)},
		},
		"create, refused: the body": {
			RoleBindingRequest{Method: http.MethodPost, Code: 403, Body: object(rbRole + "," + rbOne)},
			RoleBindingWrite{Role: role(BindingFromRequest), Subjects: rbSubjects(BindingFromRequest, "User/person-a")},
		},
		"create, refused, kind left out": {
			RoleBindingRequest{Method: http.MethodPost, Body: []byte(`{` + rbRole + `,` + rbOne + `}`)},
			RoleBindingWrite{Role: role(BindingFromRequest), Subjects: rbSubjects(BindingFromRequest, "User/person-a")},
		},
		"create, refused, a role of an unknown kind: not known, the recipients are": {
			RoleBindingRequest{Method: http.MethodPost, Code: 422, Body: object(`"roleRef":{"kind":"Robot","name":"role-a"},` + rbOne)},
			RoleBindingWrite{Subjects: rbSubjects(BindingFromRequest, "User/person-a")},
		},
		"create, refused, YAML": {
			RoleBindingRequest{Method: http.MethodPost, ContentType: "application/yaml; charset=utf-8",
				Body: []byte("roleRef:\n  kind: ClusterRole\n  name: role-a\nsubjects:\n- kind: User\n  name: person-a\n")},
			RoleBindingWrite{Role: role(BindingFromRequest), Subjects: rbSubjects(BindingFromRequest, "User/person-a")},
		},
		"create, refused, field names in another case are no fields": {
			RoleBindingRequest{Method: http.MethodPost, Body: []byte(`{"ROLEREF":{"kind":"ClusterRole","name":"role-a"},"Subjects":[{"kind":"User","name":"person-a"}]}`)},
			RoleBindingWrite{Subjects: rbSubjects(BindingFromRequest)},
		},
		"create, refused, odd subjects: each is handed over": {
			RoleBindingRequest{Method: http.MethodPost, Body: object(rbRole + `,"subjects":[{"kind":"User","name":"person-a"},{"kind":"User"},{"kind":"User/x","name":"y"},{"kind":"User","name":"person-a"}]`)},
			RoleBindingWrite{Role: role(BindingFromRequest), Subjects: rbSubjects(BindingFromRequest, "User/person-a", "User/", `/["User/x" "" "y"]`, "User/person-a")},
		},
		"a service account without a namespace is in the binding's": {
			RoleBindingRequest{Method: http.MethodPost, Namespace: "ns-b", Code: 201, Answer: rbObject("u1", rbRole+`,"subjects":[{"kind":"ServiceAccount","name":"sa-a"}]`)},
			RoleBindingWrite{Created: true, Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer, "ServiceAccount/ns-b/sa-a")},
		},
		"a service account without a namespace, the binding has none either": {
			RoleBindingRequest{Method: http.MethodPost, Body: object(rbRole + `,"subjects":[{"kind":"ServiceAccount","name":"sa-a"}]`)},
			RoleBindingWrite{Role: role(BindingFromRequest), Subjects: rbSubjects(BindingFromRequest, "ServiceAccount//sa-a")},
		},
		"create, refused, body cut off": {
			RoleBindingRequest{Method: http.MethodPost, Body: []byte(`{` + rbHead + `,` + rbRole)},
			RoleBindingWrite{},
		},
		"create, refused, null": {
			RoleBindingRequest{Method: http.MethodPost, Body: []byte(`null`)},
			RoleBindingWrite{},
		},
		"update, accepted, with the copy": {
			RoleBindingRequest{Method: http.MethodPut, Code: 200, Before: rbCopy(), Body: object(rbRole + "," + rbNew), Answer: rbObject("u1", rbRole+","+rbNew)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer, newSubjects...), Previous: rbSubjects(BindingFromCopy, "User/person-a")},
		},
		"update, accepted, the body names the copy's version": {
			RoleBindingRequest{Method: http.MethodPut, Code: 200, Before: rbCopy(), Body: object(`"metadata":{"resourceVersion":"7"},` + rbRole), Answer: rbObject("u1", rbRole)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer), Previous: confirmed(rbSubjects(BindingFromCopy, "User/person-a"))},
		},
		"update, accepted, changed nothing: the answer still has the copy's version": {
			RoleBindingRequest{Method: http.MethodPut, Code: 200, Before: rbCopy(), Body: object(rbRole + "," + rbOne),
				Answer: []byte(`{` + rbHead + `,"metadata":{"uid":"u1","resourceVersion":"7"},` + rbRole + `,` + rbOne + `}`)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer, "User/person-a"), Previous: confirmed(rbSubjects(BindingFromCopy, "User/person-a"))},
		},
		"update, accepted, the copy has no subjects: there were none, known": {
			RoleBindingRequest{Method: http.MethodPut, Code: 200, Before: &BindingCopy{UID: "u1", ResourceVersion: "7"}, Body: object(rbRole + "," + rbOne), Answer: rbObject("u1", rbRole+","+rbOne)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer, "User/person-a"), Previous: rbSubjects(BindingFromCopy)},
		},
		"update, accepted, the copy lags behind the body's version": {
			RoleBindingRequest{Method: http.MethodPut, Code: 200, Before: rbCopy(), Body: object(`"metadata":{"resourceVersion":"9"},` + rbRole), Answer: rbObject("u1", rbRole)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer)},
		},
		"update, accepted, the copy lags behind the version a YAML body names": {
			RoleBindingRequest{Method: http.MethodPut, Code: 200, Before: rbCopy(), ContentType: "application/yaml", Body: []byte(yamlVersion("9")), Answer: rbObject("u1", rbRole)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer)},
		},
		"update, accepted, a YAML body too long to be read: it can name another version": {
			RoleBindingRequest{Method: http.MethodPut, Code: 200, Before: rbCopy(), ContentType: "application/yaml", Body: []byte(yamlVersion("7") + strings.Repeat("#", yamlbody.MaxBytes)), Answer: rbObject("u1", rbRole)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer)},
		},
		"update, accepted, the copy is another binding": {
			RoleBindingRequest{Method: http.MethodPut, Code: 200, Before: rbCopy(), Answer: rbObject("u2", rbRole)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer)},
		},
		"JSON patch, accepted: the answer; it can name another version than the copy": {
			RoleBindingRequest{Method: http.MethodPatch, Code: 200, Before: rbCopy(), ContentType: "application/json-patch+json",
				Body: []byte(`[{"op":"add","path":"/subjects/-","value":{}}]`), Answer: rbObject("u1", rbRole+","+rbNew)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer, newSubjects...)},
		},
		"JSON patch, accepted, changed nothing: the answer still has the copy's version": {
			RoleBindingRequest{Method: http.MethodPatch, Code: 200, Before: rbCopy(), ContentType: "application/json-patch+json", Body: []byte(`[]`),
				Answer: []byte(`{` + rbHead + `,"metadata":{"uid":"u1","resourceVersion":"7"},` + rbRole + `,` + rbOne + `}`)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer, "User/person-a"), Previous: confirmed(rbSubjects(BindingFromCopy, "User/person-a"))},
		},
		"JSON patch, refused: not known": {
			RoleBindingRequest{Method: http.MethodPatch, Before: rbCopy(), ContentType: "application/json-patch+json", Body: []byte(`[{"op":"add","path":"/subjects/-","value":{}}]`)},
			RoleBindingWrite{},
		},
		"merge patch, refused: its subjects, no role": {
			RoleBindingRequest{Method: http.MethodPatch, Before: rbCopy(), ContentType: merge, Body: []byte(`{` + rbNew + `}`)},
			RoleBindingWrite{Subjects: rbSubjects(BindingFromRequest, newSubjects...)},
		},
		"merge patch, refused, null empties the list": {
			RoleBindingRequest{Method: http.MethodPatch, ContentType: merge, Body: []byte(`{"subjects":null}`)},
			RoleBindingWrite{Subjects: rbSubjects(BindingFromRequest)},
		},
		"merge patch, refused, subjects not mentioned: not known": {
			RoleBindingRequest{Method: http.MethodPatch, ContentType: merge, Body: []byte(`{"metadata":{"labels":{"a":"b"}}}`)},
			RoleBindingWrite{},
		},
		"strategic patch with a directive, refused: not known": {
			RoleBindingRequest{Method: http.MethodPatch, ContentType: "application/strategic-merge-patch+json", Body: []byte(`{"$patch":"replace",` + rbOne + `}`)},
			RoleBindingWrite{},
		},
		"strategic patch, refused, a subject to remove: not known": {
			RoleBindingRequest{Method: http.MethodPatch, ContentType: "application/strategic-merge-patch+json", Body: []byte(`{"subjects":[{"kind":"User","name":"person-a","$patch":"delete"}]}`)},
			RoleBindingWrite{},
		},
		"strategic patch, refused, a directive beside a subject: not known": {
			RoleBindingRequest{Method: http.MethodPatch, ContentType: "application/strategic-merge-patch+json", Body: []byte(`{"subjects":[{"$patch":"replace"},{"kind":"User","name":"person-a"}]}`)},
			RoleBindingWrite{},
		},
		"strategic patch, refused, an order directive: not known": {
			RoleBindingRequest{Method: http.MethodPatch, ContentType: "application/strategic-merge-patch+json", Body: []byte(`{"$setElementOrder/subjects":[],` + rbOne + `}`)},
			RoleBindingWrite{},
		},
		"strategic patch, refused, a directive elsewhere changes nothing here": {
			RoleBindingRequest{Method: http.MethodPatch, ContentType: "application/strategic-merge-patch+json", Body: []byte(`{"metadata":{"labels":{"$patch":"replace"}},` + rbOne + `}`)},
			RoleBindingWrite{Subjects: rbSubjects(BindingFromRequest, "User/person-a")},
		},
		"apply, refused": {
			RoleBindingRequest{Method: http.MethodPatch, ContentType: "application/apply-patch+yaml", Body: []byte("subjects:\n- kind: User\n  name: person-a\n")},
			RoleBindingWrite{Subjects: rbSubjects(BindingFromRequest, "User/person-a")},
		},
		"delete, accepted, the copy's uid": {
			RoleBindingRequest{Method: http.MethodDelete, Code: 200, Before: rbCopy(), Answer: []byte(fmt.Sprintf(rbStatus, "u1"))},
			RoleBindingWrite{Role: role(BindingFromCopy), Subjects: rbSubjects(BindingFromCopy, "User/person-a")},
		},
		"delete, accepted, another uid: not known": {
			RoleBindingRequest{Method: http.MethodDelete, Code: 200, Before: rbCopy(), Answer: []byte(fmt.Sprintf(rbStatus, "u2"))},
			RoleBindingWrite{},
		},
		"delete, accepted, no uid in the answer: not known": {
			RoleBindingRequest{Method: http.MethodDelete, Code: 200, Before: rbCopy(), Answer: []byte(`{"kind":"Status","apiVersion":"v1"}`)},
			RoleBindingWrite{},
		},
		"delete, accepted, no copy: not known": {
			RoleBindingRequest{Method: http.MethodDelete, Code: 200, Answer: []byte(fmt.Sprintf(rbStatus, "u1"))},
			RoleBindingWrite{},
		},
		"delete, waiting for a finalizer: the object in the answer": {
			RoleBindingRequest{Method: http.MethodDelete, Code: 200, Answer: rbObject("u1", rbRole+","+rbOne)},
			RoleBindingWrite{Role: role(BindingFromAnswer), Subjects: rbSubjects(BindingFromAnswer, "User/person-a")},
		},
		"delete, answered 404: it removed nothing, the copy says nothing": {
			RoleBindingRequest{Method: http.MethodDelete, Code: 404, Before: rbCopy()},
			RoleBindingWrite{},
		},
		"delete, refused by the API server: the copy": {
			RoleBindingRequest{Method: http.MethodDelete, Code: 403, Before: rbCopy()},
			RoleBindingWrite{Role: role(BindingFromCopy), Subjects: rbSubjects(BindingFromCopy, "User/person-a")},
		},
		"delete, refused: the copy": {
			RoleBindingRequest{Method: http.MethodDelete, Before: rbCopy()},
			RoleBindingWrite{Role: role(BindingFromCopy), Subjects: rbSubjects(BindingFromCopy, "User/person-a")},
		},
		"a read says nothing": {
			RoleBindingRequest{Method: http.MethodGet, Code: 200, Before: rbCopy(), Answer: rbObject("u1", rbRole)},
			RoleBindingWrite{},
		},
	} {
		t.Run(name, func(t *testing.T) {
			tc.in.Resource = "rolebindings"
			if got := ReadRoleBindingWrite(tc.in); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("RED: got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestReadRoleBindingWriteClusterRoleBinding(t *testing.T) {
	answer := []byte(`{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"ClusterRoleBinding",` + rbRole + `,` + rbOne + `}`)
	got := ReadRoleBindingWrite(RoleBindingRequest{Resource: "clusterrolebindings", Method: http.MethodPost, Code: 201, Answer: answer})
	want := RoleBindingWrite{
		Created:  true,
		Role:     BindingRole{Kind: "ClusterRole", Name: "role-a", Source: BindingFromAnswer},
		Subjects: rbSubjects(BindingFromAnswer, "User/person-a"),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RED: got %+v, want %+v", got, want)
	}
	if got := ReadRoleBindingWrite(RoleBindingRequest{Resource: "roles", Method: http.MethodPost, Code: 201, Answer: answer}); !reflect.DeepEqual(got, RoleBindingWrite{}) {
		t.Errorf("RED: another resource: got %+v, want nothing", got)
	}
}

// Whether there was a binding before is read from the answer's code, not from
// the method: a PUT and an apply both change and create.
func TestReadRoleBindingWriteCreatedOrReplaced(t *testing.T) {
	older := rbCopy() // of the same name, deleted since
	older.UID = "u0"
	before := rbSubjects(BindingFromCopy, "User/person-a")
	body := `{` + rbHead + `,` + rbRole + `,` + rbNew + `}`
	for _, w := range []struct{ name, method, contentType string }{
		{"PUT", http.MethodPut, "application/json"},
		{"apply", http.MethodPatch, "application/apply-patch+yaml"},
	} {
		for _, c := range []struct {
			name     string
			code     int
			copy     *BindingCopy
			created  bool
			previous BindingSubjects
		}{
			{"200, no copy: not known", 200, nil, false, BindingSubjects{}},
			{"200, the copy", 200, rbCopy(), false, before},
			{"200, a copy of an older binding: not known", 200, older, false, BindingSubjects{}},
			{"201, no copy: there was none", 201, nil, true, BindingSubjects{}},
			{"201, a copy of an older binding: there was none", 201, older, true, BindingSubjects{}},
			{"201, whatever uid the copy has: there was none", 201, rbCopy(), true, BindingSubjects{}},
		} {
			t.Run(w.name+" "+c.name, func(t *testing.T) {
				got := ReadRoleBindingWrite(RoleBindingRequest{Resource: "rolebindings", Method: w.method, ContentType: w.contentType,
					Body: []byte(body), Code: c.code, Before: c.copy, Answer: rbObject("u1", rbRole+","+rbNew)})
				want := RoleBindingWrite{
					Role:     BindingRole{Kind: "ClusterRole", Name: "role-a", Source: BindingFromAnswer},
					Subjects: rbSubjects(BindingFromAnswer, "Group//org/team", "ServiceAccount/ns-a/sa-a"),
					Created:  c.created,
					Previous: c.previous,
				}
				if !reflect.DeepEqual(got, want) {
					t.Errorf("RED: got %+v, want %+v", got, want)
				}
			})
		}
	}
}

func TestOnePerson(t *testing.T) {
	for name, tc := range map[string]struct {
		in   BindingSubjects
		want string
	}{
		"a person":                    {rbSubjects(BindingFromAnswer, "User/https://issuer.example/#a"), "https://issuer.example/#a"},
		"a component":                 {rbSubjects(BindingFromAnswer, "User/system:component"), ""},
		"a service account as a user": {rbSubjects(BindingFromAnswer, "User/system:serviceaccount:ns-a:sa-a"), ""},
		"a group":                     {rbSubjects(BindingFromAnswer, "Group/team"), ""},
		"a person, repeated":          {rbSubjects(BindingFromAnswer, "User/a", "User/a"), "a"},
		"a user without a name":       {rbSubjects(BindingFromRequest, "User/"), ""},
		"two":                         {rbSubjects(BindingFromAnswer, "User/a", "User/b"), ""},
		"none":                        {rbSubjects(BindingFromAnswer), ""},
		"not known":                   {BindingSubjects{List: []string{"User/a"}}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			if got, ok := tc.in.OnePerson(); got != tc.want || ok != (tc.want != "") {
				t.Errorf("RED: got %q, %v, want %q", got, ok, tc.want)
			}
		})
	}
}

func TestIsRoleBinding(t *testing.T) {
	for _, tc := range []struct {
		group, resource string
		want            bool
	}{
		{"rbac.authorization.k8s.io", "rolebindings", true},
		{"rbac.authorization.k8s.io", "clusterrolebindings", true},
		{"rbac.authorization.k8s.io", "clusterroles", false},
		{"example.org", "rolebindings", false},
	} {
		if got := IsRoleBinding(tc.group, tc.resource); got != tc.want {
			t.Errorf("RED: IsRoleBinding(%q, %q) = %v, want %v", tc.group, tc.resource, got, tc.want)
		}
	}
}
