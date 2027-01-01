// role_binding.go: reads the role and the subjects of a RoleBinding or
// ClusterRoleBinding from a write to it. Pure functions: nothing here reads
// the cluster, logs, or returns a piece of the input as an error's text. What
// cannot be read is "not known", never guessed.
//
// WHERE EACH VALUE COMES FROM.
//   - create, update, patch that the API server accepted (a dry run included):
//     its answer, which is the whole object. An answer that cannot be read
//     leaves the values not known: the request body is what was asked for, and
//     admission may have changed it.
//   - create, update, patch that was not accepted: the request body. A patch
//     holds only what it changes, so its role is usually not known.
//   - delete: the caller's copy from before the call, because the answer names
//     only the object's uid. The uid proves that it is the same binding, not
//     that its subjects were the latest: a copy can lag. A delete answered 404
//     removed nothing, so the copy says nothing about it.
//
// EVERY SUBJECT IS HANDED OVER AS IT IS: in the binding's order, a repeated one
// repeated, one that is no valid subject too. The shared writer decides what it
// can write, and says when it left one out. The others stay on the record.
package audit

import (
	"fmt"
	"mime"
	"net/http"
	"slices"
	"strings"

	"github.com/krateo-platformops/snowplow/internal/support/yamlbody"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	kjson "sigs.k8s.io/json"
	"sigs.k8s.io/yaml"
)

const (
	bindingResource        = "rolebindings"
	clusterBindingResource = "clusterrolebindings"
)

// BindingSource says what a value of a RoleBindingWrite was read from.
type BindingSource string

const (
	// BindingFromAnswer: the object in the API server's answer.
	BindingFromAnswer BindingSource = "answer"
	// BindingFromRequest: the body of a call that is not known to be accepted.
	BindingFromRequest BindingSource = "request"
	// BindingFromCopy: the caller's copy from before the call.
	BindingFromCopy BindingSource = "copy"
)

// BindingRole is the role a binding refers to. The zero value is "not known".
type BindingRole struct {
	Kind, Name string
	Source     BindingSource
}

// BindingSubjects are a binding's subjects, all of them, in the binding's
// order: "User/<name>", "Group/<name>" or "ServiceAccount/<namespace>/<name>".
// Known tells an empty list, which is a valid binding, from one that was not
// read.
type BindingSubjects struct {
	Known  bool
	List   []string
	Source BindingSource
	// Confirmed is set on subjects from a copy that is proved to be the version
	// the write replaced. Without it the copy is of the same binding and may be
	// out of date.
	Confirmed bool
}

// BindingCopy is a binding as the caller held it before the call.
type BindingCopy struct {
	UID, ResourceVersion string
	RoleRef              rbacv1.RoleRef
	// Subjects nil means that the binding has none. A caller that could not read
	// them must pass no copy at all.
	Subjects []rbacv1.Subject
}

// RoleBindingRequest is one write to a binding and what came of it.
type RoleBindingRequest struct {
	Resource string // rolebindings or clusterrolebindings
	// Namespace is the binding's own, "" for a ClusterRoleBinding. Kubernetes
	// gives it to a service account that names none.
	Namespace   string
	Method      string // POST, PUT, PATCH or DELETE
	ContentType string // of Body; "" is application/json
	Body        []byte
	// Code is the status the API server itself answered: not one snowplow made
	// up, nor a 200 that stands for any success. 0 means "not known to be
	// accepted": nothing was sent, or nothing answered and the write may have
	// been done. Answer is the body of a 2xx.
	Code   int
	Answer []byte
	// Before is the copy taken BEFORE the call was sent, nil when there is
	// none. Taken later, it may already show the change.
	Before *BindingCopy
}

// RoleBindingWrite is what a RoleBindingRequest says about its binding.
type RoleBindingWrite struct {
	Role     BindingRole
	Subjects BindingSubjects
	// Created is true when the write made the binding, or would have (a dry
	// run): there was none before, so Previous is empty because there is nothing
	// to know. The answer's code decides it (201), not the method: a PUT and a
	// server-side apply create a binding that does not exist.
	Created bool
	// Previous are the subjects an accepted update or patch replaced, or would
	// have.
	Previous BindingSubjects
}

func (r RoleBindingRequest) accepted() bool { return r.Code >= 200 && r.Code < 300 }

// IsRoleBinding reports whether group and resource name the RoleBindings or
// the ClusterRoleBindings.
func IsRoleBinding(group, resource string) bool {
	return group == rbacv1.GroupName && (resource == bindingResource || resource == clusterBindingResource)
}

// ReadRoleBindingWrite reads the role and the subjects of one write.
func ReadRoleBindingWrite(r RoleBindingRequest) RoleBindingWrite {
	var out RoleBindingWrite
	kind := bindingKind(r.Resource)
	if kind == "" {
		return out
	}
	switch r.Method {
	case http.MethodPost, http.MethodPut, http.MethodPatch:
		if !r.accepted() {
			b, ok := requestedBinding(r, kind)
			if ok {
				out.Role, out.Subjects = b.read(BindingFromRequest, r.Namespace)
			}
			return out
		}
		out.Created = r.Code == http.StatusCreated
		b, ok := answeredBinding(r.Answer, kind)
		if !ok {
			return out
		}
		out.Role, out.Subjects = b.read(BindingFromAnswer, r.Namespace)
		// A copy beside a 201 is of an older binding of the same name.
		if out.Created || r.Method == http.MethodPost {
			return out
		}
		if r.Before == nil {
			return out
		}
		copied := objectVersion{r.Before.UID, r.Before.ResourceVersion}
		if same, confirmed := replaced(r.Method, r.ContentType, r.Body, copied, b.Metadata); same {
			out.Previous = subjectsOf(r.Before.Subjects, BindingFromCopy, r.Namespace)
			out.Previous.Confirmed = confirmed
		}
	case http.MethodDelete:
		out.Role, out.Subjects = deletedBinding(r, kind)
	}
	return out
}

// OnePerson is the name of the only subject of s, however often it is
// repeated, when that is a person: a User whose name does not start with
// "system:", which Kubernetes keeps for its own components and for service
// accounts.
func (s BindingSubjects) OnePerson() (string, bool) {
	if !s.Known || len(s.List) == 0 {
		return "", false
	}
	for _, one := range s.List[1:] {
		if one != s.List[0] {
			return "", false
		}
	}
	name, ok := strings.CutPrefix(s.List[0], rbacv1.UserKind+"/")
	if !ok || name == "" || strings.HasPrefix(name, "system:") {
		return "", false
	}
	return name, true
}

// objectHead is what every object says about itself.
type objectHead struct {
	APIVersion string        `json:"apiVersion"`
	Kind       string        `json:"kind"`
	Metadata   objectVersion `json:"metadata"`
}

type objectVersion struct {
	UID             string `json:"uid"`
	ResourceVersion string `json:"resourceVersion"`
}

// isWhole reports whether an answered object is one of kind.
func (h objectHead) isWhole(kind string) bool { return h.Kind == kind && isRBACVersion(h.APIVersion) }

// fits reports whether a requested one can be: the API server fills in a kind
// or version the body leaves out.
func (h objectHead) fits(kind string) bool {
	return (h.Kind == "" || h.Kind == kind) && (h.APIVersion == "" || isRBACVersion(h.APIVersion))
}

// bindingBody is the part of a binding, or of a patch of one, read here. A
// pointer tells a field that is absent from one that is empty.
type bindingBody struct {
	objectHead
	RoleRef  *rbacv1.RoleRef  `json:"roleRef"`
	Subjects []rbacv1.Subject `json:"subjects"`

	// subjectsStated is false for a patch that does not mention the subjects.
	subjectsStated bool
}

func (b bindingBody) read(from BindingSource, namespace string) (BindingRole, BindingSubjects) {
	var role BindingRole
	if b.RoleRef != nil {
		role = roleOf(*b.RoleRef, from)
	}
	var subjects BindingSubjects
	if b.subjectsStated {
		subjects = subjectsOf(b.Subjects, from, namespace)
	}
	return role, subjects
}

func bindingKind(resource string) string {
	switch resource {
	case bindingResource:
		return "RoleBinding"
	case clusterBindingResource:
		return "ClusterRoleBinding"
	}
	return ""
}

func roleOf(ref rbacv1.RoleRef, from BindingSource) BindingRole {
	if ref.Name == "" || (ref.Kind != "Role" && ref.Kind != "ClusterRole") {
		return BindingRole{}
	}
	return BindingRole{Kind: ref.Kind, Name: ref.Name, Source: from}
}

// subjectsOf is every subject of a binding in namespace, as it is. A namespace
// that cannot be one (only a refused request names it) is none: it would be
// repeated in every service account without one, at any length.
func subjectsOf(subjects []rbacv1.Subject, from BindingSource, namespace string) BindingSubjects {
	if len(validation.IsDNS1123Label(namespace)) > 0 {
		namespace = ""
	}
	list := make([]string, 0, len(subjects))
	for _, s := range subjects {
		list = append(list, subjectText(s, namespace))
	}
	return BindingSubjects{Known: true, List: list, Source: from}
}

// subjectText is one subject as the shared writer takes it. One that cannot be
// a subject (only a refused body can hold it) starts with a slash, which the
// shared writer never records: it leaves the entry out, counts it and marks the
// record. It counts the same text once, so what follows the slash is all of
// the subject, each part quoted: two different ones never have the same text.
func subjectText(s rbacv1.Subject, namespace string) string {
	switch s.Kind {
	case rbacv1.UserKind, rbacv1.GroupKind:
		return s.Kind + "/" + s.Name
	case rbacv1.ServiceAccountKind:
		ns := s.Namespace
		if ns == "" {
			ns = namespace
		}
		if !strings.Contains(ns+s.Name, "/") {
			return s.Kind + "/" + ns + "/" + s.Name
		}
	}
	return "/" + fmt.Sprintf("%q", []string{s.Kind, s.Namespace, s.Name})
}

// answeredBinding reads the object of a 2xx answer.
func answeredBinding(answer []byte, kind string) (bindingBody, bool) {
	b, ok := decodeObject[bindingBody](answer)
	if !ok || !b.isWhole(kind) {
		return bindingBody{}, false
	}
	b.subjectsStated = true // a whole object: no subjects are none
	return b, true
}

// requestedBinding reads the body of a call that was not accepted.
func requestedBinding(r RoleBindingRequest, kind string) (bindingBody, bool) {
	body, ok := requestJSON(r.Method, r.ContentType, r.Body)
	if !ok {
		return bindingBody{}, false
	}
	b, ok := decodeObject[bindingBody](body)
	if !ok || !b.fits(kind) {
		return bindingBody{}, false
	}
	if r.Method != http.MethodPatch {
		b.subjectsStated = true
		return b, true
	}
	// Both patch types that hold a partial object, and an apply, replace the
	// subjects as a whole (the list is atomic); null empties it.
	var keys map[string]any
	if kjson.UnmarshalCaseSensitivePreserveInts(body, &keys) != nil {
		return bindingBody{}, false
	}
	if hasDirective(keys, "roleRef", "subjects") {
		return bindingBody{}, false
	}
	_, b.subjectsStated = keys["subjects"]
	return b, true
}

// deletedBinding reads what a delete removed, or asked to remove, from the
// copy. An accepted delete must name the copy's uid: another binding of the
// same name may have taken its place.
func deletedBinding(r RoleBindingRequest, kind string) (BindingRole, BindingSubjects) {
	if r.accepted() {
		// A binding with finalizers is only marked: the answer is the object.
		if b, ok := answeredBinding(r.Answer, kind); ok {
			return b.read(BindingFromAnswer, r.Namespace)
		}
		if uid := deletedUID(r.Answer); r.Before == nil || uid == "" || uid != r.Before.UID {
			return BindingRole{}, BindingSubjects{}
		}
	}
	// 404: there was no such binding, so this call removed nothing.
	if r.Before == nil || r.Code == http.StatusNotFound {
		return BindingRole{}, BindingSubjects{}
	}
	return roleOf(r.Before.RoleRef, BindingFromCopy), subjectsOf(r.Before.Subjects, BindingFromCopy, r.Namespace)
}

// deletedUID is the uid of the object the answer of an accepted delete names.
func deletedUID(answer []byte) string {
	ev := Event{HTTPMethod: http.MethodDelete, Outcome: OutcomeSuccess}
	RecordWrittenObject(&ev, answer)
	return ev.ObjectUID
}

// hasDirective reports whether a patch holds an instruction of a strategic
// merge patch ("$patch", "$setElementOrder/...") beside its fields, or anywhere
// inside one of those named: what is written there is then not what was
// asked for (a subject with "$patch": "delete" is one to remove).
func hasDirective(patch map[string]any, fields ...string) bool {
	for k := range patch {
		if strings.HasPrefix(k, "$") {
			return true
		}
	}
	return slices.ContainsFunc(fields, func(f string) bool { return directiveIn(patch[f]) })
}

func directiveIn(v any) bool {
	switch v := v.(type) {
	case map[string]any:
		for k, inner := range v {
			if strings.HasPrefix(k, "$") || directiveIn(inner) {
				return true
			}
		}
	case []any:
		return slices.ContainsFunc(v, directiveIn)
	}
	return false
}

// replaced reports whether the copy is of the object an accepted update or
// patch changed, as far as it can be known: the same uid, and not another
// version than the one the body names. confirmed is true when it is also proved
// to be the version that was replaced: the body names it, or the answer still
// has the copy's version, so the copy is what the write started from (nothing
// changed, or it was a dry run). A body that is not read (a JSON patch, a long
// YAML text) may name another one, so without that proof the copy is not used and
// the record is marked. A body that is read and names none leaves the copy in use:
// it may lag.
func replaced(method, contentType string, sent []byte, copied, answered objectVersion) (same, confirmed bool) {
	if copied.UID == "" || copied.UID != answered.UID {
		return false, false
	}
	version := copied.ResourceVersion
	confirmed = version != "" && answered.ResourceVersion == version
	body, ok := jsonOf(method, contentType, sent)
	if !ok {
		return confirmed, confirmed
	}
	named := namedVersion(method, body)
	if named == "" {
		return true, confirmed
	}
	return named == version, named == version
}

// namedVersion is the resourceVersion an accepted body names, "" for none. It is read as
// the API server reads it, which matters for a body with two "metadata". It reads every
// patch into a map, where only the last one counts. It reads a binding or a role that is
// sent whole into a struct, where the last one is laid over the first. It reads an
// account that is sent whole into a map too, but accepts none without a version, so an
// accepted one has the same version either way.
func namedVersion(method string, body []byte) string {
	if method == http.MethodPatch {
		keys, _ := decodeObject[map[string]any](body)
		metadata, _ := keys["metadata"].(map[string]any)
		version, _ := metadata["resourceVersion"].(string)
		return version
	}
	head, _ := decodeObject[objectHead](body)
	return head.Metadata.ResourceVersion
}

// decodeObject decodes one JSON object with the API server's own rules: field
// names are case-sensitive.
func decodeObject[T any](data []byte) (T, bool) {
	var o *T
	if err := kjson.UnmarshalCaseSensitivePreserveInts(data, &o); err != nil || o == nil {
		var none T
		return none, false
	}
	return *o, true
}

// requestJSON is jsonOf for a body the caller sent, false also for one that is not
// read (yamlbody.Fits, which has the record's own limits: what a longer body holds is
// not on the record). YAML is looked at before (yamlToJSON) and again as JSON, where all
// its entries are behind commas and all its lists and objects have brackets. In full,
// with all its counts, a record still has a binding of 2,000 people or service accounts,
// and a role of 1,900 rules with one resource and three verbs each, or of 2,400 with one
// verb (TestRequest_TheLargestOrdinaryOne). An accepted write is read from its answer, at
// any size. When no answer says what came of a write, it may have been made, and one
// that is not read is marked as not known like any other.
func requestJSON(method, contentType string, body []byte) ([]byte, bool) {
	body, ok := jsonOf(method, contentType, body)
	return body, ok && yamlbody.Fits(body)
}

// jsonOf is body as JSON when its media type holds an object or a part of one.
// A JSON patch (a list of operations) and protobuf do not.
func jsonOf(method, contentType string, body []byte) ([]byte, bool) {
	if len(body) == 0 {
		return nil, false
	}
	media := "application/json"
	if contentType != "" {
		m, _, err := mime.ParseMediaType(contentType)
		if err != nil {
			return nil, false
		}
		media = m
	}
	if method == http.MethodPatch {
		switch media {
		case "application/merge-patch+json", "application/strategic-merge-patch+json":
			return body, true
		case "application/apply-patch+yaml":
			return yamlToJSON(body)
		}
		return nil, false
	}
	switch media {
	case "application/json":
		return body, true
	case "application/yaml":
		return yamlToJSON(body)
	}
	return nil, false
}

// yamlToJSON is false also for a body that is too long to be read for a record, or
// that can be much more than its text says.
func yamlToJSON(body []byte) ([]byte, bool) {
	if !yamlbody.Readable(body) {
		return nil, false
	}
	out, err := yaml.YAMLToJSON(body)
	return out, err == nil
}

func isRBACVersion(apiVersion string) bool {
	return strings.HasPrefix(apiVersion, rbacv1.GroupName+"/")
}
