package statusdetails

// object_test.go — #1811: WithObject keeps the object a typed apiserver Status
// names (name, group, kind, uid) and nothing else, never an identity, and
// leaves a Status whose error names no object byte-identical.

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/http/response"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func marshal1811(t *testing.T, st *response.Status) string {
	t.Helper()
	b, err := json.Marshal(st)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A Status error carrying every details field, causes and retryAfterSeconds
// included: only the four coordinates survive.
func TestWithObject1811_KeepsTheFourCoordinatesOnly(t *testing.T) {
	err := &apierrors.StatusError{ErrStatus: metav1.Status{
		Status: metav1.StatusFailure, Code: 403, Reason: metav1.StatusReasonForbidden,
		Message: `fireworksapps.composition.krateo.io "child-2" is forbidden: User "u-SNT1811" cannot get`,
		Details: &metav1.StatusDetails{
			Name: "child-2", Group: "composition.krateo.io", Kind: "fireworksapps", UID: "uid-1811",
			Causes:            []metav1.StatusCause{{Type: metav1.CauseType("FieldValueForbidden"), Message: "by u-SNT1811", Field: "spec"}},
			RetryAfterSeconds: 7,
		},
	}}
	got := marshal1811(t, WithObject(response.New(http.StatusForbidden, err), fmt.Errorf("wrapped: %w", err)))
	const want = `{"kind":"Status","apiVersion":"v1","status":"Failure",` +
		`"message":"fireworksapps.composition.krateo.io \"child-2\" is forbidden: User \"u-SNT1811\" cannot get",` +
		`"reason":"Forbidden","details":{"name":"child-2","group":"composition.krateo.io","kind":"fireworksapps","uid":"uid-1811"},"code":403}`
	if got != want {
		t.Fatalf("WithObject:\n got %s\nwant %s", got, want)
	}
	for _, leak := range []string{"causes", "FieldValueForbidden", "by u-SNT1811", "retryAfterSeconds"} {
		if strings.Contains(got[strings.Index(got, `"details"`):], leak) {
			t.Errorf("the details carry %q: %s", leak, got)
		}
	}
}

// apierrors' own constructors (the re-gate Forbidden, a NotFound) name the
// resource as kind, and the core group as no group.
func TestWithObject1811_ConstructorsOfSnowplowsOwnErrors(t *testing.T) {
	deny := apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "catalog", errors.New("user not authorized to get team-b/catalog"))
	d := ObjectOf(deny)
	if d == nil || !reflect.DeepEqual(*d, response.StatusDetails{Name: "catalog", Kind: "configmaps"}) {
		t.Fatalf("re-gate Forbidden details = %+v", d)
	}
	nf := apierrors.NewNotFound(schema.GroupResource{Group: "composition.krateo.io", Resource: "fireworksapps"}, "ghost")
	d = ObjectOf(nf)
	if d == nil || !reflect.DeepEqual(*d, response.StatusDetails{Name: "ghost", Group: "composition.krateo.io", Kind: "fireworksapps"}) {
		t.Fatalf("NotFound details = %+v", d)
	}
}

// No typed Status, a typed Status without details, or details without any of
// the four: the Status is returned as it was, byte for byte.
func TestWithObject1811_NoObjectLeavesTheStatusUnchanged(t *testing.T) {
	cases := map[string]error{
		"nil":          nil,
		"plain error":  errors.New("dial tcp: connection refused"),
		"no details":   &apierrors.StatusError{ErrStatus: metav1.Status{Code: 500, Message: "boom"}},
		"causes only":  &apierrors.StatusError{ErrStatus: metav1.Status{Code: 422, Details: &metav1.StatusDetails{Causes: []metav1.StatusCause{{Type: "FieldValueInvalid", Field: "spec.x"}}}}},
		"retry only":   &apierrors.StatusError{ErrStatus: metav1.Status{Code: 429, Details: &metav1.StatusDetails{RetryAfterSeconds: 3}}},
		"424 notInstd": (&TypeNotInstalledError{GVR: schema.GroupVersionResource{Group: "g", Version: "v1", Resource: "things"}, Message: "m"}),
	}
	for name, err := range cases {
		t.Run(name, func(t *testing.T) {
			msg := errors.New("the message")
			before := marshal1811(t, response.New(http.StatusForbidden, msg))
			after := marshal1811(t, WithObject(response.New(http.StatusForbidden, msg), err))
			if before != after {
				t.Fatalf("a Status without an object changed:\nbefore %s\n after %s", before, after)
			}
		})
	}
	if WithObject(nil, apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, "x")) != nil {
		t.Fatal("WithObject(nil) must return nil")
	}
}

// Details the Status already has are never replaced (the type-not-installed
// 424 carries its own, #1429).
func TestWithObject1811_KeepsExistingDetails(t *testing.T) {
	st := TypeNotInstalledStatus(schema.GroupVersionResource{Group: "g.example.org", Version: "v1", Resource: "things"}, "m")
	before := marshal1811(t, st)
	after := marshal1811(t, WithObject(st, apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, "other")))
	if before != after {
		t.Fatalf("existing details replaced:\nbefore %s\n after %s", before, after)
	}
}

// Coordinates that are an identity are never kept: a per-user credential
// Secret's name (session, step-up and delegated) and a subject resource
// (users, groups, serviceaccounts, uids, userextras), whatever its group.
func TestWithObject1811_IdentityCoordinatesCarryNoDetails(t *testing.T) {
	delegated := "delegated-" + strings.Repeat("ab", 32)
	cases := []struct {
		name string
		gr   schema.GroupResource
		obj  string
	}{
		{"session secret", schema.GroupResource{Resource: "secrets"}, "alice-SNT1811-clientconfig"},
		{"step-up secret", schema.GroupResource{Resource: "secrets"}, "alice-SNT1811-clientconfig-stepup"},
		{"delegated secret", schema.GroupResource{Resource: "secrets"}, delegated},
		{"per-user name in another kind", schema.GroupResource{Resource: "configmaps"}, "alice-SNT1811-clientconfig"},
		{"users", schema.GroupResource{Resource: "users"}, "alice-SNT1811"},
		{"groups", schema.GroupResource{Resource: "groups"}, "team-SNT1811"},
		{"serviceaccounts", schema.GroupResource{Resource: "serviceaccounts"}, "builder-SNT1811"},
		{"uids", schema.GroupResource{Group: "authentication.k8s.io", Resource: "uids"}, "uid-SNT1811"},
		{"userextras", schema.GroupResource{Group: "authentication.k8s.io", Resource: "userextras/scopes"}, "scope-SNT1811"},
		{"users in another group", schema.GroupResource{Group: "user.example.io", Resource: "users"}, "alice-SNT1811"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			for _, err := range []error{
				apierrors.NewForbidden(c.gr, c.obj, errors.New("user not authorized")),
				apierrors.NewNotFound(c.gr, c.obj),
			} {
				if d := ObjectOf(err); d != nil {
					t.Fatalf("identity coordinates kept: %+v", d)
				}
				got := marshal1811(t, WithObject(response.New(http.StatusForbidden, errors.New("m")), err))
				if strings.Contains(got, "details") || strings.Contains(got, "SNT1811") || strings.Contains(got, delegated) {
					t.Fatalf("identity coordinates reached the Status: %s", got)
				}
			}
		})
	}
	// The control: the same shapes on an ordinary object keep their details.
	if d := ObjectOf(apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "tls-cert", errors.New("x"))); d == nil || d.Name != "tls-cert" {
		t.Fatalf("an ordinary Secret lost its details: %+v", d)
	}
}

// ObjectAt is the object a request addressed: its group, its resource as kind,
// its name, never a uid; WithObjectAt sets it, never over existing details,
// and leaves a Status with empty or identity coordinates byte-identical.
func TestWithObjectAt1811_TheRequestsCoordinates(t *testing.T) {
	gr := schema.GroupResource{Group: "composition.krateo.io", Resource: "fireworksapps"}
	got := marshal1811(t, WithObjectAt(response.New(http.StatusForbidden, errors.New("m")), gr, "child-2"))
	const want = `{"kind":"Status","apiVersion":"v1","status":"Failure","message":"m","reason":"Forbidden",` +
		`"details":{"name":"child-2","group":"composition.krateo.io","kind":"fireworksapps"},"code":403}`
	if got != want {
		t.Fatalf("WithObjectAt:\n got %s\nwant %s", got, want)
	}
	// The same coordinates as snowplow's own constructors name them, so a
	// request-built and a re-gate-built Status are one body.
	if a, o := ObjectAt(gr, "child-2"), ObjectOf(apierrors.NewForbidden(gr, "child-2", errors.New("x"))); a == nil || o == nil || !reflect.DeepEqual(*a, *o) {
		t.Fatalf("ObjectAt %+v != ObjectOf(NewForbidden) %+v", a, o)
	}
	if d := ObjectAt(schema.GroupResource{Resource: "configmaps"}, "catalog"); d == nil || !reflect.DeepEqual(*d, response.StatusDetails{Name: "catalog", Kind: "configmaps"}) {
		t.Fatalf("core group: %+v", d)
	}

	plain := marshal1811(t, response.New(http.StatusForbidden, errors.New("m")))
	for name, c := range map[string]struct {
		gr  schema.GroupResource
		obj string
	}{
		"empty":           {schema.GroupResource{}, ""},
		"per-user secret": {schema.GroupResource{Resource: "secrets"}, "alice-SNT1811-clientconfig"},
		"serviceaccounts": {schema.GroupResource{Resource: "serviceaccounts"}, "builder-SNT1811"},
		"users elsewhere": {schema.GroupResource{Group: "iam.example.io", Resource: "users"}, "alice-SNT1811"},
	} {
		if got := marshal1811(t, WithObjectAt(response.New(http.StatusForbidden, errors.New("m")), c.gr, c.obj)); got != plain {
			t.Errorf("%s: the Status changed:\n got %s\nwant %s", name, got, plain)
		}
	}

	st := TypeNotInstalledStatus(schema.GroupVersionResource{Group: "g.example.org", Version: "v1", Resource: "things"}, "m")
	before := marshal1811(t, st)
	if after := marshal1811(t, WithObjectAt(st, schema.GroupResource{Resource: "configmaps"}, "other")); after != before {
		t.Fatalf("existing details replaced:\nbefore %s\n after %s", before, after)
	}
	if WithObjectAt(nil, gr, "x") != nil {
		t.Fatal("WithObjectAt(nil) must return nil")
	}
}

// A subject named by its KIND (User, Group, ServiceAccount, UserExtra, UID),
// in any case and any group, is an identity just as its resource is: a typed
// Status that says Kind "User", Name "alice" carries no details.
func TestWithObject1811_IdentityKindsCarryNoDetails(t *testing.T) {
	for _, kind := range []string{
		"User", "user", "USER", "Users",
		"Group", "group", "GROUPS",
		"ServiceAccount", "serviceaccount", "SERVICEACCOUNTS",
		"UserExtra", "userextra", "UserExtras", "UserExtras/Scopes",
		"UID", "uid", "Uids",
	} {
		for _, group := range []string{"", "authentication.k8s.io", "iam.SNT1811.example.io"} {
			err := &apierrors.StatusError{ErrStatus: metav1.Status{
				Code: 403, Reason: metav1.StatusReasonForbidden,
				Details: &metav1.StatusDetails{Name: "alice-SNT1811", Group: group, Kind: kind, UID: "free text SNT1811"},
			}}
			if d := ObjectOf(err); d != nil {
				t.Errorf("kind %q group %q: identity coordinates kept: %+v", kind, group, d)
			}
			if d := ObjectAt(schema.GroupResource{Group: group, Resource: kind}, "alice-SNT1811"); d != nil {
				t.Errorf("ObjectAt kind %q group %q: identity coordinates kept: %+v", kind, group, d)
			}
		}
	}
	// The controls: kinds that merely contain a subject's word are objects.
	for _, kind := range []string{"ConfigMap", "UserProfile", "GroupVersion", "Secret", "fireworksapps", "useraccounts"} {
		err := &apierrors.StatusError{ErrStatus: metav1.Status{Details: &metav1.StatusDetails{Name: "x", Kind: kind}}}
		if d := ObjectOf(err); d == nil || d.Kind != kind {
			t.Errorf("kind %q lost its details: %+v", kind, d)
		}
	}
}
