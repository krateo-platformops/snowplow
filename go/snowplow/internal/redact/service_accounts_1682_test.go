package redact

import (
	"reflect"
	"strings"
	"testing"
)

func TestServiceAccountsIn_1682_PositiveExtractionOnly(t *testing.T) {
	const sa = "system:serviceaccount:krateo-system:snowplow"
	long := "system:serviceaccount:ns:" + strings.Repeat("a", 254)
	for _, c := range []struct {
		name, msg string
		want      []string
	}{
		{"quoted RBAC form", `User "` + sa + `" cannot get resource "secrets"`, []string{sa}},
		{"escaped quotes", `{"message":"User \"` + sa + `\" cannot list"}`, []string{sa}},
		{"user and SA, only the SA", `user alice@corp.com and ` + sa + ` denied; requested by bob@corp.com; username=carol`, []string{sa}},
		{"dedup, order, trailing dot", sa + ` then system:serviceaccount:a:b and ` + sa + `.`, []string{sa, "system:serviceaccount:a:b"}},
		{"username= form", `username=` + sa, []string{sa}},
		{"email-shaped name", `system:serviceaccount:ns:alice@corp.com`, nil},
		{"over-long name", long, nil},
		{"over-long namespace", "system:serviceaccount:" + strings.Repeat("a", 64) + ":x", nil},
		{"no system prefix", `serviceaccount:ns:name`, nil},
		{"embedded in a longer token", `xsystem:serviceaccount:ns:name`, nil},
		{"uppercase", `system:serviceaccount:NS:name`, nil},
		{"plain users", `user alice@corp.com requested by alice username=alice`, nil},
	} {
		if got := ServiceAccountsIn(c.msg); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
	var many []string
	for i := 0; i < 20; i++ {
		many = append(many, "system:serviceaccount:ns:sa"+strings.Repeat("a", i))
	}
	if got := ServiceAccountsIn(strings.Join(many, " ")); len(got) != maxServiceAccountsIn {
		t.Errorf("the count is capped at %d, got %d", maxServiceAccountsIn, len(got))
	}
	if a := serviceAccountsAttr(serviceAccountsOf("nobody")); a.Key != "" {
		t.Errorf("no service account: no attribute, got %v", a)
	}
	if a := serviceAccountsAttr(serviceAccountsOf("x " + sa)); a.Key != "service_accounts" || a.Value.String() != sa {
		t.Errorf("attr = %v", a)
	}
}
