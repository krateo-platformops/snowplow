package cache

// group_names_as_they_come_test.go — group names are used exactly as they come: from the
// certificate of a sign-in, in the keys of what is kept in memory, and on the wire when
// snowplow reads as a group. See the file of the same name in internal/rbac/evaltest.

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
)

// groupNames are six different groups.
var groupNames = []string{"/a/admins", "/admins", "admins", "/A/admins", "/a/admins/", "a/admins"}

func TestGroupNamesAsTheyCome_Certificate(t *testing.T) {
	liHooked(t)
	SyncLearnedFromSecretsForTest([]*corev1.Secret{
		liSecret(t, "erin-clientconfig", "erin", groupNames, time.Now().Add(-time.Hour), "1"),
	})
	want := slices.Sorted(slices.Values(groupNames))
	got := LearnedIdentitiesSnapshot()
	if len(got) != 1 || !slices.Equal(got[0].Groups, want) {
		t.Fatalf("RED: the certificate names the groups %q, read were %+v", want, got)
	}
}

// Sets of groups that are not the same never have the same key.
func TestGroupNamesAsTheyCome_MemoKeys(t *testing.T) {
	sets := [][]string{{"/a", "b"}, {"/a b"}, {"/ab"}, {"/a,b"}, {"/a/b"}, {"/a"}, {"b"}, groupNames}
	for _, name := range groupNames {
		sets = append(sets, []string{name})
	}
	for memo, keyOf := range map[string]func(groups []string) string{
		"resolved RESTActions": func(groups []string) string {
			return (*SeedResolveMemo)(nil).Key("ns", "list", "erin", groups, "class", "", 0, 0)
		},
		"learned classes": func(groups []string) string { return LearnedClassKey("erin", groups) },
	} {
		seen := map[string][]string{}
		for _, set := range sets {
			key := keyOf(set)
			if other, taken := seen[key]; taken {
				t.Errorf("RED: %s: %q and %q have the same key", memo, other, set)
			}
			seen[key] = set
			turned := slices.Clone(set)
			slices.Reverse(turned)
			if keyOf(turned) != key {
				t.Errorf("RED: %s: %q has another key the other way round", memo, set)
			}
		}
	}
}

func TestGroupNamesAsTheyCome_Impersonation(t *testing.T) {
	withImpersonationAvailable(t, true)
	sent := make(chan http.Header, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { sent <- r.Header.Clone() }))
	t.Cleanup(srv.Close)
	for user, wantUser := range map[string]string{"erin": "erin", "": CohortPlaceholderUsername} {
		cfg := ImpersonatingRESTConfig(&rest.Config{Host: srv.URL}, user, groupNames)
		if cfg == nil {
			t.Fatalf("PRECONDITION: no config that impersonates %q", user)
		}
		client, err := rest.HTTPClientFor(cfg)
		if err != nil {
			t.Fatalf("HTTPClientFor: %v", err)
		}
		resp, err := client.Get(srv.URL + "/api")
		if err != nil {
			t.Fatalf("GET: %v", err)
		}
		_ = resp.Body.Close()
		got := <-sent
		if groups := got.Values("Impersonate-Group"); !slices.Equal(groups, groupNames) {
			t.Errorf("RED: user %q: the groups on the wire are %q, want %q", user, groups, groupNames)
		}
		if u := got.Get("Impersonate-User"); u != wantUser {
			t.Errorf("RED: the user on the wire is %q, want %q", u, wantUser)
		}
	}
}
