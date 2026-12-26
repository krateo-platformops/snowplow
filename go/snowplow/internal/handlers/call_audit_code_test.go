package handlers

import (
	"net/http"
	"strconv"
	"testing"
)

// A successful write's record carries the code the apiserver answered: a PUT and a
// server-side apply answer 201 when they created the object. The caller's own answer stays 200.
func TestCall_TheRecordCarriesTheCodeTheAPIServerAnswered(t *testing.T) {
	for _, c := range []struct {
		name, method string
		dryRun       bool
		code         int
	}{
		{"create", http.MethodPost, false, http.StatusCreated},
		{"update", http.MethodPut, false, http.StatusOK},
		{"update that created", http.MethodPut, false, http.StatusCreated},
		{"patch", http.MethodPatch, false, http.StatusOK},
		{"patch that created", http.MethodPatch, false, http.StatusCreated},
		{"delete", http.MethodDelete, false, http.StatusOK},
		{"delete, accepted", http.MethodDelete, false, http.StatusAccepted},
		{"dry run of a create", http.MethodPost, true, http.StatusCreated},
	} {
		t.Run(c.name, func(t *testing.T) {
			api, ep := newFakeAPI443(t)
			api.respond(c.code, cmResponse957)
			rec := recorder957(t)
			h, target, body := Call(), "/call?", cmRequest957
			if c.dryRun {
				h, target = CallDryRun(), "/call/dry-run?"
			}
			if c.method == http.MethodDelete {
				body = ""
			}
			if w := serve443(h, ep, c.method, target+cmQuery443, body); w.Code != http.StatusOK {
				t.Fatalf("the caller got %d, want 200: %s", w.Code, w.Body)
			}
			got := oneRecord1298(t, rec).attrs
			if got["outcome"] != "success" || got["http.response.status_code"] != strconv.Itoa(c.code) {
				t.Errorf("RED: outcome %q, code %q, want success, %d", got["outcome"], got["http.response.status_code"], c.code)
			}
		})
	}
}
