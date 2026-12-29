package dispatchers_test

// refreshes_not_stored_test.go — a part whose answer has no key: it is served and not stored.
// The key of the part changes, and before that, after it, or both times the answer is not
// stored. The page is told under the name that it has sent: its last key, or one of its own
// making.
//
// REAL: /call with the RESTAction, the store and its rules, the bindings, the keys, /refreshes
// behind its sign-in check, the bytes of the stream. FAKED: the cluster and the service that
// one step asks; the check of the answer against the widget's CRD (there is none here).

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/handlers"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

// The list is read by snowplow, and narrowed for each person.
var notStoredList = map[string]any{"name": "found", "path": "/api/v1/namespaces/x/configmaps", "continueOnError": true, "errorKey": "foundErr",
	"userAccessFilter": map[string]any{"verb": "list", "group": "", "resource": "configmaps", "namespaceFrom": ".metadata.namespace"}}

// The object is read as the person.
var notStoredGet = map[string]any{"name": "one", "path": "/api/v1/namespaces/x/configmaps/y", "continueOnError": true, "errorKey": "oneErr"}

// notStoredAsk is a step that asks the service once the step after has run: one time, or for
// each element of the iterator. An answer with such a step in it is never stored.
func notStoredAsk(after, iterator, path string) map[string]any {
	dep := map[string]any{"name": after}
	if iterator != "" {
		dep["iterator"] = iterator
	}
	return map[string]any{"name": "events", "dependsOn": dep, "path": path, "continueOnError": true, "errorKey": "eventsErr",
		"endpointRef": map[string]any{"name": dispatchers.NotStoredService, "namespace": "krateo-system"}}
}

const (
	notStoredRows = `(.found.items // []) as $f | {rows: [$f[] | .data.v], gvr: (if ($f | length) > 0
  then {apiVersion: "v1", resource: "configmaps", name: $f[0].metadata.name, namespace: $f[0].metadata.namespace}
  else {apiVersion: "", resource: "", name: "", namespace: ""} end)}`
	notStoredOnly = `{rows: [.one.data.v | select(. != null)]}`

	notStoredRowsAsked = `{rows: ([.found.items[]? | .data.v] + [.events | .. | objects | .event? // empty])}`
	notStoredOnlyAsked = `{rows: ([.one.data.v | select(. != null)] + [.events | .. | objects | .event? // empty])}`
)

// notStoredShapes: whether the answer has a key with the object in it, and without it. Three
// things that look like a failure are none for the store: a step that is not served to the
// person, an object that is not there although snowplow watches its kind, and a shorter list.
var notStoredShapes = []struct {
	name          string
	part          dispatchers.NotStoredPart
	with, without bool
}{
	{"a reference to an object that is not found any more", dispatchers.NotStoredPart{Steps: []any{notStoredList}, Filter: notStoredRows, Reference: true}, true, false},
	{"the same without a reference", dispatchers.NotStoredPart{Steps: []any{notStoredList}, Filter: notStoredRows}, true, true},
	{"a step is not served, and another service is asked instead", dispatchers.NotStoredPart{Steps: []any{notStoredGet,
		notStoredAsk("one", `[select(.one.data.v == null) | {of: "y"}]`, `${ "/events?of=" + .of }`)}, Filter: notStoredOnlyAsked}, true, false},
	{"a step is not served, and nothing else fails", dispatchers.NotStoredPart{Steps: []any{notStoredGet}, Filter: notStoredOnly}, true, true},
	{"with the object another service is asked", dispatchers.NotStoredPart{Steps: []any{notStoredList,
		notStoredAsk("found", "[.found.items[]? | {of: .metadata.name}]", `${ "/events?of=" + .of }`)}, Filter: notStoredRowsAsked}, false, true},
	// Most parts without a key are like this one: something of the cluster, beside what a
	// service says each time it is asked.
	{"another service is asked, with the object and without it", dispatchers.NotStoredPart{Steps: []any{notStoredList,
		notStoredAsk("found", "", "/index")}, Filter: notStoredRowsAsked}, false, false},
}

// notStoredPage is a page with one part. keyed: it sends the key it knows, and until it knows
// one a key of its own making, as the guide says.
type notStoredPage struct {
	t             *testing.T
	w             *dispatchers.NotStoredWorld
	srv           *httptest.Server
	token         string
	keyed         bool
	key, own      string // the last key of an answer; one of its own making
	class, digest string
	last          dispatchers.NotStoredAnswer
}

func notStoredOpen(t *testing.T, key *rsa.PrivateKey, p dispatchers.NotStoredPart, keyed bool) *notStoredPage {
	t.Helper()
	w := dispatchers.NewNotStoredWorld(t, p)
	srv := httptest.NewServer(middleware.RefreshAuth(jwtutil.NewStaticKeySource(&key.PublicKey))(handlers.Refreshes()))
	t.Cleanup(srv.Close)
	user, groups := dispatchers.NotStoredPerson()
	token, err := jwtutil.CreateToken(jwtutil.CreateTokenOptions{Username: user, Groups: groups, Duration: time.Hour, KeyID: "not-stored", PrivateKey: key})
	if err != nil {
		t.Fatalf("HARNESS: %v", err)
	}
	return &notStoredPage{t: t, w: w, srv: srv, token: token, keyed: keyed, own: strings.Repeat("0a", 32), class: "widgets"}
}

// read reads the part. The answer must be a 200, with the object or without it as object says,
// and have a key and a digest, or neither. An answer without a key must not have been stored.
func (p *notStoredPage) read(when string, object, withKey bool) {
	p.t.Helper()
	declined, asked := p.w.Declined(), p.w.Asked()
	a := p.w.Call()
	p.last = a
	if a.Status != http.StatusOK {
		p.t.Fatalf("HARNESS: %s: status %d: %.300s", when, a.Status, a.Body)
	}
	if shown := strings.Contains(a.Body, dispatchers.NotStoredObject); shown != object {
		p.t.Fatalf("RED: %s: the answer has the object: %t, want %t", when, shown, object)
	}
	if (a.Key != "") != withKey || (a.Digest != "") != withKey {
		p.t.Fatalf("RED: %s: the answer has a key: %t, and a digest: %t, want %t", when, a.Key != "", a.Digest != "", withKey)
	}
	external := strings.Contains(a.Body, dispatchers.NotStoredEvent)
	if external != (p.w.Asked() > asked) || external && withKey {
		p.t.Fatalf("HARNESS: %s: the answer shows the service: %t, which was asked %d times", when, external, p.w.Asked()-asked)
	}
	if n := p.w.Declined() - declined; n != 0 && withKey || n != 1 && !withKey && !external {
		p.t.Fatalf("HARNESS: %s: %d answers were not stored because something had failed", when, n)
	}
	p.digest = a.Digest
	if withKey {
		if now := p.w.KeyNow(); a.Key != now {
			p.t.Fatalf("HARNESS: %s: the answer has another key than a subscription", when)
		}
		p.key, p.class = a.Key, a.Class
	}
}

// name is what the page sends as `key`, or knows its part by.
func (p *notStoredPage) name() string {
	if p.key == "" {
		return p.own
	}
	return p.key
}

type notStoredEvent struct{ kind, name, on string }

type notStoredStream struct {
	p      *notStoredPage
	name   string
	events chan notStoredEvent
	close  func()
}

// open opens a stream with what the page knows.
func (p *notStoredPage) open() *notStoredStream {
	p.t.Helper()
	c := p.w.Coordinate(p.class)
	if p.keyed {
		c["key"] = p.name()
	}
	if p.digest != "" {
		c["held"] = p.digest
	}
	body, err := json.Marshal([]any{c})
	if err != nil {
		p.t.Fatalf("HARNESS: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.t.Cleanup(cancel) // before the server ends
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.srv.URL, bytes.NewReader(body))
	if err != nil {
		p.t.Fatalf("HARNESS: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+p.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := p.srv.Client().Do(req)
	if err != nil {
		p.t.Fatalf("HARNESS: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		text, _ := io.ReadAll(resp.Body)
		p.t.Fatalf("RED: the stream has status %d: %.200s", resp.StatusCode, text)
	}
	s := &notStoredStream{p: p, name: p.name(), events: make(chan notStoredEvent, 256), close: cancel}
	go func() {
		defer func() { _ = resp.Body.Close() }()
		kind := ""
		for lines := bufio.NewScanner(resp.Body); lines.Scan(); {
			if k, ok := strings.CutPrefix(lines.Text(), "event: "); ok {
				kind = k
			} else if d, ok := strings.CutPrefix(lines.Text(), "data: "); ok {
				name, on, _ := strings.Cut(d, " ")
				s.events <- notStoredEvent{kind, name, on}
			}
		}
	}()
	return s
}

// say is an event in words.
func (s *notStoredStream) say(e notStoredEvent) string {
	word := func(k string) string {
		switch k {
		case s.name:
			return "the page's key"
		case s.p.w.KeyNow():
			return "the key of now"
		case "", "none":
			return k
		}
		return "another key"
	}
	return strings.TrimSpace(e.kind + ": " + word(e.name) + " " + word(e.on))
}

// next is what comes until enough is there, and then for a moment more, for one too many.
func (s *notStoredStream) next(enough func([]notStoredEvent) bool) (got []notStoredEvent) {
	for late := time.After(5 * time.Second); !enough(got); {
		select {
		case e := <-s.events:
			got = append(got, e)
		case <-late:
			return got
		}
	}
	for over := time.After(300 * time.Millisecond); ; {
		select {
		case e := <-s.events:
			got = append(got, e)
		case <-over:
			return got
		}
	}
}

// says: these events come, and no other.
func (s *notStoredStream) says(when string, want ...string) {
	s.p.t.Helper()
	got := []string{}
	for _, e := range s.next(func(got []notStoredEvent) bool { return len(got) >= len(want) }) {
		got = append(got, s.say(e))
	}
	if !slices.Equal(got, want) {
		s.p.t.Errorf("RED: %s: the events say %q, want %q", when, got, want)
	}
}

const notStoredTold = "refresh: the page's key the key of now"

// told: at least one event comes, each under the key that the page has sent, and the last
// one says the key of now. One change of the key can bring two.
func (s *notStoredStream) told(when string) {
	s.p.t.Helper()
	is := func(e notStoredEvent) bool { return s.say(e) == notStoredTold }
	got := s.next(func(got []notStoredEvent) bool { return len(got) > 0 && is(got[len(got)-1]) })
	if len(got) == 0 {
		s.p.t.Errorf("RED: %s: no event has come", when)
		return
	}
	for _, e := range got {
		if e.kind != "refresh" || e.name != s.name {
			s.p.t.Errorf("RED: %s: an event that the page can't match: %q", when, s.say(e))
		}
	}
	if !is(got[len(got)-1]) {
		s.p.t.Errorf("RED: %s: the last event says %q, want %q", when, s.say(got[len(got)-1]), notStoredTold)
	}
}

// expected is what an opening says when nothing has changed since the last answer: nothing if
// that answer is stored, and else one event each time.
func expected(stored bool) []string {
	if stored {
		return []string{}
	}
	return []string{notStoredTold}
}

func notStoredKey(t *testing.T) *rsa.PrivateKey {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("HARNESS: %v", err)
	}
	return key
}

func TestRefreshesKey_APartWithoutAStoredAnswer(t *testing.T) {
	key := notStoredKey(t)
	for _, shape := range notStoredShapes {
		t.Run(shape.name+", the key changes before the stream opens", func(t *testing.T) {
			p := notStoredOpen(t, key, shape.part, true)
			p.read("with the object", true, shape.with)
			p.w.ChangeKey(t, false)

			s := p.open()
			s.says("the key has changed, and the stream opens", notStoredTold)
			s.close()
			p.read("without the object", false, shape.without)

			s = p.open()
			s.says("the stream opens again, and nothing has changed", expected(shape.without)...)
			p.w.ChangeKey(t, true)
			s.told("the key changes again")
			s.close()
			p.read("with the object again", true, shape.with)
			s = p.open()
			s.says("the stream opens once more, and nothing has changed", expected(shape.with)...)
			s.close()
		})
		t.Run(shape.name+", the key changes while the stream is open", func(t *testing.T) {
			p := notStoredOpen(t, key, shape.part, true)
			p.read("with the object", true, shape.with)
			s := p.open()
			s.says("the stream opens", expected(shape.with)...)
			p.w.ChangeKey(t, false)
			s.told("the key changes")
			p.read("without the object", false, shape.without)
			if !shape.without {
				s.says("the page has read, and nothing is stored") // what a stored one says is not looked at here
			}
			p.w.ChangeKey(t, true)
			s.next(func(got []notStoredEvent) bool { return true })
			p.w.ChangeKey(t, false)
			s.told("the key changes for the third time")
			s.close()
		})
	}
}
