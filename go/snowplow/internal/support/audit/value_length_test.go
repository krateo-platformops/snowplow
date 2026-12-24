package audit

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	krateoaudit "github.com/krateo-platformops/audit"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/support/otlpsize"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/logtest"
)

// Each text field of the Event, the caller and the request are too long in turn, in
// characters of four bytes that do not end at the limit. Whatever the shared writer
// makes of it, no text on the record is longer than the limit or ends inside a
// character, and the body names exactly the keys that were cut.
func TestValueLength_EveryTextValueOfARecord(t *testing.T) {
	long := "a" + strings.Repeat("😀", 2000) // 8001 bytes; 4096 is inside a character
	kept := long[:4093]
	alice := jwtutil.UserInfo{Username: "alice", Groups: []string{"devs"}, Principal: jwtutil.PrincipalHuman}

	type record struct {
		ev  Event
		ui  jwtutil.UserInfo
		uri string
	}
	cases := map[string]record{}
	for f := range reflect.TypeFor[Event]().NumField() {
		c, name := record{ui: alice}, reflect.TypeFor[Event]().Field(f).Name
		c.ev.Outcome = OutcomeSuccess
		switch p := reflect.ValueOf(&c.ev).Elem().Field(f).Addr().Interface().(type) {
		case *string:
			*p = long
		case *[]string:
			*p = []string{"short", long}
		case *krateoaudit.CauseRef:
			*p = krateoaudit.CauseRef{Group: long, Version: long, Resource: long, Namespace: long, Name: long, UID: long}
		default:
			continue
		}
		cases[name] = c
	}
	cases["the caller"] = record{ui: jwtutil.UserInfo{Username: long, Groups: []string{"devs", long}, Principal: jwtutil.PrincipalHuman,
		Act: &jwtutil.Actor{Sub: long, Principal: jwtutil.PrincipalAgent}}}
	cases["the request"] = record{ui: alice, uri: long}

	values := map[string]attribute.Value{} // every value that was cut
	for name, c := range cases {
		req := httptest.NewRequest(http.MethodPost, "/call", nil)
		req.URL.RawQuery = c.uri
		ctx := withReceivedRequest(xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(c.ui)), req)
		rec := logtest.NewRecorder()
		New(rec.Logger("test")).Emit(ctx, c.ev)
		recs := flattenRecords(rec.Result())
		if len(recs) != 1 {
			t.Fatalf("%s: %d records, want 1", name, len(recs))
		}
		text, said := shortened(recs[0].Body.AsString())
		if name == "Message" && (text != kept || said["message"] != "8001") {
			t.Errorf("RED: the body has %d bytes of a long message and says %v", len(text), said)
		}
		delete(said, "message")
		for _, kv := range recs[0].Attributes {
			k := string(kv.Key)
			texts, had := []string{kv.Value.AsString()}, ""
			if kv.Value.Type() == attribute.STRINGSLICE {
				texts = kv.Value.AsStringSlice()
			}
			for _, s := range texts {
				if len(s) > 4096 || !utf8.ValidString(s) {
					t.Errorf("RED: %s: %s has %d bytes, valid UTF-8: %t; want at most 4096 of whole characters", name, k, len(s), utf8.ValidString(s))
				}
				if len(s) > 4096-utf8.UTFMax {
					values[k] = kv.Value
					had = "the bytes it had"
					if kv.Value.Type() == attribute.STRINGSLICE {
						had = fmt.Sprint(len(texts))
					} else if n, _ := strconv.Atoi(said[k]); n >= len(long) {
						had = said[k]
					}
				}
			}
			if said[k] != had {
				t.Errorf("RED: %s: the body says %q of %s, want %q", name, said[k], k, had)
			}
			delete(said, k)
		}
		if len(said) > 0 {
			t.Errorf("RED: %s: the body names keys the record does not have: %v", name, said)
		}
	}
	// The values themselves, so that the loop above did not look at short ones only.
	for k, want := range map[string]string{
		krateoaudit.KeyUserName:           kept,
		krateoaudit.KeyLegacyEndUserID:    kept,
		krateoaudit.KeyOnBehalfOf:         kept,
		krateoaudit.KeyAction:             kept,
		krateoaudit.KeyVerb:               kept,
		krateoaudit.KeyNamespace:          kept,
		krateoaudit.KeyObjectResource:     kept,
		krateoaudit.KeyObjectName:         kept,
		krateoaudit.KeyHTTPMethodOriginal: kept,
		krateoaudit.KeyRESTActionName:     kept,
		krateoaudit.KeyURLPath:            kept,
		krateoaudit.KeyServerAddress:      kept,
		"k8s.resource.name":               kept, // the v0.3 key beside the object's name
		krateoaudit.KeyRequestURI:         ("/call?" + long)[:4095],
	} {
		if s := values[k].AsString(); s != want {
			t.Errorf("%s has %d bytes, want the first %d of what was given", k, len(s), len(want))
		}
	}
	if v := values[krateoaudit.KeyUserRoles].AsStringSlice(); !slices.Equal(v, []string{"devs", kept}) {
		t.Errorf("%s: %d entries, want devs and the first 4093 bytes of the other", krateoaudit.KeyUserRoles, len(v))
	}
	if v := values[krateoaudit.KeyDelegation].AsStringSlice(); len(v) != 2 {
		t.Errorf("%s: %d entries, want 2", krateoaudit.KeyDelegation, len(v))
	}
}

// shortened is a record's body without its mark, and what the mark says: each key
// with what it had.
func shortened(body string) (text string, said map[string]string) {
	said = map[string]string{}
	i := strings.LastIndex(body, "(value_length: ")
	if i < 0 {
		return body, said
	}
	for _, e := range strings.Split(strings.TrimSuffix(body[i+len("(value_length: "):], ")"), ", ") {
		k, n, _ := strings.Cut(e, " ")
		said[k] = n
	}
	return strings.TrimSuffix(body[:i], " "), said
}

// sourceIPsOf is what the record of a request with these header lines says.
func sourceIPsOf(t *testing.T, realIP string, forwarded ...string) (ips []string, said string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/call", nil)
	req.RemoteAddr = "192.0.2.1:4000"
	if realIP != "" {
		req.Header.Set("X-Real-Ip", realIP)
	}
	if len(forwarded) > 0 {
		req.Header["X-Forwarded-For"] = forwarded
	}
	rec := logtest.NewRecorder()
	New(rec.Logger("test")).Emit(withReceivedRequest(actorCtx(), req), Event{Action: "call", HTTPMethod: http.MethodPost, Verb: "create", Version: "v1", Resource: "configmaps", Outcome: OutcomeSuccess})
	recs := flattenRecords(rec.Result())
	if len(recs) != 1 {
		t.Fatalf("%d records, want 1", len(recs))
	}
	for _, kv := range recs[0].Attributes {
		if kv.Key == AttrSourceIPs {
			ips = kv.Value.AsStringSlice()
		}
	}
	_, all := shortened(recs[0].Body.AsString())
	return ips, all[AttrSourceIPs]
}

// addresses is n different addresses.
func addresses(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("10.%d.%d.%d", i>>16, i>>8&255, i&255)
	}
	return out
}

// The record has the last 32 source addresses in their order, the peer's last, and
// says how many there were.
func TestValueLength_SourceIPs(t *testing.T) {
	const peer = "192.0.2.1"
	some, many := addresses(40), addresses(36_000)
	line := strings.Join(many, ", ")
	if len(line) < 410_000 {
		t.Fatalf("the line has %d bytes, want 410000", len(line))
	}
	line = line[strings.LastIndex(line[:len(line)-410_000], ",")+1:]
	inLine := strings.Count(line, ",") + 1
	var lines []string // the same addresses in 90 header lines
	per := inLine/90 + 1
	for part := range slices.Chunk(many[len(many)-inLine:], per) {
		lines = append(lines, strings.Join(part, ","))
	}
	if len(lines) != 90 {
		t.Fatalf("%d lines, want 90", len(lines))
	}
	first := many[len(many)-inLine:][:per]
	widest := slices.Repeat([]string{"2001:1111:2222:3333:4444:5555:6666:7777"}, 40)
	small := strings.TrimSuffix(strings.Repeat("::1,", 102_500), ",")

	for name, c := range map[string]struct {
		realIP    string
		forwarded []string
		want      []string
		said      string
	}{
		"none":                               {"", nil, []string{peer}, ""},
		"31 and the peer":                    {"", []string{strings.Join(some[:31], ",")}, append(slices.Clone(some[:31]), peer), ""},
		"32 and the peer":                    {"", []string{strings.Join(some[:32], ",")}, append(slices.Clone(some[1:32]), peer), "33"},
		"32, the peer the last":              {"", []string{strings.Join(append(slices.Clone(some[:31]), peer), " , ")}, append(slices.Clone(some[:31]), peer), ""},
		"31, X-Real-Ip and the peer":         {some[39], []string{strings.Join(some[:31], ",")}, append(slices.Clone(some[1:31]), some[39], peer), "33"},
		"what is no address is not an entry": {"", []string{"unknown,," + strings.Join(some[:31], ",_x,") + ","}, append(slices.Clone(some[:31]), peer), ""},
		"410,000 bytes in one line":          {"", []string{line}, append(slices.Clone(many[len(many)-31:]), peer), fmt.Sprint(inLine + 1)},
		"410,000 bytes in 90 lines":          {"", lines, append(slices.Clone(first[len(first)-31:]), peer), fmt.Sprint(per + 1)}, // the apiserver's rule: the first line
		"the shortest":                       {"", []string{small}, append(slices.Repeat([]string{"::1"}, 31), peer), "102501"},
		"the longest":                        {"", []string{strings.Join(widest, ",")}, append(slices.Clone(widest[:31]), peer), "41"},
		"410,000 bytes and no address":       {"", []string{strings.Repeat(",x", 205_000)}, []string{peer}, ""},
		"one address before 410,000 bytes":   {"", []string{some[0] + strings.Repeat(",x", 205_000)}, []string{some[0], peer}, ""},
	} {
		got, said := sourceIPsOf(t, c.realIP, c.forwarded...)
		if !slices.Equal(got, c.want) {
			t.Errorf("RED: %s: %d addresses %q, want %d %q", name, len(got), got[:min(len(got), 40)], len(c.want), c.want)
		}
		if said != c.said {
			t.Errorf("RED: %s: the body says %q, want %q", name, said, c.said)
		}
		if n := len(strings.Join(got, ",")); n > 2048 {
			t.Errorf("RED: %s: the addresses have %d bytes, want at most 2048", name, n)
		}
	}

	// Only the end of the header is parsed.
	r := &receivedRequest{remoteAddr: "192.0.2.1:4000", forwardedFor: small}
	if n := testing.AllocsPerRun(5, func() { _ = r.facts() }); n > 1000 {
		t.Errorf("RED: reading 102,500 addresses took %.0f allocations, want those of 32", n)
	}
}

// A record over the size limit loses the ends of its largest values, and the source
// IPs their beginning, until it fits; the rest of it stays.
func TestValueLength_ARecordOverTheLimitIsShortened(t *testing.T) {
	ips := addresses(30_000)
	groups := slices.Repeat([]string{"a"}, 200_000)
	var r log.Record
	r.SetEventName("audit")
	r.SetBody(attribute.StringValue("done"))
	r.AddAttributes(attribute.String(krateoaudit.KeyUserName, "alice"), attribute.StringSlice(krateoaudit.KeyUserRoles, groups),
		attribute.StringSlice(AttrSourceIPs, ips), attribute.String(AttrRequestURI, "/call"))
	rec := logtest.NewRecorder()
	boundedValues{Logger: rec.Logger("test")}.Emit(context.Background(), r)
	recs := flattenRecords(rec.Result())
	if len(recs) != 1 {
		t.Fatalf("RED: %d records, want 1", len(recs))
	}
	size, got := 0, map[string]attribute.Value{}
	for _, kv := range recs[0].Attributes {
		size += otlpsize.Attribute(kv)
		got[string(kv.Key)] = kv.Value
	}
	size = otlpsize.Record("", "audit", recs[0].Body, size)
	if size > 120_000 || size < 80_000 {
		t.Errorf("RED: the record has %d bytes, want at most 120000 and not far less", size)
	}
	if b, want := recs[0].Body.AsString(), "done (value_length: user.roles 200000, krateo.request.source_ips 30000)"; b != want {
		t.Errorf("RED: the body is %q, want %q", b, want)
	}
	if v := got[AttrSourceIPs].AsStringSlice(); len(v) == 0 || !slices.Equal(v, ips[len(ips)-len(v):]) {
		t.Errorf("RED: %d source addresses, not the last ones", len(v))
	}
	if n := len(got[krateoaudit.KeyUserRoles].AsStringSlice()); n < 1000 {
		t.Errorf("RED: %d groups are left", n)
	}
	if got[krateoaudit.KeyUserName].AsString() != "alice" || got[AttrRequestURI].AsString() != "/call" {
		t.Error("RED: a value that is not large changed")
	}
}

// A text of a format is on the record as it is or not at all: the first bytes of a JSON
// array are no JSON array. The body says that it was there.
func TestValueLength_AValueOfAFormatIsNotCut(t *testing.T) {
	const key = krateoaudit.KeyIdentityClaim
	claim := func(n int) string {
		c := `["oidc","https://issuer.example","` + strings.Repeat("s", n) + `"]`
		if err := krateoaudit.ValidValue(key, c); err != nil {
			t.Fatalf("SETUP: %v", err)
		}
		return c
	}
	check := func(name string, recs []logtest.Record, want, said string) {
		t.Helper()
		if len(recs) != 1 {
			t.Fatalf("%s: %d records, want 1", name, len(recs))
		}
		got := ""
		for _, kv := range recs[0].Attributes {
			if string(kv.Key) == key {
				got = kv.Value.AsString()
			}
		}
		_, all := shortened(recs[0].Body.AsString())
		if got != want || all[key] != said {
			t.Errorf("RED: %s: the claim has %d bytes and the body says %q, want %d and %q", name, len(got), all[key], len(want), said)
		}
	}
	for name, c := range map[string]struct{ claim, want, said string }{
		"at the limit": {claim(4096 - len(claim(1)) + 1), claim(4096 - len(claim(1)) + 1), ""},
		"longer":       {claim(5000), "", fmt.Sprint(len(claim(5000)))},
	} {
		rec := logtest.NewRecorder()
		New(rec.Logger("test")).Emit(actorCtx(), Event{Action: "login", IdentityClaim: c.claim, Outcome: OutcomeSuccess})
		check(name, flattenRecords(rec.Result()), c.want, c.said)
	}

	// The same when the record as a whole is too large.
	var r log.Record
	r.AddAttributes(attribute.String(key, claim(4000)))
	for i := range 60 {
		r.AddAttributes(attribute.String(fmt.Sprintf("k%d", i), strings.Repeat("x", 4096)))
	}
	rec := logtest.NewRecorder()
	boundedValues{Logger: rec.Logger("test")}.Emit(context.Background(), r)
	check("a large record", flattenRecords(rec.Result()), "", fmt.Sprint(len(claim(4000))))
}

// At the limit a record goes on as it is; one byte more is cut, and nothing else on
// the record changes.
func TestValueLength_TheLimitAndTheRestOfTheRecord(t *testing.T) {
	full := strings.Repeat("x", 4096)
	at := time.Date(2026, 12, 24, 10, 0, 0, 1, time.UTC)
	for name, c := range map[string]struct{ value, message, wantValue, wantBody string }{
		"at the limit":     {full, full, full, full},
		"one byte more":    {full + "x", "m", full, "m (value_length: k 4097)"},
		"spaces stay":      {full + "x", "  m ", full, "  m  (value_length: k 4097)"},
		"no message":       {full + "x", "", full, "(value_length: k 4097)"},
		"the message only": {"v", full + "yz", "v", full + " (value_length: message 4098)"},
	} {
		var r log.Record
		r.SetTimestamp(at)
		r.SetObservedTimestamp(at.Add(time.Second))
		r.SetEventName("audit")
		r.SetSeverity(log.SeverityError)
		r.SetSeverityText("ERROR")
		r.SetBody(attribute.StringValue(c.message))
		r.AddAttributes(attribute.Int64("before", 7), attribute.String("k", c.value), attribute.Bool("after", true),
			attribute.StringSlice("list", []string{"a", "b"}), attribute.String("e", ""), attribute.String("z", "last"))
		rec := logtest.NewRecorder()
		boundedValues{Logger: rec.Logger("test")}.Emit(context.Background(), r)
		recs := flattenRecords(rec.Result())
		if len(recs) != 1 {
			t.Fatalf("%s: %d records, want 1", name, len(recs))
		}
		g := recs[0]
		if b := g.Body.AsString(); b != c.wantBody {
			t.Errorf("RED: %s: the body has %d bytes and ends …%q, want %d bytes, …%q", name, len(b), b[max(0, len(b)-40):], len(c.wantBody), c.wantBody[max(0, len(c.wantBody)-40):])
		}
		if !g.Timestamp.Equal(at) || !g.ObservedTimestamp.Equal(at.Add(time.Second)) || g.EventName != "audit" || g.Severity != log.SeverityError || g.SeverityText != "ERROR" {
			t.Errorf("RED: %s: times, event name or severity changed: %v %v %q %v %q", name, g.Timestamp, g.ObservedTimestamp, g.EventName, g.Severity, g.SeverityText)
		}
		want := []attribute.KeyValue{attribute.Int64("before", 7), attribute.String("k", c.wantValue), attribute.Bool("after", true),
			attribute.StringSlice("list", []string{"a", "b"}), attribute.String("e", ""), attribute.String("z", "last")}
		if !reflect.DeepEqual(g.Attributes, want) {
			t.Errorf("RED: %s: the attributes are not the same but for the cut value: %d of %d", name, len(g.Attributes), len(want))
		}
	}
}
