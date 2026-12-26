package audit

import (
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"unicode/utf8"

	krateoaudit "github.com/krateo-platformops/audit"
	"github.com/krateo-platformops/audit/audittest"
	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/log/logtest"
	sdklog "go.opentelemetry.io/otel/sdk/log"
)

// Each text field of the Event, the caller and the request are too long in turn, in
// characters of four bytes that do not end at the limit. No text on the record is
// longer than the limit or ends inside a character, and a record with a part of a text
// is marked: name_cut for a name, value_length for anything else. A text that is not on
// it at all is marked only when its length was the reason, and then its length is there.
// A list that lacks its long entry is marked value_left_out alone, without a length: that
// is for a value that is not on the record at all.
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

	values, marked := map[string]attribute.Value{}, map[string][]string{} // every value that was cut, and the marks of its record
	lacking, gone := map[string]bool{}, map[string]bool{}                 // the fields whose list lacks its long entry, and those that are not there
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
		marks, cut, short, leftOut := sizeMarks(recs[0].Attributes), name == "Message", false, int64(-1) // -1: the key is not there
		if body := recs[0].Body.AsString(); name == "Message" && body != kept {
			t.Errorf("RED: the body has %d bytes of a long message, want %d", len(body), len(kept))
		}
		for _, kv := range recs[0].Attributes {
			k, texts, most := string(kv.Key), []string{kv.Value.AsString()}, krateoaudit.MaxValueBytes
			if kv.Value.Type() == attribute.STRINGSLICE {
				texts, most = kv.Value.AsStringSlice(), krateoaudit.MaxAccessEntryBytes
				short = short || slices.Equal(texts, []string{"short"}) // the long one is left out
			}
			if k == keyLeftOutBytes {
				leftOut = kv.Value.AsInt64()
			}
			for _, s := range texts {
				if len(s) > most || !utf8.ValidString(s) {
					t.Errorf("RED: %s: %s has %d bytes, valid UTF-8: %t; want at most %d of whole characters", name, k, len(s), utf8.ValidString(s), most)
				}
				if strings.Contains(s, long[:201]) {
					values[k], marked[k], cut = kv.Value, marks, true
				}
			}
		}
		if cut && len(marks) == 0 {
			t.Errorf("RED: %s: a value is not whole, and nothing says so", name)
		}
		if short && !slices.Equal(marks, []string{markerValueLeftOut}) {
			t.Errorf("RED: %s: the list lacks its long entry, and the record is marked %v, want %s alone", name, marks, markerValueLeftOut)
		}
		left, length := slices.Contains(marks, markerValueLeftOut), int64(-1)
		if left && !short {
			length = int64(len(long))
		}
		if leftOut != length {
			t.Errorf("RED: %s: marked %v, and %s is %d, want %d (-1: no such key): only a value that is not there at all has its length there", name, marks, keyLeftOutBytes, leftOut, length)
		}
		if len(marks) > 0 && !cut && !left {
			t.Errorf("RED: %s: marked %v, and every value is whole", name, marks)
		}
		lacking[name], gone[name] = short, left && !short
	}
	// Both ways to leave something out were seen.
	if !lacking["ChangedFields"] || !lacking["RequiredActions"] || !gone["ContentSHA256"] {
		t.Errorf("RED: a list without its long entry: ChangedFields %t, RequiredActions %t; a hash that is not there: %t; want all three", lacking["ChangedFields"], lacking["RequiredActions"], gone["ContentSHA256"])
	}
	// The values themselves, so that the loop above did not look at short ones only.
	// What else than a person, an object, a host and a path says what was done to what has
	// up to 256 bytes, and is marked as a name. Every other text has up to 4096.
	const name, text, some = krateoaudit.MarkerNameCut, krateoaudit.MarkerValueLength, "a beginning"
	for k, want := range map[string][2]string{
		krateoaudit.KeyUserName:           {kept, name},
		krateoaudit.KeyLegacyEndUserID:    {kept, name},
		krateoaudit.KeyOnBehalfOf:         {kept, name},
		krateoaudit.KeyAction:             {some, name},
		krateoaudit.KeyVerb:               {some, name},
		krateoaudit.KeyNamespace:          {some, name},
		krateoaudit.KeyObjectResource:     {some, name},
		krateoaudit.KeyObjectName:         {kept, name},
		krateoaudit.KeyHTTPMethodOriginal: {kept, text},
		krateoaudit.KeyRESTActionName:     {kept, name},
		krateoaudit.KeyURLPath:            {kept, text},
		krateoaudit.KeyServerAddress:      {kept, name},
		"k8s.resource.name":               {kept, name}, // the v0.3 key beside the object's name
		krateoaudit.KeyRequestURI:         {("/call?" + long)[:4095], text},
	} {
		if s := values[k].AsString(); want[0] == some && (len(s) < 253 || !strings.HasPrefix(long, s)) || want[0] != some && s != want[0] {
			t.Errorf("RED: %s has %d bytes, want the beginning of what was given: %.60q", k, len(s), want[0])
		}
		if !slices.Contains(marked[k], want[1]) {
			t.Errorf("RED: %s was cut and its record is marked %v, want %s", k, marked[k], want[1])
		}
	}
	if v := values[krateoaudit.KeyDelegation].AsStringSlice(); len(v) != 2 {
		t.Errorf("RED: %s: %d entries, want 2", krateoaudit.KeyDelegation, len(v))
	}
	if v := values[krateoaudit.KeyUserRoles].AsStringSlice(); len(v) != 2 || !slices.Contains(marked[krateoaudit.KeyUserRoles], name) {
		t.Errorf("RED: %s: %d entries and the marks %v, want both groups, the long one cut, and %s", krateoaudit.KeyUserRoles, len(v), marked[krateoaudit.KeyUserRoles], name)
	}
}

// What a record says about what is not whole, beside the marks with a constant.
const (
	markerValueLeftOut = "value_left_out"
	markerRolesCut     = "roles_cut"
	keyLeftOutBytes    = "krateo.audit.left_out_bytes"
	keyRolesCount      = "krateo.audit.user.roles_count"
)

// sizeMarks are the marks of a record that say that something was too long for it.
func sizeMarks(attrs []attribute.KeyValue) []string {
	var out []string
	for _, kv := range attrs {
		if string(kv.Key) != krateoaudit.KeyIncomplete {
			continue
		}
		for _, m := range strings.Split(kv.Value.AsString(), ",") {
			switch m {
			case krateoaudit.MarkerValueLength, krateoaudit.MarkerNameCut, krateoaudit.MarkerSourceIPsCut, markerValueLeftOut, markerRolesCut:
				out = append(out, m)
			}
		}
	}
	return out
}

// A name at the limit is on the record as it is, with no mark; one byte more is cut and
// marked, on the v0.3 key too.
func TestValueLength_AtTheLimit(t *testing.T) {
	full := strings.Repeat("x", krateoaudit.MaxValueBytes)
	for name, want := range map[string][]string{full: nil, full + "x": {krateoaudit.MarkerNameCut}} {
		ev := callEvent1291()
		ev.ObjectName = name
		r := record1291(t, served1291(userCtx(jwtutil.UserInfo{Username: "alice"})), ev)
		got := attrMap1291(t, r)
		if got[krateoaudit.KeyObjectName].AsString() != full || got["k8s.resource.name"].AsString() != full {
			t.Errorf("RED: of a name of %d bytes the record has %d and %d", len(name), len(got[krateoaudit.KeyObjectName].AsString()), len(got["k8s.resource.name"].AsString()))
		}
		if marks := sizeMarks(audittest.Attributes(r.Only(t))); !slices.Equal(marks, want) {
			t.Errorf("RED: a name of %d bytes: the record is marked %v, want %v", len(name), marks, want)
		}
	}
}

// An entry of a list with no rule of its own is on the record up to the limit; one byte
// more and it is not there: the list says so, and has no length.
func TestValueLength_AnEntryOfAList(t *testing.T) {
	full := strings.Repeat("x", krateoaudit.MaxAccessEntryBytes)
	for entry, want := range map[string]struct{ list, marks []string }{
		full:       {[]string{"short", full}, nil},
		full + "x": {[]string{"short"}, []string{markerValueLeftOut}},
	} {
		ev := callEvent1291()
		ev.ChangedFields, ev.RequiredActions = []string{"short", entry}, []string{"short", entry}
		r := record1291(t, served1291(userCtx(jwtutil.UserInfo{Username: "alice"})), ev)
		got := attrMap1291(t, r)
		for _, k := range []string{krateoaudit.KeyChangedFields, krateoaudit.KeyRequiredActions} {
			if list := got[k].AsStringSlice(); !slices.Equal(list, want.list) {
				t.Errorf("RED: %s, an entry of %d bytes: %d entries on the record, want %d", k, len(entry), len(list), len(want.list))
			}
		}
		if marks := sizeMarks(audittest.Attributes(r.Only(t))); !slices.Equal(marks, want.marks) {
			t.Errorf("RED: an entry of %d bytes: the record is marked %v, want %v", len(entry), marks, want.marks)
		}
		if _, there := got[keyLeftOutBytes]; there {
			t.Errorf("RED: an entry of %d bytes: %s is there, and both lists are too", len(entry), keyLeftOutBytes)
		}
	}
}

// sourceIPsOf is what the record of a request with these header lines says, and its size marks.
func sourceIPsOf(t *testing.T, realIP string, forwarded ...string) (ips, marks []string) {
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
	return ips, sizeMarks(recs[0].Attributes)
}

// addresses is n different addresses.
func addresses(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("10.%d.%d.%d", i>>16, i>>8&255, i&255)
	}
	return out
}

// The record has the last 32 source addresses in their order, the peer's last, and is
// marked when there were more. Only the end of a long header reaches the shared writer,
// which cuts and marks: what snowplow does not hand over must be marked too.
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
		cut       bool
	}{
		"none":                               {"", nil, []string{peer}, false},
		"31 and the peer":                    {"", []string{strings.Join(some[:31], ",")}, append(slices.Clone(some[:31]), peer), false},
		"32 and the peer":                    {"", []string{strings.Join(some[:32], ",")}, append(slices.Clone(some[1:32]), peer), true},
		"32, the peer the last":              {"", []string{strings.Join(append(slices.Clone(some[:31]), peer), " , ")}, append(slices.Clone(some[:31]), peer), false},
		"33, the peer the last":              {"", []string{strings.Join(append(slices.Clone(some[:32]), peer), ",")}, append(slices.Clone(some[1:32]), peer), true},
		"31, X-Real-Ip and the peer":         {some[39], []string{strings.Join(some[:31], ",")}, append(slices.Clone(some[1:31]), some[39], peer), true},
		"what is no address is not an entry": {"", []string{"unknown,," + strings.Join(some[:31], ",_x,") + ","}, append(slices.Clone(some[:31]), peer), false},
		"410,000 bytes in one line":          {"", []string{line}, append(slices.Clone(many[len(many)-31:]), peer), true},
		"410,000 bytes in 90 lines":          {"", lines, append(slices.Clone(first[len(first)-31:]), peer), true}, // the apiserver's rule: the first line
		"the shortest":                       {"", []string{small}, append(slices.Repeat([]string{"::1"}, 31), peer), true},
		"the longest":                        {"", []string{strings.Join(widest, ",")}, append(slices.Clone(widest[:31]), peer), true},
		"410,000 bytes and no address":       {"", []string{strings.Repeat(",x", 205_000)}, []string{peer}, false},
		"one address before 410,000 bytes":   {"", []string{some[0] + strings.Repeat(",x", 205_000)}, []string{some[0], peer}, false},
	} {
		got, marks := sourceIPsOf(t, c.realIP, c.forwarded...)
		if !slices.Equal(got, c.want) {
			t.Errorf("RED: %s: %d addresses %q, want %d %q", name, len(got), got[:min(len(got), 40)], len(c.want), c.want)
		}
		if cut := slices.Equal(marks, []string{krateoaudit.MarkerSourceIPsCut}); cut != c.cut || !cut && len(marks) > 0 {
			t.Errorf("RED: %s: the record is marked %v, want %s: %t", name, marks, krateoaudit.MarkerSourceIPsCut, c.cut)
		}
		if n := len(strings.Join(got, ",")); n > 2048 {
			t.Errorf("RED: %s: the addresses have %d bytes, want at most 2048", name, n)
		}
	}

	// Only the end of the header is parsed.
	r := &receivedRequest{remoteAddr: "192.0.2.1:4000", forwardedFor: small}
	if n := testing.AllocsPerRun(5, func() { _ = r.facts() }); n > 1000 {
		t.Errorf("RED: reading 102,500 addresses took %.0f allocations, want those of 33", n)
	}
}

// The largest records snowplow can make: a caller through eight services, each name as
// long as an identity provider allows (255 characters of three bytes), 3,000 groups, and
// everything a request can name longer than a record holds it. Each is within the limit,
// marked, and says who, for whom, what, the target, the outcome and the last
// 32 addresses.
func TestValueLength_TheLargestRecords(t *testing.T) {
	name := func(i int) string { return fmt.Sprintf("%03d", i) + strings.Repeat("名", 252) }
	long := func(i int) string { return fmt.Sprintf("%02d", i) + strings.Repeat("n", krateoaudit.MaxValueBytes) }
	cut := func(i int) string { return long(i)[:krateoaudit.MaxValueBytes] }
	ui := jwtutil.UserInfo{Username: name(0), Groups: numbered(3000, func(i int) string { return fmt.Sprintf("group-%04d", i) + strings.Repeat("g", 100) }), Principal: jwtutil.PrincipalHuman}
	for i := range jwtutil.MaxActorDepth {
		ui.Act = &jwtutil.Actor{Sub: name(i + 1), Principal: jwtutil.PrincipalAgent, Act: ui.Act}
	}
	req := httptest.NewRequest(http.MethodPost, "/call?q="+long(20), nil)
	req.Header.Set("User-Agent", long(21))
	req.Header.Set("X-Forwarded-For", strings.Join(slices.Repeat([]string{"2001:1111:2222:3333:4444:5555:6666:7777"}, 40), ","))
	for what, c := range map[string]struct{ group, resource string }{
		"any object": {long(30), long(32)},
	} {
		ev := Event{Action: "restaction", HTTPMethod: http.MethodPut, Verb: "update", Outcome: OutcomeSuccess, StatusCode: http.StatusOK, Message: long(36),
			Group: c.group, Version: long(31), Resource: c.resource, Subresource: long(33), Namespace: long(34), ObjectName: long(35),
			RESTActionName: strings.Repeat("a", 253), RESTActionNamespace: strings.Repeat("s", 63), RESTActionStage: long(37)}
		ctx := withReceivedRequest(userCtx(ui), req)
		size := exportedSize(t, ctx, ev)
		t.Logf("MEASURED the largest record, %s: %d bytes", what, size)
		if size > krateoaudit.MaxRecordBytes {
			t.Errorf("RED: %s: the record has %d bytes, want at most %d", what, size, krateoaudit.MaxRecordBytes)
		}
		r := record1291(t, ctx, ev)
		got := attrMap1291(t, r)
		for k, want := range map[string]string{krateoaudit.KeyUserName: name(jwtutil.MaxActorDepth), krateoaudit.KeyOnBehalfOf: name(0),
			krateoaudit.KeyAction: "restaction", krateoaudit.KeyVerb: "update", krateoaudit.KeyOutcome: OutcomeSuccess,
			krateoaudit.KeyObjectName: cut(35)} {
			if s := got[k].AsString(); s != want {
				t.Errorf("RED: %s: %s has %d bytes, not the %d it should have", what, k, len(s), len(want))
			}
		}
		for k, whole := range map[string]string{krateoaudit.KeyObjectAPIGroup: c.group, krateoaudit.KeyObjectAPIVersion: long(31),
			krateoaudit.KeyObjectResource: c.resource, krateoaudit.KeyObjectSubresource: long(33), krateoaudit.KeyNamespace: long(34)} {
			if s := got[k].AsString(); len(s) < min(len(whole), 253) || !strings.HasPrefix(whole, s) {
				t.Errorf("RED: %s: %s has %d bytes, want a beginning to know it by", what, k, len(s))
			}
		}
		if n, all := len(got[krateoaudit.KeyUserRoles].AsStringSlice()), got[keyRolesCount].AsInt64(); n == 0 || all != 3000 {
			t.Errorf("RED: %s: %d groups and the count %d, want some of the 3000 and their number", what, n, all)
		}
		if n := len(got[krateoaudit.KeyDelegation].AsStringSlice()); n != jwtutil.MaxActorDepth+1 {
			t.Errorf("RED: %s: %d names in the delegation, want %d", what, n, jwtutil.MaxActorDepth+1)
		}
		if n := len(got[AttrSourceIPs].AsStringSlice()); n != krateoaudit.MaxSourceIPs {
			t.Errorf("RED: %s: %d addresses, want %d", what, n, krateoaudit.MaxSourceIPs)
		}
		marks := sizeMarks(audittest.Attributes(r.Only(t)))
		for _, m := range []string{krateoaudit.MarkerValueLength, krateoaudit.MarkerNameCut, krateoaudit.MarkerSourceIPsCut, markerRolesCut} {
			if !slices.Contains(marks, m) {
				t.Errorf("RED: %s: the record is marked %v, and %s is not among them", what, marks, m)
			}
		}
	}
}

// A list of groups that is not whole says so on the record itself: its count is above
// the entries there are, and a mark says it. One that just fits has neither.
func TestRecord_GroupsThatEndEarlySaySo(t *testing.T) {
	for name, c := range map[string]struct{ n, size, want int }{ // groups handed over, the bytes of each, groups on the record
		"327 groups of 94 bytes":        {327, 94, 327},
		"328 groups of 94 bytes":        {328, 94, 327},
		"5,000 groups with short names": {5000, 10, 2048},
	} {
		ui := jwtutil.UserInfo{Username: "alice", Principal: jwtutil.PrincipalHuman, Groups: numbered(c.n, func(i int) string {
			head := fmt.Sprintf("g%04d", i)
			return head + strings.Repeat("x", c.size-len(head))
		})}
		r := record1291(t, served1291(userCtx(ui)), callEvent1291())
		got, marks := attrMap1291(t, r), sizeMarks(audittest.Attributes(r.Only(t)))
		count, has := got[keyRolesCount]
		cut := c.n > c.want
		if n := len(got[krateoaudit.KeyUserRoles].AsStringSlice()); n != c.want {
			t.Errorf("RED: %s: %d on the record, want %d", name, n, c.want)
		}
		if has != cut || cut && count.AsInt64() != int64(c.n) {
			t.Errorf("RED: %s: the count is there: %t, %d; want it only on a list that was cut, with the real number", name, has, count.AsInt64())
		}
		if slices.Contains(marks, markerRolesCut) != cut {
			t.Errorf("RED: %s: the record is marked %v", name, marks)
		}
		if n, there := got[keyLeftOutBytes]; there {
			t.Errorf("RED: %s: %s is %d, and no single value was left out", name, keyLeftOutBytes, n.AsInt64())
		}
	}
}

func numbered[T any](n int, one func(i int) T) []T {
	out := make([]T, n)
	for i := range out {
		out[i] = one(i)
	}
	return out
}

// exportedSize is the size of the export request with the one record of ev, as
// the real exporter sends it.
func exportedSize(t *testing.T, ctx context.Context, ev Event) int64 {
	t.Helper()
	var size atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		in := io.Reader(r.Body)
		if r.Header.Get("Content-Encoding") == "gzip" {
			gz, err := gzip.NewReader(r.Body)
			if err != nil {
				t.Errorf("SETUP: %v", err)
				return
			}
			in = gz
		}
		n, _ := io.Copy(io.Discard, in)
		size.Add(n)
	}))
	defer srv.Close()
	exp, err := otlploghttp.New(context.Background(), otlploghttp.WithEndpointURL(srv.URL+"/v1/logs"))
	if err != nil {
		t.Fatal(err)
	}
	lp := sdklog.NewLoggerProvider(sdklog.WithProcessor(sdklog.NewSimpleProcessor(exp)))
	New(lp.Logger(Scope)).Emit(ctx, ev)
	if err := lp.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if size.Load() == 0 {
		t.Fatal("SETUP: nothing was exported")
	}
	return size.Load()
}
