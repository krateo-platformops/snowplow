package jqinterest

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/itchyny/gojq"

	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
)

// A call counts wherever it stands; a word that is no call does not. Each program is asked
// for as a filter and inside a template.
func TestMarksCount_TheClockIsSeen(t *testing.T) {
	for program, want := range map[string]string{
		// the calls
		`now`: "now/0", `(now - 3600) | todate`: "now/0", `[now,1]`: "now/0", `1-now`: "now/0", `now-1`: "now/0", `-now`: "now/0",
		`input`: "input/0", `[inputs]`: "inputs/0", `halt`: "halt/0", `.x|halt_error`: "halt_error/0", `halt_error(1)`: "halt_error/1",
		`input_line_number`: "input_line_number/0", `{} | modulemeta`: "modulemeta/0",
		// where a call can stand
		`"it is \(now)"`: "now/0", `@base64 "\(now)"`: "now/0", `"a \("b \(now)")"`: "now/0",
		`{at: now}`: "now/0", `{(now|tostring): 1}`: "now/0", `{"k\(now)": 1}`: "now/0",
		`.[now]`: "now/0", `.a[now:]`: "now/0", `.a[:now]`: "now/0", `."k\(now)"`: "now/0", `.a."k\(now)"`: "now/0",
		`reduce now as $x (0; .)`: "now/0", `reduce .[] as $x (now; .)`: "now/0", `reduce .[] as $x (0; now)`: "now/0",
		`foreach now as $x (0; 1)`: "now/0", `foreach .[] as $x (now; 1)`: "now/0", `foreach .[] as $x (0; now)`: "now/0", `foreach .[] as $x (0; 1; now)`: "now/0",
		`if now then 1 else 2 end`: "now/0", `if . then now else 2 end`: "now/0", `if . then 1 else now end`: "now/0",
		`if . then 1 elif now then 2 else 3 end`: "now/0", `if . then 1 elif . then now else 3 end`: "now/0",
		`try now catch .`: "now/0", `try error catch now`: "now/0", `label $l | now`: "now/0", `.a // now`: "now/0", `.a = now`: "now/0", `.a |= now`: "now/0",
		`now as $t | $t`: "now/0", `. as {(now|tostring): $x} | $x`: "now/0", `. as {"a\(now)": $x} | $x`: "now/0", `. as [$x] ?// $x | now`: "now/0",
		`map(now)`: "now/0", `sort_by(now)`: "now/0", `[limit(1; now)]`: "now/0",
		// definitions: followed, used or not, and only what is visible hides the builtin
		`def f: now; f`: "now/0", `def f: now; 1`: "now/0", `def f(g): g; f(now)`: "now/0", `def f: def g: now; g; f`: "now/0",
		`def f: now; def now: 1; f`: "now/0", `def now(x): x; now`: "now/0", `(def now: 1; now), now`: "now/0",
		`def f(now): now; now`: "now/0", `def f: def now: 1; now; now`: "now/0", `. as $now | now`: "now/0",
		`def now: 1; now`: "", `def now: 1; def f: now; f`: "", `def f: def now: 1; now; f`: "", `def now: 1; [.[] | now]`: "",
		`def now(x): x; now(1)`: "", `def f(now): now; f(1)`: "", `def f($now): now + $now; f(1)`: "", `def inputs: .inputs; inputs`: "",
		// not known, so not trusted
		`nobody`: "nobody/0", `.a | nobody(1; 2)`: "nobody/2", `nowadays`: "nowadays/0", `.a[`: "does not parse", `now as`: "does not parse",
		// modules
		`include "nobody"; 1`: "module nobody", `import "nobody" as n; 1`: "module nobody", `import "health" as $d; 1`: "module health",
		`include "health"; now`: "now/0", `import "health" as h; h::nobody`: "h::nobody/0", `import "health" as h; worst_health`: "worst_health/0",
		`include "health"; [.a] | worst_health`: "", `import "health" as h; [.a] | h::worst_health`: "", `include "quantity"; .a`: "", `include "krateo/architecture/v1"; .a`: "",
		// the word, and no call
		`.now`: "", `."now"`: "", `.a["now"]`: "", `.a.now`: "", `{now}`: "", `{now: .a}`: "", `{"now": .a}`: "", `{now: 1, inputs: 2}`: "",
		`. as $now | $now`: "", `. as $now | {$now}`: "", `. as {now: $x} | $x`: "", `. as {$now} | $now`: "",
		`"Nothing needs you right now"`: "", `"for an input with no sensible default"`: "", `"SELECT now() - INTERVAL 1 DAY"`: "", `"\("now")"`: "",
		".a # the clock is now\n| .b": "", `"now-a"`: "", `.known`: "", `.a.input_name`: "", `.metadata.name`: "", ``: "",
		// functions of the input, and what is the same for the life of the process
		`.at | localtime | mktime`: "", `.at | strflocaltime("%H")`: "", `.at | fromdate | todate`: "", `env`: "", `$ENV.HOME`: "", `.a | debug`: "", `.a | stderr`: "",
		`.a | sha256`: "", `"/a/" + segments(.p)`: "", `try error("x") catch .`: "", `[.. | numbers]`: "", `[limit(3; .[])] | first`: "", `input_filename`: "",
	} {
		if got := clockOf(program); got != want {
			t.Errorf("RED: the clock in %q is %q, want %q", program, got, want)
		}
		if got := clockOfTemplate("${ " + program + " }"); got != want {
			t.Errorf("RED: the clock in a template with %q is %q, want %q", program, got, want)
		}
	}
}

// Which text is evaluated decides: a program as it stands, a template only between ${ and },
// and of two only the first.
func TestMarksCount_OnlyWhatIsEvaluatedCanReadTheClock(t *testing.T) {
	const word, call = "now", "${ now }"
	programs := func(p string) map[string]*RESTAction {
		return map[string]*RESTAction{
			"spec.filter":             {Filter: &p},
			"the filter of a stage":   {Stages: []Stage{{Path: "/api"}, {Filter: &p}}},
			"the iterator of a stage": {Stages: []Stage{{Path: "/api"}, {Iterator: p}}},
			"namespaceFrom":           {Stages: []Stage{{Path: "/api"}, {UAF: &UAF{NamespaceFrom: p}}}},
			"nameFrom":                {Stages: []Stage{{Path: "/api"}, {UAF: &UAF{NameFrom: p}}}},
			"resourcesFrom":           {Stages: []Stage{{Path: "/api"}, {UAF: &UAF{ResourcesFrom: p}}}},
		}
	}
	templates := func(s string) map[string]*RESTAction {
		return map[string]*RESTAction{
			"path":    {Stages: []Stage{{Path: "/api"}, {Path: s}}},
			"payload": {Stages: []Stage{{Path: "/api"}, {Payload: s}}},
			"header":  {Stages: []Stage{{Path: "/api"}, {Headers: []string{"a: b", s}}}},
			"access":  {Stages: []Stage{{Path: "/api"}, {Access: []string{"get", "", "inputs", s, ""}}}},
		}
	}
	widgets := func(s string) map[string]*Widget {
		return map[string]*Widget{
			"widgetDataTemplate":                {DataTemplates: []string{"x", s}},
			"the iterator of resourcesRefs":     {ResourcesRefs: []ResourcesRef{{Iterator: s}}},
			"a field of a resourcesRefs' entry": {ResourcesRefs: []ResourcesRef{{Fields: []string{"x", s}}}},
		}
	}
	for text, want := range map[string]bool{word: true, "inputs": true, ".now": false, `"right now"`: false, "": false, call: true} { // a ${ } is no program
		for where, ra := range programs(text) {
			if got := ra.ReadsClock(); got != want {
				t.Errorf("RED: %s %q reads the clock: %t, want %t", where, text, got, want)
			}
		}
	}
	for text, want := range map[string]bool{
		word: false, "inputs": false, "it is ${ now }": true, call: true, "${ .now }": false, `${ "right now" }`: false, "": false, "${ }": false,
		"/a/${ .a }/${ now }": false, "/a/${ now }/${ .a }": true, "${ now": false, `${ "}" + now }`: true, "right now ${ .a } now": false,
	} {
		for where, ra := range templates(text) {
			if got := ra.ReadsClock(); got != want {
				t.Errorf("RED: %s %q reads the clock: %t, want %t", where, text, got, want)
			}
		}
		for where, w := range widgets(text) {
			if got := w.ReadsClock(); got != want {
				t.Errorf("RED: %s %q reads the clock: %t, want %t", where, text, got, want)
			}
		}
	}
	if (*RESTAction)(nil).ReadsClock() || (*Widget)(nil).ReadsClock() {
		t.Error("RED: nothing at all reads the clock")
	}
}

// A module's own calls count, used or not; its names hide a builtin only where they reach.
func TestMarksCount_AModuleIsFollowed(t *testing.T) {
	sources := map[string]string{
		"own": `def now: 1; def f: now;`, "late": `def f: now;`, "inner": `include "late"; def g: 1;`, "calm": `def g: 1;`,
	}
	w := clockWalk{module: func(name string) (*gojq.Query, bool) {
		q, err := gojq.Parse(sources[name])
		return q, err == nil && sources[name] != ""
	}}
	for program, want := range map[string]string{
		`include "own"; now`: "", `include "own"; f`: "", `import "own" as o; o::now`: "", `import "own" as o; now`: "now/0",
		`include "calm"; g`: "", `include "calm"; now`: "now/0", `include "late"; f`: "now/0", `include "late"; 1`: "now/0", `import "late" as l; 1`: "now/0",
		`include "inner"; g`: "now/0", `include "calm"; include "late"; g`: "now/0", `include "missing"; 1`: "module missing",
	} {
		if got := w.program(program); got != want {
			t.Errorf("RED: the clock in %q is %q, want %q", program, got, want)
		}
	}
}

// Every function gojq has is decided here, one by one. A new one shows up as the clock until
// somebody has looked at it.
func TestMarksCount_EveryBuiltinIsDecided(t *testing.T) {
	out, err := jqsupport.Eval(context.Background(), jqsupport.EvalOptions{Query: "builtins", ModuleLoader: jqsupport.ModuleLoader()})
	if err != nil {
		t.Fatalf("SETUP: %v", err)
	}
	var names, clock []string
	if err := json.Unmarshal([]byte(out), &names); err != nil || len(names) < 150 {
		t.Fatalf("SETUP: %d builtins, %v", len(names), err)
	}
	for _, name := range names {
		f, args, _ := strings.Cut(name, "/")
		if n := int(args[0] - '0'); n > 0 {
			f += "(." + strings.Repeat("; .", n-1) + ")"
		}
		if why := clockOf(f); why != "" {
			clock = append(clock, why)
		}
	}
	slices.Sort(clock)
	if want := []string{"halt/0", "halt_error/0", "halt_error/1", "input/0", "inputs/0", "modulemeta/0", "now/0"}; !slices.Equal(clock, want) {
		t.Errorf("RED: these builtins count as the clock: %v, want %v", clock, want)
	}
}

// What of the portal reads the clock, by name. The list changes only with the corpus: a name
// more is a word taken for a call, a name less is a call that is missed.
func TestMarksCount_WhichPartsOfThePortalReadTheClock(t *testing.T) {
	c, chains := loadCorpus(t)
	restactions, widgets := map[string]bool{}, map[string]bool{}
	for _, nc := range chains {
		name, _, _ := strings.Cut(nc.name, "#")
		if nc.chain.Widget == nil {
			restactions[strings.TrimPrefix(name, "ra:")] = nc.chain.RA.ReadsClock()
			continue
		}
		name, _, _ = strings.Cut(strings.TrimPrefix(name, "w:"), "->")
		widgets[name] = nc.chain.Widget.ReadsClock()
	}
	if len(restactions) != len(c.RESTActions) || len(widgets) != len(c.Widgets) {
		t.Fatalf("SETUP: %d of %d RESTActions, %d of %d widgets", len(restactions), len(c.RESTActions), len(widgets), len(c.Widgets))
	}
	reading := func(all map[string]bool) (out []string) {
		for name, clock := range all {
			if clock {
				out = append(out, name)
			}
		}
		slices.Sort(out)
		return out
	}
	if got, want := reading(restactions), []string{"agent-detail", "audit-log", "compositions-list", "dashboard-data"}; !slices.Equal(got, want) {
		t.Errorf("RED: these RESTActions read the clock:\n%q, want\n%q", got, want)
	}
	if got, want := reading(widgets), []string{
		"Button/component-detail-restart", "Button/incident-rem-run-apply", "Button/reviews-run-now",
		"Descriptions/descriptions-blueprint-detail-info", "Descriptions/descriptions-blueprint-detail-metadata",
		"LineChart/throughput-chart", "Listy/blueprints-list",
		"PageHeader/blueprint-detail-page-header", "PageHeader/component-detail-page-header",
		"PageHeader/composition-detail-page-header", "PageHeader/marketplace-detail-page-header",
		"Statistic/composition-reconcile-last",
	}; !slices.Equal(got, want) {
		t.Errorf("RED: these widgets read the clock themselves:\n%q, want\n%q", got, want)
	}
}

// The answers are kept for the programs in use, and only for those.
func TestClock_TheAnswersOfProgramsNobodyAsksForAreDropped(t *testing.T) {
	const once, often = `. | now | "asked once"`, `. | "asked often"`
	clockOf(once)
	clockOf(often)
	sweepClockAnswers() // the cycle in which both were used
	if clockOf(often) != "" {
		t.Errorf("RED: %s reads no clock", often)
	}
	sweepClockAnswers()
	if _, kept := clockAnswers.Load(once); kept {
		t.Errorf("RED: an answer nobody asked for since the last sweep is still kept")
	}
	if clockOf(once) == "" {
		t.Errorf("RED: asked for again, the answer is another one")
	}
}
