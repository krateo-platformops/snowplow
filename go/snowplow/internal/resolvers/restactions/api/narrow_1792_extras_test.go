// narrow_1792_extras_test.go — #1792 work item 3: a ref's extras templates are
// part of the widget's reads. They are evaluated per iterator item exactly like
// name and namespace, so the list edge's read set must include what they read.
//
//	X1  an extras template that reads the clock keeps the edge: all (the field
//	    is analysed, not skipped);
//	X2  an extras template that reads only a declared path still narrows;
//	X3  an extras template that reads a field the chain does not declare makes
//	    that field part of the read set, where without extras it is not.
package api

import (
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
)

func extrasFix1792(extras map[string]string) widgetFix {
	return widgetFix{rrt: []templates.ResourceRefTemplate{{
		Iterator: ptr.To(`${ .w }`),
		Template: templates.ResourceRef{ID: `${ .name }`, Name: `${ .name }`, Extras: extras},
	}}}
}

func TestNarrow1792_X1_ClockInAnExtrasTemplateKeepsTheMark(t *testing.T) {
	newWatcher375(t)
	if got := resolveWidget1687(t, "n1792-x1-control", nil, cleanStage1687(),
		extrasFix1792(map[string]string{"currency": `${ .name }`})); !strings.HasPrefix(got, "narrowed:") {
		t.Fatalf("X1 control: an extras template reading a declared path must narrow, got %q", got)
	}
	if got := resolveWidget1687(t, "n1792-x1", nil, cleanStage1687(),
		extrasFix1792(map[string]string{"currency": `${ .name + (now | tostring) }`})); got != "all" {
		t.Fatalf("X1 RED: a clock read in an extras template must leave the edge all, got %q", got)
	}
}

func TestNarrow1792_X3_AnExtrasTemplateReadIsPartOfTheReadSet(t *testing.T) {
	newWatcher375(t)
	// The RESTAction publishes names and generations; the widget's data reads
	// only the names. Without extras the generation is not read by anyone.
	stage := stage765(`[.w.items[] | {name: .metadata.name, gen: .metadata.generation}]`)
	spec := ptr.To(`{names: [.w[].name], gens: [.w[].gen]}`)
	build := func(extras map[string]string) widgetFix {
		return widgetFix{data: []string{`${ .names }`}, rrt: []templates.ResourceRefTemplate{{
			Template: templates.ResourceRef{ID: "x", Name: "x", Extras: extras},
		}}}
	}
	without := resolveWidget1687(t, "n1792-x3-without", spec, stage, build(nil))
	with := resolveWidget1687(t, "n1792-x3-with", spec, stage, build(map[string]string{"rev": `${ .gens[0] }`}))
	if !strings.HasPrefix(without, "narrowed:") || !strings.HasPrefix(with, "narrowed:") {
		t.Fatalf("both must narrow; without=%q with=%q", without, with)
	}
	const read = `whole ."metadata"."generation"`
	if strings.Contains(without, read) {
		t.Fatalf("X3 control: without extras nobody reads the generation's value, got %q", without)
	}
	if !strings.Contains(with, read) {
		t.Fatalf("X3 RED: the extras template reads .gens (metadata.generation); the read set must include its value, got %q", with)
	}
}
