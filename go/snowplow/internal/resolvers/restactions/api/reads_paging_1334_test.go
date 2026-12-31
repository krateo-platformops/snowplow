package api

import "testing"

// Whether a RESTAction's result can depend on its request's page/perPage. "No" is a
// promise, so every row that could be read either way expects "yes".
func TestIssue1334_ReadsPaging_RESTAction(t *testing.T) {
	stage := func(more map[string]any) map[string]any {
		s := map[string]any{"name": "items", "path": "/api/v1/namespaces"}
		for k, v := range more {
			s[k] = v
		}
		return map[string]any{"filter": "{items: .items}", "api": []any{s}}
	}
	for name, c := range map[string]struct {
		spec map[string]any
		want bool
	}{
		// what reads it
		"spec.filter":                    {map[string]any{"filter": "{page: .slice.page}"}, true},
		"spec.filter, by index":          {map[string]any{"filter": `{page: .["slice"].page}`}, true},
		"spec.filter, by an escape":      {map[string]any{"filter": `{page: .["\u0073lice"].page}`}, true},
		"spec.filter, a computed key":    {map[string]any{"filter": `{page: .["sli" + "ce"]}`}, true},
		"spec.filter, all the data":      {map[string]any{"filter": "."}, true},
		"spec.filter, all, then a part":  {map[string]any{"filter": `. as $d | $d.items`}, true},
		"spec.filter, a function":        {map[string]any{"filter": `to_entries`}, true},
		"spec.filter, getpath":           {map[string]any{"filter": `getpath(["sli" + "ce"])`}, true},
		"spec.filter that doesn't parse": {map[string]any{"filter": "{"}, true},
		"no spec.filter":                 {map[string]any{"api": []any{}}, true},
		"an empty spec.filter":           {map[string]any{"filter": " "}, true},
		"spec.filter isn't text":         {map[string]any{"filter": int64(1)}, true},
		"no spec":                        {nil, true},
		"a path":                         {stage(map[string]any{"path": `${ "/x?limit=" + (.slice.perPage | tostring) }`}), true},
		"a path, all the data":           {stage(map[string]any{"path": `${ tostring }`}), true},
		"a header":                       {stage(map[string]any{"headers": []any{"A: b", `${ "X-Page: " + (.slice.page | tostring) }`}}), true},
		"a payload":                      {stage(map[string]any{"payload": `${ {p: .slice} }`}), true},
		"a stage's filter":               {stage(map[string]any{"filter": ".items[.slice.offset:]"}), true},
		"a stage's filter, all its data": {stage(map[string]any{"filter": "del(.x)"}), true},
		"an iterator":                    {stage(map[string]any{"dependsOn": map[string]any{"name": "a", "iterator": "[.slice.page]"}}), true},
		"userAccessFilter.nameFrom":      {stage(map[string]any{"userAccessFilter": map[string]any{"verb": "get", "nameFrom": ".slice"}}), true},
		"access.namespace":               {stage(map[string]any{"access": map[string]any{"verb": "get", "namespace": "${ .slice.ns }"}}), true},
		"endpointRef.name":               {stage(map[string]any{"endpointRef": map[string]any{"name": "${ .slice.e }"}}), true},
		"a stage resolved in place":      {stage(map[string]any{"resolve": true}), true},
		"a stage named slice":            {stage(map[string]any{"name": "slice"}), true},
		"an errorKey named slice":        {stage(map[string]any{"errorKey": "slice"}), true},
		"a field nobody knows yet":       {stage(map[string]any{"later": "keys"}), true},

		// what runs as it stands, whatever the `${ }` in it says
		"spec.filter, ${ } in a string":            {map[string]any{"filter": `. as $d | {rows: mylib::window($d), hint: "${1}"}`}, true},
		"spec.filter, ${ } in a string, its data":  {map[string]any{"filter": `del(.secret) + {hint: "${1}"}`}, true},
		"spec.filter, ${ } in a comment, its data": {map[string]any{"filter": "# the rows of ${ .items }\ndel(.secret)"}, true},
		"spec.filter, all of it in ${ }":           {map[string]any{"filter": "${ .items }"}, true},
		"a stage's filter, ${ } in a string":       {stage(map[string]any{"filter": `del(.x) + {hint: "${1}"}`}), true},
		"an iterator, ${ } in a string":            {stage(map[string]any{"dependsOn": map[string]any{"name": "a", "iterator": `[to_entries[] | "${1}"]`}}), true},
		"userAccessFilter, ${ } in a string":       {stage(map[string]any{"userAccessFilter": map[string]any{"verb": "get", "namespaceFrom": `(keys[0]) // "${1}"`}}), true},
		"a field nobody knows yet, ${ } in it":     {stage(map[string]any{"later": `keys + ["${1}"]`}), true},

		// what doesn't
		"a list and its filter": {stage(map[string]any{"filter": "[.items.items[] | .metadata.name]", "verb": "GET",
			"headers": []any{"Accept: application/json"}, "continueOnError": true, "errorKey": "itemsErr"}), false},
		"a path from another stage": {stage(map[string]any{"path": `${ "/api/v1/namespaces/" + .ns.metadata.name }`,
			"dependsOn": map[string]any{"name": "ns"}}), false},
		"a path from an extra":     {stage(map[string]any{"path": `${ "/api/v1/namespaces/" + (.name // "a") }`}), false},
		"an iterator over a stage": {stage(map[string]any{"dependsOn": map[string]any{"name": "ns", "iterator": "[.ns.items[].metadata.name]"}}), false},
		"a userAccessFilter": {stage(map[string]any{"userAccessFilter": map[string]any{"verb": "get", "group": "", "resource": "pods",
			"namespaceFrom": ".metadata.namespace"}}), false},
		"a stage read as it is": {stage(map[string]any{"resolve": false, "filter": ""}), false},
		"a fixed answer":        {map[string]any{"filter": `{a: 1}`}, false},
		"${ } in a string":      {map[string]any{"filter": `{rows: .items, hint: "${1}"}`}, false},
		"${ } in a comment":     {map[string]any{"filter": "# the rows of ${ .items }\n{rows: .items}"}, false},
	} {
		obj := map[string]any{}
		if c.spec != nil {
			obj["spec"] = c.spec
		}
		if got := RESTActionReadsPaging(obj); got != c.want {
			t.Errorf("RED: %s: reads paging = %v, want %v", name, got, c.want)
		}
	}
}
