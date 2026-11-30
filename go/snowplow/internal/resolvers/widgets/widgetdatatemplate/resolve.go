// Package widgetdatatemplate evaluates a widget's widgetDataTemplate entries.
// Each entry's jq expression is run against the resolved data dictionary to
// produce a path/value pair, which the widget resolver merges into the
// widget's widgetData status.
//
// An entry whose jq expression produces no output (`empty`) yields no
// EvalResult, so the key is left as the static widgetData has it. `null`
// yields a nil Value and `""` an empty-string Value. When an expression
// produces several outputs, jqutil.Eval concatenates their JSON text and the
// first JSON value of that text wins (unchanged behaviour).
package widgetdatatemplate

import (
	"context"
	"strings"

	"github.com/krateo-platformops/plumbing/jqutil"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	jqsupport "github.com/krateo-platformops/snowplow/internal/support/jq"
)

type EvalResult struct {
	Path  string
	Value any
}

type ResolveOptions struct {
	Items      []templatesv1.WidgetDataTemplate
	DataSource map[string]any
}

func Resolve(ctx context.Context, opts ResolveOptions) (res []EvalResult, err error) {
	if len(opts.Items) == 0 {
		return []EvalResult{}, nil
	}

	res = make([]EvalResult, 0, len(opts.Items))

	for _, el := range opts.Items {
		expression := el.Expression
		if expression == "" {
			continue
		}

		path := el.ForPath
		if path == "" {
			continue
		}
		path = strings.TrimSpace(path)

		if path[0] == '.' {
			path = path[1:]
		}

		s := expression
		if exp, ok := jqutil.MaybeQuery(expression); ok {

			jq := slowcall.Start(ctx, slowcall.PhaseJQ) // #1054
			s, err = jqsupport.Eval(ctx, jqsupport.EvalOptions{
				Query: exp, Data: opts.DataSource, Unquote: false,
				ModuleLoader: jqsupport.ModuleLoader(),
			})
			jq.End()
			if err != nil {
				// #638: logged by the widget resolver — no value preview.
				return res, jqsupport.SanitizeError(err)
			}
			// A jq expression that produced NO output (`empty`, a failed
			// `select`) assigns nothing: the key stays as the widget's static
			// widgetData left it, usually absent. jqutil.Eval returns "" only
			// for zero outputs; an actual empty-string result is the two
			// characters `""` and `null` is `null`, so both still assign.
			if s == "" {
				continue
			}
		}

		res = append(res, EvalResult{
			Path:  path,
			Value: jqutil.InferType(s),
		})
	}

	return res, nil
}
