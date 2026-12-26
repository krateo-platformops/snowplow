package rum

import (
	collectortracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	resourcepb "go.opentelemetry.io/proto/otlp/resource/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
)

// filtered is the outcome of applying the allowlist to one request.
type filtered struct {
	spans          []*tracepb.Span
	droppedService int // spans under a resource whose service.name is not ServiceName
	droppedName    int // spans whose name is not a key of spanAllowlist
	droppedInvalid int // spans whose ids, times, kind or status are not valid OTLP
	attrDrops          // summed over the spans forwarded
}

// attrDrops counts the attributes left out of forwarded spans.
type attrDrops struct {
	droppedAttrs int // span attributes not allowlisted, or with a value the key does not allow
	// unregisteredRoutes is the subset of droppedAttrs that were a
	// krateo.widget.fetch http.route not among snowplow's own routes.
	unregisteredRoutes int
	// readLoopParams is the subset of droppedAttrs that were a
	// krateo.widget.read.loop parameter list that broke the contract.
	readLoopParams int
}

func (f filtered) rejected() int { return f.droppedService + f.droppedName + f.droppedInvalid }

// filter applies the #1015 allowlist and returns the spans to forward, each
// a NEW tracepb.Span populated field by field from the allowlisted inputs.
func filter(req *exportRequest, snowplowRoutes RouteSet, widgets WidgetSet) filtered {
	var f filtered
	if widgets != nil {
		// Look each widget up in the informer once per request, as the routes.
		type wk struct{ r, ns, n string }
		type wv struct{ known, exists bool }
		memo := map[wk]wv{}
		live := widgets
		widgets = func(r, ns, n string) (bool, bool) {
			v, ok := memo[wk{r, ns, n}]
			if !ok {
				v.known, v.exists = live(r, ns, n)
				memo[wk{r, ns, n}] = v
			}
			return v.known, v.exists
		}
	}
	if snowplowRoutes != nil {
		// A batch repeats a handful of routes across up to 512 spans: look
		// each up on the mux once per request.
		known := map[string]bool{}
		live := snowplowRoutes
		snowplowRoutes = func(route string) bool {
			v, ok := known[route]
			if !ok {
				v = live(route)
				known[route] = v
			}
			return v
		}
	}
	for _, rs := range req.resources {
		service := resourceServiceName(rs.attributes)
		for i := range rs.spans {
			in := &rs.spans[i]
			switch {
			case service != ServiceName:
				f.droppedService++
			case spanAllowlist[in.Name] == nil:
				f.droppedName++
			default:
				out, drops, ok := buildSpan(in, spanAllowlist[in.Name], snowplowRoutes, widgets)
				if !ok {
					f.droppedInvalid++
					continue
				}
				f.droppedAttrs += drops.droppedAttrs
				f.unregisteredRoutes += drops.unregisteredRoutes
				f.readLoopParams += drops.readLoopParams
				f.spans = append(f.spans, out)
			}
		}
	}
	return f
}

// buildSpan copies the allowlisted fields of in into a new span, keeping only
// the attributes in allowed (in's row of spanAllowlist) whose value passes the
// key's check. ok is false when an id, the times, the kind or the status code
// is not valid; drops counts the span attributes left out.
func buildSpan(in *span, allowed map[string]valueCheck, snowplowRoutes RouteSet, widgets WidgetSet) (out *tracepb.Span, drops attrDrops, ok bool) {
	traceID, ok := hexID(in.TraceID, 16)
	if !ok {
		return nil, drops, false
	}
	spanID, ok := hexID(in.SpanID, 8)
	if !ok {
		return nil, drops, false
	}
	var parentID []byte
	if in.ParentSpanID != "" {
		if parentID, ok = hexID(in.ParentSpanID, 8); !ok {
			return nil, drops, false
		}
	}
	start, end := uint64(in.StartTimeUnixNano), uint64(in.EndTimeUnixNano)
	if start == 0 || end < start {
		return nil, drops, false
	}
	if _, known := tracepb.Span_SpanKind_name[in.Kind]; !known {
		return nil, drops, false
	}
	if _, known := tracepb.Status_StatusCode_name[in.StatusCode]; !known {
		return nil, drops, false
	}

	var attrs []*commonpb.KeyValue
	seen := map[string]bool{}
	for _, kv := range in.Attributes {
		var v *commonpb.AnyValue
		keep := false
		if check, listed := allowed[kv.Key]; listed {
			v, keep = check(kv.Value, snowplowRoutes)
		}
		if !keep || seen[kv.Key] {
			drops.droppedAttrs++
			switch {
			case keep: // a repeat of a key already forwarded
			case kv.Key == AttrRoute && in.Name == SpanWidgetFetch:
				drops.unregisteredRoutes++
			case kv.Key == AttrReadLoopParams && in.Name == SpanWidgetReadLoop:
				drops.readLoopParams++
			}
			continue
		}
		seen[kv.Key] = true
		attrs = append(attrs, &commonpb.KeyValue{Key: kv.Key, Value: v})
	}
	attrs, drops.droppedAttrs = boundWidgetAttrs(attrs, drops.droppedAttrs, widgets)
	attrs, drops.droppedAttrs = boundCountPairs(attrs, drops.droppedAttrs)
	return &tracepb.Span{
		TraceId:           traceID,
		SpanId:            spanID,
		ParentSpanId:      parentID,
		Name:              in.Name,
		Kind:              tracepb.Span_SpanKind(in.Kind),
		StartTimeUnixNano: start,
		EndTimeUnixNano:   end,
		Attributes:        attrs,
		Status:            &tracepb.Status{Code: tracepb.Status_StatusCode(in.StatusCode)},
	}, drops, true
}

func strValue(s string) *commonpb.AnyValue {
	return &commonpb.AnyValue{Value: &commonpb.AnyValue_StringValue{StringValue: s}}
}

// envelope wraps forwarded spans in the one resource and scope snowplow
// stamps: resource service.name=ServiceName (nothing else from the browser's
// resource is kept) and scope ScopeName.
func envelope(spans []*tracepb.Span) *collectortracepb.ExportTraceServiceRequest {
	return &collectortracepb.ExportTraceServiceRequest{
		ResourceSpans: []*tracepb.ResourceSpans{{
			Resource: &resourcepb.Resource{Attributes: []*commonpb.KeyValue{
				{Key: "service.name", Value: strValue(ServiceName)},
			}},
			ScopeSpans: []*tracepb.ScopeSpans{{
				Scope: &commonpb.InstrumentationScope{Name: ScopeName},
				Spans: spans,
			}},
		}},
	}
}

// boundCountPairs applies countPairs to the attributes that passed their own
// checks: a pair is kept only when both its keys were kept and part <= whole;
// otherwise every attribute of the pair the span still carries is left out
// and counted in dropped. buildSpan has already kept only the first valid
// value of a repeated key, so each key appears at most once here. A span
// carrying no key of a pair is returned as it is.
func boundCountPairs(attrs []*commonpb.KeyValue, dropped int) ([]*commonpb.KeyValue, int) {
	kept := map[string]int64{}
	for _, a := range attrs {
		if iv, ok := a.Value.GetValue().(*commonpb.AnyValue_IntValue); ok {
			kept[a.Key] = iv.IntValue
		}
	}
	drop := map[string]bool{}
	for part, whole := range countPairs {
		p, haveP := kept[part]
		w, haveW := kept[whole]
		if (haveP || haveW) && !(haveP && haveW && p <= w) {
			drop[part], drop[whole] = true, true
		}
	}
	if len(drop) == 0 {
		return attrs, dropped
	}
	out := attrs[:0:0]
	for _, a := range attrs {
		if drop[a.Key] {
			dropped++
			continue
		}
		out = append(out, a)
	}
	return out, dropped
}

// boundWidgetAttrs makes krateo.widget.resource, .namespace and .name
// configuration and not browser assertions: the three passed their shape
// check, and are kept only when snowplow's own informer cache agrees. The
// resource must be a plural snowplow serves widgets for; the namespace and name
// are kept only together, only with that resource, and only when the widget
// exists in the cache. Every attribute left out is counted in dropped. With no
// WidgetSet (cache off, or an ingest built without one) all three are dropped.
// So the distinct values of the three keys are bounded by the widgets in the
// cluster, whatever a browser sends.
func boundWidgetAttrs(attrs []*commonpb.KeyValue, dropped int, widgets WidgetSet) ([]*commonpb.KeyValue, int) {
	var res, ns, name string
	have := false
	for _, a := range attrs {
		switch a.Key {
		case AttrWidgetResource:
			res, have = a.Value.GetStringValue(), true
		case AttrWidgetNamespace:
			ns, have = a.Value.GetStringValue(), true
		case AttrWidgetName:
			name, have = a.Value.GetStringValue(), true
		}
	}
	if !have {
		return attrs, dropped
	}
	var knownRes, exists bool
	if widgets != nil && res != "" {
		knownRes, _ = widgets(res, "", "")
		if knownRes && ns != "" && name != "" {
			_, exists = widgets(res, ns, name)
		}
	}
	out := attrs[:0:0]
	for _, a := range attrs {
		keep := true
		switch a.Key {
		case AttrWidgetResource:
			keep = knownRes
		case AttrWidgetNamespace, AttrWidgetName:
			keep = exists
		}
		if !keep {
			dropped++
			continue
		}
		out = append(out, a)
	}
	return out, dropped
}
