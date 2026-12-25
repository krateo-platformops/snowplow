package api

import "github.com/krateo-platformops/snowplow/internal/redact"

// stageSlots is an iterator stage's per-item result slots (#1713).
//
// The stage's workers run in parallel and finish in any order. Each worker
// writes ONLY its own item's slot (disjoint indices of pre-sized slices, never
// grown), and the stage folds the slots into the dict in item-index order once
// every worker has finished. The folded output is therefore the output of the
// sequential run, whatever order the workers finished in.
//
// errs is itemErrs of #313 (the item's hard error, nil under continueOnError),
// index-aligned with the stage's calls. events is, per item, what that item
// would have written into the dict, in the order it happened: a stage value
// (the post-filter value jsonHandlerCore produced) or an errorKey entry.
//
// samples is, for each error in errs, what may be LOGGED of it: errs[i] can quote
// the text of an API server's answer, its sample holds a digest of that text.
type stageSlots struct {
	errs    []error
	samples []redact.UpstreamSample
	events  [][]slotEvent
}

type slotEvent struct {
	isErr bool
	key   string // errorKey, when isErr
	val   any
}

func newStageSlots(n int) *stageSlots {
	return &stageSlots{errs: make([]error, n), samples: make([]redact.UpstreamSample, n), events: make([][]slotEvent, n)}
}

// failed is how many items have a hard error, and the first one's sample.
func (s *stageSlots) failed() (n int, first redact.UpstreamSample) {
	for i, err := range s.errs {
		if err == nil {
			continue
		}
		if n == 0 {
			first = s.samples[i]
		}
		n++
	}
	return n, first
}

// addValue records item i's post-filter stage value.
func (s *stageSlots) addValue(i int, v any) {
	s.events[i] = append(s.events[i], slotEvent{val: v})
}

// addErr records the errorKey entry item i would have accumulated.
func (s *stageSlots) addErr(i int, key string, v any) {
	s.events[i] = append(s.events[i], slotEvent{isErr: true, key: key, val: v})
}

// merge folds every item's events into dict in item-index order, through the
// same mergeStageValue / accumulateErrorKey a sequential run used. Called once,
// after the stage's workers have all returned (g.Wait()), so it needs no lock.
func (s *stageSlots) merge(dict map[string]any, stageKey string, flatten bool) {
	for _, evs := range s.events {
		for _, ev := range evs {
			if ev.isErr {
				accumulateErrorKey(dict, ev.key, ev.val)
			} else {
				mergeStageValue(dict, stageKey, ev.val, flatten)
			}
		}
	}
}
