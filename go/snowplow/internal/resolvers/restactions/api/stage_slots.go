package api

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
type stageSlots struct {
	errs   []error
	events [][]slotEvent
}

type slotEvent struct {
	isErr bool
	key   string // errorKey, when isErr
	val   any
}

func newStageSlots(n int) *stageSlots {
	return &stageSlots{errs: make([]error, n), events: make([][]slotEvent, n)}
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
