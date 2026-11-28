package api

// commitNarrow stands in for the key's terminal accepted Put: it commits the
// scope the resolve registered with (cache.NarrowScope.Commit is the call that
// Put makes).
func (r *resolveRun) commitNarrow() { r.narrow.scope.Commit() }
