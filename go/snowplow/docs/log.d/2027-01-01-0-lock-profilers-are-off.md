## 2027-01-01: the mutex and block profilers are off

At every start snowplow switched on Go's mutex and block profilers, so each wait for a lock and each blocking event was recorded with its stack. That was meant for one investigation and stayed. Nothing in the repository reads these two profiles. They are off now, which is Go's default: `/debug/pprof/mutex` and `/debug/pprof/block` still answer, without samples. The other profiles, the goroutine dump and the execution trace are unchanged.
