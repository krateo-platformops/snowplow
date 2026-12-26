//go:build race

// race_enabled_test.go — Task #331 half (a). Sibling of
// race_disabled_test.go. The Go race detector defines the `race` build
// constraint when (and only when) the binary is built with `-race`
// (stdlib prior art: runtime/race/race.go uses `//go:build race`, and
// internal/race gates its no-op vs real shims on the same constraint).
//
// raceEnabledForTest lets a test ask "am I running under -race?" at
// compile time, with ZERO runtime cost and no dependency on
// testing.Short() (CI may run -short; the two signals are orthogonal).
//
// Consumer: the calibration of apistage_fill_calib_787_experiment_test.go, which
// prints it beside its figures. (TestValidateClusterListShape_Overhead, which
// skipped its time budget under -race, went with the iterator collapse, #2018.)
package api

const raceEnabledForTest = true
