package api

import "context"

// evalJQ is the pre-#293 jq render that SWALLOWS an Eval error into the returned
// string (err.Error()). Since #302 (payload/header) and #341 (cluster_list
// GVR-probe, endpointRef.name) every production render uses evalJQE and
// SURFACES the error, so this lives in a _test file: three fixtures keep it as
// an oracle (the #293 swallow contract, TestFalsifier293_EvalJQErrorContract; the
// #341 byte-parity oracle; the empty-interp render helper). #1699: it runs on
// context.Background(), which no resolve sink is on, so a production caller could
// never report a clock read; keeping it out of the production files makes that
// impossible rather than documented.
func evalJQ(q string, ds any) string {
	out, err := evalJQE(context.Background(), q, ds)
	if err != nil {
		return err.Error()
	}
	return out
}
