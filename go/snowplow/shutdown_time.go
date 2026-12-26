package main

// shutdown_time.go — how long the end of the process may take, step by step.
//
// Kubernetes sends SIGTERM and, terminationGracePeriodSeconds later, SIGKILL. The steps
// run one after the other, so together they must stay below the chart's 75 seconds, with
// a rest for everything in between (TestShutdownTime_FitsTheGracePeriod).

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
)

const (
	// serverShutdownTime is what the requests that are being served have to finish.
	serverShutdownTime = 30 * time.Second
	// logsShutdownTime is what the audit records that wait have to reach the collector.
	// It is longer than one try of the exporter (10 seconds), so a collector that did
	// not answer is asked again.
	logsShutdownTime = 15 * time.Second
	// metricsShutdownTime comes after it: the last metrics count what was not sent.
	metricsShutdownTime = 5 * time.Second
	tracesShutdownTime  = 5 * time.Second
)

// endTelemetry sends the audit records that still wait, then the metrics, then the traces.
// The records that cannot be sent in their time are counted, and one line says how many; the
// metrics end after them, so that they have that count.
func endTelemetry(logs, metrics, traces func(context.Context) error) {
	if err := endWithin(logsShutdownTime, logs); err != nil {
		otel.Handle(err)
	}
	_ = endWithin(metricsShutdownTime, metrics)
	_ = endWithin(tracesShutdownTime, traces)
}

// endWithin calls shutdown with a context that ends after d.
func endWithin(d time.Duration, shutdown func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return shutdown(ctx)
}
