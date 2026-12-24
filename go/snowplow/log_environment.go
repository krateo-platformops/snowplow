package main

import (
	"log/slog"
	"os"
	"slices"
	"strings"
)

// logEnvironment writes which environment variables are set. A value can come
// from a Secret, so no value is logged.
func logEnvironment(log *slog.Logger) {
	log.Debug("environment variables", slog.Any("env", envNames()))
}

// envNames are the names of the environment variables, sorted.
func envNames() []string {
	var names []string
	for _, kv := range os.Environ() {
		if name, _, ok := strings.Cut(kv, "="); ok {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}
