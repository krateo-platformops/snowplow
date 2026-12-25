package main

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"testing"
)

// A variable's value can come from a Secret: the line names the variables only.
func TestLogEnvironment_NamesOnly(t *testing.T) {
	t.Setenv("ZZ_PLANTED", "zz-value=zz-rest")
	var logs bytes.Buffer
	logEnvironment(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))

	var line struct {
		Msg string   `json:"msg"`
		Env []string `json:"env"`
	}
	if err := json.Unmarshal(logs.Bytes(), &line); err != nil {
		t.Fatalf("not one JSON line: %v", err)
	}
	if line.Msg != "environment variables" || !slices.Contains(line.Env, "ZZ_PLANTED") {
		t.Errorf("RED: the line does not name the variable (message %q, %d names)", line.Msg, len(line.Env))
	}
	if strings.Contains(logs.String(), "zz-value") || strings.Contains(logs.String(), "zz-rest") {
		t.Error("RED: the line carries a variable's value")
	}
}
