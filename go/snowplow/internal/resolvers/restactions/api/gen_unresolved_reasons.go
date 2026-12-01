//go:build ignore

// gen_unresolved_reasons regenerates api/rbac/unresolved-reasons.json (the
// client-facing contract of the GET /rbac 422 reason tokens) from
// UnresolvedReasons. Run it with
// `go generate ./internal/resolvers/restactions/api` whenever
// inspect_reasons_contract_test.go says the file and the const block differ.
package main

import (
	"log"
	"os"
	"path/filepath"

	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
)

func main() {
	b, err := api.UnresolvedReasonsContractJSON()
	if err != nil {
		log.Fatal(err)
	}
	// go generate runs in the package directory: up to the module root.
	out := filepath.Join("..", "..", "..", "..", "api", "rbac", "unresolved-reasons.json")
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		log.Fatal(err)
	}
	if err := os.WriteFile(out, b, 0o644); err != nil {
		log.Fatal(err)
	}
}
