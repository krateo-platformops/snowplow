#!/bin/bash
# swag-init.sh: regenerate docs/swagger.json, the OpenAPI spec served at /swagger/doc.json, and docs/swagger.yaml
# from the handlers' swag annotations. Commit docs/ with the annotation change.
#
# It runs the generation of TestIssue1831_G_CommittedSpecIsAFreshSwagGeneration (main_openapi_1831_test.go)
# in its write mode: swag's own generator, `swag init --parseDependency -g main.go
# --outputTypes json,yaml`, at the swag version go.mod pins. CI runs the same arm in its compare
# mode, so docs/ written here is what CI expects. (A swag
# CLI installed or run with `go run ...@version` resolves swag's own dependencies, not go.mod's, and orders
# the JSON keys differently: the same spec, but not byte-equal, so do not use it for docs/.)
set -euo pipefail

cd "$(dirname "$0")/.."

SNOWPLOW_OPENAPI_REGENERATE=1 go test -count=1 -run '^TestIssue1831_G_CommittedSpecIsAFreshSwagGeneration$' .
