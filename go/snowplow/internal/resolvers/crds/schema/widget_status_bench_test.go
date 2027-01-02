package schema

// What the check of a widget's finished data costs when its type's schema is in
// the memo. It uses only what the package had before the kept rules too, so the
// same file measures both.

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"

	runtimeschema "k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/yaml"
)

// widgetCRDs are the widget types of the chart frontend-crds 1.8.256, by file
// name (github.com/krateo-platformops/frontend, tag 1.8.256,
// helm/frontend-crds/templates/*.crd.yaml, unchanged).
func widgetCRDs(tb testing.TB) map[string]map[string]any {
	tb.Helper()
	f, err := os.Open("../../../../testdata/widgets/frontend-crds-1.8.256.tgz")
	if err != nil {
		tb.Fatal(err)
	}
	defer f.Close()
	unzipped, err := gzip.NewReader(f)
	if err != nil {
		tb.Fatal(err)
	}
	crds := map[string]map[string]any{}
	for files := tar.NewReader(unzipped); ; {
		header, err := files.Next()
		if errors.Is(err, io.EOF) {
			return crds
		}
		if err != nil {
			tb.Fatal(err)
		}
		data, err := io.ReadAll(files)
		if err != nil {
			tb.Fatal(err)
		}
		var crd map[string]any
		if err := yaml.Unmarshal(data, &crd); err != nil {
			tb.Fatalf("%s: %v", header.Name, err)
		}
		crds[header.Name] = crd
	}
}

// tableData is a table as snowplow answers it: rows x cells texts.
func tableData(rows, cells int) map[string]any {
	columns := make([]any, cells)
	for c := range columns {
		columns[c] = map[string]any{"title": fmt.Sprintf("Column %d", c), "valueKey": fmt.Sprintf("column%d", c)}
	}
	source := make([]any, rows)
	for r := range source {
		row := make([]any, cells)
		for c := range row {
			row[c] = map[string]any{
				"kind": "jsonSchemaType", "type": "string",
				"valueKey": fmt.Sprintf("column%d", c), "stringValue": fmt.Sprintf("the value of row %d in column %d", r, c),
			}
		}
		source[r] = row
	}
	return map[string]any{"allowedResources": []any{"buttons"}, "columns": columns, "dataSource": source}
}

func cardData() map[string]any {
	return map[string]any{
		"title": "A card", "tooltip": "What it shows", "hideWhenEmpty": true, "collapsedHeight": int64(120),
		"items": []any{map[string]any{"resourceRefId": "first"}, map[string]any{"resourceRefId": "second"}},
	}
}

func BenchmarkWidgetStatus(b *testing.B) {
	crds := widgetCRDs(b)
	// A built-in kind, so that no request asks for its plural.
	configMaps := runtimeschema.GroupVersionResource{Version: "v1", Resource: "configmaps"}
	for _, c := range []struct {
		name, crd string
		data      map[string]any
	}{
		{"table_200x55", "Table.crd.yaml", tableData(200, 55)},
		{"table_50x8", "Table.crd.yaml", tableData(50, 8)},
		{"card", "Card.crd.yaml", cardData()},
	} {
		object := map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "w", "namespace": "ns"},
			"status": map[string]any{widgetDataKey: c.data},
		}
		check := func(b *testing.B) {
			if err := ValidateObjectStatus(context.Background(), nil, object); err != nil {
				b.Error(err)
			}
		}
		b.Run(c.name, func(b *testing.B) {
			resetCRDSchemaMemoForTest()
			b.Cleanup(resetCRDSchemaMemoForTest)
			crv, err := extractOpenAPISchemaFromCRD(crds[c.crd], "v1beta1")
			if err != nil {
				b.Fatal(err)
			}
			storeCRDSchema(configMaps, crv, currentSchemaGen())
			b.Run("one", func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					check(b)
				}
			})
			b.Run("all_cpus", func(b *testing.B) {
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						check(b)
					}
				})
			})
		})
	}
}
