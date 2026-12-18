package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunCheckValidDeployment(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "deployment.json")
	content := `["localhost:8001","localhost:8002","localhost:8003"]`
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := run([]string{"check", path}, &out); err != nil {
		t.Fatalf("run check returned error: %v", err)
	}
	if !strings.Contains(out.String(), "localhost:8001") {
		t.Fatalf("unexpected output: %s", out.String())
	}
}

func TestRunRejectsInvalidImportJSON(t *testing.T) {
	cases := []struct {
		name string
		data string
	}{
		{"lone surrogate", `{"k":"\uD800"}`},
		{"trailing garbage", `{"k":"v"} extra`},
		{"invalid utf8", "{\"k\":\"\xff\"}"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "data.json")
			if err := os.WriteFile(path, []byte(tc.data), 0644); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			if err := run([]string{"verify", "http://127.0.0.1:1", path}, &out); err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
		})
	}
}
