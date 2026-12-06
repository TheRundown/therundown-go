package therundown

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// normalizeCode drops indentation and blank lines, so a snippet can be compared with the
// program it was taken from.
func normalizeCode(text string) string {
	var lines []string
	for _, line := range strings.Split(text, "\n") {
		if line = strings.TrimSpace(line); line != "" {
			lines = append(lines, line)
		}
	}
	return strings.Join(lines, "\n") + "\n"
}

// TestREADMEExamples checks that every Go block of the README is taken, line for line, from a
// program in examples/. Those programs are compiled with the package and run against the live
// API before a release, so the README cannot show code that does not work.
func TestREADMEExamples(t *testing.T) {
	readme, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(filepath.Join("examples", "*", "main.go"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no example programs found: %v", err)
	}
	programs := map[string]string{}
	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		programs[file] = "\n" + normalizeCode(string(data))
	}

	parts := strings.Split(string(readme), "```")
	blocks := 0
	used := map[string]bool{}
	for i := 1; i < len(parts); i += 2 {
		language, code, _ := strings.Cut(parts[i], "\n")
		if strings.TrimSpace(language) != "go" {
			continue
		}
		blocks++
		want := "\n" + normalizeCode(code)
		found := false
		for file, program := range programs {
			if strings.Contains(program, want) {
				found = true
				used[file] = true
			}
		}
		if !found {
			t.Errorf("Go block %d of the README is not part of any program in examples/:\n%s", blocks, code)
		}
	}
	if blocks == 0 {
		t.Fatal("the README has no Go blocks")
	}
	for file := range programs {
		if !used[file] {
			t.Errorf("%s is not shown in the README", file)
		}
	}
}
