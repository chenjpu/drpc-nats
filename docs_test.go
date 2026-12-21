// Copyright 2026 chenjpu
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package drpcnats_test

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestDocumentationConsistency keeps the mechanically checkable parts of the
// docs from drifting: ADR numbering and references, relative links, and the
// CHANGELOG structure. It only checks what the repository can answer on its
// own.
func TestDocumentationConsistency(t *testing.T) {
	t.Run("adr numbering", testADRNumbering)
	t.Run("adr references", testADRReferences)
	t.Run("relative links", testRelativeLinks)
	t.Run("changelog", testChangelog)
}

var (
	adrHeading     = regexp.MustCompile(`(?m)^## ADR-(\d{3})\s+\S`)
	adrReference   = regexp.MustCompile(`\bADR-(\d{3})\b`)
	adrStatusRange = regexp.MustCompile(`ADR-001 ~ ADR-(\d{3})`)
	markdownLink   = regexp.MustCompile(`\[[^\]]*\]\(([^)\s]+)\)`)
	changelogVer   = regexp.MustCompile(`(?m)^## \[(\d+)\.(\d+)\.(\d+)\] - (\d{4}-\d{2}-\d{2})`)
)

const decisionsDoc = "docs/decisions.md"

// testADRNumbering requires the ADR headings to be unique, contiguous, and
// ascending, and the status table's range to match the number of entries.
func testADRNumbering(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile(decisionsDoc)
	if err != nil {
		t.Fatalf("read %s: %v", decisionsDoc, err)
	}
	matches := adrHeading.FindAllSubmatch(data, -1)
	if len(matches) == 0 {
		t.Fatalf("%s has no ADR headings", decisionsDoc)
	}
	for i, m := range matches {
		num, err := strconv.Atoi(string(m[1]))
		if err != nil {
			t.Fatalf("parse ADR number %q: %v", m[1], err)
		}
		if want := i + 1; num != want {
			t.Fatalf("%s: ADR heading %d is ADR-%03d, want ADR-%03d (numbering must be contiguous and ascending)", decisionsDoc, i+1, num, want)
		}
	}
	if m := adrStatusRange.FindSubmatch(data); m != nil {
		last, err := strconv.Atoi(string(m[1]))
		if err != nil {
			t.Fatalf("parse ADR status range: %v", err)
		}
		if last != len(matches) {
			t.Fatalf("%s: status range ends at ADR-%03d but there are %d ADRs", decisionsDoc, last, len(matches))
		}
	}
}

// testADRReferences requires every ADR-NNN reference in the docs to point to
// an existing entry.
func testADRReferences(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile(decisionsDoc)
	if err != nil {
		t.Fatalf("read %s: %v", decisionsDoc, err)
	}
	count := len(adrHeading.FindAll(data, -1))
	for _, file := range docFiles(t) {
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		for _, loc := range adrReference.FindAllSubmatchIndex(content, -1) {
			num, _ := strconv.Atoi(string(content[loc[2]:loc[3]]))
			if num < 1 || num > count {
				t.Errorf("%s:%d references ADR-%03d, but only ADR-001..ADR-%03d exist", file, lineOf(content, loc[0]), num, count)
			}
		}
	}
}

// testRelativeLinks requires every relative markdown link in the root docs and
// docs/ directory to resolve to an existing file.
func testRelativeLinks(t *testing.T) {
	t.Helper()
	for _, file := range docFiles(t) {
		content, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		for _, m := range markdownLink.FindAllSubmatchIndex(content, -1) {
			raw := string(content[m[2]:m[3]])
			target := raw
			if i := strings.IndexAny(target, "#?"); i >= 0 {
				target = target[:i]
			}
			if target == "" || strings.HasPrefix(raw, "http://") || strings.HasPrefix(raw, "https://") || strings.HasPrefix(raw, "mailto:") {
				continue
			}
			resolved := filepath.Join(filepath.Dir(file), filepath.FromSlash(target))
			if _, err := os.Stat(resolved); err != nil {
				t.Errorf("%s:%d link %q does not resolve to %s: %v", file, lineOf(content, m[0]), raw, resolved, err)
			}
		}
	}
}

// testChangelog requires an [Unreleased] section and, once releases exist,
// version headings in strictly descending semver and non-increasing date
// order.
func testChangelog(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile("CHANGELOG.md")
	if err != nil {
		t.Fatalf("read CHANGELOG.md: %v", err)
	}
	if !strings.Contains(string(data), "## [Unreleased]") {
		t.Fatal("CHANGELOG.md has no [Unreleased] section")
	}
	type release struct {
		line    int
		ver     [3]int
		date    time.Time
		rawDate string
	}
	matches := changelogVer.FindAllSubmatchIndex(data, -1)
	releases := make([]release, 0, len(matches))
	for _, m := range matches {
		var r release
		r.line = lineOf(data, m[0])
		for i := 0; i < 3; i++ {
			r.ver[i], _ = strconv.Atoi(string(data[m[2*(i+1)]:m[2*(i+1)+1]]))
		}
		r.rawDate = string(data[m[8]:m[9]])
		d, err := time.Parse("2006-01-02", r.rawDate)
		if err != nil {
			t.Fatalf("CHANGELOG.md:%d bad release date %q: %v", r.line, r.rawDate, err)
		}
		r.date = d
		releases = append(releases, r)
	}
	for i := 1; i < len(releases); i++ {
		prev, cur := releases[i-1], releases[i]
		switch {
		case cur.ver[0] > prev.ver[0],
			cur.ver[0] == prev.ver[0] && cur.ver[1] > prev.ver[1],
			cur.ver[0] == prev.ver[0] && cur.ver[1] == prev.ver[1] && cur.ver[2] >= prev.ver[2]:
			t.Errorf("CHANGELOG.md:%d release %v is not older than the preceding %v", cur.line, cur.ver, prev.ver)
		}
		if cur.date.After(prev.date) {
			t.Errorf("CHANGELOG.md:%d release date %s is after the preceding %s", cur.line, cur.rawDate, prev.rawDate)
		}
	}
}

// docFiles returns the markdown documents whose links and ADR references are
// checked. SECURITY.md is included because it is published from the repository
// root and points at the protocol and deployment docs.
func docFiles(t *testing.T) []string {
	t.Helper()
	docs, err := filepath.Glob(filepath.Join("docs", "*.md"))
	if err != nil {
		t.Fatalf("glob docs: %v", err)
	}
	sort.Strings(docs)
	files := make([]string, 0, 3+len(docs))
	files = append(files, "README.md", "CHANGELOG.md", "SECURITY.md")
	for _, f := range docs {
		files = append(files, filepath.ToSlash(f))
	}
	return files
}

// lineOf returns the 1-based line number of byte offset pos in data.
func lineOf(data []byte, pos int) int {
	return 1 + strings.Count(string(data[:pos]), "\n")
}
