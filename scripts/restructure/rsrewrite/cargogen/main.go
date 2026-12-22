// Copyright 2023-2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Command cargogen writes the Cargo.toml of a crate split out of another one.
//
//	cargogen -from crates/oxia-common/Cargo.toml -dir crates/oxia-auth \
//	         -name oxia-auth -description "..." [-extra extra.toml]
//
// It copies the [package] fields of the source manifest (with the new name and
// description) and, from each dependency section, the dependencies whose
// library the new crate's sources use: [dependencies] and the target
// sections by the code files, [dev-dependencies] by the test files (tests.rs
// and files under tests/). Comments above a dependency go with it. Other
// crates of the workspace (oxia-*) that the sources name are added, as
// workspace dependencies. It writes <dir>/Cargo.toml.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

type dep struct {
	comments []string
	line     string
	name     string
}

type section struct {
	header string
	deps   []dep
	other  []string
}

// libName is the name that code uses for the package.
func libName(pkg string) string {
	switch pkg {
	case "compio-dst":
		return "compio"
	case "compio-dst-io":
		return "compio_io"
	case "compio-dst-tls":
		return "compio_tls"
	}
	return strings.ReplaceAll(pkg, "-", "_")
}

func parse(path string) []*section {
	data, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	var secs []*section
	var cur *section
	var pending []string
	nameRe := regexp.MustCompile(`^([A-Za-z0-9_-]+)\s*(\.workspace\s*)?=`)
	for _, line := range strings.Split(string(data), "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "[") {
			cur = &section{header: t}
			secs = append(secs, cur)
			pending = nil
			continue
		}
		if cur == nil {
			continue
		}
		if strings.HasPrefix(t, "#") {
			pending = append(pending, line)
			continue
		}
		if t == "" {
			pending = nil
			continue
		}
		if m := nameRe.FindStringSubmatch(t); m != nil && strings.Contains(cur.header, "dependencies") {
			cur.deps = append(cur.deps, dep{pending, line, m[1]})
		} else {
			cur.other = append(cur.other, append(pending, line)...)
		}
		pending = nil
	}
	return secs
}

func readFiles(dir string, tests bool) string {
	var b strings.Builder
	filepath.Walk(filepath.Join(dir, "src"), func(p string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || !strings.HasSuffix(p, ".rs") {
			return nil
		}
		isTest := strings.HasSuffix(p, "/tests.rs") || strings.Contains(p, "/tests/")
		if isTest == tests {
			data, _ := os.ReadFile(p)
			for _, l := range strings.Split(string(data), "\n") {
				if !strings.HasPrefix(strings.TrimSpace(l), "//") {
					b.WriteString(l + "\n")
				}
			}
		}
		return nil
	})
	if !tests {
		if data, err := os.ReadFile(filepath.Join(dir, "build.rs")); err == nil {
			b.Write(data)
		}
	}
	return b.String()
}

func uses(src, lib string) bool {
	re := regexp.MustCompile(`(^|[^A-Za-z0-9_:])` + regexp.QuoteMeta(lib) + `(::|!|\s*;|\s+as\s)`)
	return re.MatchString(src)
}

func main() {
	from := flag.String("from", "", "source manifest")
	dir := flag.String("dir", "", "new crate directory")
	name := flag.String("name", "", "package name")
	desc := flag.String("description", "", "description")
	header := flag.String("header", "", "file whose leading # lines are the license header")
	flag.Parse()

	code := readFiles(*dir, false)
	tests := readFiles(*dir, true)
	all := code + tests
	secs := parse(*from)

	var promoted []dep
	targetDev := map[string][]dep{}
	var targetOrder []string
	var out strings.Builder
	if *header != "" {
		data, _ := os.ReadFile(*header)
		for _, l := range strings.Split(string(data), "\n") {
			if !strings.HasPrefix(l, "#") {
				break
			}
			out.WriteString(l + "\n")
		}
		out.WriteString("\n")
	}
	for _, s := range secs {
		switch {
		case s.header == "[package]":
			out.WriteString("[package]\n")
			out.WriteString(fmt.Sprintf("name = %q\n", *name))
			out.WriteString(fmt.Sprintf("description = %q\n", *desc))
			for _, l := range s.other {
				t := strings.TrimSpace(l)
				if strings.HasPrefix(t, "name") || strings.HasPrefix(t, "description") || strings.HasPrefix(t, "#") {
					continue
				}
				out.WriteString(l + "\n")
			}
			out.WriteString("\n")
		case strings.Contains(s.header, "dependencies"):
			isDev := strings.Contains(s.header, "dev-dependencies")
			isBuild := strings.Contains(s.header, "build-dependencies")
			if isBuild {
				continue
			}
			src := code
			if isDev {
				src = tests
			}
			var kept []dep
			have := map[string]bool{}
			for _, d := range s.deps {
				lib := libName(d.name)
				if strings.HasPrefix(d.name, "oxia-") {
					continue // the workspace's crates come from the sources below
				}
				if s.header == "[dependencies]" && !uses(code, lib) && uses(tests, lib) {
					promoted = append(promoted, d)
					continue
				}
				if strings.HasPrefix(s.header, "[target.") && !isDev && !uses(code, lib) && uses(tests, lib) {
					h := strings.Replace(s.header, ".dependencies]", ".dev-dependencies]", 1)
					if _, ok := targetDev[h]; !ok {
						targetOrder = append(targetOrder, h)
					}
					targetDev[h] = append(targetDev[h], d)
					continue
				}
				if uses(src, lib) && !(isDev && uses(code, lib) && !strings.Contains(d.line, "features")) {
					kept = append(kept, d)
					have[d.name] = true
				}
			}
			// The workspace's crates, for the plain sections only.
			if s.header == "[dependencies]" || s.header == "[dev-dependencies]" {
				re := regexp.MustCompile(`\boxia_([a-z_]+)(::|\s*;)`)
				seen := map[string]bool{}
				for _, m := range re.FindAllStringSubmatch(src, -1) {
					pkg := "oxia-" + strings.ReplaceAll(m[1], "_", "-")
					if pkg == *name || seen[pkg] {
						continue
					}
					if _, err := os.Stat(filepath.Join(filepath.Dir(*dir), pkg)); err != nil {
						continue
					}
					if isDev && uses(code, "oxia_"+m[1]) {
						// already a dependency, unless the tests need a feature
						if !(pkg == "oxia-rt" && strings.Contains(src, "oxia_rt::allocation")) {
							continue
						}
					}
					seen[pkg] = true
				}
				var names []string
				for p := range seen {
					names = append(names, p)
				}
				sort.Strings(names)
				for _, p := range names {
					line := p + ".workspace = true"
					if isDev && p == "oxia-rt" && strings.Contains(src, "oxia_rt::allocation") {
						line = `oxia-rt = { workspace = true, features = ["test-util"] }`
					}
					kept = append(kept, dep{nil, line, p})
				}
				sort.SliceStable(kept, func(i, j int) bool { return kept[i].name < kept[j].name })
			}
			if ds, ok := targetDev[s.header]; ok && isDev {
				kept = append(kept, ds...)
				delete(targetDev, s.header)
			}
			if s.header == "[dependencies]" {
				kept = append(kept, fallback(secs, code, "Cargo.toml", "")...)
			}
			if s.header == "[dev-dependencies]" {
				kept = append(kept, fallback(secs, tests, "Cargo.toml", code)...)
			}
			sort.SliceStable(kept, func(i, j int) bool { return kept[i].name < kept[j].name })
			if s.header == "[dev-dependencies]" {
				kept = append(kept, promoted...)
				sort.SliceStable(kept, func(i, j int) bool { return kept[i].name < kept[j].name })
			}
			{
				seenDep := map[string]bool{}
				var uniq []dep
				for _, d := range kept {
					if !seenDep[d.name] {
						seenDep[d.name] = true
						uniq = append(uniq, d)
					}
				}
				kept = uniq
			}
			if len(kept) == 0 {
				continue
			}
			out.WriteString(s.header + "\n")
			for _, d := range kept {
				for _, c := range d.comments {
					out.WriteString(c + "\n")
				}
				out.WriteString(d.line + "\n")
			}
			out.WriteString("\n")
		default:
			out.WriteString(s.header + "\n")
			for _, l := range s.other {
				out.WriteString(l + "\n")
			}
			out.WriteString("\n")
		}
	}
	for _, h := range targetOrder {
		if _, ok := targetDev[h]; !ok {
			continue // merged into the section the source has
		}
		out.WriteString(h + "\n")
		for _, d := range targetDev[h] {
			for _, c := range d.comments {
				out.WriteString(c + "\n")
			}
			out.WriteString(d.line + "\n")
		}
		out.WriteString("\n")
	}
	_ = all
	res := strings.TrimRight(out.String(), "\n") + "\n"
	if err := os.WriteFile(filepath.Join(*dir, "Cargo.toml"), []byte(res), 0o644); err != nil {
		panic(err)
	}
}

// workspaceDeps are the names of the root manifest's [workspace.dependencies].
func workspaceDeps(root string) []string {
	data, err := os.ReadFile(root)
	if err != nil {
		return nil
	}
	var names []string
	in := false
	re := regexp.MustCompile(`^([A-Za-z0-9_-]+)\s*=`)
	for _, l := range strings.Split(string(data), "\n") {
		t := strings.TrimSpace(l)
		if strings.HasPrefix(t, "[") {
			in = t == "[workspace.dependencies]"
			continue
		}
		if in {
			if m := re.FindStringSubmatch(t); m != nil {
				names = append(names, m[1])
			}
		}
	}
	return names
}

// fallback lists the workspace's dependencies that the sources use and the
// source manifest doesn't have, with the target-specific compio crates left to
// their sections.
func fallback(secs []*section, src, root string, exclude string) []dep {
	inSource := map[string]bool{}
	for _, s := range secs {
		if (exclude == "") == strings.Contains(s.header, "dev-dependencies") {
			continue // code looks at the normal sections, tests at the dev ones
		}
		for _, d := range s.deps {
			inSource[d.name] = true
		}
	}
	var out []dep
	for _, n := range workspaceDeps(root) {
		if inSource[n] || strings.HasPrefix(n, "oxia-") || strings.HasPrefix(n, "compio") {
			continue
		}
		lib := libName(n)
		if uses(src, lib) && (exclude == "" || !uses(exclude, lib)) {
			out = append(out, dep{nil, n + ".workspace = true", n})
		}
	}
	return out
}
