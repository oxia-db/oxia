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

// Command testutil gives a crate a `test-util` feature: the fixtures of its
// tests compile under it, so the dependencies of its tests become optional
// dependencies that the feature turns on.
//
//	testutil crates/oxia-db/Cargo.toml
//
// A dev-dependency that is not a dependency becomes an optional dependency
// with the same spec (in the matching target section), and the feature turns
// it on (`dep:name`); one that is also a dependency adds its dev features to
// the feature (`name/feature`). Running it again changes nothing.
package main

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
)

type entry struct {
	name, line string
	comments   []string
}

var nameRe = regexp.MustCompile(`^([A-Za-z0-9_-]+)\s*(\.workspace\s*)?=`)
var featRe = regexp.MustCompile(`features\s*=\s*\[([^\]]*)\]`)

func main() {
	path := os.Args[1]
	data, err := os.ReadFile(path)
	if err != nil {
		panic(err)
	}
	text := string(data)
	if strings.Contains(text, "\ntest-util = ") {
		return
	}
	lines := strings.Split(text, "\n")
	sections := map[string][]entry{}
	var order []string
	cur := ""
	var pending []string
	for _, l := range lines {
		t := strings.TrimSpace(l)
		if strings.HasPrefix(t, "[") {
			cur = t
			order = append(order, cur)
			pending = nil
			continue
		}
		if strings.HasPrefix(t, "#") {
			pending = append(pending, l)
			continue
		}
		if m := nameRe.FindStringSubmatch(t); m != nil && strings.Contains(cur, "dependencies") {
			sections[cur] = append(sections[cur], entry{m[1], l, pending})
		}
		pending = nil
	}
	normalOf := func(dev string) string { return strings.Replace(dev, "dev-dependencies]", "dependencies]", 1) }
	has := func(sec, name string) (entry, bool) {
		for _, e := range sections[sec] {
			if e.name == name {
				return e, true
			}
		}
		return entry{}, false
	}
	var feats []string
	add := map[string][]string{} // normal section → lines to add
	for _, sec := range order {
		if !strings.Contains(sec, "dev-dependencies]") {
			continue
		}
		nsec := normalOf(sec)
		for _, e := range sections[sec] {
			if _, ok := has(nsec, e.name); ok || (sec != "[dev-dependencies]" && func() bool { _, ok := has("[dependencies]", e.name); return ok }()) {
				if m := featRe.FindStringSubmatch(e.line); m != nil {
					for _, f := range strings.Split(m[1], ",") {
						f = strings.Trim(strings.TrimSpace(f), `"`)
						if f != "" {
							feats = append(feats, e.name+"/"+f)
						}
					}
				}
				continue
			}
			line := e.line
			if strings.Contains(line, ".workspace = true") {
				line = e.name + " = { workspace = true, optional = true }"
			} else if strings.Contains(line, "{") {
				line = strings.Replace(line, "{", "{ optional = true,", 1)
				line = strings.ReplaceAll(line, "{ optional = true, ", "{ optional = true, ")
			}
			add[nsec] = append(add[nsec], line)
			feats = append(feats, "dep:"+e.name)
		}
	}
	// Write: append the optional lines at the end of their sections (create
	// the sections that don't exist), then the feature.
	var out []string
	cur = ""
	flush := func() {
		if ls, ok := add[cur]; ok {
			// drop trailing blank lines before appending
			for len(out) > 0 && strings.TrimSpace(out[len(out)-1]) == "" {
				out = out[:len(out)-1]
			}
			out = append(out, ls...)
			out = append(out, "")
			delete(add, cur)
		}
	}
	for _, l := range lines {
		t := strings.TrimSpace(l)
		if strings.HasPrefix(t, "[") {
			flush()
			cur = t
		}
		out = append(out, l)
	}
	flush()
	var rest []string
	for s := range add {
		rest = append(rest, s)
	}
	sort.Strings(rest)
	for _, s := range rest {
		out = append(out, s)
		out = append(out, add[s]...)
		out = append(out, "")
	}
	sort.Strings(feats)
	var q []string
	for _, f := range feats {
		q = append(q, fmt.Sprintf("%q", f))
	}
	res := strings.TrimRight(strings.Join(out, "\n"), "\n") + "\n\n[features]\n" +
		"# The fixtures of the tests, for the tests of the crates that build on this one.\n" +
		"# Only dev-dependencies turn it on.\n" +
		"test-util = [" + strings.Join(q, ", ") + "]\n"
	if err := os.WriteFile(path, []byte(res), 0o644); err != nil {
		panic(err)
	}
}
