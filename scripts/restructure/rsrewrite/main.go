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

// Command rsrewrite rewrites Rust paths after modules move between crates.
//
//	rsrewrite -map paths.map [-origin origin.map] file...
//
// paths.map has one mapping per line, `<old path> <new path>`, both absolute
// (`oxia_common::rpc::auth` → `oxia_auth`); the longest matching old prefix
// wins. origin.map has `<file> <old crate>` lines for files that moved out of
// another crate, so that their `crate::` paths resolve against the crate they
// were written for. A file's new crate comes from its path, crates/<dir>/.
//
// It rewrites `use` trees (expanding braces, mapping every leaf, and
// regrouping the leaves that changed by their parent module), and every other
// path that starts with `crate::` or a mapped crate name, in code, docs,
// strings and comments alike (log targets and intra-doc links are paths too).
// Files that are not Rust (ledger.toml, allowlists) get the plain path
// rewrite. Running it again on rewritten files changes nothing.
package main

import (
	"bufio"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

type mapping struct{ old, new string }

var (
	maps    []mapping
	roots   = map[string]bool{}
	origins = map[string]string{}
)

func loadMaps(path string) {
	f, err := os.Open(path)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Fields(line)
		if len(parts) != 2 {
			panic("bad map line: " + line)
		}
		maps = append(maps, mapping{parts[0], parts[1]})
		roots[strings.SplitN(parts[0], "::", 2)[0]] = true
	}
	sort.SliceStable(maps, func(i, j int) bool { return len(maps[i].old) > len(maps[j].old) })
}

func loadOrigins(path string) {
	f, err := os.Open(path)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	for s.Scan() {
		parts := strings.Fields(s.Text())
		if len(parts) == 2 {
			origins[absPath(parts[0])] = parts[1]
		}
	}
}

// mapAbs maps an absolute path; ok is false when no mapping matches.
func mapAbs(p string) (string, bool) {
	for _, m := range maps {
		if p == m.old {
			return m.new, true
		}
		if strings.HasPrefix(p, m.old+"::") {
			return m.new + p[len(m.old):], true
		}
	}
	return p, false
}

// rewritePath maps one path written in a file of crate `cur`, which was
// written for crate `orig`.
func rewritePath(p, cur, orig string) string {
	abs := p
	isCrate := p == "crate" || strings.HasPrefix(p, "crate::")
	if isCrate {
		abs = orig + p[len("crate"):]
	}
	n, ok := mapAbs(abs)
	if !ok {
		if isCrate && orig != cur {
			return abs // moved file pointing at what stayed behind
		}
		return p
	}
	if n == cur || strings.HasPrefix(n, cur+"::") {
		return "crate" + n[len(cur):]
	}
	return n
}

var pathRe = regexp.MustCompile(`\b(crate|oxia_[a-z_]+)((?:::[A-Za-z_][A-Za-z0-9_]*)*)`)

func rewriteInline(text, cur, orig string, rust bool) string {
	idx := pathRe.FindAllStringIndex(text, -1)
	var b strings.Builder
	last := 0
	for _, ix := range idx {
		b.WriteString(text[last:ix[0]])
		m := text[ix[0]:ix[1]]
		r := rewriteToken(m, cur, orig, rust)
		if inString(text, ix[0]) && strings.HasPrefix(r, "crate") && !strings.HasPrefix(m, "crate") {
			// A string names a path in full: a log target is not relative.
			r = rewriteToken(m, "-", orig, rust)
		}
		b.WriteString(r)
		last = ix[1]
	}
	b.WriteString(text[last:])
	return b.String()
}

// inString tells whether position i of text is inside a string literal of its
// line: after an odd number of unescaped quotes.
func inString(text string, i int) bool {
	start := strings.LastIndex(text[:i], "\n") + 1
	q := 0
	for j := start; j < i; j++ {
		if text[j] == '"' && (j == start || text[j-1] != '\\') {
			q++
		}
	}
	return q%2 == 1
}

func rewriteToken(m, cur, orig string, rust bool) string {
	root := strings.SplitN(m, "::", 2)[0]
	if root == "crate" {
		if !rust || !strings.Contains(m, "::") {
			return m
		}
	} else if !roots[root] {
		return m
	}
	return rewritePath(m, cur, orig)
}

// ---- use trees ----

type leaf struct {
	path  string // full path; for `self` the module path
	name  string // last segment, `self`, or `*`
	alias string
}

func splitTop(s string) []string {
	var out []string
	depth, start := 0, 0
	for i, c := range s {
		switch c {
		case '{':
			depth++
		case '}':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, s[start:i])
				start = i + 1
			}
		}
	}
	out = append(out, s[start:])
	var res []string
	for _, x := range out {
		if t := strings.TrimSpace(x); t != "" {
			res = append(res, t)
		}
	}
	return res
}

func expand(prefix, tree string, out *[]leaf) {
	tree = strings.TrimSpace(tree)
	if i := strings.Index(tree, "{"); i >= 0 && strings.HasSuffix(tree, "}") {
		p := strings.TrimSuffix(strings.TrimSpace(tree[:i]), "::")
		full := join(prefix, p)
		for _, part := range splitTop(tree[i+1 : len(tree)-1]) {
			expand(full, part, out)
		}
		return
	}
	alias := ""
	if i := strings.Index(tree, " as "); i >= 0 {
		alias = strings.TrimSpace(tree[i+4:])
		tree = strings.TrimSpace(tree[:i])
	}
	full := join(prefix, tree)
	segs := strings.Split(full, "::")
	name := segs[len(segs)-1]
	if name == "self" {
		*out = append(*out, leaf{strings.Join(segs[:len(segs)-1], "::"), "self", alias})
		return
	}
	*out = append(*out, leaf{full, name, alias})
}

func join(a, b string) string {
	if a == "" {
		return b
	}
	if b == "" {
		return a
	}
	return a + "::" + b
}

var useRe = regexp.MustCompile(`(?m)^([ \t]*)((?:pub(?:\([^)]*\))?[ \t]+)?use[ \t]+)([^;]*);`)

func rewriteUses(text, cur, orig string) string {
	return useRe.ReplaceAllStringFunc(text, func(stmt string) string {
		m := useRe.FindStringSubmatch(stmt)
		indent, head, tree := m[1], m[2], m[3]
		compact := strings.Join(strings.Fields(tree), " ")
		compact = strings.ReplaceAll(strings.ReplaceAll(compact, "{ ", "{"), " }", "}")
		root := strings.TrimLeft(compact, ":")
		r := strings.SplitN(root, "::", 2)[0]
		if r != "crate" && !roots[r] {
			// e.g. `use super::..` or another crate: only its visibility can name a path
			return strings.Replace(stmt, head, rewriteInline(head, cur, orig, true), 1)
		}
		var leaves []leaf
		expand("", compact, &leaves)
		changed := false
		type group struct {
			parent string
			items  []string
		}
		groups := map[string]*group{}
		var order []string
		for _, l := range leaves {
			np := rewritePath(l.path, cur, orig)
			if np != l.path {
				changed = true
			}
			var parent, item string
			if l.name == "self" {
				parent, item = np, "self"
			} else {
				segs := strings.Split(np, "::")
				parent, item = strings.Join(segs[:len(segs)-1], "::"), segs[len(segs)-1]
			}
			// A module that became a crate root keeps its old name in this file.
			oldLast := l.path[strings.LastIndex(l.path, ":")+1:]
			newLast := np[strings.LastIndex(np, ":")+1:]
			if l.alias == "" && oldLast != newLast && oldLast != "crate" {
				l.alias = oldLast
			}
			if l.alias != "" {
				item += " as " + l.alias
			}
			g, ok := groups[parent]
			if !ok {
				g = &group{parent: parent}
				groups[parent] = g
				order = append(order, parent)
			}
			g.items = append(g.items, item)
		}
		newHead := rewriteInline(head, cur, orig, true)
		if !changed {
			return strings.Replace(stmt, head, newHead, 1)
		}
		head = newHead
		var b strings.Builder
		for i, p := range order {
			g := groups[p]
			if i > 0 {
				b.WriteString("\n")
			}
			b.WriteString(indent + head)
			if p == "" { // a crate root itself, e.g. `use oxia_auth;`
				b.WriteString(strings.Join(g.items, ", ") + ";")
				continue
			}
			if len(g.items) == 1 && g.items[0] != "self" {
				b.WriteString(p + "::" + g.items[0] + ";")
			} else if len(g.items) == 1 {
				b.WriteString(p + ";")
			} else {
				b.WriteString(p + "::{" + strings.Join(g.items, ", ") + "};")
			}
		}
		return b.String()
	})
}

func crateOf(file string) string {
	parts := strings.Split(filepath.ToSlash(file), "/")
	for i, p := range parts {
		if p == "crates" && i+1 < len(parts) {
			// A binary, a build script and the tests, examples and benches
			// of a crate are crates of their own: they name the library.
			if rest := parts[i+2:]; len(rest) > 0 && (rest[0] == "tests" || rest[0] == "examples" || rest[0] == "benches" || rest[0] == "build.rs" || (len(rest) == 2 && rest[0] == "src" && rest[1] == "main.rs")) {
				return "-"
			}
			return strings.ReplaceAll(parts[i+1], "-", "_")
		}
	}
	return ""
}

func main() {
	mapFile := flag.String("map", "", "path mappings")
	originFile := flag.String("origin", "", "file → old crate")
	flag.Parse()
	loadMaps(*mapFile)
	if *originFile != "" {
		loadOrigins(*originFile)
	}
	for _, file := range flag.Args() {
		data, err := os.ReadFile(file)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		text := string(data)
		cur := crateOf(file)
		orig := cur
		if o, ok := origins[absPath(file)]; ok {
			orig = o
		}
		rust := strings.HasSuffix(file, ".rs")
		var out string
		if rust {
			out = rewriteRust(text, cur, orig)
		} else {
			out = rewriteInline(text, cur, orig, false)
		}
		if out != text {
			if err := os.WriteFile(file, []byte(out), 0o644); err != nil {
				panic(err)
			}
			fmt.Println(file)
		}
	}
}
