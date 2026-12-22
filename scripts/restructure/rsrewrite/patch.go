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

package main

import (
	"path/filepath"
	"regexp"
	"strings"
)

// rewriteRust rewrites the `use` statements as trees and every other span of
// the file inline, so that no path is rewritten twice.
func rewriteRust(text, cur, orig string) string {
	aliases := collectAliases(text, orig)
	idx := useRe.FindAllStringIndex(text, -1)
	out := make([]byte, 0, len(text))
	last := 0
	for _, m := range idx {
		out = append(out, rewriteQualified(rewriteInline(text[last:m[0]], cur, orig, true), cur, orig, aliases)...)
		out = append(out, rewriteUses(text[m[0]:m[1]], cur, orig)...)
		last = m[1]
	}
	out = append(out, rewriteQualified(rewriteInline(text[last:], cur, orig, true), cur, orig, aliases)...)
	return string(out)
}

func absPath(p string) string {
	a, err := filepath.Abs(p)
	if err != nil {
		return filepath.Clean(p)
	}
	return a
}

// modAlias maps a local name, bound by a `use` of a module, to the module's
// old absolute path.
type modAlias map[string]string

var identPathRe = regexp.MustCompile(`(^|[^A-Za-z0-9_:])([a-z_][a-z0-9_]*)((?:::[A-Za-z_][A-Za-z0-9_]*)+)`)

// collectAliases reads the `use` statements of a file, before they are
// rewritten, for the names that they bind to modules of mapped crates.
func collectAliases(text, orig string) modAlias {
	a := modAlias{}
	for _, m := range useRe.FindAllStringSubmatch(text, -1) {
		compact := strings.Join(strings.Fields(m[3]), " ")
		compact = strings.ReplaceAll(strings.ReplaceAll(compact, "{ ", "{"), " }", "}")
		r := strings.SplitN(compact, "::", 2)[0]
		if r != "crate" && !roots[r] {
			continue
		}
		var leaves []leaf
		expand("", compact, &leaves)
		for _, l := range leaves {
			abs := l.path
			if abs == "crate" || strings.HasPrefix(abs, "crate::") {
				abs = orig + abs[len("crate"):]
			}
			name := l.alias
			if name == "" {
				name = abs[strings.LastIndex(abs, ":")+1:]
			}
			if name == "*" || name == "" {
				continue
			}
			a[name] = abs
		}
	}
	return a
}

// rewriteQualified rewrites `name::Item` where `name` is a module bound by a
// `use` and Item moved somewhere else than the module.
func rewriteQualified(text, cur, orig string, a modAlias) string {
	if len(a) == 0 {
		return text
	}
	return identPathRe.ReplaceAllStringFunc(text, func(s string) string {
		m := identPathRe.FindStringSubmatch(s)
		pre, name, rest := m[1], m[2], m[3]
		abs, ok := a[name]
		if !ok || name == "crate" || roots[name] {
			return s
		}
		full := abs + rest
		mapped, ok := mapAbs(full)
		if !ok {
			return s
		}
		modMapped, _ := mapAbs(abs)
		if mapped == modMapped+rest {
			return s // the item moved with its module
		}
		if mapped == cur || strings.HasPrefix(mapped, cur+"::") {
			mapped = "crate" + mapped[len(cur):]
		}
		return pre + mapped
	})
}
