---
name: go-tests
description: Rules for the Go tests of Oxia - files, names, fakes, coverage, failpoints and coverage-ignore. Use before writing, moving or reviewing a Go test, or when closing a coverage gap.
---

# Go tests

- **One test file per source file**: the tests of `xxx.go` live in `xxx_test.go`, in the same package. Don't add
  test files per feature or per scenario (e.g. `xxx_leadership_test.go`); if a test file grows too large, split the
  source file, and its tests follow.
- **Naming**: name the tests `Test<Type><Method><Behavior>`, e.g. `TestRuntimeCreateNamespaceRepairsCommittedWrite`,
  or `Test<Function><Behavior>` for a function, without underscores.
- **Layout**: order the tests by the method they test, and put the fakes and helpers at the end of the file.
- **Fakes**: prefer one fake per interface, with a hook for each method a test overrides, over a fake type per test.
- **End-to-end tests**: the tests that run a cluster or go through the public endpoints live in the top-level
  `tests/` module, not in the package.
- **Coverage**: every statement is covered by a test. Reach a branch that the public behavior doesn't, in this
  order:
  1. Make the state impossible by construction, and remove the branch: e.g. a typed value instead of a type
     assertion, or drop an error result that is never returned.
  2. Use a failpoint (`common/failpoint`), which compiles to a no-op in release builds: to return the error
     of a call that can't fail, e.g. a Pebble call, or to reproduce a behavior that is hard to reach, e.g. pause a
     call at a named point to run a race deterministically, or crash between two steps.
  3. Only for process termination (`os.Exit`, `main`, signal handling) and for what the CI environment can't
     provide (a terminal, a CPU feature): mark the block with `// coverage-ignore: <reason>`.
- **No test-only shortcuts**: never ignore an error, remove a check, or add a seam that exists only for a test.
