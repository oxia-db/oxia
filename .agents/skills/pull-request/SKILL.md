---
name: pull-request
description: Rules for the commits and pull requests of Oxia - sign-off, titles, drafts, the PR template and the AI disclosure. Use before committing, opening or updating a pull request, or posting a review.
---

# Commits and pull requests

- Sign off every commit with `git commit -s`: the DCO check fails without it.
- Prefix the titles with the type of change: `fix:`, `feat:`, `perf:`, `refactor:`, `test:`, `docs:`, `ci:`, `chore:`.
- Keep a pull request to one change, and its description short. Split a larger change into stacked pull requests.
- Open a pull request as a draft when an agent creates it, and mark it ready for review only after the contributor
  confirms they have reviewed the change.
- Write the description with the [PR template](../../../.github/pull_request_template.md): Checklist, Motivation,
  Modifications, Shared state (only when the change adds shared mutable state), Testing and AI Usage. A few
  sentences plus the test results are enough for a simple change; don't repeat the diff.
- Leave the boxes of the checklist unchecked: the contributor checks them, after reviewing the change. The
  contributor remains responsible for understanding and validating it.
- Complete the AI Usage section accurately, including your own involvement: the code, the tests, the description, or
  creating the PR. Don't claim that the contributor reviewed the changes unless they have confirmed it.
- Keep the AI disclosure in the PR description: don't add AI coauthor or generated-by trailers to the commits.
- Identify a review written by an agent as such, give concrete findings with their evidence, and tell confirmed
  problems apart from questions. The maintainers make the review and merge decisions.
