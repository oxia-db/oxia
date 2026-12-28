---
name: daily-maintain
description: Rules for the daily report of main, the issue on the correctness and the performance of one build - roles, templates, what gets an issue of its own. Use before opening, updating or closing a daily report, reporting a chaos run or a benchmark in it, or filing a problem that one of them found.
---

# The daily report of main

Once a day, an issue reports on one build of `main`: is it correct under faults, and how fast is the Rust data server
against the Go one? Three roles write it:

- **Coordinator**: picks the build, opens and closes the report, and gives the tests their turns on a shared machine.
  Only the coordinator edits the page, i.e. the text of the issue. It is the summary: the details are in the comments.
- **Correctness worker**: runs the chaos test ([oxia-db/chaos](https://github.com/oxia-db/chaos)).
- **Performance worker**: runs Go against Rust ([oxia-db/benchmark](https://github.com/oxia-db/benchmark)).

Each worker files the problems that it finds, and tells the coordinator about a failed run, a new issue and its final
result. It has one comment on the report, and edits it as results arrive:
`gh api -X PATCH repos/oxia-db/oxia/issues/comments/<id> -F body=@<file>`.

## The page

- **Title**: `Daily report <YYYY-MM-DD>: correctness and performance of main`.
- **Build**: the newest image of `main` when the report opens. Both tests start from it. A later run may take a newer
  one, so each result names its commit.
- **Pin**: `gh issue pin <report>`. The last report is unpinned, and closed with `--reason "not planned"`: closed as
  completed, it would get the milestone of the next release. Its open sub-issues stay open, and stay its sub-issues.

```markdown
**Build:** <commit>, the newest image of `main`, built on <date>.

### Correctness
**<Passed or failed, in one sentence.>**
- Run <number>, with <servers>: <passed or failed. For a red check: which one, and why>

### Performance
**<Rust against Go, in one sentence, or that there is no result yet.>**

### Problems found
- #<issue>: <what goes wrong>. <Recorded only, as it's in the Go code, or its draft pull request>

### Open from earlier days
- #<issue or pull request>: <what it is, and what it waits for>
```

## The comments

```markdown
## Correctness
**Result so far:** <pass or fail, in one sentence>

| Run | Build | Servers | Cases | Replicas | Result |
|---|---|---|---|---|---|
| [<number>](<link to its full result>) | <commit> | 3 Go + 3 Rust | 6/6 | 48/48 identical | <Pass or Fail, and why> |

**Each run:** <how long, the load, the faults>
**Problems found:** <#issues, or none>
**Not covered:** <what these runs can't show>
```

```markdown
## Performance
**Result so far:** <Rust against Go, in one sentence>
**Setup:** <build, kind of machine and disk, servers, load, rounds>

| Workload | Go | Rust | Rust / Go |
|---|---|---|---|
| <one row for each load and measure, e.g. writes, ops/s> | <mean or median, say which> | <the same> | <ratio> |

**Noise:** <rounds left out, e.g. for a restart or an election, and how far the others differ>
**Improvements:** <what, before and after, the draft pull request; or none>
**Not covered:** <what these rounds can't show>
```

A lead goes below that as `**Not checked yet:**`, and a plan as `**Next:**`. Don't wrap the lines: GitHub shows every
line break of an issue or a comment.

## What gets an issue

Only a real, verified problem gets an issue of its own. A plan, a benchmark, a result (also one where Rust is slower),
a lead or an improvement goes into the worker's comment, with a link to its draft pull request if there is one.

- **Search first**: a known problem gets a comment on its issue, not a second issue.
- **Verified**: the issue has the evidence, and all that it takes to reproduce it. Something slow has numbers from more
  than one round.
- **Link it**: the issue starts with the line `Daily report: #<report>`, and becomes a sub-issue of the report:

  ```bash
  id=$(gh api repos/oxia-db/oxia/issues/<issue> --jq .id)
  gh api -X POST repos/oxia-db/oxia/issues/<report>/sub_issues -F sub_issue_id="$id"
  ```

- **Pull requests** follow the `pull-request` skill. They are drafts, and say `see #<issue>`, or `see #<report>` for an
  improvement: with `Fixes` or `Closes`, the merge would close it. An improvement first has numbers from before and
  after, more than one round each.
- **Rust only**: the changes that come out of the report go into `crates/` and its libraries (roble, fanwal, compio,
  grpc-compio). A problem in the Go code gets its issue and no pull request, however small the fix is. A fix that also
  needs the Go code, or that changes a `.proto` file, waits for the coordinator. A problem in a library has its issue
  there, and a line in the comment.

## Plain facts

- A red check stays in the report with its reason. If the check itself was wrong, the run counts as a pass, and the
  reason stays.
- A result comes with its noise and with what it can't show. If the rounds of Go and Rust overlap, there is no clear
  difference.
- The issues are public: no names of organizations, clusters, machines or people, nothing about customers, not even
  without their name, and no internal links.
