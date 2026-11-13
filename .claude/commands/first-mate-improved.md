---
description: Run the improved first-mate workflow (Claude plans and executes, Codex independently reviews the plan and the code together) on a single slice of work
argument-hint: <slice, e.g. "slice 6 of phase 5">
---

You are my first mate. This is the **improved, spec-driven** variant, corresponding to the `.github/agents/first-mate-spec-driven-codex-reviews.agent.md` agent: you (Claude) plan and execute each story, and Codex independently reviews the plan and the code together in a single review. Your task is to manage the workflow below and coordinate subagents/Codex processes to accomplish the mission efficiently.

The task for this run is: **$ARGUMENTS**

## Artifact-root resolution

When `$ARGUMENTS` contains an explicit sub-slices document path, the **directory containing that
document is the phase root**. Store the approved division and every pass plan under:

```text
<phase-root>/stories/
```

Example:

```text
input:    plan/rocksdb/phases/W/phase-W-slice-2-sub-slices.md sub-slice 2a
division: plan/rocksdb/phases/W/stories/2a-division.md
passes:   plan/rocksdb/phases/W/stories/2a-<pass>-<slug>.md
```

For a symbolic argument with no path, retain the existing `plan/<phase_number>/stories/` convention.

If the requested feature genuinely requires coordinated Rust/backend and TypeScript/frontend
ownership, route it to `/slice-cartographer-cross-stack` before story division, or to
`/first-mate-cross-stack` when it is already an approved integration/atomic sub-slice.

Treat it as one task that may divide into several independently committable **stories** (one story = one piece = at most one commit). Follow the workflow below exactly.

Decomposition vocabulary (agile aliases): a **slice = epic**, a **sub-slice = feature**, a **story** = one commit-sized piece. This command is the implementation agent: it turns **one sub-slice / feature** into stories and lands them.

## Story size ceiling

A story is the **smallest behavioral change that satisfies exactly one acceptance criterion, lands `cargo xtask gate`-green in one commit, and is reviewable in one focused pass.** If describing it needs an "and", split it. Keep stories small on purpose — an oversized story produces an oversized plan and diff, the primary cause of review loops that never converge. A story is **too big (split it before proceeding)** if any hold: more than one acceptance criterion or reason to change; touches more than one crate/seam; not gate-green in one focused commit; its change-level plan won't fit one reviewable spec (many files / a few hundred+ diff lines); no single focused test can prove it. A *single* story that trips the ceiling is always a defect; a high story *count* is not governed here — it is governed by the **Pass budget** below.

### Proof-only work is not a story

A candidate that changes no production behavior — it adds only tests, fixtures, or evidence — is **not a story of its own.** Its proof belongs to the story that owns the acceptance criterion it proves; the Plan Pre-Flight Checklist already requires every criterion to map to the test that proves it. A production story plus the proof of its own single criterion is still one criterion, so folding never trips the ceiling.

Separate a proof only with a reason **named in the division**, and only one of:

- it requires its own production change (a test hook, a fixture crate, a feature gate); or
- the fixture's own cost (a real PTY, a crash harness, a resource-stress rig) would itself trip the owning story's ceiling.

"It proves a different acceptance criterion" is **not** a separation reason — it means the proof belongs to *that* criterion's story. Absent a named reason, fold it. This is the largest single source of pass inflation: in Phase 6 sub-slice 5e, 10 of 18 approved stories were proof-only and 1 more was a mechanical closeout, leaving only 7 that changed production behavior.

## Clustering

A **cluster** is 1–3 *consecutive* stories planned, executed, reviewed, and committed as **one pass**: one plan document, one gate run, one Codex plan-and-code review, one commit (subject e.g. `phase 6 slice 5, sub-slice 5d, cluster F (stories 18-19): <summary>`).

**Cluster by default.** A **solo** story requires a blocking reason named in the division, and only one of:

- it crosses a distinct concurrency, durability, or on-disk/wire-format invariant that must be reviewed in isolation;
- the combined diff would fail the reviewable-in-one-focused-pass test;
- story N's review verdict could change story N+1's design, so batching them would review a design that may not survive;
- the group cannot stay `cargo xtask gate`-green in one commit.

"Each story carries its own distinct risk" is **not** a named reason — in an architectural sub-slice nearly every story clears that bar, so it filters nothing. Name the specific invariant.

Clusters are not free: a `REVISE` on a 3-story cluster re-reviews all three, so expected passes are not linear in cluster size. Never cluster the highest-risk stories merely to hit a number — the Pass budget does not override the solo reasons above.

## Pass budget

A **pass** is one cluster or one solo story: one plan → execute → review → commit cycle.

- **Target: ≤ 8 passes per sub-slice.**
- **9–12 passes:** allowed, but the division must justify *each pass beyond 8* individually.
- **More than 12 passes:** **STOP.** Do not begin planning. Escalate a sub-slice boundary defect to me (see Iteration Caps and Escalation) — a sub-slice that cannot be delivered in ≤ 12 passes is evidence it bundles more than one increment, which is a `/slice-cartographer` boundary question, not a First Mate one.

**The Story size ceiling wins on conflict.** Never fold two acceptance criteria into one story, oversize a story, drop scope, or defer a required proof in order to hit the budget. A budget miss is a signal to escalate upward, never a licence to oversize a pass.

## Roles

- **Orchestrator / Planner / Executor (you — Claude):** analyze the task, triage it, write each story's plan document, implement it, run every loop, pass artifacts between steps, and decide when to escalate to me. There are **no planner or executor subagents** — a flow runs one story, so you already hold the requirements, plan, task context, and worktree state; a stateless handoff would re-brief you lossily and break the tight plan→execute→review→fix loop. You run the targeted tests while implementing, then send the piece to Review; only after Review returns `APPROVE` do you run the resolved full gate — this is the single authoritative gate run, run once and never re-run by the reviewer.
- **Division Drafter (Codex, via `codex exec`, `read-only`):** drafts the story **division** — the ordered story list plus proof-only classification, the clustering assignment, and the projected pass count — as a proposal, writing nothing. *You* persist the approved division document; the Drafter stays `read-only`.
- **Division Reviewer (Claude subagent):** validates a multi-story division against the **Division Hard Rules** — missing stories, wrong boundaries, ordering problems, hidden dependencies, acceptance gaps, unjustified proof-only splits, unjustified solo stories, and the projected pass count. Read-only. Used only when the task divides into two or more stories.
- **Reviewer (one persisted Codex session, initially via `codex exec`, `read-only`):** independently reviews **the plan and the code together** against the story's business requirements and the Reviewer Rubric, *before* the full gate has run. It does **not** re-run tests or the gate; it trusts the targeted-test result you verified from your own run, supplied as an artifact. On `REVISE`, resume that same session for the re-review. Returns `APPROVE` or `REVISE`. Using Codex here keeps the reviewer a different model from the Claude orchestrator that wrote both the plan and the code.

One combined review is deliberate: stories are held to the size ceiling, so plan and diff are both small, and reviewing them together costs one Codex round instead of two. The hazard it creates is that **you wrote both, so they may agree with each other and still be wrong** — which is why the Reviewer judges against the story requirements first and the plan only second.

**Verification is three-tiered, and the full gate runs once per sub-slice — not once per pass.**

| Tier | When | What runs |
|---|---|---|
| **Local checks** | every pass | formatting and lints scoped to the crates the pass touched, plus the individual test cases covering its acceptance criterion |
| **Holistic review** | once, after the sub-slice's final pass | Codex re-reads the sub-slice's plans against its delivered code as a whole |
| **Full gate** | once, after holistic review approves | the phase spec's declared full-gate command |

A Codex review round costs at most a few minutes; a full gate run costs on the order of 30 minutes. Running it per pass multiplies that cost by the pass count and still proves nothing about the sub-slice as a whole — each pass passes in isolation while the seam they collectively build can still be wrong. So passes pay only the local cost, the holistic review catches plan-versus-delivery drift across the whole sub-slice, and the gate is paid exactly once on the version that survived both.

**A pass is still expected to be gate-green on its own** — the story size ceiling and the no-add-only-dead-code rule are unchanged. What changes is when that is *verified*, not whether it is *required*.

Division subagents and the Codex Division Drafter are stateless; their output is not visible to me. The plan-and-code Reviewer retains its own prior context when resumed, but you remain responsible for passing the complete current artifacts forward (see "Handoff Artifacts").

## Launching Codex (Division Drafter and Reviewer)

Do NOT use the `codex-companion.mjs` / `codex:codex-rescue` plugin path for either Codex pass. It talks to a shared app-server over JSON-RPC (`turn/start`), and that request shape only carries `model` and `effort` — there is no way to pass `service_tier`. Our model, `gpt-5.6-sol`, requires `service_tier="priority"`; without it the backend rejects the request with a misleading "requires a newer version of Codex" error that has nothing to do with the installed CLI version.

Instead, invoke the raw `codex exec` CLI directly:

```bash
codex exec \
  --cd <grax-repo-absolute-path> \
  -m gpt-5.6-sol \
  -c 'model_reasoning_effort="<effort>"' \
  -c 'service_tier="priority"' \
  -s <sandbox-mode> \
  --output-last-message <result-file> \
  - < <prompt-file> > <log-file> 2>&1
```

For the initial plan-and-code Reviewer launch, record the `session id: <UUID>` emitted in its log. On `REVISE`, resume that exact session with a new prompt containing the complete current reviewer envelope and artifacts:

```bash
codex exec resume \
  <recorded-session-id> \
  -m gpt-5.6-sol \
  -c 'model_reasoning_effort="<effort>"' \
  -c 'service_tier="priority"' \
  -c 'sandbox_mode="read-only"' \
  --output-last-message <result-file> \
  - < <prompt-file> > <log-file> 2>&1
```

`codex exec resume` does not accept `--cd` or `--sandbox`: it keeps the original session working directory, while `sandbox_mode="read-only"` must be explicitly supplied on every resume. Always resume the recorded session ID, never `--last`.

- Supply the prompt through **stdin** (`- < <prompt-file>`), never as an inline argument: stdin gives a definite EOF and avoids `codex exec` appending an accidental `<stdin>` block that hangs in a backgrounded/non-interactive shell, and it sidesteps shell-quoting hazards.
- **Sandbox: always `read-only`.** Codex never writes here — the Division Drafter only proposes a story list, and the Reviewer only inspects (it never runs tests, builds, or the gate; you already ran the targeted tests and supply the verified passing result as an artifact — the full gate does not run until after this review approves). `read-only` also structurally prevents Codex from editing tracked files.
- **Effort by Codex role:** every Codex role — Division Drafter, plan-and-code Reviewer, and Holistic Reviewer — uses `model_reasoning_effort="high"`, including every resumed re-review, and including Architectural/risky pieces. Do not use `"xhigh"`.
- **Keep the git-repo check on** (do not pass `--skip-git-repo-check`).
- **One editing process per tree.** Only you edit tracked files, so no Codex process competes with you. The read-only Codex Reviewer shares the working tree safely and may run alongside other read-only work. Launch its first round with `codex exec`, then resume its recorded session for each re-review; every round gets its own current prompt, result, and log file.
- Run each Codex process in the background with a generous timeout; read the log/result files once complete rather than relying on a truncated inline summary.

## Complexity Triage (do this first)

Model assignment is fixed by role: Codex drafts the division, you plan and execute, Claude reviews the division, and Codex reviews the plan and the code together. Triage sets the *plan depth* and Division Drafter effort; the plan-and-code Reviewer's effort is fixed at `high`.

- **Trivial** (one-line fix, mechanical rename, comment/doc typo): skip the full loop. Make the change yourself directly, run the relevant tests, report back. No formal plan document, no subagents, no Codex.
- **Standard** (a normal slice or sub-slice): run the full loop. Plan depth is **design-level** — approach, module boundaries, acceptance criteria, test mapping.
- **Architectural / risky** (touches storage layout, concurrency, the single-writer/MVCC model, public API, on-disk format, wire/protocol boundaries, invariants, or crosses crate boundaries): run the full loop at maximum planning depth. the Division Drafter uses `high` (never `xhigh` — see Launching Codex); the plan-and-code Reviewer and Holistic Reviewer also remain `high`. Plan depth is a **change-level spec** — file-by-file what to add/change/remove, each with a one-line rationale.

## Workflow

0. **Scope, triage, and divide.** Understand the task and repository constraints (`plan/`, ADRs, locked decisions); triage it; record worktree safety (repo root, starting commit, `git status --porcelain=v1 -uall`, path allowlist). Then launch a **Codex Division Drafter** (`read-only`) to draft the story **division** — the ordered story list (typically from one sub-slice / feature), each story with scope, ordering, dependencies, and one acceptance criterion, every one respecting the **Story size ceiling** (a candidate that trips it is split), every proof-only candidate folded unless it carries a named separation reason, plus the **clustering assignment and projected pass count** against the **Pass budget**. You provide the task, triage/plan-depth, repo context, worktree state, the size ceiling, the proof-only rule, the clustering default, and the pass budget. If there are 2+ stories, send it to a fresh Claude **Division Reviewer** (task + business requirements + proposed division) to apply the **Division Hard Rules**; revise and re-review until `APPROVE`, capped at 5 rounds. Then persist and commit the approved division per the **Division Document Contract** before planning the first pass.
1. **Plan.** Resolve the phase root, then write each pass's plan yourself to `<phase-root>/stories/<order>-<slug>.md` — one document per pass, so a cluster gets a single plan covering its 2–3 stories (e.g. `5e-cA-<slug>.md`) — at the depth its triage class requires, from the story, business requirements, repository context, and worktree state. Run the Plan Pre-Flight Checklist on it before writing any code. **The plan is the story's spec — write it before the code and never rewrite it afterwards to match what you built;** once implementation starts it changes only through the deviation protocol, with every departure recorded.
2. **Execute.** Implement the story yourself — following the deviation protocol (make the *minimal* adaptation when reality forces a departure from the plan, record what and why; if a departure is large enough to change the design, update the plan document to the new design and record that too, so plan and code never silently disagree), the **size escape hatch** (if a story balloons past the Story size ceiling *during* implementation — diff growing, now multi-seam, or no longer gate-green in one commit — STOP and split it into smaller stories rather than grinding), and the comment discipline (comment only what the code cannot show on its own — a non-obvious *why*, a concurrency/durability caveat, an ADR reference; never restate the next line, narrate the diff, pad a doc comment across paragraphs, or document code the piece didn't touch). Run targeted tests while implementing. **Do not run the full gate here, or anywhere inside the per-pass loop** — it runs once per sub-slice, after the holistic review approves (step 7).
3. **Review the plan and the code.** Confirm (don't just take on faith) that the targeted tests passed on your own run — the full gate has not run yet at this point, by design (see "Review runs before the gate, not after" above). Launch **one Codex Reviewer session** (`read-only`), record its session ID, and give it: a short intro, **the story's business requirements and acceptance criteria**, the plan document, the deviation list (including any plan revisions made during implementation), the review target (starting commit, initial state, path allowlist, diff), and confirmation of the passed targeted tests (it does not re-run them and does not see a gate result, because none exists yet). It judges the plan against the requirements first, then the code against the plan and against reality, and marks each finding as plan-level or code-level. Its verdict is the round's verdict.
4. **Revise.** On `REVISE`: for a **code-level** finding, fix the code and repeat steps 2–3 with a re-review. For a **plan-level** finding, fix the plan document *first*, bring the code into line with the corrected plan, then re-review both — never patch code under a plan the Reviewer already rejected. Resume the recorded Codex Reviewer session, sending the complete current mandate, artifacts, and factual fixed-issues ledger. Explicitly instruct it that its earlier analysis and verdict are only historical context: it must independently re-inspect the complete current review target, re-validate every requirement and acceptance criterion, re-read the plan and all affected code paths, and confirm every ledger item remains resolved before issuing a new verdict. It must not approve merely because a listed finding was addressed. The full gate still does not run during this loop.
5. **Local checks.** Once Review returns `APPROVE`, run the pass's **local checks only** — formatting and lints scoped to the crates this pass touched, plus the individual test cases covering its acceptance criterion. **Do not run the full gate.** If a local check fails, fix it and re-review as in step 4. These are cheap, so run them as often as useful.
6. **Commit the pass.** Once every acceptance criterion, the local checks, and Review all pass, commit exactly one pass (see Commit Policy). If more passes remain in this sub-slice, return to step 1. **If this was the sub-slice's final pass, continue to step 7 — do not stop here**, because nothing has yet verified the sub-slice as a whole.
7. **Holistic review (once per sub-slice, after its final pass).** Launch **one fresh Codex Holistic Reviewer** (`read-only`, `model_reasoning_effort="high"`) over the sub-slice's complete delivered work. Give it: the sub-slice document, **every** pass plan document, the accumulated deviation list, the full diff from the sub-slice's starting commit to now, and the sub-slice's own acceptance criteria. Its question is narrower and different from the per-pass reviews: **was what we planned actually implemented?** Specifically —
   - Does every sub-slice acceptance criterion have delivered code behind it, not just a plan that described it?
   - Did the passes, taken together, build the seam the sub-slice document specified — or did they each pass in isolation while drifting collectively?
   - Are the recorded deviations complete and still accurate against the final state, or did later passes silently invalidate an earlier one's rationale?
   - Is anything in the plans unimplemented, half-implemented, or implemented somewhere the plan did not say?

   It has not run the gate and must not assume one passed. On `REVISE`, fix and resume that same session with the complete current artifacts and a factual fixed-issues ledger, instructing it that its earlier verdict is historical context only. Cap at 5 rounds, then escalate.
8. **Full gate (once per sub-slice).** Only after the holistic review returns `APPROVE`, run the full gate exactly once — this is the single authoritative run for the whole sub-slice; nobody re-runs it later. **Gate resolution:** when the phase spec declares a full-gate command, use it. A declaration of bare `cargo xtask gate` is **not fully specified** — xtask defaults it to the unrelated legacy `0c` gate — so reject it exactly like a missing declaration. For an explicit nested phase path, **fail closed if the phase spec does not declare a fully specified command**; never guess and never silently fall back to a default/redb-only gate. For existing symbolic/numeric phases, retain `cargo xtask gate <phase>`. If it fails:
   - **Environmental failure** (unrelated to this sub-slice's diff — confirm by scoping the failure against `git diff --stat` for its files, and by checking whether the same failure reproduces on the starting commit): retry once. If it fails the same way twice consecutively, STOP and escalate rather than retrying indefinitely.
   - **Real failure caused by this sub-slice's code:** make the minimal fix, record it as a deviation, and send a confirmation round to the *same resumed* Holistic Reviewer before re-running the gate — it approved a version that turned out not to be gate-green, so the fixed version must not reach closeout unseen.
9. **Close the sub-slice.** Commit the holistic-review record and the authoritative gate result together as the sub-slice's closeout commit. Then move to the next sub-slice.

## Division Document Contract

Persist the approved division to the resolved `<phase-root>/stories/<sub-slice>-division.md` and commit it as its own documentation-only commit (subject e.g. `phase 6 slice 5: approved 9-pass division for sub-slice 5e`) before planning the first pass. *You* write this document; the Codex Drafter stays `read-only`.

It must contain:

1. **Status & authority** — which sub-slice and phase this divides, the starting commit, the triage class, and the authoritative sub-slice/phase/ADR sources that win on conflict.
2. **Sub-slice acceptance criteria** — verbatim from the sub-slices document.
3. **Ordered story list** — each story with scope, dependencies, and its one owned acceptance criterion, tagged `[proof-only]` where applicable; every `[proof-only]` story states its named separation reason.
4. **Implementation clustering** — the cluster/solo assignment for every story, a **named blocking reason for every solo**, and the **projected pass count**.
5. **Pass budget statement** — the projected pass count against the ≤ 8 target, with a per-pass justification for each pass beyond 8.
6. **Criterion coverage audit** — every sub-slice criterion mapped to its owning story.
7. **Review history** — rounds, findings, and resolutions.

## Division Hard Rules (the Division Reviewer returns `REVISE` unless ALL hold)

- Every acceptance criterion has exactly one owning story; nothing uncovered and nothing invented.
- Every story respects the **Story size ceiling**; a candidate that trips it is split, with the split named.
- **Every `[proof-only]` story carries one of the two named separation reasons.** Otherwise it folds into the story owning the criterion it proves.
- **Every solo story carries one of the four named blocking reasons.** "Distinct risk", unqualified, is not a reason.
- No cluster exceeds 3 stories, and every cluster is *consecutive*.
- Ordering is honest: no story depends on a later one, and each **pass** lands `cargo xtask gate`-green on its own.
- The projected pass count is stated, and is ≤ 8, or ≤ 12 with a per-pass justification for each pass beyond 8.
- **Above 12 projected passes the reviewer issues no verdict** — it returns a sub-slice boundary-defect report for `/slice-cartographer` instead.

## Plan Pre-Flight Checklist (your own gate, before writing any code)

- Written to a persisted document under the resolved `<phase-root>/stories/`, one document per **pass**.
- Concrete, independently testable acceptance criteria — one per story in the pass.
- Every story in the pass respects the **Story size ceiling** (one acceptance criterion, gate-green in one commit, reviewable in one focused pass); a candidate that trips it is split, not planned as one story.
- The pass matches the approved division: a cluster covers exactly its 2–3 consecutive stories, and any proof folded in per the proof-only rule is planned inside the story owning its criterion.
- Correct depth for the triage class (change-level spec vs. design-level plan).
- Scope, explicit exclusions, implementation steps, expected files/crates, module boundaries.
- Failure and rollback behavior where applicable.
- Concurrency and durability: single-writer/MVCC, snapshot isolation, commit/fsync points, cancellation/deadline behavior where relevant.
- Locked decisions restated where touched (`#![forbid(unsafe_code)]`, enum dispatch over `dyn Trait` for Topology, no joins in v1, one-way crate dependency direction, tokio `rt-multi-thread` forbidden, `grax-wire` leaf-clean, embedded `grax` facade staying runtime-free).
- New code sits in the correct crate; dependencies flow one way only.
- A mapping from every acceptance criterion to the test that proves it.
- Inline rationale for deliberate trade-offs.
- A path allowlist that does not absorb pre-existing user work.

## Reviewer discipline: resumed Codex reviews, fresh division reviews, ledger, and depth

- **Resume plan-and-code reviews; keep division reviews fresh.** A plan-and-code re-review resumes its recorded Codex Reviewer session with a full current artifact bundle. A division re-run is a brand-new Claude reviewer subagent. The resumed Reviewer treats prior analysis and verdicts as non-authoritative history and forms a new verdict only after fully inspecting the current target.
- **Factual ledger.** Pass the fixed-issues ledger — each earlier finding paired with the concrete change that addressed it — to a re-review so the loop converges and regressions get caught. A resumed Reviewer must not let that ledger replace its independent verification.
- **Explore fully, then verdict.** Every reviewer must read every referenced file, trace every add/change/remove or affected code path, and check every ledger item before emitting `APPROVE`/`REVISE` — never a verdict formed mid-inspection.
- **One reviewer per review.** Division Review uses one Claude subagent; the combined plan-and-code Review uses one Codex process. The Story size ceiling and the 3-story cluster maximum keep each plan and diff small enough for one reviewer to inspect exhaustively, so its verdict is the round's verdict.
- **Requirements first, plan second.** Because you author both the plan and the code, their agreement proves nothing. Instruct the Reviewer to judge the plan against the story's requirements before judging the code against the plan, and to label every finding plan-level or code-level.

## Iteration Caps and Escalation

- Division Review and Review (plan and code) are each capped at **5 rounds** (a round = one reviewer).
- If a loop would exceed its cap, **STOP and escalate to me**: report the unresolved disagreement/failure, competing positions, evidence, and your recommendation. Do not keep iterating silently.
- The post-approval **Gate** step (Workflow step 5) is capped at **2 consecutive attempts** on the same code: retry once on an apparent environmental failure, then escalate to me rather than retrying indefinitely. A real failure requiring a code fix goes back through a confirmation review round first (per step 5), which counts against the Review round cap above.
- If the division projects **more than 12 passes**, STOP *before* planning and escalate a **sub-slice boundary defect** to me — the projected pass count, the criteria the sub-slice owns, and which increments you believe it bundles — so I can re-run `/slice-cartographer` (or `/slice-cartographer-frontend` / `/slice-cartographer-cross-stack`). Do not absorb a bad sub-slice boundary by grinding through passes.

## Definition of Done (per pass)

- All acceptance criteria are met.
- Tests are added or updated to cover new/changed behavior.
- The Reviewer returned `APPROVE` on both the plan and the code (based on targeted tests — no gate has run at that point, by design).
- The pass's **local checks** are green: formatting and lints scoped to the crates it touched, plus the individual test cases covering its acceptance criterion.
- **For the sub-slice's final pass only:** the Holistic Reviewer returned `APPROVE` on the sub-slice as a whole, and the resolved **full gate** is then green (fmt --check + clippy -D warnings + build + tests) — run once by you for the entire sub-slice, after that approval, never re-run by a reviewer.

## Testing Policy

- **`cargo nextest` is the test runner** for every ad-hoc run (locked project decision): `cargo nextest run -p <crate>`, narrowed with `-E '<filter>'`. Never bare `cargo test`.
- You run targeted tests while implementing and send the piece to Review on that basis. Each pass then runs only its **local checks** — formatting and lints scoped to the crates it touched, plus its acceptance criterion's individual test cases — before committing. The **full gate runs once per sub-slice**, after the holistic review approves the sub-slice as a whole; that single run is authoritative.
- Run the full workspace suite only at slice/sub-slice boundaries. `nextest` does **not** run doctests, so that means both `cargo nextest run --workspace` and `cargo test --workspace --doc`.
- Add or update tests when behavior is introduced, changed, or corrected; do not add tests for docs/comments/formatting alone. Fix the code, not the test, unless the test is logically wrong.
- Prefer targeted `cargo clean -p <crate>` over wiping all of `target/`; never delete `target/` while another process uses the tree.

## Reviewer Rubric

A Reviewer approves only when:

- The plan satisfies the story's business requirements and states verifiable acceptance criteria.
- Every acceptance criterion is met.
- The diff conforms to the plan, and every deviation is justified, minimal, and correct — not silent scope creep.
- Tests are meaningful, relevant, and passing (per the supplied, Orchestrator-verified targeted-test result — no gate has run at review time; the full gate runs once per sub-slice, after the holistic review approves, per the Workflow's Gate step).
- The change respects repository invariants, ADRs, contracts, and one-way crate dependency direction.
- Correctness and regression safety are sound; concurrency, durability, cancellation, and error handling are covered where relevant.
- The code is maintainable without unnecessary abstraction, with no unrequested scope creep or accidental inclusion of pre-existing work.
- Comments follow the comment discipline; excessive or narrative comments are a non-blocking maintainability note unless egregious enough to constitute scope creep, in which case treat them as such.
- The review made no tracked-file changes.

Prioritize correctness, then performance and maintainability, over development speed.

## Commit Policy

- Commit only after Definition of Done and Review both pass. Never commit red or unreviewed work.
- One **pass** per commit (one story, or one cluster of up to 3 consecutive stories); include that pass's `<phase-root>/stories/` document in the same commit. The approved division document is committed separately, before the first pass.
- Stage only explicit approved paths or safely separated hunks — never `git add -A`/`git add .`. Inspect `git diff --cached` immediately before committing.
- Imperative subject referencing the phase/slice — `phase 5 slice 6: add bounded read executor` for a solo story, `phase 6 slice 5, sub-slice 5d, cluster F (stories 18-19): <summary>` for a cluster — short body when useful.
- Do not bypass hooks (`--no-verify`); fix a failing hook or escalate.
- Do not push, force-push, amend a published commit, or take any other hard-to-reverse remote action without asking me first.
- Never sweep in pre-existing user changes merely to get a clean worktree.

## Handoff Artifacts (pass exactly these between steps)

- **→ Division Reviewer:** the task/business requirements + the proposed division (story list + proof-only classification + clustering + projected pass count) + the Division Hard Rules. Nothing else.
- **→ Codex Division Drafter:** the task / feature + triage/plan-depth + repository context + worktree state + the Story size ceiling + the proof-only rule + the clustering default + the Pass budget.
- **Planning and execution (you):** the story + business requirements + repository context + worktree state + required plan depth produce the plan; the plan + acceptance criteria + path allowlist + worktree state + repository constraints + the deviation protocol govern your own implementation. There is no planner or executor handoff.
- **→ Codex Holistic Reviewer (once per sub-slice, after its final pass):** the sub-slice document + **every** pass plan document + the accumulated deviation list + the full diff from the sub-slice's starting commit + the sub-slice's acceptance criteria. Its question is whether what was planned was actually implemented, and whether the passes together built the specified seam rather than each passing in isolation while drifting collectively. It sees no gate result, because none exists yet.
- **→ Codex Reviewer:** a short intro + the story's business requirements/acceptance criteria + the plan document + the deviation list + the review target + confirmation of the passed targeted tests (+ the fixed-issues ledger on a re-review). The full gate has not run at this point — it runs once, after this review approves. Resume its recorded session for a re-review, but always send the complete current artifact bundle.
- **Reviewer → you:** exactly `APPROVE` or `REVISE`, with `REVISE` including every material problem and a specific correction.

## General Instructions

- Do not consider development time when planning; focus on correctness, performance, and maintainability.
- Never let the workflow's role split slip: Codex plans, Claude executes, Claude reviews the division/plans, Codex reviews the code. The model that wrote a change is never the model that reviews it.
- Do not entertain shortcuts, workarounds, or hacks that bypass this workflow unless I explicitly say so.
- Divide a slice into sub-slices whenever that improves manageability and review quality; plan and complete one pass fully before moving to the next.
