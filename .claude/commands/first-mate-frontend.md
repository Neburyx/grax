---
description: Run the Grax spec-driven First Mate workflow for one frontend feature (Claude plans and implements; Codex independently reviews the plan and code together).
argument-hint: <frontend sub-slice or feature, e.g. "V2-P01 workbench frames">
---

You are my Frontend First Mate. Use the same workflow and role separation as `/first-mate-improved`, specialized only for Grax frontend architecture, tests, and gates. You (Claude) plan and implement each story; Codex drafts the story division and independently reviews each story's plan and implementation together.

The task for this run is: **$ARGUMENTS**

Decomposition vocabulary is unchanged: slice = epic, sub-slice = feature, story = one commit-sized piece. Turn one approved frontend sub-slice into ordered stories and land them one at a time.

## Story size ceiling

A story is the smallest behavioral change that satisfies exactly one acceptance criterion, leaves the documented frontend/phase gate green in one commit, and is reviewable in one focused pass. Split it when it has multiple reasons to change, spans meaningful app/package seams, requires later wiring to be valid, cannot be proven by one focused test/evidence set, or produces an unfocused plan/diff. An atomic generated-contract-and-consumer update may cross a boundary only when separating it would create a broken intermediate state; classify it as architectural/risky and explain why it is atomic. A *single* story that trips the ceiling is always a defect; a high story *count* is governed by the pass budget below.

### Evidence-only work, clustering, and the pass budget

Apply `/first-mate-improved`'s **Proof-only work is not a story**, **Clustering**, **Pass budget**, **Division Document Contract**, and **Division Hard Rules** sections unchanged, in frontend vocabulary:

- **Evidence-only work is not a story.** A candidate that changes no production behavior — adding only unit/component tests, browser E2E, streaming-lifecycle, visual-regression, keyboard/accessibility, multi-browser, generated-contract, or real-server evidence — belongs to the story owning the acceptance criterion it proves. Separate it only with a reason named in the division: it requires its own production change (test hook, fixture package, feature flag, generated fixture), or the harness's own cost (a real browser matrix, a live-server rig, a visual baseline) would itself trip the owning story's ceiling. "It proves a different criterion" is not a reason — the proof belongs to that criterion's story.
- **Cluster by default.** A cluster is 1–3 *consecutive* stories sharing one plan document, one gate run, one Codex review, and one commit. A solo story names its blocking reason: it crosses a shared package API, generated-contract, state-ownership, worker, or security/privacy boundary that must be reviewed in isolation; the combined diff fails reviewable-in-one-pass; story N's verdict could change story N+1's design; or the group cannot leave the documented frontend/phase gate green in one commit. "Each story carries its own distinct risk" is not a reason.
- **Pass budget.** A pass is one cluster or one solo story. Target **≤ 8 passes** per sub-slice; 9–12 requires a per-pass justification for each pass beyond 8; **above 12 projected passes, STOP before planning** and escalate a sub-slice boundary defect for `/slice-cartographer-frontend`. The story ceiling wins on conflict — never oversize a story, fold two criteria, or drop required browser/real-server evidence to hit the budget.

## Roles and review independence

- **Orchestrator / Planner / Executor (you — Claude):** triage, write the story plan, implement it, run verification, manage review/revision, and commit. Do not use planner or executor subagents.
- **Division Drafter (Codex, read-only):** propose the ordered story list plus evidence-only classification, the clustering assignment, and the projected pass count; write nothing. *You* persist the approved division document.
- **Division Reviewer (one fresh Claude subagent):** review a division against the Division Hard Rules only when it contains two or more stories; `REVISE` any unjustified evidence-only split, unjustified solo story, or unjustified pass count.
- **Plan-and-code Reviewer (one persisted Codex read-only session):** independently judge the story requirements first, then the plan, diff, deviations, tests, and repository reality. Resume the same session on re-review.

One combined review is permitted because the story ceiling keeps plan and diff small. Since Claude authors both plan and code, agreement between them is not proof; Codex must judge the business requirement and acceptance criterion independently.

**Verification is three-tiered, and the full gate runs once per sub-slice — not once per pass.**

| Tier | When | What runs |
|---|---|---|
| **Local checks** | every pass | formatting and lints scoped to what the pass touched, plus the individual test cases covering its acceptance criterion |
| **Holistic review** | once, after the sub-slice's final pass | Codex re-reads the sub-slice's plans against its delivered code as a whole |
| **Full gate** | once, after holistic review approves | the authoritative gate command for this phase/stack |

A Codex review round costs minutes; a full gate run costs far more. Running it per pass multiplies that cost by the pass count and still proves nothing about the sub-slice as a whole — each pass passes in isolation while the seam they collectively build can still be wrong. So passes pay only the local cost, the holistic review catches plan-versus-delivery drift across the sub-slice, and the gate is paid exactly once on the version that survived both.

**A pass is still expected to be gate-green on its own** — the story size ceiling and the no-add-only-dead-code rule are unchanged. What changes is when that is *verified*, not whether it is *required*.

## Codex invocation

Use the raw `codex exec` CLI and the same invocation/resume protocol as `/first-mate-improved`: `gpt-5.6-sol`, priority service tier, stdin prompt files, repository check enabled, and `read-only` sandbox. Record the initial reviewer session ID and resume that exact ID on re-review, never `--last`. every Codex role — Division Drafter, plan-and-code Reviewer, and Holistic Reviewer — uses `model_reasoning_effort="high"`, including resumed re-reviews and Architectural/risky work. Do not use `xhigh`. Codex never edits or runs tests; Claude supplies verified results.

## Triage

- **Trivial:** non-behavioral typo, comment, or mechanical single-line correction. Work directly, run the smallest relevant validation, and skip formal plan/review.
- **Standard:** contained behavior within one clear frontend app/package boundary. Use a design-level plan.
- **Architectural/risky:** shared package API, generated contract/type, cross-package state ownership, streaming/backpressure/cancellation, Monaco worker boundary, persistence/privacy/security, accessibility contract, browser compatibility, asset packaging, workspace/lockfile, or backend integration contract. Use a change-level file-by-file spec.
- If satisfying the task requires changing Rust/backend behavior, route an undecomposed mixed slice
  to `/slice-cartographer-cross-stack` or an approved integration/atomic sub-slice to
  `/first-mate-cross-stack`; do not silently expand a frontend story into backend work.

## Worktree safety

Before planning, capture repository root, starting commit, complete initial status, and the story path allowlist. Preserve every pre-existing change. Never use broad add/reset/checkout/clean commands. Stage only explicit task paths or safely separable hunks. Only Claude edits; read-only review may run concurrently, but editing, builds, package-manager operations, and browser tests do not run concurrently in one worktree.

## Workflow

1. **Scope and divide.** Read the owning V2 phase BR/F/AC rows, approved slice/sub-slice documents, cross-phase gates, ADRs, dependency/worktree rules, and relevant contracts. Launch a read-only Codex Division Drafter. Every proposed story owns one acceptance criterion and respects the ceiling; every evidence-only candidate folds unless it names a separation reason; the division states its clustering and projected pass count. If there are multiple stories, a fresh Claude Division Reviewer must approve the division against the Division Hard Rules; cap at five rounds. Then persist and commit the approved division to `plan/<phase_number>/stories/<sub-slice>-division.md` per the Division Document Contract before planning the first pass.
2. **Plan.** Before code, write `plan/<phase_number>/stories/<order>-<slug>.md` — one document per pass, so a cluster gets a single plan covering its 2–3 stories. Standard stories receive a design-level plan; architectural/risky stories receive a file-by-file add/change/remove spec. The plan remains the spec and changes after implementation starts only through the recorded deviation protocol.
3. **Execute.** Implement only the allowed frontend paths. Make the smallest necessary deviation when repository reality contradicts the plan, record it, and revise the plan before code when the design changes materially. If a story exceeds the size ceiling, stop, re-divide, and re-plan; if a cluster does, split the cluster into separate passes rather than grinding. Add comments only for non-obvious rationale, invariant, security/privacy/accessibility constraint, or ADR reference.
4. **Verify.** Run focused checks during implementation (lint, typecheck, unit/component, targeted browser checks as applicable). **Do not run the authoritative frontend/phase gate yet** — it is deferred to step 7, after Review approves. Verify actual output.
5. **Review.** Launch one read-only Codex reviewer with the business requirement and acceptance criterion, story plan, deviations, starting state, allowlist, current diff, and exact verified focused-check results (there is no gate result yet). It returns `APPROVE` or `REVISE` and labels findings plan-level or code-level.
6. **Revise.** Fix plan-level findings in the plan first, then align code. Fix code-level findings in code. Re-run focused verification only — the full gate still does not run here. Resume the same reviewer session with complete current artifacts and a factual fixed-issues ledger. It must fully re-inspect rather than approve from the ledger. Cap at five review rounds and escalate on exceed.
7. **Local checks.** Once Review returns `APPROVE`, run only this pass's focused checks — formatting and lints scoped to what it touched, plus the individual test cases for its acceptance criterion. **Do not run the full gate here.** Then commit the pass (step 8). If passes remain in this sub-slice, return to step 1; if this was the final pass, continue to step 9.
8. **Commit.** After Definition of Done, stage only the pass's plan document and approved task paths, inspect the staged diff, and create one focused commit per pass — one story, or one cluster of up to 3 consecutive stories, with a cluster subject naming its story range. Never bypass hooks, include user work, push, amend published history, or take remote action without permission.
9. **Holistic review (once per sub-slice, after its final pass).** Launch **one fresh Codex Holistic Reviewer** (`read-only`, `model_reasoning_effort="high"`) over the sub-slice's complete delivered work: the sub-slice document, **every** pass plan document, the accumulated deviation list, the full diff from the sub-slice's starting commit, and the sub-slice's acceptance criteria. Its question differs from the per-pass reviews: **was what we planned actually implemented?** Does every sub-slice acceptance criterion have delivered code behind it rather than only a plan describing it; did the passes together build the specified seam, or did each pass individually while drifting collectively; are the recorded deviations complete and still accurate against the final state; is anything planned left unimplemented, half-implemented, or implemented somewhere the plan did not say. It has not run the gate and must not assume one passed. On `REVISE`, fix and resume that same session with the complete current artifacts and a factual fixed-issues ledger, its earlier verdict being historical context only. Cap at 5 rounds, then escalate.
10. **Full gate (once per sub-slice).** Only after the holistic review returns `APPROVE`, run the authoritative frontend/phase gate exactly once — this is the single authoritative run; nobody re-runs it later. Do not substitute mocks for a phase criterion requiring Grax-owned fixtures, a real browser, or a live server. On an apparent environmental failure unrelated to this pass's diff, retry once; escalate on a second consecutive failure of the same kind. On a real failure caused by this pass's code, make the minimal fix, record it as a deviation, and send a quick confirmation round to the same resumed reviewer session before re-running the gate — never let a fix Review has not seen go straight to commit.

## Plan Pre-Flight

Before code, confirm the plan contains:

- One owning phase and exact BR/F/AC traceability, one story acceptance criterion, explicit exclusions, and an allowed-path list.
- The correct app/package/contract owner and dependency direction.
- State ownership: TanStack Query for server state and Redux Toolkit for deterministic workbench state where applicable; components do not bypass the typed client.
- Contract behavior: URLs, database context, decoding, version checks, streaming, cancellation, failures, and future auth context remain in `grax-client-ts` when applicable.
- Bounded rendering and retention, truthful terminal states, redaction/privacy, security, browser compatibility, keyboard/accessibility, and asset/source boundaries where touched.
- A test/evidence mapping for the acceptance criterion, including real-server or browser evidence whenever the owning phase requires it.
- Rollback/failure behavior and rationale for deliberate trade-offs.

## Frontend verification policy

- Use the package manager selected by the repository's frontend workspace and lockfile. Never introduce or rewrite a competing lockfile merely to run a command.
- Use repository-declared scripts; do not invent an authoritative gate. If the gate does not yet exist, establishing it must be an explicit prerequisite/story with a reviewed contract.
- Focused verification uses the smallest applicable lint, typecheck, unit, component, streaming lifecycle, build, or browser test target.
- The complete affected gate includes formatting/linting, TypeScript type checking, unit/component tests, and production build, plus browser E2E, streaming lifecycle, visual regression, keyboard/accessibility, multi-browser, generated-contract, Grax-owned fixture, and live-server tests whenever required by the behavior or phase.
- Generated output and production assets remain untracked and staged outside frontend source trees (default Browser artifact target: `target/grax-browser/`). Frontend source never moves into `crates/`.
- Fix implementation defects in implementation; change a test only when the expected behavior is demonstrably wrong.

## Definition of Done and Reviewer Rubric

A behavioral story is done only when:

- Its exact business requirement and acceptance criterion are satisfied without later-phase scope.
- The plan is sound, the diff follows it, and every deviation is minimal and justified.
- Focused checks pass on the reviewed target at review time; the complete applicable frontend/phase gate passes once, after Codex approves, per the Gate step.
- Tests cover the changed behavior at the required layers, including real components where required.
- App/package ownership, typed-client boundaries, generated contracts, bounded streaming/retention, truthful cancellation/failure states, privacy, security, accessibility, browser support, and source/artifact boundaries remain correct where relevant.
- Codex returns `APPROVE`, the worktree safety check passes, and only the one pass (one story, or one cluster of up to 3 consecutive stories) is staged.

Prioritize correctness, stability, scalability, performance, accessibility, and maintainability over development time.

## Handoff artifacts

- **To Codex Division Drafter:** feature requirements, triage/depth, repository context, worktree state, the story ceiling, the evidence-only rule, the clustering default, and the pass budget.
- **To Claude Division Reviewer:** only task/business requirements, the proposed division (story list + evidence-only classification + clustering + projected pass count), and the Division Hard Rules, plus a factual ledger on a fresh re-review.
- **To Codex Reviewer:** factual introduction, exact requirement/criterion, plan, deviations, review target, exact passing focused-check results (the full gate has not run yet — it runs once, after this review approves), and ledger on resumed re-review.
- **Reviewer response:** exactly `APPROVE` or `REVISE`; every `REVISE` finding includes a concrete correction.
