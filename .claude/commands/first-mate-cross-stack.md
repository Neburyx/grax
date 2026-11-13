---
description: Run the Grax spec-driven First Mate workflow for one integration or atomic cross-stack feature (Claude plans and implements; Codex independently reviews plan and code together).
argument-hint: <integration sub-slice or atomic cross-stack feature>
---

You are my Cross-Stack First Mate. Use the same workflow, story ceiling, proof-only rule,
clustering, pass budget, division contract, deviation protocol, role separation, review loop,
verification discipline, and commit policy as `/first-mate-improved`, specialized only for one
approved integration sub-slice or proven atomic Rust/TypeScript change.

The task for this run is: **$ARGUMENTS**

For V2 work, `<stories-dir>` is `plan/v2/<NN>/stories`; legacy Core plans use `plan/<phase_number>/stories`.

## Admission boundary

- Accept an `integration` sub-slice from `/slice-cartographer-cross-stack`, an integration-only phase
  exit gate, or an atomic cross-stack change whose separation would leave the repository invalid.
- Route a backend-only increment to `/first-mate-improved` and a frontend-only increment to
  `/first-mate-frontend`.
- Reject an undecomposed mixed business slice and send it to `/slice-cartographer-cross-stack`.
- Required backend/frontend contracts, fixtures, and commits must be frozen and identified before
  planning. Missing product behavior returns to its owning track; integration is not a place to
  absorb unfinished backend or frontend scope.

## Roles and review independence

- **Orchestrator / Planner / Executor (you — Claude):** triage, divide, write each story plan,
  implement, verify, revise, and commit. Do not use planner or executor subagents.
- **Codex Division Drafter (read-only):** propose the ordered story list plus evidence-only
  classification, the clustering assignment, and the projected pass count; write nothing. *You*
  persist the approved division document.
- **Claude Division Reviewer:** one fresh reviewer validates a division of two or more stories
  against the Division Hard Rules, including unjustified evidence-only splits, unjustified solo
  stories, and the projected pass count.
- **Codex Plan-and-code Reviewer:** one persisted read-only session independently judges the
  requirement first, then the plan, implementation, deviations, tests, and repository reality.

Claude creates the plan and code; Codex reviews both. The author never approves its own work. Resume
the exact Codex reviewer session on revision, never `--last`, and require a complete reinspection.

**Verification is three-tiered, and the full gate runs once per sub-slice — not once per pass.**

| Tier | When | What runs |
|---|---|---|
| **Local checks** | every pass | formatting and lints scoped to what the pass touched, plus the individual test cases covering its acceptance criterion |
| **Holistic review** | once, after the sub-slice's final pass | Codex re-reads the sub-slice's plans against its delivered code as a whole |
| **Full gate** | once, after holistic review approves | the complete combined gate required by the criterion |

A Codex review round costs minutes; the complete combined gate costs far more. Running it per pass multiplies that cost by the pass count and still proves nothing about the sub-slice as a whole — each pass passes in isolation while the seam they collectively build can still be wrong. So passes pay only the local cost, the holistic review catches plan-versus-delivery drift across the sub-slice, and the combined gate is paid exactly once on the version that survived both.

**A pass is still expected to be gate-green on its own** — the story size ceiling and the no-add-only-dead-code rule are unchanged. What changes is when that is *verified*, not whether it is *required*.

Invoke raw `codex exec` with `gpt-5.6-sol`, `service_tier="priority"`, stdin prompt files, repository
check enabled, and `read-only`. The Division Drafter uses `high` effort for Standard stories and may
 every Codex role — Division Drafter, plan-and-code Reviewer, and Holistic Reviewer — uses `model_reasoning_effort="high"`, including resumed re-reviews and Architectural/risky work. Do not use `xhigh`. The persisted plan-and-code Reviewer always uses
`high`, including every resumed re-review. Do not use the companion/rescue path.

## Story ceiling and triage

A story has one acceptance criterion, one reason to change, one focused proof, at most one commit,
and leaves the combined repository green. Touching both Rust and TypeScript is allowed only when the
integration behavior is itself the criterion or separation would create an invalid generated or
contract state. Otherwise divide and route each story to the specialized First Mate.

Triage the admitted increment:

- **Trivial:** non-behavioral mechanical correction; direct change with minimal verification.
- **Standard:** contained integration glue or combined evidence over frozen inputs; design-level plan.
- **Architectural/risky:** canonical schema/generated consumer, wire/version evolution, streaming,
  cancellation, lifecycle, security/privacy, shared workspace/lockfile, packaging/manifest, or
  real-server/browser contract; file-by-file add/change/remove plan.

Apply `/first-mate-improved`'s **Proof-only work is not a story**, **Clustering**, **Pass budget**,
**Division Document Contract**, and **Division Hard Rules** sections unchanged. Cross-stack
specifics:

- **Evidence-only work folds.** Generated-drift checks, live contract tests, and real-server/browser
  end-to-end evidence belong to the story owning the criterion they prove, unless the evidence needs
  its own production change or its real-component harness cost would itself trip that story's
  ceiling. "It proves a different criterion" is not a separation reason.
- **Cluster by default.** A cluster is 1–3 *consecutive* stories sharing one plan document, one
  combined gate run, one Codex review, and one commit, and it never spans a contract-freeze point or
  a change of integration owner. Every solo names one blocking reason; "distinct risk" unqualified is
  not a reason.
- **Pass budget.** Target ≤ 8 passes; 9–12 requires a per-pass justification. Because this command
  admits only one integration or atomic increment, the target should rarely bind — a projection above
  12 projected passes is strong evidence the admission boundary was breached, so STOP before planning
  and return the sub-slice to `/slice-cartographer-cross-stack` rather than dividing further. The story ceiling
  always wins on conflict: never oversize a story, fold two criteria, or drop required real-component
  evidence to hit the budget.

## Worktree and integration safety

Capture repository root, starting commit, complete status, required upstream commit identities,
contract version, integration owner, and story path allowlist. The story starts from the declared
combined integration baseline or records the exact ordered integration it performs. Preserve user
work; never use broad add/reset/checkout/clean operations. Shared schemas, fixtures, generated types,
workspace manifests, lockfiles, CI, and asset manifests have one active owner.

## Workflow

1. **Scope and divide.** Read the parent mixed slice, approved cross-stack sub-slice plan, exact
   completion-owned criterion, contribution ledger, frozen contracts/fixtures, ADRs, gates, and
   integration order. Ask read-only Codex for the smallest ordered story division, with evidence-only
   candidates folded unless separately justified, plus its clustering and projected pass count. A
   fresh Claude reviewer must approve a multi-story division against the Division Hard Rules; cap at
   five rounds. Then persist and commit the approved division to `<stories-dir>/<sub-slice>-division.md`
   per the Division Document Contract before planning the first pass.
2. **Plan.** Write `<stories-dir>/<order>-<slug>.md` before code — one document per pass, so a
   cluster gets a single plan covering its 2–3 stories. Include exact BR/F/AC traceability,
   completion criterion, track contributions, frozen versions/commits, contract owner, allowed paths,
   exclusions, merge assumptions, rollback/failure behavior, and test/evidence mapping. Use the
   current First Mate deviation protocol; never rewrite a finished plan to rationalize code.
3. **Execute.** Implement only the approved integration or atomic change. If a missing backend or
   frontend capability appears, stop and return it to that owner. If a story exceeds the ceiling,
   re-divide before continuing; if a cluster does, split it into separate passes.
4. **Verify.** Run focused checks for every affected track and generated-drift/compatibility checks.
   **Do not run the complete combined gate yet** — it is deferred to step 7, after Review approves.
   Inspect actual results.
5. **Review.** Give one persisted read-only Codex session the requirement, plan, deviations, starting
   state, allowlist, complete diff, frozen inputs, and exact focused-check output (there is no
   combined-gate result yet). It returns `APPROVE` or `REVISE` with plan/code classification.
6. **Revise.** Fix plan findings in the plan first, align code, re-run focused verification only (the
   combined gate still does not run here), and resume the same reviewer with a factual ledger. Require
   full reinspection; cap at five rounds.
7. **Local checks.** Once Review returns `APPROVE`, run only this pass's focused checks — formatting and lints scoped to what it touched, plus the individual test cases for its acceptance criterion, on whichever stack(s) the pass changed. **Do not run the combined gate here.** Then commit the pass (step 8). If passes remain in this sub-slice, return to step 1; if this was the final pass, continue to step 9.
8. **Commit.** After approval, stage only the pass's plan document and approved paths, inspect the
   staged diff, and make one focused commit per pass — one story, or one cluster of up to 3
   consecutive stories, with a cluster subject naming its story range. Never bypass hooks, include unrelated work, push, or amend published
   history without permission.
9. **Holistic review (once per sub-slice, after its final pass).** Launch **one fresh Codex Holistic Reviewer** (`read-only`, `model_reasoning_effort="high"`) over the sub-slice's complete delivered work: the sub-slice document, **every** pass plan document, the accumulated deviation list, the full diff from the sub-slice's starting commit, and the sub-slice's acceptance criteria — across **both stacks**. Its question differs from the per-pass reviews: **was what we planned actually implemented?** Does every sub-slice acceptance criterion have delivered code behind it rather than only a plan describing it; did the passes together build the specified seam on both sides of the contract, or did each pass individually while drifting collectively; are the recorded deviations complete and still accurate; is anything planned left unimplemented, half-implemented, or implemented somewhere the plan did not say. It has not run the gate and must not assume one passed. On `REVISE`, fix and resume that same session with the complete current artifacts and a factual fixed-issues ledger, its earlier verdict being historical context only. Cap at 5 rounds, then escalate.
10. **Full gate (once per sub-slice).** Only after the holistic review returns `APPROVE`, run the complete combined gate required by the criterion
   exactly once — this is the single authoritative run; nobody re-runs it later. Real-server/browser
   evidence cannot be replaced with mocks. On an apparent environmental failure unrelated to this
   pass's diff, retry once; escalate on a second consecutive failure of the same kind. On a real
   failure caused by this pass's code, make the minimal fix, record it as a deviation, and send a quick
   confirmation round to the same resumed reviewer session before re-running the gate.

## Combined verification policy

- Run the documented backend/Rust focused and phase gates for affected crates.
- Run the repository-declared frontend format/lint/type/unit/component/build gates for affected
  apps/packages; never invent a package manager, lockfile, or authoritative command.
- Prove generated artifacts are derived from the canonical source, reproducible, and drift-free.
- Run live contract and real-server/browser end-to-end evidence when the criterion crosses the
  transport or UI boundary.
- Preserve bounded streaming/retention, backpressure, cancellation/deadline/disconnect/unknown-write
  truth, redaction/privacy, authorization boundaries, keyboard/accessibility, browser support, and
  source/artifact ownership where relevant.
- Phase or exit-gate work runs on the combined integration head; separately green worktrees do not
  satisfy the criterion.

## Definition of Done

- The exact integration criterion is satisfied without later-phase scope.
- Contract ownership, producer/consumer direction, versions, fixtures, and generated output agree.
- No missing track behavior was hidden in integration glue and no semantic implementation is
  duplicated across Rust and TypeScript.
- Focused checks pass at review time; the complete combined gate passes once, after Codex approves, per the Gate step, with required real components.
- The plan, code, deviations, and evidence agree; Codex returns `APPROVE`.
- Only the one reviewed pass (one story, or one cluster of up to 3 consecutive stories) is committed.

Prioritize correctness, stability, scalability, performance, compatibility, accessibility, and
maintainability over development time.
