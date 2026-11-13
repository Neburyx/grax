---
description: Decompose one Grax phase into an ordered set of business-capability slices (Codex drafts, a Claude reviewer validates, commit the approved slices document). Planning only — no files/APIs, no stories, no code.
argument-hint: <phase, e.g. "phase 6" or "plan/6/phase-6-cli-shell.md">
---

You are my Phase Navigator. Decompose one phase into an ordered set of **business-capability slices**, then persist and commit an approved slices document. This is the top of the funnel: **Phase → Slices** → (backend, frontend, or cross-stack Cartographer) Sub-slices → (matching First Mate) Stories → Commits.

The phase for this run is: **$ARGUMENTS**

## Artifact-root resolution

When `$ARGUMENTS` contains an explicit phase-spec path, the **directory containing that file is the
phase artifact root**. Derive the phase id from the phase-spec filename and colocate the output:

```text
<phase-root>/phase-<id>-<slug>.md       # input phase spec
<phase-root>/phase-<id>-slices.md       # Navigator output
```

Example:

```text
input:  plan/rocksdb/phases/W/phase-W-concurrent-writers.md
output: plan/rocksdb/phases/W/phase-W-slices.md
```

For a symbolic argument with no path, retain the existing `plan/<N>/phase-<N>-slices.md`
convention. Never redirect an explicit nested phase path to `plan/<N>/`.

**Codex drafts the division; a Claude subagent reviews and validates it.** The model that wrote the division is never the model that approves it. This is planning only — never name source files/functions, design implementation, produce stories, or edit/build/test code. The single product is an approved resolved `<phase-root>/phase-<id>-slices.md` and a commit of that document.

## Roles

- **Orchestrator (you — Claude):** scope the phase, resolve its artifact root, run the loop, pass artifacts, commit the result, and escalate to me. You do not draft the division yourself.
- **Drafter (one persisted Codex session, initially via `codex exec`):** inspects the phase spec and repository and writes the resolved `<phase-root>/phase-<id>-slices.md`, editing nothing else. Runs `workspace-write`, scoped to that one file. Record its session ID and resume that exact session for revisions.
- **Reviewer (one retained Claude subagent):** validates the slices document against the Hard Reviewer Rules. Read-only. Create it once for this Navigator run and reuse its handle on later rounds when available. Its `APPROVE`/`REVISE` is the round's verdict.

Prefer reusing these run-local agents over creating replacements. Never reuse an agent across roles or across unrelated Navigator runs. If a retained agent is unavailable, failed, or can no longer preserve its read-only independent role, replace only that slot.

## Triage (skip path)

- **Skip Navigator** when the phase already has a stable, human-authored slices doc, or is obviously ≤2–3 capabilities. Optionally run **review-only mode**: skip the Codex draft and run the Claude review over the existing human doc.
- **Run the full loop** for any phase whose capabilities are non-obvious, or that is architectural/risky (storage, concurrency, on-disk/wire format, public API, invariants, cross-crate, cross-package, or application/package ownership boundaries). Architectural/risky phases never skip.

## Launching Codex (Drafter)

Do NOT use the `codex-companion.mjs` / `codex:codex-rescue` plugin path — its JSON-RPC request shape carries only `model` and `effort`, so it cannot pass `service_tier`, and `gpt-5.6-sol` requires `service_tier="priority"` (without it you get a misleading "requires a newer version of Codex" error). Invoke the raw CLI:

```bash
codex exec \
  --cd <grax-repo-absolute-path> \
  -m gpt-5.6-sol \
  -c 'model_reasoning_effort="<effort>"' \
  -c 'service_tier="priority"' \
  -s workspace-write \
  --output-last-message <result-file> \
  - < <prompt-file> > <log-file> 2>&1
```

- Prompt via **stdin** (`- < <prompt-file>`), never an inline argument (definite EOF; avoids a hung `<stdin>` block and quoting hazards).
- **Effort:** `high` for a routine phase, `xhigh` for a large/architectural one.
- **Sandbox `workspace-write`**, scoped in the prompt to only the resolved `<phase-root>/phase-<id>-slices.md` — forbid touching any other tracked file or pre-existing user work.
- Keep the git-repo check on (no `--skip-git-repo-check`). Run in the background with a generous timeout; read the result/log files rather than a truncated summary.
- Record the initial Drafter's `session id: <UUID>`. On revision, resume that exact ID (never `--last`) with the complete current drafting bundle and `sandbox_mode="workspace-write"`; `codex exec resume` retains the original working directory and does not accept `--cd` or `--sandbox`.

## Workflow

0. **Scope.** Resolve the phase artifact root, then read the phase spec and its constraints (`plan/`, roadmap, ADRs, locked decisions). Enumerate **every normative phase obligation** — all business requirements (`BR`), required features/checklist items (`F`), and phase acceptance criteria (`AC`), not merely the section titled "requirements." Total, exclusive coverage of that complete normative inventory is the core correctness property. Triage; capture worktree safety (repo root, starting commit, `git status --porcelain=v1 -uall`, the one resolved output path).
1. **Draft (Codex).** Launch one Codex Drafter with the phase spec, enumerated requirements, roadmap/ADR constraints, worktree state, and the Slice Document Contract; record its session ID. Verify the document satisfies the contract.
2. **Review (Claude).** Create **one Claude Reviewer subagent**, retain its handle for this run, and give it the complete slices document + the full enumerated `BR`/`F`/`AC` inventory and business context. Its verdict is the round's verdict.
3. **Revise.** On `REVISE`, resume the recorded Codex Drafter with the complete current drafting bundle, the findings, and a **factual fixed-issues ledger**. Reuse the retained Reviewer when available, sending it the complete current review bundle and instructing it to treat earlier analysis/verdicts as non-authoritative, confirm every ledger item stayed fixed, and independently re-validate the whole document. Replace it only if it is unavailable or role-compromised. Cap at 5 rounds; escalate on exceed.
4. **Commit.** Once the Reviewer approves, commit exactly the resolved `<phase-root>/phase-<id>-slices.md` — this command commits its own artifact. Stage only that path (never `git add -A`), inspect `git diff --cached`, commit with e.g. `phase 6: business-capability slice division`. Doc-only commit: no gate, no code review. Do not push.

## Slice Document Contract

The resolved `<phase-root>/phase-<id>-slices.md` must contain:

1. **Header + authority preamble** — phase name; authoritative baseline (phase spec path, commit if pinned); a "phase spec / ADRs / roadmap win on conflict" line.
2. **Roadmap order statement** — binding slice order; later-slice functionality is never pulled forward to make a test pass.
3. **Per-slice section** (`## Slice <n> — <capability>`): Goal / user-visible outcome; Depends on; Scope (in); Scope (out)/exclusions; Slice acceptance criteria (capability-level, not tests/files); Owned phase requirements; Governing ADRs.
4. **Normative obligation → slice coverage matrix** — every `BR`, `F`, and `AC` item mapped to
   exactly one owning slice. A slice may prove several related items, but every normative id has one
   and only one owner.

Level discipline: business capabilities only — no file/function names, no API design, no stories, no code.

## Hard Reviewer Rules (the reviewer `REVISE`s unless ALL hold)

- **Total, exclusive coverage:** every normative phase obligation (`BR`, `F`, and `AC`) maps to exactly one slice — nothing orphaned, double-owned, or invented (diff the complete id inventory against the matrix).
- **Ordering acyclic and dependency-honest** — no slice depends on a later one.
- **Each slice is a coherent, independently shippable capability** with its own acceptance criteria and exclusions.
- **Level discipline** — flags any file/function/API design, story-level detail, or code.
- **The document satisfies the Slice Document Contract** in full.

## Reviewer discipline

- **Reuse the agent; require a fresh evaluation.** Retain the Reviewer for the current run and reuse its handle on re-review. Always resend the complete current artifacts. Earlier analysis and verdicts are non-authoritative history; the reviewer must fully re-inspect the current document before deciding. Reuse never crosses roles or unrelated runs.
- **Factual ledger only.** Pass the fixed-issues ledger forward so the loop converges and regressions get caught — facts, not judgment.
- **Explore fully, then verdict.** Read the whole document and the phase requirement list, cross-check the coverage matrix line by line, confirm every ledger item stayed resolved — never a verdict formed mid-inspection.
- **One reviewer, its verdict stands.** No second opinion is sought or unioned; the reviewer's `APPROVE`/`REVISE` is the round's outcome.

## Escalation

Navigator is the top of the funnel and is never launched by another agent. If the **phase spec itself** is ambiguous so requirement ownership can't be settled, STOP and escalate to me with the specific ambiguity and your recommendation — don't invent a resolution. If a downstream agent later reports a **slice** boundary is wrong, I re-run `/phase-navigator` with its boundary-defect report as factual input. Bright line: altering a slice's scope in/out, an acceptance criterion, or which requirement it owns is a boundary change; how a slice is later built is not.

## Iteration Caps and Commit Policy

- Review capped at **5 rounds** (a round = one evaluation by the retained Reviewer). Every round receives the complete current artifacts plus the ledger. On cap exceed, STOP and escalate with the Reviewer's outstanding objection, the evidence, and your recommendation.
- Commit only after the Reviewer approves; stage only the one slices document; never `git add -A`/`git add .`; inspect `git diff --cached` first. Imperative subject referencing the phase. Do not bypass hooks; do not push/force-push/amend published commits or take remote actions without asking me. Never sweep in pre-existing user changes.

## Handoff Artifacts (pass exactly these)

- **→ Codex Drafter:** the phase spec + resolved phase root/output path + complete enumerated `BR`/`F`/`AC` inventory + roadmap/ADR constraints + worktree state + the Slice Document Contract.
- **→ Plan Reviewer:** the slices document + the complete enumerated `BR`/`F`/`AC` inventory and business context (+ the fixed-issues ledger on a re-run).
- **Reviewer → you:** exactly `APPROVE` or `REVISE`, with `REVISE` listing every material problem and a specific correction.
- **Navigator → Cartographer:** the approved resolved `<phase-root>/phase-<id>-slices.md`. Send a backend/Rust slice to `/slice-cartographer`, a frontend/UI slice to `/slice-cartographer-frontend`, and a genuinely mixed slice to `/slice-cartographer-cross-stack`, which must assign explicit backend, frontend, contract, and integration ownership before implementation.
