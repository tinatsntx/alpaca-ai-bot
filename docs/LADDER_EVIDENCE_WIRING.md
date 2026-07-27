# Autonomy Ladder V1 evidence wiring

This wiring is a report-only bridge between durable paper-session evidence and
the frozen `AUTONOMY_LADDER_V1` evaluator. It does not activate a stage, grant
broker authority, enable adaptive advancement, or establish an edge.

## Inputs and mapping

`alpaca_bot.ladder_evidence` reads one `session_evidence` directory. Every
included JSON file must:

- use schema `autonomous_paper_session_evidence_v1`;
- live below the directory named by its `kind`;
- have a lowercase SHA-256 filename matching its exact bytes;
- retain `live_money_authority: STRUCTURALLY_FORBIDDEN`; and
- contain an object payload.

The assembler maps verified artifacts as follows.

| Artifact | Derived ladder fields |
| --- | --- |
| `session_receipt` | session identity, official close, observation cutoff, risk stage, terminal status, reason codes, specification binding, latest report hash |
| Every hash named by `session_receipt.evidence_sha256s` | completeness and paper-gate integrity; a missing hash rejects that session as clean evidence |
| `COMPLETE` terminal receipt | one exact closed owner-scoped trade and one reconciled lifecycle |
| `NO_TRADE` terminal receipt | one retained no-trade session |
| `PAPER_CANARY` / `PAPER_STANDARD` | exact clean-session counts by stage |
| Prior ladder evaluation receipt | current stage, chain ID, sequence, authoritative head, and frozen receipt-chain continuity |

The session schema does not independently prove historical walk-forward
performance, shadow-lane quality, operational-health freshness, daily-loss
state, stage activation, count-lineage attestation, or reconciliation state.
Those fields remain `null`, and the assembly reports each missing field as
`INDEPENDENT_ARTIFACT_NOT_AVAILABLE`. It is impossible for this partial mapping
to produce a promotion-capable evidence snapshot.

`AssemblyResult.status` is therefore normally `INSUFFICIENT_EVIDENCE` for the
currently accumulated session artifacts. This is the honest outcome. The
frozen evaluator still emits a non-activating `TransitionReceipt`, normally
`HELD` or `REJECTED`, with `NO_TRADE` posture.

## Fail-closed rules

- An absent directory, empty tree, wrong schema, duplicate JSON key, symlink,
  content-hash mismatch, ambiguous terminal receipt, missing referenced
  artifact, invalid timestamp, or receipt-chain fork is never estimated away.
- Counts are derived only from verified terminal artifacts. No aggregate count
  supplied by a caller is accepted.
- The current stage is `NO_TRADE` at trusted genesis. Later evaluations use the
  verified prior receipt's `to_stage`.
- A prior receipt must verify its frozen-policy hash and its content-addressed
  envelope. Missing predecessors, forks, sequence gaps, and tampering reject
  continuity.
- All generated receipts state `NO_EDGE_CLAIM`,
  `STRUCTURALLY_FORBIDDEN` live-money authority, zero broker clients, and zero
  orders.

## Receipt format and determinism

`ladder-evaluate` emits schema
`autonomy_ladder_evaluation_receipt_v1`. The envelope contains:

- the complete assembly result and per-field reasons;
- every verified input SHA-256;
- the full frozen `TransitionReceipt`;
- report-only and shadow-only authority declarations; and
- zero-mutation declarations.

A non-dry run writes canonical JSON plus one newline beneath
`<receipts-root>/<sha256-prefix>/<sha256>.json`. Existing bytes may be reused
only when they match exactly.

The evaluation clock is part of the input. Supply `--evaluated-at` on every
operator run and reuse the exact UTC value on retries. The same evidence tree,
receipt-chain head, and injected timestamp produce byte-identical envelope and
transition hashes.

## First real post-merge evaluation

The operator, not automation in this development clone, runs the following
against the live state root. Choose one UTC timestamp after the latest durable
artifact and reuse it for the dry run and persisted run.

```powershell
$evaluationUtc = "YYYY-MM-DDTHH:MM:SSZ"
.\.venv\Scripts\python.exe -m alpaca_bot.cli ladder-evaluate `
  --evidence-root C:\Users\mstin\code\alpaca_ai_bot\runtime\autonomy\session_evidence `
  --receipts-root C:\Users\mstin\code\alpaca_ai_bot\runtime\autonomy\ladder_receipts `
  --evaluated-at $evaluationUtc `
  --dry-run
```

Review `assembly.status`, every `field_reasons` entry, `decision`,
`runtime_posture`, and all authority booleans. If the result remains
`INSUFFICIENT_EVIDENCE`/`NO_TRADE`, that is expected and must not be overridden.
To append the exact receipt, repeat the same command without `--dry-run`.

Nightly automation calls the same evaluator in report-only mode after a
successful nightly verification and on the
`FOUR_SYMBOL_CAPTURE_INCOMPLETE` early-stop path. Hook failure cannot replace
or modify the existing nightly verdict or reason code.

## Machine-evidence authority

`ContentAddressedMachineEvidenceAuthority` reopens every source and mandatory
gate artifact named by an `adaptive-governance-v1` report, recomputes its
SHA-256, rejects missing/ambiguous/duplicate lineage, rejects stale evidence,
and returns a content-addressed machine attestation.

Construction requires an exact, content-addressed acknowledgment:

- schema:
  `adaptive_governance_machine_evidence_ack_v1`;
- acknowledgment:
  `ENABLE_CONTENT_ADDRESSED_MACHINE_EVIDENCE_REVERIFICATION_REPORT_ONLY`;
- the resolved evidence-root path;
- authority ID `content_addressed_machine_evidence_v1`;
- `automatic_advancement: HELD_SHADOW_ONLY`;
- `live_money_authority: STRUCTURALLY_FORBIDDEN`; and
- `acknowledgment_sha256`, also used as the JSON filename.

`ContentAddressedMachineEvidenceAuthority.acknowledgment_document(...)` exposes
the exact document for deliberate operator review and authorship. Missing or
altered acknowledgment means the authority is absent.

Even when verification succeeds, this authority has
`automatic_advancement_enabled = False`; governance records
`AUTOMATIC_ADVANCEMENT_HELD_SHADOW_ONLY`. The default construction remains
unchanged and reports `MACHINE_EVIDENCE_AUTHORITY_UNAVAILABLE`.

The production composition point is in hash-pinned
`alpaca_bot/autonomy_runtime.py`. This phase does not edit it. Enabling the
verifier in the composed `ProductionPhaseRunner` requires an operator-approved
source-binding amendment and explicit injection of the acknowledged authority.

## Fixture classification

Every tree under `tests/fixtures/ladder_evidence/` is labeled
`SYNTHETIC_MECHANICS_ONLY`. These fixtures prove parser, hash, continuity,
determinism, CLI, and fail-closed mechanics only. They do not prove strategy
edge, provider entitlement, live-session evidence, paper readiness, or that any
Autonomy Ladder gate is satisfied.
