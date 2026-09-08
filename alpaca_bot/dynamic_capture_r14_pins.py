"""Externally pinned r14 capture source; independently bound by runtime R54."""

from __future__ import annotations
from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR14ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R14_ARTIFACT_PATH: Final = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r14-bb6b9329aa77f93e8d96db50c59810fb8974323a8adaf81d3abe25e53f287ad3.json'
DYNAMIC_CAPTURE_R14_ARTIFACT_BYTE_SHA256: Final = 'bb6b9329aa77f93e8d96db50c59810fb8974323a8adaf81d3abe25e53f287ad3'
DYNAMIC_CAPTURE_R14_ARTIFACT_CONTENT_SHA256: Final = '66a3ebbcd440d34ec99f84ff8ba8874326fbf2b0c304dd6d3ac74daf2c34ddde'
DYNAMIC_CAPTURE_R14_APPROVED_AT_UTC: Final = '2026-09-08T18:34:39Z'
DYNAMIC_CAPTURE_R14_REASON: Final = 'Owner-authorized Phase 13 R54 source-verifier succession; preserve immutable capture evidence, strategy economics, risk limits and paper-only authority.'
DYNAMIC_CAPTURE_R14_SOURCE_REVISION: Final = {'baseline_commit': '9aa4ba2487cba7c44f4637f240eeda930ef70838', 'baseline_tree': 'e4d50a09e3fc00620e8520375a6508f0875db771', 'branch': 'main', 'revision_identity': 'BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET', 'workflow': 'HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE'}
DYNAMIC_CAPTURE_R14_REPLACEMENT_PINS: Final = (
    DynamicCaptureR14ReplacementPin(**{'binding_group': 'source_binding_amendment.replacements', 'path': 'alpaca_bot/autonomy_service.py', 'prior_sha256': '45b8621b2f1f8c5823dedbcbf86397773baa2934feb02b6dd8d80bc0337afc33', 'effective_length_bytes': 325509, 'effective_sha256': '77c562da6376a77c59317665f383df96d7adf37a85a36090e4cc42592af00699', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
)
