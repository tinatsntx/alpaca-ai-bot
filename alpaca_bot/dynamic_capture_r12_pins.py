"""Externally pinned r12 capture source; independently bound by runtime R52."""

from __future__ import annotations
from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR12ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R12_ARTIFACT_PATH: Final = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r12-6dbe4f939667e2366ded9c4c3ac16cae388134755d3c7fbbe6b6749095c45b21.json'
DYNAMIC_CAPTURE_R12_ARTIFACT_BYTE_SHA256: Final = '6dbe4f939667e2366ded9c4c3ac16cae388134755d3c7fbbe6b6749095c45b21'
DYNAMIC_CAPTURE_R12_ARTIFACT_CONTENT_SHA256: Final = '1f1c98e19c6c8cd8d0764a2151ad9bcefba6bd35ad6be5ff5777c6752cb8d1a1'
DYNAMIC_CAPTURE_R12_APPROVED_AT_UTC: Final = '2026-09-08T17:41:08Z'
DYNAMIC_CAPTURE_R12_REASON: Final = 'Owner-authorized Phase 13 Render credential boundary, immutable attempt diagnostics, and supported cohort projection; preserve frozen capture economics and paper-only authority.'
DYNAMIC_CAPTURE_R12_SOURCE_REVISION: Final = {'baseline_commit': '9aa4ba2487cba7c44f4637f240eeda930ef70838', 'baseline_tree': 'e4d50a09e3fc00620e8520375a6508f0875db771', 'branch': 'main', 'revision_identity': 'BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET', 'workflow': 'HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE'}
DYNAMIC_CAPTURE_R12_REPLACEMENT_PINS: Final = (
    DynamicCaptureR12ReplacementPin(**{'binding_group': 'source_binding_amendment.replacements', 'path': 'alpaca_bot/autonomy_service.py', 'prior_sha256': 'ec79d7757b5a54f68d86a19c5ed4fe3189f895d82a466ddb830b4b8c02c28b4b', 'effective_length_bytes': 313262, 'effective_sha256': 'feef8c748f1aee421502872a91eeb8dfcbe3ae4bd75154cbf8323b82b829e913', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
)
