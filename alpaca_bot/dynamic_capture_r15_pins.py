"""Externally pinned r15 capture source; independently bound by runtime R55."""

from __future__ import annotations
from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR15ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R15_ARTIFACT_PATH: Final = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r15-fe0977b5c671f269f4974ae4cad77b985021eb42741a79cb261ebe6146c4fadf.json'
DYNAMIC_CAPTURE_R15_ARTIFACT_BYTE_SHA256: Final = 'fe0977b5c671f269f4974ae4cad77b985021eb42741a79cb261ebe6146c4fadf'
DYNAMIC_CAPTURE_R15_ARTIFACT_CONTENT_SHA256: Final = '3dc91ab839463b50c80dab5455042a6aea45bdd8d9ed71f9ae8f66a121dc3d87'
DYNAMIC_CAPTURE_R15_APPROVED_AT_UTC: Final = '2026-09-08T19:35:57Z'
DYNAMIC_CAPTURE_R15_REASON: Final = 'Owner-authorized Phase 13 R55 service-verifier succession; preserve immutable capture evidence, strategy economics, risk limits and paper-only authority.'
DYNAMIC_CAPTURE_R15_SOURCE_REVISION: Final = {'baseline_commit': '9aa4ba2487cba7c44f4637f240eeda930ef70838', 'baseline_tree': 'e4d50a09e3fc00620e8520375a6508f0875db771', 'branch': 'main', 'revision_identity': 'BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET', 'workflow': 'HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE'}
DYNAMIC_CAPTURE_R15_REPLACEMENT_PINS: Final = (
    DynamicCaptureR15ReplacementPin(**{'binding_group': 'source_binding_amendment.replacements', 'path': 'alpaca_bot/autonomy_service.py', 'prior_sha256': '77c562da6376a77c59317665f383df96d7adf37a85a36090e4cc42592af00699', 'effective_length_bytes': 331679, 'effective_sha256': '1ee21f3448f4a3ba6da9a00dcb6cabdc9af36950e9ab19ebd7839a7868ae375e', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
)
