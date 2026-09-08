"""Externally pinned r11 capture source; independently bound by runtime R50."""

from __future__ import annotations
from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR11ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R11_ARTIFACT_PATH: Final = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r11-c0e20c40fdaef9f7d1c59811ce9e8c3fb7b785aa2e7120f4916e7b9631d1ac8e.json'
DYNAMIC_CAPTURE_R11_ARTIFACT_BYTE_SHA256: Final = 'c0e20c40fdaef9f7d1c59811ce9e8c3fb7b785aa2e7120f4916e7b9631d1ac8e'
DYNAMIC_CAPTURE_R11_ARTIFACT_CONTENT_SHA256: Final = '846d8ed3d984cfde21b72b6b4a7d4bd1c518b776b811173796fd470edc7b2959'
DYNAMIC_CAPTURE_R11_APPROVED_AT_UTC: Final = '2026-09-08T17:23:45Z'
DYNAMIC_CAPTURE_R11_REASON: Final = 'Owner-authorized Phase 13 Render credential boundary, immutable diagnostic capture attempts, and existing dashboard projection'
DYNAMIC_CAPTURE_R11_SOURCE_REVISION: Final = {'baseline_commit': 'b8e74a3864079ef24445c35fcbce1d6345444c05', 'baseline_tree': 'aebf2d2c2b8b505631a0aa32e61cdd26d402b200', 'branch': 'main', 'revision_identity': 'BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET', 'workflow': 'HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE'}
DYNAMIC_CAPTURE_R11_REPLACEMENT_PINS: Final = (
    DynamicCaptureR11ReplacementPin(**{'binding_group': 'source_binding_amendment.replacements', 'path': 'alpaca_bot/autonomy_service.py', 'prior_sha256': 'fc53f4d90cdf4efd8a6c32dd031116a4fab8d2df1504bafcdb056fe2dd5929ae', 'effective_length_bytes': 300545, 'effective_sha256': 'ec79d7757b5a54f68d86a19c5ed4fe3189f895d82a466ddb830b4b8c02c28b4b', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
    DynamicCaptureR11ReplacementPin(**{'binding_group': 'source_binding_amendment.implementation_bindings', 'path': 'alpaca_bot/dynamic_cohort_capture.py', 'prior_sha256': '5ac3f1817358ec26e179412197601cb92b2ce0602ac99d2cad9565fff3c1ec9b', 'effective_length_bytes': 92264, 'effective_sha256': 'bfe208a38401d62d49f57ae3f5e30809cf579b4ad692b20ba57f764d9ba63dd2', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
    DynamicCaptureR11ReplacementPin(**{'binding_group': 'source_binding_amendment.replacements_for_parent_source_bindings', 'path': 'alpaca_bot/live_dashboard.py', 'prior_sha256': '67bcc0cbca09a290d720eec62c232e5f5c74d6d2fe910c8832e592aaf6b76589', 'effective_length_bytes': 53370, 'effective_sha256': '8bb71c0743d69f43a11624751ba50bb44bb978bb3d49763241325eca66e6a720', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
)
