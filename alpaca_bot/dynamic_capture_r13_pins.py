"""Externally pinned r13 capture source; independently bound by runtime R53."""

from __future__ import annotations
from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR13ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R13_ARTIFACT_PATH: Final = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r13-f79315747cbe316b58d303c50201b48dacd56db78a88bf4101930aba188e7f08.json'
DYNAMIC_CAPTURE_R13_ARTIFACT_BYTE_SHA256: Final = 'f79315747cbe316b58d303c50201b48dacd56db78a88bf4101930aba188e7f08'
DYNAMIC_CAPTURE_R13_ARTIFACT_CONTENT_SHA256: Final = '0bfb46861f3f5be694f5a043e526ff2c27e139bb5ba142c5ff68052c4bc4de6a'
DYNAMIC_CAPTURE_R13_APPROVED_AT_UTC: Final = '2026-09-08T17:46:35Z'
DYNAMIC_CAPTURE_R13_REASON: Final = 'Owner-authorized Phase 13 final service and collector amendment preserving immutable attempts, diagnostics, frozen capture economics and shadow-only authority.'
DYNAMIC_CAPTURE_R13_SOURCE_REVISION: Final = {'baseline_commit': '9aa4ba2487cba7c44f4637f240eeda930ef70838', 'baseline_tree': 'e4d50a09e3fc00620e8520375a6508f0875db771', 'branch': 'main', 'revision_identity': 'BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET', 'workflow': 'HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE'}
DYNAMIC_CAPTURE_R13_REPLACEMENT_PINS: Final = (
    DynamicCaptureR13ReplacementPin(**{'binding_group': 'source_binding_amendment.replacements', 'path': 'alpaca_bot/autonomy_service.py', 'prior_sha256': 'feef8c748f1aee421502872a91eeb8dfcbe3ae4bd75154cbf8323b82b829e913', 'effective_length_bytes': 319409, 'effective_sha256': '45b8621b2f1f8c5823dedbcbf86397773baa2934feb02b6dd8d80bc0337afc33', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
    DynamicCaptureR13ReplacementPin(**{'binding_group': 'source_binding_amendment.implementation_bindings', 'path': 'alpaca_bot/dynamic_cohort_capture.py', 'prior_sha256': 'bfe208a38401d62d49f57ae3f5e30809cf579b4ad692b20ba57f764d9ba63dd2', 'effective_length_bytes': 92623, 'effective_sha256': 'd7a3e3caba794f5e532aaf16609f2ccb662188a17358eab1507c889df8d37d6e', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
)
