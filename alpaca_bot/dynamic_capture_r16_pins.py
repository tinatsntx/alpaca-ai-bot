"""Unsealed r16 pin template; the R56 closure binds it after artifact creation."""

from __future__ import annotations
from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR16ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R16_ARTIFACT_PATH: Final = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260909_r16-0943089e0a84fa2c22c1b7be90c77f7405b94ae501ebce7b8cc195a93940fa87.json'
DYNAMIC_CAPTURE_R16_ARTIFACT_BYTE_SHA256: Final = '0943089e0a84fa2c22c1b7be90c77f7405b94ae501ebce7b8cc195a93940fa87'
DYNAMIC_CAPTURE_R16_ARTIFACT_CONTENT_SHA256: Final = '52130f7fb86962e7f08868d80ff462754b6dd793889b35df3fd9df9fa6de0e0e'
DYNAMIC_CAPTURE_R16_APPROVED_AT_UTC: Final = '2026-09-09T18:17:43Z'
DYNAMIC_CAPTURE_R16_REASON: Final = 'Bind scoped shutdown status projection correction; unchanged collector and research authority'
DYNAMIC_CAPTURE_R16_SOURCE_REVISION: Final = {'baseline_commit': '959eba62f713ee475a901b80185fef225c752f46', 'baseline_tree': '6b9a582d6fc5def8b1bfb60215db828f38b6d177', 'branch': 'main', 'revision_identity': 'BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET', 'workflow': 'HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE'}
DYNAMIC_CAPTURE_R16_REPLACEMENT_PINS: Final = (
    DynamicCaptureR16ReplacementPin(**{'binding_group': 'source_binding_amendment.replacements', 'path': 'alpaca_bot/autonomy_service.py', 'prior_sha256': '1ee21f3448f4a3ba6da9a00dcb6cabdc9af36950e9ab19ebd7839a7868ae375e', 'effective_length_bytes': 338523, 'effective_sha256': '78932964de6169677c9ecffa7766ce82d531f7f63eeacec0ce90e56982151bc0', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
)
