"""Unsealed r17 pin template; the R57 closure binds it after artifact creation."""

from __future__ import annotations
from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR17ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R17_ARTIFACT_PATH: Final = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260910_r17-74979497747e70083de82ce8f123f2ff9239f3fb385c2296c879e13eeb9ea587.json'
DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256: Final = '74979497747e70083de82ce8f123f2ff9239f3fb385c2296c879e13eeb9ea587'
DYNAMIC_CAPTURE_R17_ARTIFACT_CONTENT_SHA256: Final = 'ba665b941a305c5c63b2e402330b5cae32396dca12e763ed1b0a7a110aa237ed'
DYNAMIC_CAPTURE_R17_APPROVED_AT_UTC: Final = '2026-09-10T19:49:00Z'
DYNAMIC_CAPTURE_R17_REASON: Final = 'Seal the owner-authorized 2026-09-10 Render startup repair: no-empty-head startup waiting, durable per-symbol bar-revision quarantine, v3 writable-buffer fencing, preserved post-lock recovery; no authority, strategy, risk, capture-parameter, or schedule change.'
DYNAMIC_CAPTURE_R17_SOURCE_REVISION: Final = {'baseline_commit': '5f4870bf467b81e7d666ddb4cc19589a09893da1', 'baseline_tree': '397addb2ca7b9dd63f08256fcbc5c7e9b053db20', 'branch': 'main', 'revision_identity': 'BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET', 'workflow': 'HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE'}
DYNAMIC_CAPTURE_R17_REPLACEMENT_PINS: Final = (
    DynamicCaptureR17ReplacementPin(**{'binding_group': 'source_binding_amendment.replacements', 'path': 'alpaca_bot/autonomy_service.py', 'prior_sha256': '78932964de6169677c9ecffa7766ce82d531f7f63eeacec0ce90e56982151bc0', 'effective_length_bytes': 344760, 'effective_sha256': '7584273b597d2a634bda7028e97a20a803771d0c90485497212ccf1c93281594', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
)
