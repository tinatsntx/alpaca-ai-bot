"""External r21 source pins; R61 authenticates the completed pin set."""

from __future__ import annotations
from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR21ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R21_ARTIFACT_PATH: Final = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260914_r21-1f39a08fa48627c93e9dabf4609b83e654b1effce35ad747c2f2124647cd8a2b.json'
DYNAMIC_CAPTURE_R21_ARTIFACT_BYTE_SHA256: Final = '1f39a08fa48627c93e9dabf4609b83e654b1effce35ad747c2f2124647cd8a2b'
DYNAMIC_CAPTURE_R21_ARTIFACT_CONTENT_SHA256: Final = '0061049ca0d1f93f5eafdfef39eb2a1ba23fb494815cbe12bf9700fa7ccd5241'
DYNAMIC_CAPTURE_R21_APPROVED_AT_UTC: Final = '2026-09-14T14:42:58Z'
DYNAMIC_CAPTURE_R21_REASON: Final = 'Seal the necessary startup-only R61 verifier source update over immutable r17; unchanged paper-only authority, risk, strategy, capture parameters and schedules.'
DYNAMIC_CAPTURE_R21_SOURCE_REVISION: Final = {'baseline_commit': 'b315d56e70967f375a1b417e2ffe2c1426c12224', 'baseline_tree': 'bdeac164d9520b01d554317cb2033f2796e6cb3a', 'branch': 'main', 'revision_identity': 'BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET', 'workflow': 'HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE'}
DYNAMIC_CAPTURE_R21_REPLACEMENT_PINS: Final = (
    DynamicCaptureR21ReplacementPin(**{'binding_group': 'source_binding_amendment.replacements', 'path': 'alpaca_bot/autonomy_service.py', 'prior_sha256': '7584273b597d2a634bda7028e97a20a803771d0c90485497212ccf1c93281594', 'effective_length_bytes': 351055, 'effective_sha256': '30a51f81cfd3e726064e7c0b9c0b0450a6b4e5fb564ddcee84385f13ba90146c', 'scope': 'SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE'}),
)
