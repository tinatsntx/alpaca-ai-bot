"""External immutable pins for the dynamic-capture r9 source successor.

This module deliberately does not import :mod:`alpaca_bot.autonomy_service`.
The r9 artifact binds the final service bytes; this separately r24-bound module
pins the exact artifact and row, breaking the otherwise unavoidable
service/artifact hash cycle.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR9ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R9_ARTIFACT_PATH: Final = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260824_r9-06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92.json"
)
DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256: Final = (
    "06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92"
)
DYNAMIC_CAPTURE_R9_ARTIFACT_CONTENT_SHA256: Final = (
    "bdc2ebb7607750b793f620f26666d5e0cfdf87018e0516dafd68298708c309f5"
)
DYNAMIC_CAPTURE_R9_REPLACEMENT_PINS: Final = (
    DynamicCaptureR9ReplacementPin(
        path="alpaca_bot/autonomy_service.py",
        binding_group="source_binding_amendment.replacements",
        prior_sha256=(
            "d3ad97031affa7c0753679225e4a305c38d7384aa835c1a0fd3794df9b49ce33"
        ),
        effective_length_bytes=259741,
        effective_sha256=(
            "03778af71c3d1c2a697504ee3835e752e775b0ac715493c4ddbdda3fa81c2575"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
        ),
    ),
)
