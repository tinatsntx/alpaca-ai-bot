"""External immutable pins for the dynamic-capture r7 source successor.

This module deliberately does not import :mod:`alpaca_bot.autonomy_service`.
Keeping the pins outside the service breaks the service/artifact self-reference
cycle: the service bytes bind the artifact, while these separately bound bytes
pin the exact artifact and all effective source rows.  The runtime-v9 r21
successor must include this module as a new-source companion.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR7ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R7_ARTIFACT_PATH: Final = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260814_r7-2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3.json"
)
DYNAMIC_CAPTURE_R7_ARTIFACT_BYTE_SHA256: Final = (
    "2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3"
)
DYNAMIC_CAPTURE_R7_ARTIFACT_CONTENT_SHA256: Final = (
    "182b2348f0041f7e7e6c70fdd74ffaae0d12829b079d1375374c09b9524d4944"
)
DYNAMIC_CAPTURE_R7_REPLACEMENT_PINS: Final = (
    DynamicCaptureR7ReplacementPin(
        path="alpaca_bot/autonomy_service.py",
        binding_group="source_binding_amendment.replacements",
        prior_sha256=(
            "dfc2b326b3d7c9db2156a45fb53c58a5e3afa02e1c89368e13a2d74612ce413c"
        ),
        effective_length_bytes=160622,
        effective_sha256=(
            "a7f84864fb657c960ea011f7b0b8a4391f24dec3ab03025fe0e64ab9edddc6af"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
            "OR_AUTHORITY_CHANGE"
        ),
    ),
    DynamicCaptureR7ReplacementPin(
        path="alpaca_bot/dashboard.py",
        binding_group=(
            "source_binding_amendment.replacements_for_parent_source_bindings"
        ),
        prior_sha256=(
            "9cdc88c4364085fc67b90736ea3163ecd816b3affc7b4474752d29d8e86f658e"
        ),
        effective_length_bytes=103052,
        effective_sha256=(
            "4100258ba4f6aa06137aef7e4fb91c555c90f6fd7afea64ff46f730e8ea4816f"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
            "OR_AUTHORITY_CHANGE"
        ),
    ),
    DynamicCaptureR7ReplacementPin(
        path="alpaca_bot/static_guard.py",
        binding_group=(
            "source_binding_amendment.replacements_for_parent_source_bindings"
        ),
        prior_sha256=(
            "a2f84809833ca12348b27c7243444eb0d784f848c9e0227006c0592822138acb"
        ),
        effective_length_bytes=21721,
        effective_sha256=(
            "c6aa992ced6b0f2c8ef3b4a5dd537c54766c804bc82dca6b5bdda3b73fa6dbe5"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
            "OR_AUTHORITY_CHANGE"
        ),
    ),
)
