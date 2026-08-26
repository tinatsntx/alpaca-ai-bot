"""External immutable pins for the dynamic-capture r8 source successor.

This module deliberately does not import :mod:`alpaca_bot.autonomy_service`.
The r8 artifact binds the final service, dashboard, and tool-configuration
bytes; this separately r24-bound module pins the exact artifact and rows,
breaking the otherwise unavoidable service/artifact hash cycle.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR8ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R8_ARTIFACT_PATH: Final = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260824_r8-387abc775e3434365e59101f79e683fdd06843097cbb1556723498b8594ff69f.json"
)
DYNAMIC_CAPTURE_R8_ARTIFACT_BYTE_SHA256: Final = (
    "387abc775e3434365e59101f79e683fdd06843097cbb1556723498b8594ff69f"
)
DYNAMIC_CAPTURE_R8_ARTIFACT_CONTENT_SHA256: Final = (
    "4eacaa9d92d5185754c621a801ce4288de03080ac6a88701a26e17e1ee2dacbd"
)
DYNAMIC_CAPTURE_R8_REPLACEMENT_PINS: Final = (
    DynamicCaptureR8ReplacementPin(
        path="alpaca_bot/autonomy_service.py",
        binding_group="source_binding_amendment.replacements",
        prior_sha256=(
            "a7f84864fb657c960ea011f7b0b8a4391f24dec3ab03025fe0e64ab9edddc6af"
        ),
        effective_length_bytes=246264,
        effective_sha256=(
            "d3ad97031affa7c0753679225e4a305c38d7384aa835c1a0fd3794df9b49ce33"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
        ),
    ),
    DynamicCaptureR8ReplacementPin(
        path="alpaca_bot/dashboard.py",
        binding_group=(
            "source_binding_amendment.replacements_for_parent_source_bindings"
        ),
        prior_sha256=(
            "4100258ba4f6aa06137aef7e4fb91c555c90f6fd7afea64ff46f730e8ea4816f"
        ),
        effective_length_bytes=107927,
        effective_sha256=(
            "355c2d0005be6d2541eda857fd7f337b8222997d75322e2c1a138f8bc8ae7811"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
        ),
    ),
    DynamicCaptureR8ReplacementPin(
        path="pyproject.toml",
        binding_group="source_binding_amendment.implementation_bindings",
        prior_sha256=(
            "f38facc28e72c039f0bdbdcc632ea2445398989bbc8200e8404d65fe9ab21e8e"
        ),
        effective_length_bytes=1792,
        effective_sha256=(
            "2ed03188ac2e242109b33d6bea22478d4de0de449aa097252a5ae034314023cb"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
        ),
    ),
    DynamicCaptureR8ReplacementPin(
        path="ops/autonomy/run_dynamic_cohort_capture.ps1",
        binding_group="source_binding_amendment.implementation_bindings",
        prior_sha256=(
            "f55553d9e353b8552a336597b20e8fc6b947c00503ac1885d22b239da1b04120"
        ),
        effective_length_bytes=2165,
        effective_sha256=(
            "a4591426c4168c75f650a9b716d29e40f8447bbfd48bd58a6018fb1549393a9b"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
        ),
    ),
)
