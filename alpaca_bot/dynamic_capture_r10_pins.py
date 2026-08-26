"""External immutable pins for the dynamic-capture r10 source successor.

This module deliberately does not import :mod:`alpaca_bot.autonomy_service`.
The r10 artifact binds the final service, repaired dashboard, and project
configuration bytes; this separately runtime-bound module pins the exact
artifact, predecessor, and rows, breaking the otherwise unavoidable
service/artifact hash cycle.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final


@dataclass(frozen=True, slots=True)
class DynamicCaptureR10ReplacementPin:
    path: str
    binding_group: str
    prior_sha256: str
    effective_length_bytes: int
    effective_sha256: str
    scope: str


DYNAMIC_CAPTURE_R10_ARTIFACT_PATH: Final = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260825_r10-6199fa45413b08952ea9259b00317967f37b7a69b26df4603b1ac7107ca1baad.json"
)
DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256: Final = (
    "6199fa45413b08952ea9259b00317967f37b7a69b26df4603b1ac7107ca1baad"
)
DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256: Final = (
    "647bea3457c1e907c43a2e355064f6481f6baec9ede968a2b4279801b32990ed"
)
DYNAMIC_CAPTURE_R10_PREDECESSOR_PATH: Final = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260824_r9-06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92.json"
)
DYNAMIC_CAPTURE_R10_PREDECESSOR_BYTE_SHA256: Final = (
    "06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92"
)
DYNAMIC_CAPTURE_R10_PREDECESSOR_CONTENT_SHA256: Final = (
    "bdc2ebb7607750b793f620f26666d5e0cfdf87018e0516dafd68298708c309f5"
)
DYNAMIC_CAPTURE_R10_REPLACEMENT_PINS: Final = (
    DynamicCaptureR10ReplacementPin(
        path="alpaca_bot/autonomy_service.py",
        binding_group="source_binding_amendment.replacements",
        prior_sha256=(
            "03778af71c3d1c2a697504ee3835e752e775b0ac715493c4ddbdda3fa81c2575"
        ),
        effective_length_bytes=279552,
        effective_sha256=(
            "fc53f4d90cdf4efd8a6c32dd031116a4fab8d2df1504bafcdb056fe2dd5929ae"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
        ),
    ),
    DynamicCaptureR10ReplacementPin(
        path="alpaca_bot/dashboard.py",
        binding_group=(
            "source_binding_amendment.replacements_for_parent_source_bindings"
        ),
        prior_sha256=(
            "355c2d0005be6d2541eda857fd7f337b8222997d75322e2c1a138f8bc8ae7811"
        ),
        effective_length_bytes=108517,
        effective_sha256=(
            "e0e90380d35482e4d7f73c162fb649a6a809e63908f9b25eb04a6afa16732f53"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
        ),
    ),
    DynamicCaptureR10ReplacementPin(
        path="pyproject.toml",
        binding_group="source_binding_amendment.implementation_bindings",
        prior_sha256=(
            "2ed03188ac2e242109b33d6bea22478d4de0de449aa097252a5ae034314023cb"
        ),
        effective_length_bytes=1865,
        effective_sha256=(
            "83411590d51839c992b2b3de6da40a04e1ea5b267b8530fd0a230412e6b8aec6"
        ),
        scope=(
            "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
        ),
    ),
)
