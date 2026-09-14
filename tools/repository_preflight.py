#!/usr/bin/env python3
"""Secret-safe, offline source-control preflight.

The tool never prints matching values.  Its JSON output contains only rule
identifiers, repository-relative paths, and line numbers.  It treats private
runtime material as local-only even before Git has been initialized, then also
checks the tracked set once a repository exists.
"""

from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import json
import math
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Iterable


SKIP_DIRECTORY_NAMES = {
    ".git",
    ".mypy_cache",
    ".pytest_cache",
    ".ruff_cache",
    ".venv",
    ".vscode",
    ".idea",
    "__pycache__",
    "build",
    "dist",
    "htmlcov",
    "venv",
}
PRIVATE_DIRECTORY_NAMES = {
    ".codex",
    "broker_exports",
    "captures",
    "credentials",
    "data",
    "datasets",
    "logs",
    "private",
    "provider_payloads",
    "raw_data",
    "raw_market_data",
    "runtime",
    "screenshots",
    "secrets",
    "state",
}
PRIVATE_SUFFIXES = {
    ".db",
    ".har",
    ".key",
    ".log",
    ".p12",
    ".p8",
    ".pem",
    ".pfx",
    ".sqlite",
    ".sqlite3",
}
MAX_CANDIDATE_BYTES = 2_000_000
DYNAMIC_CAPTURE_R7_ARTIFACT_PATH = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260814_r7-2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3.json"
)
DYNAMIC_CAPTURE_R8_ARTIFACT_PATH = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260824_r8-387abc775e3434365e59101f79e683fdd06843097cbb1556723498b8594ff69f.json"
)
DYNAMIC_CAPTURE_R9_ARTIFACT_PATH = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260824_r9-06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92.json"
)
DYNAMIC_CAPTURE_R10_ARTIFACT_PATH = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260825_r10-6199fa45413b08952ea9259b00317967f37b7a69b26df4603b1ac7107ca1baad.json"
)
DYNAMIC_CAPTURE_R11_ARTIFACT_PATH = "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r11-c0e20c40fdaef9f7d1c59811ce9e8c3fb7b785aa2e7120f4916e7b9631d1ac8e.json"
DYNAMIC_CAPTURE_R12_ARTIFACT_PATH = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r12-6dbe4f939667e2366ded9c4c3ac16cae388134755d3c7fbbe6b6749095c45b21.json'
RUNTIME_R52_ARTIFACT_PATH = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r52.json"
DYNAMIC_CAPTURE_R13_ARTIFACT_PATH = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r13-f79315747cbe316b58d303c50201b48dacd56db78a88bf4101930aba188e7f08.json'
RUNTIME_R53_ARTIFACT_PATH = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r53.json"
DYNAMIC_CAPTURE_R14_ARTIFACT_PATH = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r14-bb6b9329aa77f93e8d96db50c59810fb8974323a8adaf81d3abe25e53f287ad3.json'
RUNTIME_R54_ARTIFACT_PATH = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r54.json"
DYNAMIC_CAPTURE_R15_ARTIFACT_PATH = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r15-fe0977b5c671f269f4974ae4cad77b985021eb42741a79cb261ebe6146c4fadf.json'
RUNTIME_R55_ARTIFACT_PATH = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r55.json"
DYNAMIC_CAPTURE_R16_ARTIFACT_PATH = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260909_r16-0943089e0a84fa2c22c1b7be90c77f7405b94ae501ebce7b8cc195a93940fa87.json'
DYNAMIC_CAPTURE_R17_ARTIFACT_PATH = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260910_r17-74979497747e70083de82ce8f123f2ff9239f3fb385c2296c879e13eeb9ea587.json'
DYNAMIC_CAPTURE_R21_ARTIFACT_PATH = (
    'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260914_r21-1f39a08fa48627c93e9dabf4609b83e654b1effce35ad747c2f2124647cd8a2b.json'
)
RUNTIME_R57_ARTIFACT_PATH = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260910_r57.json"
RUNTIME_R56_ARTIFACT_PATH = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260909_r56.json"
RUNTIME_R61_ARTIFACT_PATH = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260914_r61.json"
PAPER_EXECUTION_AUTHORITY_R1_ARTIFACT_PATH = (
    "artifacts/baselines/paper_execution_authority_source_binding_20260814_r1.json"
)
RUNTIME_R21_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260814_r21.json"
)
RUNTIME_R22_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260818_r22.json"
)
RUNTIME_R23_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260819_r23.json"
)
RUNTIME_R24_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260824_r24.json"
)
RUNTIME_R25_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r25.json"
)
RUNTIME_R26_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r26.json"
)
RUNTIME_R27_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r27.json"
)
RUNTIME_R28_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r28.json"
)
RUNTIME_R29_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r29.json"
)
RUNTIME_R30_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r30.json"
)
RUNTIME_R31_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r31.json"
)
RUNTIME_R32_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r32.json"
)
RUNTIME_R33_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260901_r33.json"
)
RUNTIME_R34_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260901_r34.json"
)
RUNTIME_R35_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260901_r35.json"
)
RUNTIME_R36_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r36.json"
)
RUNTIME_R37_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r37.json"
)
RUNTIME_R38_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r38.json"
)
RUNTIME_R39_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r39.json"
)
RUNTIME_R40_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260903_r40.json"
)
RUNTIME_R41_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r41.json"
)
RUNTIME_R42_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r42.json"
)
RUNTIME_R43_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r43.json"
)
RUNTIME_R44_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r44.json"
)
RUNTIME_R45_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r45.json"
)
RUNTIME_R46_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r46.json"
)
RUNTIME_R47_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r47.json"
)
RUNTIME_R48_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260905_r48.json"
)
RUNTIME_R49_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260905_r49.json"
)
RUNTIME_R50_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r50.json"
)
RUNTIME_R51_ARTIFACT_PATH = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r51.json"
)
WINDOWS_CP312_OFFLINE_RUNTIME_MANIFEST_PATH = (
    "ops/autonomy/windows-cp312-offline-runtime-manifest.json"
)
WINDOWS_RELEASE_SOURCE_MANIFEST_PATH = (
    "ops/autonomy/windows-release-source-manifest.json"
)
REQUIRED_TRACKED_RELEASE_PATHS = frozenset(
    {
        "alpaca_bot/dynamic_capture_r7_pins.py",
        "alpaca_bot/dynamic_capture_r8_pins.py",
        "alpaca_bot/dynamic_capture_r9_pins.py",
        "alpaca_bot/dynamic_capture_r10_pins.py",
        "alpaca_bot/dynamic_capture_r11_pins.py",
        "alpaca_bot/dynamic_capture_r12_pins.py",
        "alpaca_bot/dynamic_capture_r13_pins.py",
        "alpaca_bot/dynamic_capture_r14_pins.py",
        "tools/build_dynamic_capture_source_successor_r14.py",
        "tools/build_runtime_source_successor_r54.py",
        "tests/test_dynamic_capture_r14.py",
        "tests/test_build_runtime_source_successor_r54.py",
        "alpaca_bot/dynamic_capture_r15_pins.py",
        "tools/build_dynamic_capture_source_successor_r15.py",
        "tools/build_runtime_source_successor_r55.py",
        "tests/test_dynamic_capture_r15.py",
        "tests/test_build_runtime_source_successor_r55.py",
        "alpaca_bot/dynamic_capture_r16_pins.py",
        "tools/build_dynamic_capture_source_successor_r16.py",
        "tools/build_runtime_source_successor_r56.py",
        "tests/test_dynamic_capture_r16.py",
        "tests/test_build_runtime_source_successor_r56.py",
        "tests/test_build_runtime_source_successor_r57.py",
        "tests/test_build_runtime_source_successor_r61.py",
        "tests/test_startup_revision_health.py",
        "tests/test_startup_revision_polling.py",
        "alpaca_bot/dynamic_capture_r17_pins.py",
        "tools/build_dynamic_capture_source_successor_r17.py",
        "alpaca_bot/dynamic_capture_r21_pins.py",
        "tools/build_dynamic_capture_source_successor_r21.py",
        "tests/test_build_dynamic_capture_source_successor_r21.py",
        "tools/build_runtime_source_successor_r57.py",
        "tools/build_runtime_source_successor_r61.py",
        "tests/test_dynamic_capture_r17.py",
        "tests/test_dynamic_capture_r21.py",
        "docs/codex/MARKET_RECOVERY_20260914.md",
        "docs/codex/reports/MARKET_RECOVERY_20260914_REPORT.md",
        "tools/build_dynamic_capture_source_successor_r13.py",
        "tools/build_runtime_source_successor_r53.py",
        "tests/test_dynamic_capture_r13.py",
        "tests/test_build_runtime_source_successor_r53.py",
        "tools/build_dynamic_capture_source_successor_r11.py",
        "tools/build_dynamic_capture_source_successor_r12.py",
        "tools/build_runtime_source_successor_r52.py",
        "tests/test_dynamic_capture_r11.py",
        "tests/test_dynamic_capture_r12.py",
        "tests/test_build_runtime_source_successor_r52.py",
        DYNAMIC_CAPTURE_R7_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R8_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R11_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R12_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R13_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R14_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R16_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R17_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R21_ARTIFACT_PATH,
        "tests/test_build_dynamic_capture_source_successor_r10.py",
        "tools/build_dynamic_capture_source_successor_r10.py",
        PAPER_EXECUTION_AUTHORITY_R1_ARTIFACT_PATH,
        RUNTIME_R21_ARTIFACT_PATH,
        RUNTIME_R22_ARTIFACT_PATH,
        RUNTIME_R23_ARTIFACT_PATH,
        RUNTIME_R24_ARTIFACT_PATH,
        RUNTIME_R25_ARTIFACT_PATH,
        RUNTIME_R26_ARTIFACT_PATH,
        RUNTIME_R27_ARTIFACT_PATH,
        RUNTIME_R28_ARTIFACT_PATH,
        RUNTIME_R29_ARTIFACT_PATH,
        RUNTIME_R30_ARTIFACT_PATH,
        RUNTIME_R31_ARTIFACT_PATH,
        RUNTIME_R32_ARTIFACT_PATH,
        RUNTIME_R33_ARTIFACT_PATH,
        RUNTIME_R34_ARTIFACT_PATH,
        RUNTIME_R35_ARTIFACT_PATH,
        RUNTIME_R36_ARTIFACT_PATH,
        RUNTIME_R37_ARTIFACT_PATH,
        RUNTIME_R38_ARTIFACT_PATH,
        RUNTIME_R39_ARTIFACT_PATH,
        RUNTIME_R40_ARTIFACT_PATH,
        RUNTIME_R41_ARTIFACT_PATH,
        RUNTIME_R42_ARTIFACT_PATH,
        RUNTIME_R43_ARTIFACT_PATH,
        RUNTIME_R44_ARTIFACT_PATH,
        RUNTIME_R45_ARTIFACT_PATH,
        RUNTIME_R46_ARTIFACT_PATH,
        RUNTIME_R47_ARTIFACT_PATH,
        RUNTIME_R48_ARTIFACT_PATH,
        RUNTIME_R49_ARTIFACT_PATH,
        RUNTIME_R50_ARTIFACT_PATH,
        RUNTIME_R51_ARTIFACT_PATH,
        RUNTIME_R52_ARTIFACT_PATH,
        RUNTIME_R53_ARTIFACT_PATH,
        RUNTIME_R54_ARTIFACT_PATH,
        RUNTIME_R55_ARTIFACT_PATH,
        RUNTIME_R56_ARTIFACT_PATH,
        RUNTIME_R57_ARTIFACT_PATH,
        RUNTIME_R61_ARTIFACT_PATH,
        WINDOWS_CP312_OFFLINE_RUNTIME_MANIFEST_PATH,
        WINDOWS_RELEASE_SOURCE_MANIFEST_PATH,
    }
)
REVIEWED_LARGE_CANDIDATE_LIMITS = {
    WINDOWS_CP312_OFFLINE_RUNTIME_MANIFEST_PATH: 4_000_000,
}
REQUIRED_RELEASE_ARTIFACT_PATHS = frozenset(
    {
        DYNAMIC_CAPTURE_R7_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R8_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R11_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R12_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R13_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R14_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R16_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R17_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R21_ARTIFACT_PATH,
        PAPER_EXECUTION_AUTHORITY_R1_ARTIFACT_PATH,
        RUNTIME_R21_ARTIFACT_PATH,
        RUNTIME_R22_ARTIFACT_PATH,
        RUNTIME_R23_ARTIFACT_PATH,
        RUNTIME_R24_ARTIFACT_PATH,
        RUNTIME_R25_ARTIFACT_PATH,
        RUNTIME_R26_ARTIFACT_PATH,
        RUNTIME_R27_ARTIFACT_PATH,
        RUNTIME_R28_ARTIFACT_PATH,
        RUNTIME_R29_ARTIFACT_PATH,
        RUNTIME_R30_ARTIFACT_PATH,
        RUNTIME_R31_ARTIFACT_PATH,
        RUNTIME_R32_ARTIFACT_PATH,
        RUNTIME_R33_ARTIFACT_PATH,
        RUNTIME_R34_ARTIFACT_PATH,
        RUNTIME_R35_ARTIFACT_PATH,
        RUNTIME_R36_ARTIFACT_PATH,
        RUNTIME_R37_ARTIFACT_PATH,
        RUNTIME_R38_ARTIFACT_PATH,
        RUNTIME_R39_ARTIFACT_PATH,
        RUNTIME_R40_ARTIFACT_PATH,
        RUNTIME_R41_ARTIFACT_PATH,
        RUNTIME_R42_ARTIFACT_PATH,
        RUNTIME_R43_ARTIFACT_PATH,
        RUNTIME_R44_ARTIFACT_PATH,
        RUNTIME_R45_ARTIFACT_PATH,
        RUNTIME_R46_ARTIFACT_PATH,
        RUNTIME_R47_ARTIFACT_PATH,
        RUNTIME_R48_ARTIFACT_PATH,
        RUNTIME_R49_ARTIFACT_PATH,
        RUNTIME_R50_ARTIFACT_PATH,
        RUNTIME_R51_ARTIFACT_PATH,
        RUNTIME_R52_ARTIFACT_PATH,
        RUNTIME_R53_ARTIFACT_PATH,
        RUNTIME_R54_ARTIFACT_PATH,
        RUNTIME_R55_ARTIFACT_PATH,
        RUNTIME_R56_ARTIFACT_PATH,
        RUNTIME_R57_ARTIFACT_PATH,
        RUNTIME_R61_ARTIFACT_PATH,
    }
)
REVIEWED_ARTIFACT_PATHS = frozenset(
    {
        "artifacts/audits/historical_paper_execution_baseline.json",
        "artifacts/audits/historical_paper_execution_baseline.md",
        "artifacts/audits/input_manifest_verification.json",
        "artifacts/audits/dynamic_universe_gap_scanner_audit.json",
        "artifacts/audits/dynamic_universe_gap_scanner_audit.md",
        "artifacts/audits/percentage_equity_risk_audit.json",
        "artifacts/audits/percentage_equity_risk_audit.md",
        "artifacts/audits/post_rebuild_paper_lifecycle.json",
        "artifacts/audits/post_rebuild_paper_lifecycle.md",
        "artifacts/audits/paper-lifecycles/pval_20260723t142728z_60efb81ca65e.json",
        "artifacts/audits/prechange_security_scan.json",
        "artifacts/baseline/environment.json",
        "artifacts/baseline/source_inventory.json",
        "artifacts/baselines/paper_execution_validated_20260721.json",
        "artifacts/baselines/paper_execution_validated_20260721_manifest_errata.json",
        "artifacts/baselines/paper_execution_validated_20260721_source_archive.json",
        PAPER_EXECUTION_AUTHORITY_R1_ARTIFACT_PATH,
        "artifacts/baselines/production_paper_runtime_v9_manifest.json",
        "artifacts/baselines/paper_execution_validated_20260723.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260723.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260723_r2.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260724_r3.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260727_r4.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260728_r5.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260729_r6.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260730_r7.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260730_r8.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260803_r9.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r10.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r11.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r12.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r13.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260806_r14.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260807_r15.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260811_r16.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260812_r17.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r18.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r19.json",
        "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r20.json",
        RUNTIME_R21_ARTIFACT_PATH,
        RUNTIME_R22_ARTIFACT_PATH,
        RUNTIME_R23_ARTIFACT_PATH,
        RUNTIME_R24_ARTIFACT_PATH,
        RUNTIME_R25_ARTIFACT_PATH,
        RUNTIME_R26_ARTIFACT_PATH,
        RUNTIME_R27_ARTIFACT_PATH,
        RUNTIME_R28_ARTIFACT_PATH,
        RUNTIME_R29_ARTIFACT_PATH,
        RUNTIME_R30_ARTIFACT_PATH,
        RUNTIME_R31_ARTIFACT_PATH,
        RUNTIME_R32_ARTIFACT_PATH,
        RUNTIME_R33_ARTIFACT_PATH,
        RUNTIME_R34_ARTIFACT_PATH,
        RUNTIME_R35_ARTIFACT_PATH,
        RUNTIME_R36_ARTIFACT_PATH,
        RUNTIME_R37_ARTIFACT_PATH,
        RUNTIME_R38_ARTIFACT_PATH,
        RUNTIME_R39_ARTIFACT_PATH,
        RUNTIME_R40_ARTIFACT_PATH,
        RUNTIME_R41_ARTIFACT_PATH,
        RUNTIME_R42_ARTIFACT_PATH,
        RUNTIME_R43_ARTIFACT_PATH,
        RUNTIME_R44_ARTIFACT_PATH,
        RUNTIME_R45_ARTIFACT_PATH,
        RUNTIME_R46_ARTIFACT_PATH,
        RUNTIME_R47_ARTIFACT_PATH,
        RUNTIME_R48_ARTIFACT_PATH,
        RUNTIME_R49_ARTIFACT_PATH,
        RUNTIME_R50_ARTIFACT_PATH,
        RUNTIME_R51_ARTIFACT_PATH,
        RUNTIME_R52_ARTIFACT_PATH,
        RUNTIME_R53_ARTIFACT_PATH,
        RUNTIME_R54_ARTIFACT_PATH,
        RUNTIME_R55_ARTIFACT_PATH,
        RUNTIME_R56_ARTIFACT_PATH,
        RUNTIME_R57_ARTIFACT_PATH,
        RUNTIME_R61_ARTIFACT_PATH,
        "artifacts/baselines/adaptive_machine_gate_policy_v1.json",
        "artifacts/coverage_baseline.json",
        "artifacts/experiments/initial_registry.json",
        "artifacts/experiments/price_vs_sentiment.json",
        "artifacts/paper-runs/blocked_safely.json",
        "artifacts/paper-runs/validated.json",
        "artifacts/paper-runs/validated_20260723_pval_60efb81ca65e.json",
        "artifacts/reconciliation/offline_status.json",
        "artifacts/reconciliation/offline_status_20260723_pval_60efb81ca65e.json",
        "artifacts/research/percentage_equity_risk_policy_v8_manifest.json",
        "artifacts/research/autonomy_ladder_v1_manifest-5b0ca59eb7d29de12c96ee0f3551f79ddff9bd126fe9a47c47d6ab235cf82f06.json",
        "artifacts/research/autonomy_ladder_v1_source_amendment-1d15314983587340d99fc5b4b9323fa91779a720a0ac7967907a4c7a59b8c737.json",
        "artifacts/research/basic_iex_cohort_cutoff_capture_v1_manifest-9d478fb9061c1bc79518503f493112250bfbddd0fa411a25ccacc760f4e350d2.json",
        "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment-eed2e926b3bcd2abd9e98d4fb4398e8b29f6a142fd431a7d35bdd76ea15684e3.json",
        "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2.json",
        "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260812_r6-769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c.json",
        DYNAMIC_CAPTURE_R7_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R8_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R11_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R12_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R13_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R14_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R16_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R17_ARTIFACT_PATH,
        DYNAMIC_CAPTURE_R21_ARTIFACT_PATH,
        "artifacts/research/dynamic_catalyst_watchlist_v10_completion.json",
        "artifacts/research/dynamic_catalyst_watchlist_v10_completion.md",
        "artifacts/research/dynamic_catalyst_watchlist_v10_manifest-890540932b53db5cae11886c67e519cb753ee6709129ba334f8ab4dbc06ff98b.json",
        "artifacts/research/dynamic_catalyst_watchlist_v10_manifest.json",
        "artifacts/research/dynamic_watchlist_entitlement_preflight_v10.json",
        "artifacts/research/eod_liquid_catalyst_swing_v1_hypothesis_20260813.json",
        "artifacts/research/strategy_edge_preregistration_v1.json",
        "artifacts/research/strategy_experiment_ledger.jsonl",
        "artifacts/research/strategy_specification_v1_manifest.json",
        "artifacts/research/strategy_specification_v1r2_manifest-a82b8d531e110188306bc12e21ba3268cf9ff1af6ff0888799634ffa830348ef.json",
    }
)
SENSITIVE_ASSIGNMENT_NAMES = frozenset(
    {
        "ACCESS_TOKEN",
        "ALPACA_API_KEY",
        "ALPACA_SECRET_KEY",
        "API_KEY",
        "AUTH_TOKEN",
        "BEARER_TOKEN",
        "CLIENT_SECRET",
        "CONNECTION_STRING",
        "DATABASE_DSN",
        "DATABASE_URL",
        "GITHUB_TOKEN",
        "OPENAI_API_KEY",
        "PASSWORD",
        "PASSWD",
        "PRIVATE_KEY",
        "SECRET",
        "SECRET_KEY",
        "XAI_API_KEY",
        "X_BEARER_TOKEN",
    }
)
SENSITIVE_ASSIGNMENT_SUFFIXES = (
    "_ACCESS_TOKEN",
    "_API_KEY",
    "_API_SECRET",
    "_AUTH_TOKEN",
    "_BEARER_TOKEN",
    "_CLIENT_SECRET",
    "_CONNECTION_STRING",
    "_DATABASE_DSN",
    "_DATABASE_URL",
    "_PASSWORD",
    "_PASSWD",
    "_PRIVATE_KEY",
    "_SECRET_KEY",
)
ASSIGNMENT_RE = re.compile(
    r"""
    (?<![A-Za-z0-9_])
    [\"']?(?P<name>[A-Za-z][A-Za-z0-9_]*)[\"']?
    \s*(?P<operator>[:=])\s*
    (?P<quote>[\"']?)
    (?P<value>[^\s\"'\#,;]+)
    """,
    re.IGNORECASE | re.VERBOSE,
)
DIRECT_SECRET_RULES = (
    (
        "PRIVATE_KEY_MATERIAL",
        re.compile(r"(?P<secret>-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----)"),
    ),
    (
        "OPENAI_SECRET_PREFIX",
        re.compile(r"\b(?P<secret>sk-[A-Za-z0-9_-]{20,})\b"),
    ),
    (
        "GITHUB_SECRET_PREFIX",
        re.compile(
            r"\b(?P<secret>(?:gh[opsu]_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}))\b"
        ),
    ),
    (
        "ALPACA_KEY_SHAPE",
        re.compile(r"\b(?P<secret>(?:PK|AK)[A-Z0-9]{18,})\b"),
    ),
    (
        "CREDENTIALS_EMBEDDED_IN_URL",
        re.compile(
            r"https?://[^\s/:\"']+:(?P<secret>[^\s/@\"']+)@",
            re.IGNORECASE,
        ),
    ),
    (
        "CONNECTION_STRING_CREDENTIALS",
        re.compile(
            r"(?:postgres(?:ql)?|mysql|mariadb|mongodb(?:\+srv)?|redis|amqps?|mssql)"
            r"://[^\s/:\"']+:(?P<secret>[^\s/@\"']+)@",
            re.IGNORECASE,
        ),
    ),
    (
        "BEARER_AUTHORIZATION",
        re.compile(
            r"\bBearer[ \t]+(?P<secret>[A-Za-z0-9._~+/=\-]{20,})",
            re.IGNORECASE,
        ),
    ),
)
SAFE_PLACEHOLDER_LITERALS = frozenset(
    {
        "[redacted]",
        "<redacted>",
        "do-not-use",
        "false",
        "fake",
        "must-never-appear",
        "none",
        "null",
        "paper-key-that-must-not-escape",
        "paper-secret-that-must-not-escape",
        "redacted",
        "sensitive",
        "true",
    }
)
SAFE_PLACEHOLDER_PREFIXES = (
    "dummy",
    "example",
    "fake",
    "paper-test",
    "placeholder",
    "redacted",
    "rotate",
    "rotated",
    "test",
    "unrotated",
)
PLACEHOLDER_REFERENCE_RES = (
    re.compile(r"<[-A-Za-z0-9_.:]+>"),
    re.compile(r"\$\{[-A-Za-z0-9_.:]+\}"),
    re.compile(r"\$[A-Za-z_][A-Za-z0-9_]*"),
    re.compile(r"%[A-Za-z_][A-Za-z0-9_]*%"),
    re.compile(r"\{\{[- A-Za-z0-9_.:]+\}\}"),
)
HIGH_ENTROPY_TOKEN_RE = re.compile(
    r"(?<![A-Za-z0-9])(?P<secret>[A-Za-z0-9_+\-]{48,256}={0,2})(?![A-Za-z0-9])"
)
FORBIDDEN_WORKFLOW_COMMANDS = (
    "enroll-paper-account",
    "execution-validate",
    "paper-bounded",
    "paper-canary",
    "paper-preflight",
    "paper-smoke",
    "paper-validate-execution",
    "paper-validate-recover-owned",
    "paper-validate-restart",
    "run_session.ps1",
)
WORKFLOW_COMMAND_RE = re.compile(
    r"(?<![A-Za-z0-9_-])(?:"
    + "|".join(re.escape(command) for command in FORBIDDEN_WORKFLOW_COMMANDS)
    + r")(?![A-Za-z0-9_-])",
    re.IGNORECASE,
)


@dataclass(frozen=True, slots=True)
class Finding:
    rule_id: str
    path: str
    line: int | None = None


def _relative(path: Path, root: Path) -> str:
    return path.relative_to(root).as_posix()


def is_private_path(relative_path: str) -> bool:
    """Return whether a path is categorically forbidden from source control."""

    normalized = relative_path.replace("\\", "/").strip("/")
    lowered = normalized.lower()
    parts = tuple(part for part in lowered.split("/") if part)
    name = parts[-1] if parts else ""
    if name == ".env" or (name.startswith(".env.") and name != ".env.example"):
        return True
    if name == "x application.txt":
        return True
    if any(part in PRIVATE_DIRECTORY_NAMES for part in parts):
        return True
    if parts and parts[0] == "artifacts":
        return lowered not in REVIEWED_ARTIFACT_PATHS
    if name.endswith(".jsonl"):
        return True
    if Path(name).suffix.lower() in PRIVATE_SUFFIXES:
        return True
    if name.endswith((".db-wal", ".db-shm", ".sqlite3-wal", ".sqlite3-shm")):
        return True
    if lowered.startswith("market_data/raw/"):
        return True
    if lowered.startswith("ops/") and ("credential" in name or "task-password" in name):
        return True
    if "codex-conversation" in name or "conversation-export" in name:
        return True
    return False


def _walk(root: Path) -> Iterable[Path]:
    for directory, names, files in os.walk(root, followlinks=False):
        base = Path(directory)
        names[:] = [
            name
            for name in names
            if name not in SKIP_DIRECTORY_NAMES and not (base / name).is_symlink()
        ]
        for name in files:
            yield base / name


def candidate_paths(root: Path) -> tuple[Path, ...]:
    """Return the deterministic source-control candidate set without reading it."""

    resolved = root.resolve(strict=True)
    return tuple(
        sorted(
            (
                path
                for path in _walk(resolved)
                if not path.is_symlink()
                and not is_private_path(_relative(path, resolved))
                and path.name not in {".DS_Store", "Thumbs.db"}
            ),
            key=lambda item: _relative(item, resolved),
        )
    )


def _tracked_paths(root: Path) -> tuple[str, ...] | None:
    if not (root / ".git").exists():
        return None
    completed = subprocess.run(
        ["git", "ls-files", "-z"],
        cwd=root,
        check=False,
        capture_output=True,
    )
    if completed.returncode != 0:
        return None
    return tuple(
        item.decode("utf-8", "strict").replace("\\", "/")
        for item in completed.stdout.split(b"\0")
        if item
    )


def _required_tracking_findings(
    root: Path,
    *,
    require_worktree_file: bool,
) -> list[Finding]:
    tracked_paths = _tracked_paths(root)
    if tracked_paths is None:
        return [Finding("REQUIRED_TRACKED_SET_UNAVAILABLE", ".")]
    tracked = set(tracked_paths)
    findings: list[Finding] = []
    for relative_path in sorted(REQUIRED_TRACKED_RELEASE_PATHS):
        if require_worktree_file and not (root / relative_path).is_file():
            findings.append(Finding("REQUIRED_RELEASE_PATH_MISSING", relative_path))
        elif relative_path not in tracked:
            findings.append(Finding("REQUIRED_RELEASE_PATH_UNTRACKED", relative_path))
    return findings


def _required_artifact_duplicate_findings(root: Path) -> list[Finding]:
    """Reject unreviewed same-stem copies of required authority artifacts."""

    findings: list[Finding] = []
    for relative_path in sorted(REQUIRED_RELEASE_ARTIFACT_PATHS):
        expected = root / relative_path
        try:
            candidates = expected.parent.glob(f"{expected.stem}*")
        except OSError:
            findings.append(
                Finding("REQUIRED_RELEASE_ARTIFACT_DIRECTORY_UNREADABLE", relative_path)
            )
            continue
        for candidate in candidates:
            if candidate == expected or not (
                candidate.is_file() or candidate.is_symlink()
            ):
                continue
            findings.append(
                Finding(
                    "REQUIRED_RELEASE_ARTIFACT_DUPLICATE",
                    _relative(candidate, root),
                )
            )
    return findings


def _is_sensitive_assignment_name(name: str) -> bool:
    normalized = name.upper()
    return normalized in SENSITIVE_ASSIGNMENT_NAMES or normalized.endswith(
        SENSITIVE_ASSIGNMENT_SUFFIXES
    )


def _assignment_is_placeholder(value: str, *, name: str | None = None) -> bool:
    normalized = value.strip().strip("\"'").rstrip(",;").strip()
    lowered = normalized.lower()
    if not lowered or lowered in SAFE_PLACEHOLDER_LITERALS:
        return True
    if name is not None and lowered == name.lower():
        return True
    if any(pattern.fullmatch(normalized) for pattern in PLACEHOLDER_REFERENCE_RES):
        return True
    return any(
        lowered.startswith(f"{prefix}{separator}")
        for prefix in SAFE_PLACEHOLDER_PREFIXES
        for separator in ("-", "_", ".", ":", "/")
    )


def _direct_match_is_placeholder(value: str) -> bool:
    if _assignment_is_placeholder(value):
        return True
    for provider_prefix in ("sk-", "ghp_", "gho_", "ghs_", "ghu_", "github_pat_"):
        if value.lower().startswith(provider_prefix) and _assignment_is_placeholder(
            value[len(provider_prefix) :]
        ):
            return True
    return False


def _looks_high_entropy(value: str) -> bool:
    if _direct_match_is_placeholder(value):
        return False
    if re.fullmatch(r"[0-9A-Fa-f]+", value) or value.isdecimal():
        return False
    if ("_" in value or "-" in value) and not any(
        character in "+=" for character in value
    ):
        return False
    character_classes = sum(
        (
            any(character.islower() for character in value),
            any(character.isupper() for character in value),
            any(character.isdigit() for character in value),
            any(character in "+=" for character in value),
        )
    )
    if character_classes < 3:
        return False
    length = len(value)
    entropy = -sum(
        (count / length) * math.log2(count / length)
        for count in (value.count(character) for character in set(value))
    )
    return entropy >= 4.2


def _scan_text_content(text: str, relative_path: str) -> list[Finding]:
    findings: list[Finding] = []
    workflow = relative_path.lower().startswith(".github/workflows/")
    python_source = Path(relative_path).suffix.lower() == ".py" or (
        relative_path.lower().startswith("legacy_grok_baseline/source/")
        and relative_path.lower().endswith(".py.txt")
    )
    for line_number, line in enumerate(text.splitlines(), start=1):
        for rule_id, pattern in DIRECT_SECRET_RULES:
            for direct_match in pattern.finditer(line):
                if _direct_match_is_placeholder(direct_match.group("secret")):
                    continue
                findings.append(Finding(rule_id, relative_path, line_number))
        for assignment in ASSIGNMENT_RE.finditer(line):
            name = assignment.group("name")
            if not _is_sensitive_assignment_name(name):
                continue
            if python_source and assignment.group("operator") == ":":
                continue
            if python_source and not assignment.group("quote"):
                continue
            if _assignment_is_placeholder(assignment.group("value"), name=name):
                continue
            findings.append(
                Finding("NON_PLACEHOLDER_SECRET_ASSIGNMENT", relative_path, line_number)
            )
        for entropy_match in HIGH_ENTROPY_TOKEN_RE.finditer(line):
            if _looks_high_entropy(entropy_match.group("secret")):
                findings.append(
                    Finding("HIGH_ENTROPY_TOKEN", relative_path, line_number)
                )
        if workflow and re.search(r"\$\{\{\s*secrets\.", line, re.IGNORECASE):
            findings.append(
                Finding("GITHUB_ACTION_SECRET_REFERENCE", relative_path, line_number)
            )
        if workflow and WORKFLOW_COMMAND_RE.search(line):
            findings.append(
                Finding("GITHUB_ACTION_TRADING_COMMAND", relative_path, line_number)
            )
    return findings


def _scan_bytes(data: bytes, relative_path: str) -> list[Finding]:
    maximum_bytes = REVIEWED_LARGE_CANDIDATE_LIMITS.get(
        relative_path, MAX_CANDIDATE_BYTES
    )
    if len(data) > maximum_bytes:
        return [Finding("UNREVIEWED_LARGE_CANDIDATE", relative_path)]
    if b"\0" in data:
        return [Finding("UNSUPPORTED_CANDIDATE_BINARY", relative_path)]
    try:
        text = data.decode("utf-8-sig", "strict")
    except UnicodeDecodeError:
        return [Finding("UNSUPPORTED_CANDIDATE_BINARY", relative_path)]
    return _scan_text_content(text, relative_path)


def _scan_text(path: Path, relative_path: str) -> list[Finding]:
    try:
        data = path.read_bytes()
    except OSError:
        return [Finding("CANDIDATE_UNREADABLE", relative_path)]
    return _scan_bytes(data, relative_path)


def scan_repository(
    root: Path,
    *,
    enforce_required_tracking: bool = True,
) -> dict[str, object]:
    resolved = root.resolve(strict=True)
    findings: list[Finding] = []
    private_present: list[str] = []
    scanned = 0
    candidate_set = set(candidate_paths(resolved))
    for path in _walk(resolved):
        relative_path = _relative(path, resolved)
        if path.is_symlink():
            findings.append(Finding("SYMLINK_CANDIDATE_FORBIDDEN", relative_path))
            continue
        if is_private_path(relative_path):
            private_present.append(relative_path)
            continue
        if path not in candidate_set:
            continue
        scanned += 1
        findings.extend(_scan_text(path, relative_path))

    for tracked in _tracked_paths(resolved) or ():
        if is_private_path(tracked):
            findings.append(Finding("PRIVATE_PATH_IS_TRACKED", tracked))
    if enforce_required_tracking:
        findings.extend(
            _required_tracking_findings(resolved, require_worktree_file=True)
        )
        findings.extend(_required_artifact_duplicate_findings(resolved))

    unique = sorted(
        set(findings),
        key=lambda item: (item.path, item.line or 0, item.rule_id),
    )
    return {
        "schema_version": 1,
        "scope": "WORKTREE_AND_TRACKED_SET",
        "status": "PASSED" if not unique else "FAILED",
        "offline": True,
        "secret_values_included": False,
        "candidate_files_scanned": scanned,
        "private_paths_present_but_excluded": sorted(private_present),
        "findings": [asdict(item) for item in unique],
    }


def _staged_paths(root: Path) -> tuple[tuple[str, ...], list[Finding]]:
    try:
        completed = subprocess.run(
            [
                "git",
                "diff",
                "--cached",
                "--name-only",
                "--diff-filter=ACMR",
                "-z",
                "--",
            ],
            cwd=root,
            check=False,
            capture_output=True,
        )
    except OSError:
        return (), [Finding("STAGED_INDEX_UNAVAILABLE", ".")]
    if completed.returncode != 0:
        return (), [Finding("STAGED_INDEX_UNAVAILABLE", ".")]
    try:
        paths = tuple(
            item.decode("utf-8", "strict").replace("\\", "/")
            for item in completed.stdout.split(b"\0")
            if item
        )
    except UnicodeDecodeError:
        return (), [Finding("UNSUPPORTED_STAGED_PATH_ENCODING", ".")]
    return tuple(sorted(set(paths))), []


def _staged_entry(root: Path, relative_path: str) -> tuple[str, str] | Finding:
    pathspec = f":(literal){relative_path}"
    try:
        completed = subprocess.run(
            ["git", "ls-files", "--stage", "-z", "--", pathspec],
            cwd=root,
            check=False,
            capture_output=True,
        )
    except OSError:
        return Finding("STAGED_INDEX_ENTRY_UNREADABLE", relative_path)
    entries = tuple(item for item in completed.stdout.split(b"\0") if item)
    if completed.returncode != 0 or len(entries) != 1:
        return Finding("STAGED_INDEX_ENTRY_UNREADABLE", relative_path)
    header, separator, staged_name = entries[0].partition(b"\t")
    fields = header.split()
    try:
        decoded_name = staged_name.decode("utf-8", "strict").replace("\\", "/")
        mode = fields[0].decode("ascii", "strict")
        object_id = fields[1].decode("ascii", "strict")
        stage = fields[2].decode("ascii", "strict")
    except (IndexError, UnicodeDecodeError):
        return Finding("STAGED_INDEX_ENTRY_UNREADABLE", relative_path)
    if (
        separator != b"\t"
        or decoded_name != relative_path
        or stage != "0"
        or re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", object_id) is None
    ):
        return Finding("STAGED_INDEX_ENTRY_UNREADABLE", relative_path)
    return mode, object_id


def _staged_blob(root: Path, object_id: str, relative_path: str) -> bytes | Finding:
    try:
        completed = subprocess.run(
            ["git", "cat-file", "blob", object_id],
            cwd=root,
            check=False,
            capture_output=True,
        )
    except OSError:
        return Finding("STAGED_BLOB_UNREADABLE", relative_path)
    if completed.returncode != 0:
        return Finding("STAGED_BLOB_UNREADABLE", relative_path)
    return completed.stdout


def scan_staged_index(root: Path) -> dict[str, object]:
    """Scan exact staged blobs so worktree rewrites cannot bypass the hook."""

    resolved = root.resolve(strict=True)
    paths, findings = _staged_paths(resolved)
    findings.extend(_required_tracking_findings(resolved, require_worktree_file=False))
    scanned = 0
    for relative_path in paths:
        parts = relative_path.split("/")
        if (
            relative_path.startswith("/")
            or "\\" in relative_path
            or any(part in {"", ".", ".."} for part in parts)
        ):
            findings.append(Finding("UNSUPPORTED_STAGED_PATH", relative_path))
            continue
        if is_private_path(relative_path):
            findings.append(Finding("PRIVATE_PATH_IS_STAGED", relative_path))
            continue
        if Path(relative_path).name in {".DS_Store", "Thumbs.db"}:
            findings.append(Finding("UNREVIEWED_STAGED_CANDIDATE", relative_path))
            continue
        entry = _staged_entry(resolved, relative_path)
        if isinstance(entry, Finding):
            findings.append(entry)
            continue
        mode, object_id = entry
        if mode not in {"100644", "100755"}:
            findings.append(Finding("UNSUPPORTED_STAGED_GIT_MODE", relative_path))
            continue
        blob = _staged_blob(resolved, object_id, relative_path)
        if isinstance(blob, Finding):
            findings.append(blob)
            continue
        scanned += 1
        findings.extend(_scan_bytes(blob, relative_path))

    unique = sorted(
        set(findings),
        key=lambda item: (item.path, item.line or 0, item.rule_id),
    )
    return {
        "schema_version": 1,
        "scope": "STAGED_INDEX",
        "status": "PASSED" if not unique else "FAILED",
        "offline": True,
        "secret_values_included": False,
        "candidate_files_scanned": scanned,
        "staged_paths_considered": len(paths),
        "private_paths_present_but_excluded": [],
        "findings": [asdict(item) for item in unique],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--json", action="store_true")
    parser.add_argument(
        "--staged",
        action="store_true",
        help="scan exact added, copied, modified, and renamed blobs from the Git index",
    )
    arguments = parser.parse_args(argv)
    report = (
        scan_staged_index(arguments.root)
        if arguments.staged
        else scan_repository(arguments.root)
    )
    if arguments.json:
        print(json.dumps(report, indent=2, sort_keys=True))
    else:
        print(report["status"])
        for finding in report["findings"]:  # type: ignore[assignment]
            print(
                f"{finding['rule_id']} {finding['path']}:{finding['line'] or '-'}"  # type: ignore[index]
            )
    return 0 if report["status"] == "PASSED" else 1


if __name__ == "__main__":
    sys.exit(main())
