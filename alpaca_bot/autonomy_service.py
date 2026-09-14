"""Windows autonomy control service with trusted production dispatch.

The module imports neither a broker nor the execution stack.  It coordinates
the durable :mod:`alpaca_bot.autonomy` state machine with the existing local
scheduler and a fixed application-owned phase runner.  Order-capable state can
no longer be advanced by dropping a self-attested JSON file into a directory.

Installing the tasks and acknowledging bootstrap are explicit, separate
operator actions.  Merely importing or running this module cannot create the
one-time acknowledgement and cannot submit, cancel, replace, or close an
order.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import ntpath
import os
import re
import secrets
import sqlite3
import stat
import subprocess
import sys
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path, PurePosixPath
from typing import Callable, Mapping, Sequence, cast

from .autonomy import (
    GITHUB_RUNTIME_AUTHORITY,
    INITIAL_CANARY_PROFILE_ID,
    LIVE_MONEY_AUTHORITY,
    PAPER_HOST,
    PAPER_CANARY_RISK_POLICY_HASH,
    POLICY_HASH,
    PRODUCTION_PAPER_RISK_PROFILE,
    AutonomyController,
    AutonomyError,
    AutonomyState,
    active_production_paper_risk_profile,
)
from .dynamic_capture_r7_pins import (
    DYNAMIC_CAPTURE_R7_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R7_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R7_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R7_REPLACEMENT_PINS,
)
from .dynamic_capture_r8_pins import (
    DYNAMIC_CAPTURE_R8_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R8_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R8_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R8_REPLACEMENT_PINS,
)
from .dynamic_capture_r9_pins import (
    DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R9_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R9_REPLACEMENT_PINS,
)
from .dynamic_capture_r10_pins import (
    DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R10_REPLACEMENT_PINS,
)
from .dynamic_capture_r11_pins import (
    DynamicCaptureR11ReplacementPin,
    DYNAMIC_CAPTURE_R11_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R11_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R11_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R11_REPLACEMENT_PINS,
    DYNAMIC_CAPTURE_R11_APPROVED_AT_UTC,
    DYNAMIC_CAPTURE_R11_REASON,
    DYNAMIC_CAPTURE_R11_SOURCE_REVISION,
)
from .dynamic_capture_r12_pins import (
    DynamicCaptureR12ReplacementPin,
    DYNAMIC_CAPTURE_R12_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R12_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R12_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R12_REPLACEMENT_PINS,
    DYNAMIC_CAPTURE_R12_APPROVED_AT_UTC,
    DYNAMIC_CAPTURE_R12_REASON,
    DYNAMIC_CAPTURE_R12_SOURCE_REVISION,
)
from .dynamic_capture_r13_pins import (
    DynamicCaptureR13ReplacementPin,
    DYNAMIC_CAPTURE_R13_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R13_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R13_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R13_REPLACEMENT_PINS,
    DYNAMIC_CAPTURE_R13_APPROVED_AT_UTC,
    DYNAMIC_CAPTURE_R13_REASON,
    DYNAMIC_CAPTURE_R13_SOURCE_REVISION,
)
from .dynamic_capture_r14_pins import (
    DynamicCaptureR14ReplacementPin,
    DYNAMIC_CAPTURE_R14_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R14_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R14_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R14_REPLACEMENT_PINS,
    DYNAMIC_CAPTURE_R14_APPROVED_AT_UTC,
    DYNAMIC_CAPTURE_R14_REASON,
    DYNAMIC_CAPTURE_R14_SOURCE_REVISION,
)

from .dynamic_capture_r15_pins import (
    DynamicCaptureR15ReplacementPin,
    DYNAMIC_CAPTURE_R15_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R15_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R15_REPLACEMENT_PINS,
    DYNAMIC_CAPTURE_R15_APPROVED_AT_UTC,
    DYNAMIC_CAPTURE_R15_REASON,
    DYNAMIC_CAPTURE_R15_SOURCE_REVISION,
)
from .dynamic_capture_r16_pins import (
    DynamicCaptureR16ReplacementPin,
    DYNAMIC_CAPTURE_R16_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R16_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R16_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R16_REPLACEMENT_PINS,
    DYNAMIC_CAPTURE_R16_APPROVED_AT_UTC,
    DYNAMIC_CAPTURE_R16_REASON,
    DYNAMIC_CAPTURE_R16_SOURCE_REVISION,
)
from .dynamic_capture_r17_pins import (
    DynamicCaptureR17ReplacementPin,
    DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R17_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R17_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R17_REPLACEMENT_PINS,
    DYNAMIC_CAPTURE_R17_APPROVED_AT_UTC,
    DYNAMIC_CAPTURE_R17_REASON,
    DYNAMIC_CAPTURE_R17_SOURCE_REVISION,
)
from .dynamic_capture_r21_pins import (
    DynamicCaptureR21ReplacementPin,
    DYNAMIC_CAPTURE_R21_ARTIFACT_BYTE_SHA256,
    DYNAMIC_CAPTURE_R21_ARTIFACT_CONTENT_SHA256,
    DYNAMIC_CAPTURE_R21_ARTIFACT_PATH,
    DYNAMIC_CAPTURE_R21_REPLACEMENT_PINS,
    DYNAMIC_CAPTURE_R21_APPROVED_AT_UTC,
    DYNAMIC_CAPTURE_R21_REASON,
    DYNAMIC_CAPTURE_R21_SOURCE_REVISION,
)
from .percent_equity_risk import paper_canary_policy, paper_standard_policy
from .path_identity import path_has_link_component
from .scheduler import JobOverlap, LocalScheduler, SESSION_WORKER_LEASE_TTL


UTC = timezone.utc
TASK_SET_ID = "AAB4_WINDOWS_AUTONOMY_V1"
TASK_PATH = "\\AlpacaAdaptivePaperV4\\"
WINDOWS_BOOTSTRAP_ROOT = Path(r"C:\ProgramData\AlpacaAdaptivePaperV4\BootstrapV1")
WINDOWS_BOOTSTRAP_LAUNCHER = (
    WINDOWS_BOOTSTRAP_ROOT / "Invoke-TrustedAutonomyBootstrap.ps1"
)
WINDOWS_BOOTSTRAP_CONTRACT = WINDOWS_BOOTSTRAP_ROOT / "runtime-contract.json"
WINDOWS_NATIVE_LAUNCHER = WINDOWS_BOOTSTRAP_ROOT / "Launch-TrustedAutonomy.cmd"
WINDOWS_TRUSTED_PYTHON_ROOT = WINDOWS_BOOTSTRAP_ROOT / "Python312V1"
WINDOWS_TRUSTED_DEPENDENCY_ROOT = WINDOWS_TRUSTED_PYTHON_ROOT / "Lib" / "site-packages"
WINDOWS_TRUSTED_SOURCE_ROOT = WINDOWS_BOOTSTRAP_ROOT / "SourceV1"
WINDOWS_TRUSTED_RUNTIME_FILE_COUNT = 35
WINDOWS_BOOTSTRAP_CONTRACT_MAX_TARGET_COUNT = 8_192
WINDOWS_BOOTSTRAP_CONTRACT_FIXED_TARGET_MINIMUM = 1
WINDOWS_TRUSTED_PYTHON = WINDOWS_TRUSTED_PYTHON_ROOT / "python.exe"
WINDOWS_TRUSTED_ENTRYPOINT = WINDOWS_BOOTSTRAP_ROOT / "VerifiedPythonEntrypoint.py"
WINDOWS_TRUSTED_SOURCE_MAP = WINDOWS_BOOTSTRAP_ROOT / "verified-source-map.json"
WINDOWS_TRUSTED_DEPENDENCY_ENTRIES = WINDOWS_BOOTSTRAP_ROOT / "dependency-entries.json"
WINDOWS_TRUSTED_IMAGE_INVENTORY = WINDOWS_BOOTSTRAP_ROOT / "python-image-inventory.json"
WINDOWS_OFFLINE_RUNTIME_MANIFEST = (
    Path(__file__).resolve().parents[1]
    / "ops/autonomy/windows-cp312-offline-runtime-manifest.json"
)
WINDOWS_RELEASE_SOURCE_MANIFEST = (
    Path(__file__).resolve().parents[1]
    / "ops/autonomy/windows-release-source-manifest.json"
)
WINDOWS_R24_RELEASE_BINDING = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260824_r24.json"
)
WINDOWS_R50_RELEASE_BINDING = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r50.json"
)
WINDOWS_R51_RELEASE_BINDING = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r51.json"
)
WINDOWS_R52_RELEASE_BINDING = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r52.json"
)
WINDOWS_R53_RELEASE_BINDING = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r53.json"
)
WINDOWS_R54_RELEASE_BINDING = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r54.json"
)
WINDOWS_R55_RELEASE_BINDING = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r55.json"
)
WINDOWS_R56_RELEASE_BINDING = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260909_r56.json"
)
WINDOWS_R57_RELEASE_BINDING = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260910_r57.json"
)
WINDOWS_R61_RELEASE_BINDING = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260914_r61.json"
)
WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256 = (
    "0af8c14dc96c99b430e69a99a095ae159a44dc846b424eb005918896bab1d9ce"
)
WINDOWS_OFFLINE_WHEEL_INVENTORY_SHA256 = (
    "86e9ca8b330d504ccded5b58bf270756a450eb89dc1f81766d6400eac2a3795c"
)
WINDOWS_OFFLINE_IMAGE_ROOT = Path(
    r"C:\ProgramData\AlpacaAdaptivePaperV4\OfflineCp312V1"
)
WINDOWS_OFFLINE_INSTALLED_MANIFEST = (
    WINDOWS_OFFLINE_IMAGE_ROOT / "trusted-manifest.json"
)
MAX_OFFLINE_IMAGE_MEMBER_BYTES = 128 * 1024 * 1024
WINDOWS_PYTHON_ISOLATED_FLAGS = ("-I", "-S", "-B")
WINDOWS_ALLOWED_ENTRY_IDS = (
    "AUTONOMY_SERVICE",
    "DYNAMIC_COHORT_CAPTURE",
    "LIVE_DASHBOARD",
)
REQUIRED_TASK_NAMES = (
    "Premarket",
    "Session",
    "SessionEnd",
    "Nightly",
    "Weekly",
    "Watchdog",
)
TASK_WRAPPERS = {
    "Premarket": "run_premarket.ps1",
    "Session": "run_session.ps1",
    "SessionEnd": "run_session_end.ps1",
    "Nightly": "run_nightly_autonomy.ps1",
    "Weekly": "run_weekly_autonomy.ps1",
    "Watchdog": "run_watchdog.ps1",
}
TASK_LOCAL_TIMES = {
    "Premarket": (7, 45),
    "Session": (8, 31),
    "SessionEnd": (15, 5),
    "Nightly": (18, 0),
    "Weekly": (18, 30),
}
PRIVATE_ACL_PRINCIPALS = (
    "CURRENT_USER",
    "SYSTEM",
    "ADMINISTRATORS",
)
PHASES = (
    "premarket",
    "session",
    "session-end",
    "nightly",
    "weekly",
    "watchdog",
)
HEARTBEAT_FRESHNESS = timedelta(minutes=15)
MAX_EVIDENCE_BYTES = 512 * 1024
EXIT_BLOCKED = 3
REPOSITORY_ROOT = Path(__file__).resolve().parents[1]
FULL_AUTONOMY_HEARTBEAT_FRESHNESS = timedelta(seconds=30)
# The hot-path verifier checks only the fixed execution trust boundary.  Cold
# immutable evidence is content-addressed when consumed and is deliberately
# excluded from this entry-authority proof; recursively walking runtime state
# caused the 2026-08-24 watchdog denial of service.
WINDOWS_JSON_QUERY_TIMEOUT_SECONDS = 60
PRIVATE_ACL_QUERY_TIMEOUT_SECONDS = 45
# Compatibility-only diagnostics retained for older status/test consumers.
# The Phase 12 verifier never performs a recursive scan or applies these bounds.
PRIVATE_ACL_SCAN_DEADLINE_SECONDS = 20
PRIVATE_ACL_MAX_ENUMERATED_ENTRIES = 0
PRIVATE_ACL_DIRECTORY_RETRY_COUNT = 0
DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY = "artifacts/research"
DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX = "basic_iex_cohort_cutoff_capture_v1_manifest-"
DYNAMIC_COHORT_CAPTURE_MANIFEST_GLOB = f"{DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX}*.json"
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260805_r5-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260812_r6-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260814_r7-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r8-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r9-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260825_r10-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r11-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment-"
    "eed2e926b3bcd2abd9e98d4fb4398e8b29f6a142fd431a7d35bdd76ea15684e3.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_BYTE_SHA256 = (
    "eed2e926b3bcd2abd9e98d4fb4398e8b29f6a142fd431a7d35bdd76ea15684e3"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_CONTENT_SHA256 = (
    "92a290ffb582efe41e3319e829a1267ffd37c8163b9b2d3e0008af4464d48f4c"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREDECESSOR = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260805_r5-7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BYTE_SHA256 = (
    "7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_CONTENT_SHA256 = (
    "a445731ea2fc0d0ff3f160e13e7fafff07c66182210d5cba08511534bcd65b97"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREDECESSOR = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260812_r6-769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREDECESSOR_BYTE_SHA256 = (
    "769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREDECESSOR_CONTENT_SHA256 = (
    "0794820647eb27f818ae3dd404336ced81917e03b90e3bf8913cb315ef7d0ea0"
)
DYNAMIC_COHORT_PARENT_MANIFEST = (
    "artifacts/research/dynamic_catalyst_watchlist_v10_manifest-"
    "890540932b53db5cae11886c67e519cb753ee6709129ba334f8ab4dbc06ff98b.json"
)
MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES = 4 * 1024 * 1024
DYNAMIC_COHORT_REQUIRED_REPLACEMENT_PATHS = frozenset(
    {
        "alpaca_bot/dashboard.py",
        "alpaca_bot/live_dashboard.py",
        "alpaca_bot/static_guard.py",
    }
)
DYNAMIC_COHORT_REQUIRED_IMPLEMENTATION_PATHS = frozenset(
    {
        "alpaca_bot/dynamic_cohort_capture.py",
        "alpaca_bot/autonomy_service.py",
        "docs/BASIC_IEX_COHORT_CUTOFF_CAPTURE_V1.md",
        "ops/autonomy/run_dynamic_cohort_capture.ps1",
        "ops/autonomy/run_premarket.ps1",
        "pyproject.toml",
        "requirements.lock",
        "requirements-ci.lock",
    }
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PATHS = frozenset(
    {"alpaca_bot/autonomy_service.py"}
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BINDINGS = {
    "alpaca_bot/dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/live_dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "pyproject.toml": "source_binding_amendment.implementation_bindings",
    "requirements-ci.lock": "source_binding_amendment.implementation_bindings",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS = {
    "alpaca_bot/live_dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "alpaca_bot/dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/static_guard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "alpaca_bot/dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "pyproject.toml": "source_binding_amendment.implementation_bindings",
    "ops/autonomy/run_dynamic_cohort_capture.ps1": (
        "source_binding_amendment.implementation_bindings"
    ),
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "alpaca_bot/dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "pyproject.toml": "source_binding_amendment.implementation_bindings",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "alpaca_bot/dynamic_cohort_capture.py": "source_binding_amendment.implementation_bindings",
    "alpaca_bot/live_dashboard.py": "source_binding_amendment.replacements_for_parent_source_bindings",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r12-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PREFIX}*.json"
)

DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r13-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r14-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PREFIX}*.json"
)

DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r15-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260909_r16-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PREFIX}*.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260910_r17-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PREFIX}*.json"
)

DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PREFIX = (
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260914_r21-"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_GLOB = (
    f"{DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PREFIX}*.json"
)

DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment-"
    "eed2e926b3bcd2abd9e98d4fb4398e8b29f6a142fd431a7d35bdd76ea15684e3.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_BYTE_SHA256 = (
    "eed2e926b3bcd2abd9e98d4fb4398e8b29f6a142fd431a7d35bdd76ea15684e3"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_CONTENT_SHA256 = (
    "92a290ffb582efe41e3319e829a1267ffd37c8163b9b2d3e0008af4464d48f4c"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREDECESSOR = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260805_r5-7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BYTE_SHA256 = (
    "7e7f4dda2d7a26a0ba7776a731b20912532a4b2cd3191793732fc75151512bf2"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_CONTENT_SHA256 = (
    "a445731ea2fc0d0ff3f160e13e7fafff07c66182210d5cba08511534bcd65b97"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREDECESSOR = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260812_r6-769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c.json"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREDECESSOR_BYTE_SHA256 = (
    "769438c3ac40bbba08017a1bc9ac65b9330c8f3bc71d78b95983b6368c06d32c"
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREDECESSOR_CONTENT_SHA256 = (
    "0794820647eb27f818ae3dd404336ced81917e03b90e3bf8913cb315ef7d0ea0"
)
DYNAMIC_COHORT_PARENT_MANIFEST = (
    "artifacts/research/dynamic_catalyst_watchlist_v10_manifest-"
    "890540932b53db5cae11886c67e519cb753ee6709129ba334f8ab4dbc06ff98b.json"
)
MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES = 4 * 1024 * 1024
DYNAMIC_COHORT_REQUIRED_REPLACEMENT_PATHS = frozenset(
    {
        "alpaca_bot/dashboard.py",
        "alpaca_bot/live_dashboard.py",
        "alpaca_bot/static_guard.py",
    }
)
DYNAMIC_COHORT_REQUIRED_IMPLEMENTATION_PATHS = frozenset(
    {
        "alpaca_bot/dynamic_cohort_capture.py",
        "alpaca_bot/autonomy_service.py",
        "docs/BASIC_IEX_COHORT_CUTOFF_CAPTURE_V1.md",
        "ops/autonomy/run_dynamic_cohort_capture.ps1",
        "ops/autonomy/run_premarket.ps1",
        "pyproject.toml",
        "requirements.lock",
        "requirements-ci.lock",
    }
)
DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PATHS = frozenset(
    {"alpaca_bot/autonomy_service.py"}
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BINDINGS = {
    "alpaca_bot/dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/live_dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "pyproject.toml": "source_binding_amendment.implementation_bindings",
    "requirements-ci.lock": "source_binding_amendment.implementation_bindings",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS = {
    "alpaca_bot/live_dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "alpaca_bot/dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "alpaca_bot/static_guard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "alpaca_bot/dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "pyproject.toml": "source_binding_amendment.implementation_bindings",
    "ops/autonomy/run_dynamic_cohort_capture.ps1": (
        "source_binding_amendment.implementation_bindings"
    ),
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "alpaca_bot/dashboard.py": (
        "source_binding_amendment.replacements_for_parent_source_bindings"
    ),
    "pyproject.toml": "source_binding_amendment.implementation_bindings",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
    "alpaca_bot/dynamic_cohort_capture.py": "source_binding_amendment.implementation_bindings",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_BINDINGS
)

DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_BINDINGS
)

DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_BINDINGS = {
    "alpaca_bot/autonomy_service.py": "source_binding_amendment.replacements",
}
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_BINDINGS
)



DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_BINDINGS
)
DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PATHS = frozenset(
    DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_BINDINGS
)
_REGISTERED_DAY_RISK_POLICIES = {
    policy.stage.value: policy.policy_sha256
    for policy in (paper_canary_policy(), paper_standard_policy())
}

_HEX_64 = re.compile(r"^[0-9a-f]{64}$")
_DYNAMIC_COHORT_CAPTURE_MANIFEST_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_MANIFEST_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_WINDOWS_SID = re.compile(r"^S-\d+(?:-\d+)+$")
_WINDOWS_TRIGGER_BOUNDARY = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:Z|[+-]\d{2}:\d{2})?$"
)
_FORBIDDEN_KEYS = ("secret", "password", "api_key", "token", "private_key")
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)

_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)
_WINDOWS_SID = re.compile(r"^S-\d+(?:-\d+)+$")
_WINDOWS_TRIGGER_BOUNDARY = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:Z|[+-]\d{2}:\d{2})?$"
)
_FORBIDDEN_KEYS = ("secret", "password", "api_key", "token", "private_key")
_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)

_DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_NAME = re.compile(
    rf"^{re.escape(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PREFIX)}"
    r"(?P<byte_sha256>[0-9a-f]{64})\.json$"
)


class AutonomyServiceError(RuntimeError):
    """A control-service operation failed closed."""


def _jsonable(value: object) -> object:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise AutonomyServiceError("timestamps must be timezone-aware")
        return value.astimezone(UTC).isoformat()
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_jsonable(item) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    raise AutonomyServiceError("unsupported value in sanitized control evidence")


def _canonical(value: object) -> str:
    return json.dumps(
        _jsonable(value), sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )


def _sha256(value: object) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _verified_repository_file(
    repository_root: Path,
    relative_path: object,
    expected_sha256: object,
    *,
    name: str,
) -> bytes:
    root = Path(repository_root)
    if path_has_link_component(root):
        raise AutonomyServiceError(f"{name} repository root is unsafe")
    try:
        resolved_root = root.resolve(strict=True)
    except OSError as exc:
        raise AutonomyServiceError(f"{name} repository root is unavailable") from exc
    if not isinstance(relative_path, str) or not isinstance(expected_sha256, str):
        raise AutonomyServiceError(f"{name} binding is invalid")
    relative = PurePosixPath(relative_path)
    if (
        relative.is_absolute()
        or not relative.parts
        or any(part in {"", ".", ".."} for part in relative.parts)
        or _HEX_64.fullmatch(expected_sha256) is None
    ):
        raise AutonomyServiceError(f"{name} binding is invalid")
    candidate = resolved_root.joinpath(*relative.parts)
    if path_has_link_component(candidate):
        raise AutonomyServiceError(f"{name} bound path is unsafe")
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(resolved_root)
        if resolved != candidate or not candidate.is_file():
            raise AutonomyServiceError(f"{name} bound path is unsafe")
        raw = candidate.read_bytes()
    except (OSError, ValueError) as exc:
        raise AutonomyServiceError(f"{name} bound file is unavailable") from exc
    if not 1 <= len(raw) <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES:
        raise AutonomyServiceError(f"{name} bound file size is invalid")
    if not secrets.compare_digest(hashlib.sha256(raw).hexdigest(), expected_sha256):
        raise AutonomyServiceError(f"{name} bound file integrity did not verify")
    return raw


def _verified_repository_file_with_r24_successor(
    repository_root: Path,
    relative_path: object,
    expected_sha256: object,
    *,
    name: str,
) -> bytes:
    """Accept old lineage bytes or the independently sealed r24 successor."""

    try:
        return _verified_repository_file(
            repository_root,
            relative_path,
            expected_sha256,
            name=name,
        )
    except AutonomyServiceError as original_error:
        if not isinstance(relative_path, str):
            raise
        try:
            from .autonomy_runtime import (
                TrustedRuntimeError,
                load_r24_current_bound_file,
            )

            trusted_body = load_r24_current_bound_file(
                repository_root=REPOSITORY_ROOT,
                relative_path=relative_path,
            )
        except (TrustedRuntimeError, OSError, ValueError):
            raise original_error from None
        return _verified_repository_file(
            repository_root,
            relative_path,
            hashlib.sha256(trusted_body).hexdigest(),
            name=f"r24-superseded {name}",
        )


def _strict_manifest_document(raw: bytes) -> Mapping[str, object]:
    def reject_duplicate_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
        document: dict[str, object] = {}
        for key, value in pairs:
            if key in document:
                raise AutonomyServiceError(
                    "dynamic cohort capture manifest contains duplicate keys"
                )
            document[key] = value
        return document

    def reject_nonfinite(value: str) -> object:
        raise AutonomyServiceError(f"dynamic cohort capture manifest contains {value}")

    try:
        document = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=reject_duplicate_pairs,
            parse_constant=reject_nonfinite,
        )
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture manifest is invalid JSON"
        ) from exc
    if not isinstance(document, Mapping):
        raise AutonomyServiceError("dynamic cohort capture manifest root is invalid")
    return document


def _discover_dynamic_cohort_capture_manifest(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture manifest directory is unsafe"
        )
    try:
        candidates = tuple(directory.glob(DYNAMIC_COHORT_CAPTURE_MANIFEST_GLOB))
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture manifest discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed manifest"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_MANIFEST_NAME.fullmatch(candidate.name)
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture manifest filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture manifest",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_amendment(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment directory is unsafe"
        )
    try:
        candidates = tuple(directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_GLOB))
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "source amendment"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_NAME.fullmatch(candidate.name)
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture source amendment",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture source successor directory is unsafe"
        )
    try:
        candidates = tuple(directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_GLOB))
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_NAME.fullmatch(candidate.name)
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r7(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r7 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r7 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r7 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_NAME.fullmatch(candidate.name)
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r7 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r7 source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r8(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r8 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r8 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r8 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_NAME.fullmatch(candidate.name)
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r8 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r8 source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r9(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r9 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r9 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r9 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_NAME.fullmatch(candidate.name)
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r9 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r9 source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r10(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r10 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r10 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r10 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r10 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r10 source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r11(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r11 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r11 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r11 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r11 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r11 source successor",
    )
    return relative_path, byte_sha256, raw



def _discover_dynamic_cohort_capture_source_successor_r12(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r12 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r12 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r12 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r12 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r12 source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r13(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r13 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r13 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r13 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r13 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r13 source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r14(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r14 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r14 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r14 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r14 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r14 source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r15(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r15 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r15 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r15 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r15 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r15 source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r16(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r16 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r16 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r16 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r16 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r16 source successor",
    )
    return relative_path, byte_sha256, raw

def _discover_dynamic_cohort_capture_source_successor_r17(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r17 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r17 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r17 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r17 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r17 source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r21(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r21 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r21 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r21 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_NAME.fullmatch(
        candidate.name
    )
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r21 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r21 source successor",
    )
    return relative_path, byte_sha256, raw


def _discover_dynamic_cohort_capture_source_successor_r5(
    repository_root: Path,
) -> tuple[str, str, bytes]:
    root = Path(repository_root)
    directory = root.joinpath(
        *PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY).parts
    )
    if path_has_link_component(directory):
        raise AutonomyServiceError(
            "dynamic cohort capture r5 source successor directory is unsafe"
        )
    try:
        candidates = tuple(
            directory.glob(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_GLOB)
        )
    except OSError as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r5 source successor discovery failed"
        ) from exc
    if len(candidates) != 1:
        raise AutonomyServiceError(
            "dynamic cohort capture requires exactly one content-addressed "
            "r5 source successor"
        )
    candidate = candidates[0]
    match = _DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_NAME.fullmatch(candidate.name)
    if match is None:
        raise AutonomyServiceError(
            "dynamic cohort capture r5 source successor filename is invalid"
        )
    byte_sha256 = match.group("byte_sha256")
    relative_path = (
        PurePosixPath(DYNAMIC_COHORT_CAPTURE_MANIFEST_DIRECTORY) / candidate.name
    ).as_posix()
    raw = _verified_repository_file(
        root,
        relative_path,
        byte_sha256,
        name="dynamic cohort capture r5 source successor",
    )
    return relative_path, byte_sha256, raw


def _verify_dynamic_cohort_capture_source_amendment(
    repository_root: Path,
    *,
    predecessor_path: str,
    predecessor_byte_sha256: str,
    predecessor_specification_sha256: str,
    implementation_bindings: list[object],
) -> Mapping[str, object]:
    """Apply one exact infrastructure-only binding over the frozen capture."""

    amendment_path, amendment_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_source_amendment(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment structure is invalid"
        )
    excluded_paths = private.get("excluded_paths")
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    if (
        document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v1"
        or document.get("manifest_id")
        != "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-amendment-20260724-r1"
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_REPAIR"
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or integrity.get("content_address") != f"sha256:{claimed}"
        or predecessor.get("path") != predecessor_path
        or predecessor.get("manifest_byte_sha256") != predecessor_byte_sha256
        or predecessor.get("specification_sha256") != predecessor_specification_sha256
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("capture_parameters_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("cohort_symbols_changed") is not False
        or authority.get("data_feed_changed") is not False
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("individual_stock_paper_orders") != "DISABLED"
        or authority.get("broker_clients") != 0
        or authority.get("order_intents") != 0
        or authority.get("client_order_ids") != 0
        or authority.get("submissions") != 0
        or authority.get("cancellations") != 0
        or authority.get("replacements") != 0
        or authority.get("position_mutations") != 0
        or authority.get("automatic_promotion") is not False
        or authority.get("live_money") != "STRUCTURALLY_FORBIDDEN"
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
        or not isinstance(excluded_paths, list)
        or any(not isinstance(path, str) for path in excluded_paths)
        or set(excluded_paths) != {".env", "x application.txt"}
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment integrity did not verify"
        )

    parent_bindings: dict[str, Mapping[str, object]] = {}
    for row in implementation_bindings:
        if (
            not isinstance(row, Mapping)
            or not isinstance(row.get("path"), str)
            or row["path"] in parent_bindings
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture implementation binding is invalid"
            )
        parent_bindings[cast(str, row["path"])] = row

    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture source amendment row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        parent_binding = (
            parent_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PATHS
            or row.get("binding_group")
            != "source_binding_amendment.implementation_bindings"
            or not isinstance(parent_binding, Mapping)
            or parent_binding.get("sha256") != prior_sha256
            or _HEX_64.fullmatch(str(prior_sha256)) is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "INFRASTRUCTURE_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture source amendment row is invalid"
            )
        observed[relative_path] = row
    if set(observed) != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PATHS:
        raise AutonomyServiceError(
            "dynamic cohort capture source amendment replacement set is invalid"
        )
    return {
        "path": amendment_path,
        "manifest_byte_sha256": amendment_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
    }


def _verify_dynamic_cohort_capture_source_successor_r5(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str],
) -> Mapping[str, object]:
    """Verify the exact operator-reviewed successor over the sealed r1 head."""

    successor_path, successor_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_source_successor_r5(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    immutable_predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    private = document.get("private_material")
    audit_mapping = document.get("percentage_risk_audit_mapping")
    replacements = document.get("replacements")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(immutable_predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(audit_mapping, Mapping)
        or not isinstance(replacements, list)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture source successor structure is invalid"
        )
    excluded_paths = private.get("excluded_paths")
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture source successor is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    if (
        successor_path != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREDECESSOR
        or successor_byte_sha256
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BYTE_SHA256
        or claimed != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_CONTENT_SHA256
        or document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v5"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260805-r5"
        )
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_DASHBOARD_SINGLE_INSTANCE_RECOVERY"
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or integrity.get("content_address") != f"sha256:{claimed}"
        or immutable_predecessor.get("path")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR
        or immutable_predecessor.get("manifest_byte_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_BYTE_SHA256
        or immutable_predecessor.get("content_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_CONTENT_SHA256
        or predecessor.get("path")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR
        or predecessor.get("manifest_byte_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_BYTE_SHA256
        or predecessor.get("content_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_AMENDMENT_PREDECESSOR_CONTENT_SHA256
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("capture_parameters_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("cohort_symbols_changed") is not False
        or authority.get("data_feed_changed") is not False
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("individual_stock_paper_orders") != "DISABLED"
        or authority.get("broker_clients") != 0
        or authority.get("order_intents") != 0
        or authority.get("client_order_ids") != 0
        or authority.get("submissions") != 0
        or authority.get("cancellations") != 0
        or authority.get("replacements") != 0
        or authority.get("position_mutations") != 0
        or authority.get("automatic_promotion") is not False
        or authority.get("live_money") != "STRUCTURALLY_FORBIDDEN"
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
        or not isinstance(excluded_paths, list)
        or any(not isinstance(path, str) for path in excluded_paths)
        or set(excluded_paths) != {".env", "x application.txt"}
        or audit_mapping.get("retained_audit_path")
        != "artifacts/audits/percentage_equity_risk_audit.json"
        or audit_mapping.get("retained_snapshot_sha256")
        != "6eb3611cdbf1de70f126484e00a20a3358bc2de20f2f8c80c5d1ea359470084e"
        or audit_mapping.get("current_source_sha256_at_review")
        != "05cf5c02b81ad9fcdbc612e3ae0f2997f0f958a04f1fdef9b74a99d80b3c22e4"
        or audit_mapping.get("hash_matches_retained_snapshot") is not False
        or audit_mapping.get(
            "separate_successor_required_for_current_source_attestation"
        )
        is not True
        or audit_mapping.get("retained_audit_rewritten") is not False
        or audit_mapping.get("current_source_attestation")
        != "NOT_CLAIMED_BY_THIS_AMENDMENT"
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture source successor integrity did not verify"
        )

    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture source successor row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        predecessor_binding = (
            effective_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        expected_group = (
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BINDINGS.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PATHS
            or row.get("binding_group") != expected_group
            or predecessor_binding is None
            or predecessor_binding[0] != expected_group
            or predecessor_binding[1] != prior_sha256
            or _HEX_64.fullmatch(str(prior_sha256)) is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture source successor row is invalid"
            )
        if relative_path not in downstream_replacement_paths:
            body = _verified_repository_file(
                repository_root,
                relative_path,
                effective_sha256,
                name="dynamic cohort capture successor implementation",
            )
            if len(body) != effective_length:
                raise AutonomyServiceError(
                    "dynamic cohort capture successor implementation length is invalid"
                )
        observed[relative_path] = row
    if set(observed) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PATHS:
        raise AutonomyServiceError(
            "dynamic cohort capture source successor replacement set is invalid"
        )
    return {
        "path": successor_path,
        "manifest_byte_sha256": successor_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
        "carried": {
            key: document[key]
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        },
    }


def _verify_dynamic_cohort_capture_source_successor(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> Mapping[str, object]:
    """Verify the additive r6 binding over the immutable r5 successor."""

    successor_path, successor_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_source_successor(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    immutable_predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    private = document.get("private_material")
    audit_mapping = document.get("percentage_risk_audit_mapping")
    replacements = document.get("replacements")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(immutable_predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(audit_mapping, Mapping)
        or not isinstance(replacements, list)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r6 source successor structure is invalid"
        )
    excluded_paths = private.get("excluded_paths")
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r6 source successor is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    if (
        document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v6"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260812-r6"
        )
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approved_at_utc") != "2026-08-12T14:16:31Z"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_FIX"
        or document.get("reason")
        != (
            "BIND_SAFE_BRAIN_PROJECTION_AND_PRIVATE_ACL_VERIFIER_"
            "PERFORMANCE_WITH_ALL_EXISTING_CHECKS_PRESERVED"
        )
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or integrity.get("content_address") != f"sha256:{claimed}"
        or immutable_predecessor.get("path")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREDECESSOR
        or immutable_predecessor.get("manifest_byte_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BYTE_SHA256
        or immutable_predecessor.get("content_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_CONTENT_SHA256
        or predecessor.get("path")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_PREDECESSOR
        or predecessor.get("manifest_byte_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_BYTE_SHA256
        or predecessor.get("content_sha256")
        != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R5_CONTENT_SHA256
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("capture_parameters_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("cohort_symbols_changed") is not False
        or authority.get("data_feed_changed") is not False
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("individual_stock_paper_orders") != "DISABLED"
        or authority.get("broker_clients") != 0
        or authority.get("order_intents") != 0
        or authority.get("client_order_ids") != 0
        or authority.get("submissions") != 0
        or authority.get("cancellations") != 0
        or authority.get("replacements") != 0
        or authority.get("position_mutations") != 0
        or authority.get("automatic_promotion") is not False
        or authority.get("live_money") != "STRUCTURALLY_FORBIDDEN"
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
        or not isinstance(excluded_paths, list)
        or any(not isinstance(path, str) for path in excluded_paths)
        or set(excluded_paths) != {".env", "x application.txt"}
        or audit_mapping.get("retained_audit_path")
        != "artifacts/audits/percentage_equity_risk_audit.json"
        or audit_mapping.get("retained_snapshot_sha256")
        != "6eb3611cdbf1de70f126484e00a20a3358bc2de20f2f8c80c5d1ea359470084e"
        or audit_mapping.get("current_source_sha256_at_review")
        != "05cf5c02b81ad9fcdbc612e3ae0f2997f0f958a04f1fdef9b74a99d80b3c22e4"
        or audit_mapping.get("hash_matches_retained_snapshot") is not False
        or audit_mapping.get(
            "separate_successor_required_for_current_source_attestation"
        )
        is not True
        or audit_mapping.get("retained_audit_rewritten") is not False
        or audit_mapping.get("current_source_attestation")
        != "NOT_CLAIMED_BY_THIS_AMENDMENT"
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r6 source successor integrity did not verify"
        )

    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture r6 source successor row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        predecessor_binding = (
            effective_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        expected_group = (
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_BINDINGS.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PATHS
            or row.get("binding_group") != expected_group
            or predecessor_binding is None
            or predecessor_binding[0] != expected_group
            or predecessor_binding[1] != prior_sha256
            or _HEX_64.fullmatch(str(prior_sha256)) is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture r6 source successor row is invalid"
            )
        if relative_path not in downstream_replacement_paths:
            body = _verified_repository_file_with_r24_successor(
                repository_root,
                relative_path,
                effective_sha256,
                name="dynamic cohort capture r6 successor implementation",
            )
            if (
                secrets.compare_digest(
                    hashlib.sha256(body).hexdigest(), str(effective_sha256)
                )
                and len(body) != effective_length
            ):
                raise AutonomyServiceError(
                    "dynamic cohort capture r6 successor implementation length "
                    "is invalid"
                )
        observed[relative_path] = row
    if set(observed) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PATHS:
        raise AutonomyServiceError(
            "dynamic cohort capture r6 source successor replacement set is invalid"
        )
    return {
        "path": successor_path,
        "manifest_byte_sha256": successor_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
        "carried": {
            key: document[key]
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        },
    }


def _verify_dynamic_cohort_capture_source_successor_r7(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str],
) -> Mapping[str, object]:
    """Verify the narrow r7 source binding over the immutable r6 head."""

    successor_path, successor_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_source_successor_r7(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    immutable_predecessor = document.get("immutable_predecessor")
    source_revision = document.get("source_revision")
    replacements = document.get("replacements")
    predecessor_carried = predecessor.get("carried")
    if (
        set(document)
        != {
            "approval_origin",
            "approved_at_utc",
            "authority",
            "immutable_predecessor",
            "integrity",
            "known_limitations",
            "manifest_id",
            "percentage_risk_audit_mapping",
            "private_material",
            "reason",
            "replacements",
            "schema_version",
            "source_revision",
            "status",
        }
        or not isinstance(integrity, Mapping)
        or not isinstance(immutable_predecessor, Mapping)
        or not isinstance(source_revision, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(predecessor_carried, Mapping)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r7 source successor structure is invalid"
        )
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r7 source successor is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    expected_predecessor = {
        "path": DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREDECESSOR,
        "manifest_byte_sha256": (
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREDECESSOR_BYTE_SHA256
        ),
        "content_sha256": (
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PREDECESSOR_CONTENT_SHA256
        ),
    }
    if (
        successor_path != DYNAMIC_CAPTURE_R7_ARTIFACT_PATH
        or successor_byte_sha256 != DYNAMIC_CAPTURE_R7_ARTIFACT_BYTE_SHA256
        or claimed != DYNAMIC_CAPTURE_R7_ARTIFACT_CONTENT_SHA256
        or document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v7"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260814-r7"
        )
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approved_at_utc") != "2026-08-14T18:08:56Z"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_FIX"
        or document.get("reason")
        != (
            "BIND_BOUNDED_PRIVATE_ACL_VERIFICATION_AND_TRUTHFUL_CONTROLLER_"
            "REASON_PROJECTION_WITH_ALL_EXISTING_CHECKS_PRESERVED"
        )
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "canonicalization": (
                "UTF-8 JSON sorted keys separators comma and colon ensure_ascii "
                "false allow_nan false"
            ),
            "content_address": f"sha256:{claimed}",
            "content_sha256": claimed,
            "scope": "canonical_json_excluding_top_level_integrity",
        }
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or dict(immutable_predecessor) != expected_predecessor
        or {
            "path": predecessor.get("path"),
            "manifest_byte_sha256": predecessor.get("manifest_byte_sha256"),
            "content_sha256": predecessor.get("content_sha256"),
        }
        != expected_predecessor
        or {
            key: document.get(key)
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        }
        != dict(predecessor_carried)
        or dict(source_revision)
        != {
            "baseline_commit": "d232c63dc418313b60f4d15d0a805c220bd96d46",
            "baseline_tree": "6f984eff31d73fd6b221dce6d962c562f237991e",
            "branch": "main",
            "revision_identity": "BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET",
            "workflow": "HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE",
        }
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r7 source successor integrity did not verify"
        )

    pinned_rows = {pin.path: pin for pin in DYNAMIC_CAPTURE_R7_REPLACEMENT_PINS}
    if (
        len(pinned_rows) != len(DYNAMIC_CAPTURE_R7_REPLACEMENT_PINS)
        or set(pinned_rows) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PATHS
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r7 external source pins are invalid"
        )
    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture r7 source successor row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        predecessor_binding = (
            effective_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        expected_group = (
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_BINDINGS.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        pin = pinned_rows.get(relative_path) if isinstance(relative_path, str) else None
        expected_row = (
            {
                "binding_group": pin.binding_group,
                "effective_length_bytes": pin.effective_length_bytes,
                "effective_sha256": pin.effective_sha256,
                "path": pin.path,
                "prior_sha256": pin.prior_sha256,
                "scope": pin.scope,
            }
            if pin is not None
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PATHS
            or expected_row is None
            or dict(row) != expected_row
            or row.get("binding_group") != expected_group
            or predecessor_binding is None
            or predecessor_binding[0] != expected_group
            or predecessor_binding[1] != prior_sha256
            or pin is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture r7 source successor row is invalid"
            )
        if relative_path not in downstream_replacement_paths:
            body = _verified_repository_file(
                repository_root,
                relative_path,
                effective_sha256,
                name="dynamic cohort capture r7 successor implementation",
            )
            if len(body) != effective_length:
                raise AutonomyServiceError(
                    "dynamic cohort capture r7 successor implementation length "
                    "is invalid"
                )
        observed[relative_path] = row
    if set(observed) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PATHS:
        raise AutonomyServiceError(
            "dynamic cohort capture r7 source successor replacement set is invalid"
        )
    return {
        "path": successor_path,
        "manifest_byte_sha256": successor_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
        "carried": {
            key: document[key]
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        },
    }


def _verify_dynamic_cohort_capture_source_successor_r8(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str],
) -> Mapping[str, object]:
    """Verify the exact immutable r8 binding over r7 before r9 and r10."""

    successor_path, successor_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_source_successor_r8(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    immutable_predecessor = document.get("immutable_predecessor")
    source_revision = document.get("source_revision")
    replacements = document.get("replacements")
    predecessor_carried = predecessor.get("carried")
    if (
        set(document)
        != {
            "approval_origin",
            "approved_at_utc",
            "authority",
            "immutable_predecessor",
            "integrity",
            "known_limitations",
            "manifest_id",
            "percentage_risk_audit_mapping",
            "private_material",
            "reason",
            "replacements",
            "schema_version",
            "source_revision",
            "status",
        }
        or not isinstance(integrity, Mapping)
        or not isinstance(immutable_predecessor, Mapping)
        or not isinstance(source_revision, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(predecessor_carried, Mapping)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r8 source successor structure is invalid"
        )
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r8 source successor is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    expected_predecessor = {
        "path": DYNAMIC_CAPTURE_R7_ARTIFACT_PATH,
        "manifest_byte_sha256": DYNAMIC_CAPTURE_R7_ARTIFACT_BYTE_SHA256,
        "content_sha256": DYNAMIC_CAPTURE_R7_ARTIFACT_CONTENT_SHA256,
    }
    if (
        successor_path != DYNAMIC_CAPTURE_R8_ARTIFACT_PATH
        or successor_byte_sha256 != DYNAMIC_CAPTURE_R8_ARTIFACT_BYTE_SHA256
        or claimed != DYNAMIC_CAPTURE_R8_ARTIFACT_CONTENT_SHA256
        or document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v8"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260824-r8"
        )
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approved_at_utc") != "2026-08-24T23:20:00Z"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PHASE_12_RUNTIME_RELIABILITY"
        or document.get("reason")
        != (
            "BIND_PHASE_12_TOOLCHAIN_CONFIGURATION_WITH_ALL_EXISTING_"
            "STRATEGY_RISK_CAPTURE_AND_AUTHORITY_LIMITS_PRESERVED"
        )
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "canonicalization": (
                "UTF-8 JSON sorted keys separators comma and colon ensure_ascii "
                "false allow_nan false"
            ),
            "content_address": f"sha256:{claimed}",
            "content_sha256": claimed,
            "scope": "canonical_json_excluding_top_level_integrity",
        }
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or dict(immutable_predecessor) != expected_predecessor
        or {
            "path": predecessor.get("path"),
            "manifest_byte_sha256": predecessor.get("manifest_byte_sha256"),
            "content_sha256": predecessor.get("content_sha256"),
        }
        != expected_predecessor
        or {
            key: document.get(key)
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        }
        != dict(predecessor_carried)
        or dict(source_revision)
        != {
            "baseline_commit": "2f0ae0cfdac4e1431f18d393c18679109cbad99b",
            "baseline_tree": "0442c2244e064a1ebc0ef0a69f2b8b79e147797a",
            "branch": "main",
            "revision_identity": "BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET",
            "workflow": "HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE",
        }
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r8 source successor integrity did not verify"
        )

    pinned_rows = {pin.path: pin for pin in DYNAMIC_CAPTURE_R8_REPLACEMENT_PINS}
    if (
        len(pinned_rows) != len(DYNAMIC_CAPTURE_R8_REPLACEMENT_PINS)
        or set(pinned_rows) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PATHS
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r8 external source pins are invalid"
        )
    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture r8 source successor row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        predecessor_binding = (
            effective_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        expected_group = (
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_BINDINGS.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        pin = pinned_rows.get(relative_path) if isinstance(relative_path, str) else None
        expected_row = (
            {
                "binding_group": pin.binding_group,
                "effective_length_bytes": pin.effective_length_bytes,
                "effective_sha256": pin.effective_sha256,
                "path": pin.path,
                "prior_sha256": pin.prior_sha256,
                "scope": pin.scope,
            }
            if pin is not None
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PATHS
            or expected_row is None
            or dict(row) != expected_row
            or row.get("binding_group") != expected_group
            or predecessor_binding is None
            or predecessor_binding[0] != expected_group
            or predecessor_binding[1] != prior_sha256
            or _HEX_64.fullmatch(str(prior_sha256)) is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture r8 source successor row is invalid"
            )
        if relative_path not in downstream_replacement_paths:
            body = _verified_repository_file(
                repository_root,
                relative_path,
                effective_sha256,
                name="dynamic cohort capture r8 successor implementation",
            )
            if len(body) != effective_length:
                raise AutonomyServiceError(
                    "dynamic cohort capture r8 successor implementation length is invalid"
                )
        observed[relative_path] = row
    if set(observed) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PATHS:
        raise AutonomyServiceError(
            "dynamic cohort capture r8 source successor replacement set is invalid"
        )
    return {
        "path": successor_path,
        "manifest_byte_sha256": successor_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
        "carried": {
            key: document[key]
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        },
    }


def _verify_dynamic_cohort_capture_source_successor_r9(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str],
) -> Mapping[str, object]:
    """Verify the exact r9 service binding over immutable r8 before r10."""

    successor_path, successor_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_source_successor_r9(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    immutable_predecessor = document.get("immutable_predecessor")
    source_revision = document.get("source_revision")
    replacements = document.get("replacements")
    predecessor_carried = predecessor.get("carried")
    if (
        set(document)
        != {
            "approval_origin",
            "approved_at_utc",
            "authority",
            "immutable_predecessor",
            "integrity",
            "known_limitations",
            "manifest_id",
            "percentage_risk_audit_mapping",
            "private_material",
            "reason",
            "replacements",
            "schema_version",
            "source_revision",
            "status",
        }
        or not isinstance(integrity, Mapping)
        or not isinstance(immutable_predecessor, Mapping)
        or not isinstance(source_revision, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(predecessor_carried, Mapping)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r9 source successor structure is invalid"
        )
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r9 source successor is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    expected_predecessor = {
        "path": DYNAMIC_CAPTURE_R8_ARTIFACT_PATH,
        "manifest_byte_sha256": DYNAMIC_CAPTURE_R8_ARTIFACT_BYTE_SHA256,
        "content_sha256": DYNAMIC_CAPTURE_R8_ARTIFACT_CONTENT_SHA256,
    }
    if (
        successor_path != DYNAMIC_CAPTURE_R9_ARTIFACT_PATH
        or successor_byte_sha256 != DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256
        or claimed != DYNAMIC_CAPTURE_R9_ARTIFACT_CONTENT_SHA256
        or document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v9"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260824-r9"
        )
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approved_at_utc") != "2026-08-25T04:15:00Z"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PHASE_12_RUNTIME_RELIABILITY"
        or document.get("reason")
        != (
            "BIND_PHASE_12_WINDOWS_R8_ACL_HARDENING_WITH_ALL_EXISTING_"
            "STRATEGY_RISK_CAPTURE_AND_AUTHORITY_LIMITS_PRESERVED"
        )
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "canonicalization": (
                "UTF-8 JSON sorted keys separators comma and colon ensure_ascii "
                "false allow_nan false"
            ),
            "content_address": f"sha256:{claimed}",
            "content_sha256": claimed,
            "scope": "canonical_json_excluding_top_level_integrity",
        }
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or dict(immutable_predecessor) != expected_predecessor
        or {
            "path": predecessor.get("path"),
            "manifest_byte_sha256": predecessor.get("manifest_byte_sha256"),
            "content_sha256": predecessor.get("content_sha256"),
        }
        != expected_predecessor
        or {
            key: document.get(key)
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        }
        != dict(predecessor_carried)
        or dict(source_revision)
        != {
            "baseline_commit": "2f0ae0cfdac4e1431f18d393c18679109cbad99b",
            "baseline_tree": "0442c2244e064a1ebc0ef0a69f2b8b79e147797a",
            "branch": "main",
            "revision_identity": "BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET",
            "workflow": "HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE",
        }
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r9 source successor integrity did not verify"
        )

    pinned_rows = {pin.path: pin for pin in DYNAMIC_CAPTURE_R9_REPLACEMENT_PINS}
    if (
        len(pinned_rows) != len(DYNAMIC_CAPTURE_R9_REPLACEMENT_PINS)
        or set(pinned_rows) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PATHS
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r9 external source pins are invalid"
        )
    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture r9 source successor row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        predecessor_binding = (
            effective_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        expected_group = (
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_BINDINGS.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        pin = pinned_rows.get(relative_path) if isinstance(relative_path, str) else None
        expected_row = (
            {
                "binding_group": pin.binding_group,
                "effective_length_bytes": pin.effective_length_bytes,
                "effective_sha256": pin.effective_sha256,
                "path": pin.path,
                "prior_sha256": pin.prior_sha256,
                "scope": pin.scope,
            }
            if pin is not None
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PATHS
            or expected_row is None
            or dict(row) != expected_row
            or row.get("binding_group") != expected_group
            or predecessor_binding is None
            or predecessor_binding[0] != expected_group
            or predecessor_binding[1] != prior_sha256
            or _HEX_64.fullmatch(str(prior_sha256)) is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture r9 source successor row is invalid"
            )
        if relative_path not in downstream_replacement_paths:
            body = _verified_repository_file(
                repository_root,
                relative_path,
                effective_sha256,
                name="dynamic cohort capture r9 successor implementation",
            )
            if len(body) != effective_length:
                raise AutonomyServiceError(
                    "dynamic cohort capture r9 successor implementation length is invalid"
                )
        observed[relative_path] = row
    if set(observed) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PATHS:
        raise AutonomyServiceError(
            "dynamic cohort capture r9 source successor replacement set is invalid"
        )
    return {
        "path": successor_path,
        "manifest_byte_sha256": successor_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
        "carried": {
            key: document[key]
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        },
    }


def _verify_dynamic_cohort_capture_source_successor_r10(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> Mapping[str, object]:
    """Verify the exact r10 service/dashboard binding over immutable r9."""

    successor_path, successor_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_source_successor_r10(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    immutable_predecessor = document.get("immutable_predecessor")
    source_revision = document.get("source_revision")
    replacements = document.get("replacements")
    predecessor_carried = predecessor.get("carried")
    if (
        set(document)
        != {
            "approval_origin",
            "approved_at_utc",
            "authority",
            "immutable_predecessor",
            "integrity",
            "known_limitations",
            "manifest_id",
            "percentage_risk_audit_mapping",
            "private_material",
            "reason",
            "replacements",
            "schema_version",
            "source_revision",
            "status",
        }
        or not isinstance(integrity, Mapping)
        or not isinstance(immutable_predecessor, Mapping)
        or not isinstance(source_revision, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(predecessor_carried, Mapping)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r10 source successor structure is invalid"
        )
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture r10 source successor is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    expected_predecessor = {
        "path": DYNAMIC_CAPTURE_R9_ARTIFACT_PATH,
        "manifest_byte_sha256": DYNAMIC_CAPTURE_R9_ARTIFACT_BYTE_SHA256,
        "content_sha256": DYNAMIC_CAPTURE_R9_ARTIFACT_CONTENT_SHA256,
    }
    if (
        successor_path != DYNAMIC_CAPTURE_R10_ARTIFACT_PATH
        or successor_byte_sha256 != DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256
        or claimed != DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256
        or document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v10"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            "amendment-20260825-r10"
        )
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approved_at_utc") != "2026-08-25T14:24:21Z"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PHASE_12_RUNTIME_RELIABILITY"
        or document.get("reason")
        != (
            "BIND_PHASE_12_DASHBOARD_HTTP_REPAIR_WITH_ALL_EXISTING_"
            "STRATEGY_RISK_CAPTURE_AND_AUTHORITY_LIMITS_PRESERVED"
        )
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "canonicalization": (
                "UTF-8 JSON sorted keys separators comma and colon ensure_ascii "
                "false allow_nan false"
            ),
            "content_address": f"sha256:{claimed}",
            "content_sha256": claimed,
            "scope": "canonical_json_excluding_top_level_integrity",
        }
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or dict(immutable_predecessor) != expected_predecessor
        or {
            "path": predecessor.get("path"),
            "manifest_byte_sha256": predecessor.get("manifest_byte_sha256"),
            "content_sha256": predecessor.get("content_sha256"),
        }
        != expected_predecessor
        or {
            key: document.get(key)
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        }
        != dict(predecessor_carried)
        or dict(source_revision)
        != {
            "baseline_commit": "2f0ae0cfdac4e1431f18d393c18679109cbad99b",
            "baseline_tree": "0442c2244e064a1ebc0ef0a69f2b8b79e147797a",
            "branch": "main",
            "revision_identity": "BASELINE_COMMIT_PLUS_BOUND_SUCCESSOR_HASH_SET",
            "workflow": "HUMAN_REVIEWED_SOURCE_BINDING_MINI_PHASE",
        }
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r10 source successor integrity did not verify"
        )

    pinned_rows = {pin.path: pin for pin in DYNAMIC_CAPTURE_R10_REPLACEMENT_PINS}
    if (
        len(pinned_rows) != len(DYNAMIC_CAPTURE_R10_REPLACEMENT_PINS)
        or set(pinned_rows) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PATHS
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture r10 external source pins are invalid"
        )
    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture r10 source successor row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        predecessor_binding = (
            effective_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        expected_group = (
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_BINDINGS.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        pin = pinned_rows.get(relative_path) if isinstance(relative_path, str) else None
        expected_row = (
            {
                "binding_group": pin.binding_group,
                "effective_length_bytes": pin.effective_length_bytes,
                "effective_sha256": pin.effective_sha256,
                "path": pin.path,
                "prior_sha256": pin.prior_sha256,
                "scope": pin.scope,
            }
            if pin is not None
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PATHS
            or expected_row is None
            or dict(row) != expected_row
            or row.get("binding_group") != expected_group
            or predecessor_binding is None
            or predecessor_binding[0] != expected_group
            or predecessor_binding[1] != prior_sha256
            or _HEX_64.fullmatch(str(prior_sha256)) is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture r10 source successor row is invalid"
            )
        if relative_path not in downstream_replacement_paths:
            body = _verified_repository_file_with_r24_successor(
                repository_root,
                relative_path,
                effective_sha256,
                name="dynamic cohort capture r10 successor implementation",
            )
            if secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ) and len(body) != effective_length:
                raise AutonomyServiceError(
                    "dynamic cohort capture r10 successor implementation length is invalid"
                )
        observed[relative_path] = row
    if set(observed) != DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PATHS:
        raise AutonomyServiceError(
            "dynamic cohort capture r10 source successor replacement set is invalid"
        )
    return {
        "path": successor_path,
        "manifest_byte_sha256": successor_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
        "carried": {
            key: document[key]
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        },
    }


def _verify_dynamic_cohort_capture_pinned_successor(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    revision: str,
    discover: Callable[[Path], tuple[str, str, bytes]],
    artifact_path: str,
    artifact_byte_sha256: str,
    artifact_content_sha256: str,
    approved_at_utc: str,
    reason: str,
    source_revision_pin: Mapping[str, object],
    replacement_pins: tuple[
        DynamicCaptureR11ReplacementPin
        | DynamicCaptureR12ReplacementPin
        | DynamicCaptureR13ReplacementPin
        | DynamicCaptureR14ReplacementPin
        | DynamicCaptureR15ReplacementPin
        | DynamicCaptureR16ReplacementPin
        | DynamicCaptureR17ReplacementPin
        | DynamicCaptureR21ReplacementPin,
        ...,
    ],
    binding_groups: Mapping[str, str],
    expected_predecessor: Mapping[str, object],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> dict[str, object]:
    """Shared exact externally-pinned r11/r12 verifier; no policy fallback."""
    successor_path, successor_byte_sha256, raw = (
        discover(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    immutable_predecessor = document.get("immutable_predecessor")
    source_revision = document.get("source_revision")
    replacements = document.get("replacements")
    predecessor_carried = predecessor.get("carried")
    if (
        set(document)
        != {
            "approval_origin",
            "approved_at_utc",
            "authority",
            "immutable_predecessor",
            "integrity",
            "known_limitations",
            "manifest_id",
            "percentage_risk_audit_mapping",
            "private_material",
            "reason",
            "replacements",
            "schema_version",
            "source_revision",
            "status",
        }
        or not isinstance(integrity, Mapping)
        or not isinstance(immutable_predecessor, Mapping)
        or not isinstance(source_revision, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(predecessor_carried, Mapping)
    ):
        raise AutonomyServiceError(
            f"dynamic cohort capture {revision} source successor structure is invalid"
        )
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            f"dynamic cohort capture {revision} source successor is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("content_sha256", ""))
    release_date = {"r16": "20260909", "r17": "20260910", "r21": "20260914"}.get(revision, "20260908")
    approval_origin = (
        "HUMAN_AUTHORIZED_STARTUP_ONLY_RECOVERY_20260914"
        if revision == "r21"
        else "HUMAN_AUTHORIZED_RENDER_STARTUP_REPAIR_20260910"
        if revision == "r17"
        else "HUMAN_AUTHORIZED_RENDER_SHUTDOWN_RECOVERY_20260909"
        if revision == "r16"
        else "HUMAN_AUTHORIZED_PHASE_13_RELIABILITY_SCANNER"
    )

    if (
        successor_path != artifact_path
        or successor_byte_sha256 != artifact_byte_sha256
        or claimed != artifact_content_sha256
        or document.get("schema_version")
        != f"basic-iex-cohort-cutoff-capture-source-amendment-v{revision[1:]}"
        or document.get("manifest_id")
        != (
            "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-"
            f"amendment-{release_date}-{revision}"
        )
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or document.get("approved_at_utc") != approved_at_utc
        or document.get("approval_origin")
        != approval_origin
        or document.get("reason") != reason
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "canonicalization": (
                "UTF-8 JSON sorted keys separators comma and colon ensure_ascii "
                "false allow_nan false"
            ),
            "content_address": f"sha256:{claimed}",
            "content_sha256": claimed,
            "scope": "canonical_json_excluding_top_level_integrity",
        }
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or dict(immutable_predecessor) != expected_predecessor
        or {
            "path": predecessor.get("path"),
            "manifest_byte_sha256": predecessor.get("manifest_byte_sha256"),
            "content_sha256": predecessor.get("content_sha256"),
        }
        != expected_predecessor
        or {
            key: document.get(key)
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        }
        != dict(predecessor_carried)
        or dict(source_revision) != source_revision_pin
    ):
        raise AutonomyServiceError(
            f"dynamic cohort capture {revision} source successor integrity did not verify"
        )

    pinned_rows = {pin.path: pin for pin in replacement_pins}
    if (
        len(pinned_rows) != len(replacement_pins)
        or set(pinned_rows) != frozenset(binding_groups)
    ):
        raise AutonomyServiceError(
            f"dynamic cohort capture {revision} external source pins are invalid"
        )
    observed: dict[str, Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                f"dynamic cohort capture {revision} source successor row is invalid"
            )
        relative_path = row.get("path")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        predecessor_binding = (
            effective_bindings.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        expected_group = (
            binding_groups.get(relative_path)
            if isinstance(relative_path, str)
            else None
        )
        pin = pinned_rows.get(relative_path) if isinstance(relative_path, str) else None
        expected_row = (
            {
                "binding_group": pin.binding_group,
                "effective_length_bytes": pin.effective_length_bytes,
                "effective_sha256": pin.effective_sha256,
                "path": pin.path,
                "prior_sha256": pin.prior_sha256,
                "scope": pin.scope,
            }
            if pin is not None
            else None
        )
        if (
            not isinstance(relative_path, str)
            or relative_path in observed
            or relative_path not in frozenset(binding_groups)
            or expected_row is None
            or dict(row) != expected_row
            or row.get("binding_group") != expected_group
            or predecessor_binding is None
            or predecessor_binding[0] != expected_group
            or predecessor_binding[1] != prior_sha256
            or _HEX_64.fullmatch(str(prior_sha256)) is None
            or _HEX_64.fullmatch(str(effective_sha256)) is None
            or secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_DYNAMIC_COHORT_BOUND_FILE_BYTES
            or row.get("scope")
            != (
                "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_"
                "OR_AUTHORITY_CHANGE"
            )
        ):
            raise AutonomyServiceError(
                f"dynamic cohort capture {revision} source successor row is invalid"
            )
        if relative_path not in downstream_replacement_paths:
            body = _verified_repository_file(
                repository_root,
                relative_path,
                effective_sha256,
                name=f"dynamic cohort capture {revision} successor implementation",
            )
            if len(body) != effective_length:
                raise AutonomyServiceError(
                    f"dynamic cohort capture {revision} successor implementation length is invalid"
                )
        observed[relative_path] = row
    if set(observed) != frozenset(binding_groups):
        raise AutonomyServiceError(
            f"dynamic cohort capture {revision} source successor replacement set is invalid"
        )
    return {
        "path": successor_path,
        "manifest_byte_sha256": successor_byte_sha256,
        "content_sha256": claimed,
        "replacements": observed,
        "carried": {
            key: document[key]
            for key in (
                "authority",
                "percentage_risk_audit_mapping",
                "private_material",
                "known_limitations",
                "status",
            )
        },
    }



def _verify_dynamic_cohort_capture_source_successor_r11(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> dict[str, object]:
    return _verify_dynamic_cohort_capture_pinned_successor(
        repository_root,
        predecessor=predecessor,
        effective_bindings=effective_bindings,
        revision="r11",
        discover=_discover_dynamic_cohort_capture_source_successor_r11,
        artifact_path=DYNAMIC_CAPTURE_R11_ARTIFACT_PATH,
        artifact_byte_sha256=DYNAMIC_CAPTURE_R11_ARTIFACT_BYTE_SHA256,
        artifact_content_sha256=DYNAMIC_CAPTURE_R11_ARTIFACT_CONTENT_SHA256,
        approved_at_utc=DYNAMIC_CAPTURE_R11_APPROVED_AT_UTC,
        reason=DYNAMIC_CAPTURE_R11_REASON,
        source_revision_pin=DYNAMIC_CAPTURE_R11_SOURCE_REVISION,
        replacement_pins=DYNAMIC_CAPTURE_R11_REPLACEMENT_PINS,
        binding_groups=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_BINDINGS,
        expected_predecessor={
            "path": DYNAMIC_CAPTURE_R10_ARTIFACT_PATH,
            "manifest_byte_sha256": DYNAMIC_CAPTURE_R10_ARTIFACT_BYTE_SHA256,
            "content_sha256": DYNAMIC_CAPTURE_R10_ARTIFACT_CONTENT_SHA256,
        },
        downstream_replacement_paths=downstream_replacement_paths,
    )


def _verify_dynamic_cohort_capture_source_successor_r12(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> dict[str, object]:
    return _verify_dynamic_cohort_capture_pinned_successor(
        repository_root,
        predecessor=predecessor,
        effective_bindings=effective_bindings,
        revision="r12",
        discover=_discover_dynamic_cohort_capture_source_successor_r12,
        artifact_path=DYNAMIC_CAPTURE_R12_ARTIFACT_PATH,
        artifact_byte_sha256=DYNAMIC_CAPTURE_R12_ARTIFACT_BYTE_SHA256,
        artifact_content_sha256=DYNAMIC_CAPTURE_R12_ARTIFACT_CONTENT_SHA256,
        approved_at_utc=DYNAMIC_CAPTURE_R12_APPROVED_AT_UTC,
        reason=DYNAMIC_CAPTURE_R12_REASON,
        source_revision_pin=DYNAMIC_CAPTURE_R12_SOURCE_REVISION,
        replacement_pins=DYNAMIC_CAPTURE_R12_REPLACEMENT_PINS,
        binding_groups=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_BINDINGS,
        expected_predecessor={
            "path": DYNAMIC_CAPTURE_R11_ARTIFACT_PATH,
            "manifest_byte_sha256": DYNAMIC_CAPTURE_R11_ARTIFACT_BYTE_SHA256,
            "content_sha256": DYNAMIC_CAPTURE_R11_ARTIFACT_CONTENT_SHA256,
        },
        downstream_replacement_paths=downstream_replacement_paths,
    )



def _verify_dynamic_cohort_capture_source_successor_r13(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> dict[str, object]:
    return _verify_dynamic_cohort_capture_pinned_successor(
        repository_root,
        predecessor=predecessor,
        effective_bindings=effective_bindings,
        revision="r13",
        discover=_discover_dynamic_cohort_capture_source_successor_r13,
        artifact_path=DYNAMIC_CAPTURE_R13_ARTIFACT_PATH,
        artifact_byte_sha256=DYNAMIC_CAPTURE_R13_ARTIFACT_BYTE_SHA256,
        artifact_content_sha256=DYNAMIC_CAPTURE_R13_ARTIFACT_CONTENT_SHA256,
        approved_at_utc=DYNAMIC_CAPTURE_R13_APPROVED_AT_UTC,
        reason=DYNAMIC_CAPTURE_R13_REASON,
        source_revision_pin=DYNAMIC_CAPTURE_R13_SOURCE_REVISION,
        replacement_pins=DYNAMIC_CAPTURE_R13_REPLACEMENT_PINS,
        binding_groups=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_BINDINGS,
        expected_predecessor={
            "path": DYNAMIC_CAPTURE_R12_ARTIFACT_PATH,
            "manifest_byte_sha256": DYNAMIC_CAPTURE_R12_ARTIFACT_BYTE_SHA256,
            "content_sha256": DYNAMIC_CAPTURE_R12_ARTIFACT_CONTENT_SHA256,
        },
        downstream_replacement_paths=downstream_replacement_paths,
    )



def _verify_dynamic_cohort_capture_source_successor_r14(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> dict[str, object]:
    return _verify_dynamic_cohort_capture_pinned_successor(
        repository_root,
        predecessor=predecessor,
        effective_bindings=effective_bindings,
        revision="r14",
        discover=_discover_dynamic_cohort_capture_source_successor_r14,
        artifact_path=DYNAMIC_CAPTURE_R14_ARTIFACT_PATH,
        artifact_byte_sha256=DYNAMIC_CAPTURE_R14_ARTIFACT_BYTE_SHA256,
        artifact_content_sha256=DYNAMIC_CAPTURE_R14_ARTIFACT_CONTENT_SHA256,
        approved_at_utc=DYNAMIC_CAPTURE_R14_APPROVED_AT_UTC,
        reason=DYNAMIC_CAPTURE_R14_REASON,
        source_revision_pin=DYNAMIC_CAPTURE_R14_SOURCE_REVISION,
        replacement_pins=DYNAMIC_CAPTURE_R14_REPLACEMENT_PINS,
        binding_groups=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_BINDINGS,
        expected_predecessor={
            "path": DYNAMIC_CAPTURE_R13_ARTIFACT_PATH,
            "manifest_byte_sha256": DYNAMIC_CAPTURE_R13_ARTIFACT_BYTE_SHA256,
            "content_sha256": DYNAMIC_CAPTURE_R13_ARTIFACT_CONTENT_SHA256,
        },
        downstream_replacement_paths=downstream_replacement_paths,
    )


def _verify_dynamic_cohort_capture_source_successor_r15(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> dict[str, object]:
    return _verify_dynamic_cohort_capture_pinned_successor(
        repository_root,
        predecessor=predecessor,
        effective_bindings=effective_bindings,
        revision="r15",
        discover=_discover_dynamic_cohort_capture_source_successor_r15,
        artifact_path=DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
        artifact_byte_sha256=DYNAMIC_CAPTURE_R15_ARTIFACT_BYTE_SHA256,
        artifact_content_sha256=DYNAMIC_CAPTURE_R15_ARTIFACT_CONTENT_SHA256,
        approved_at_utc=DYNAMIC_CAPTURE_R15_APPROVED_AT_UTC,
        reason=DYNAMIC_CAPTURE_R15_REASON,
        source_revision_pin=DYNAMIC_CAPTURE_R15_SOURCE_REVISION,
        replacement_pins=DYNAMIC_CAPTURE_R15_REPLACEMENT_PINS,
        binding_groups=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_BINDINGS,
        expected_predecessor={
            "path": DYNAMIC_CAPTURE_R14_ARTIFACT_PATH,
            "manifest_byte_sha256": DYNAMIC_CAPTURE_R14_ARTIFACT_BYTE_SHA256,
            "content_sha256": DYNAMIC_CAPTURE_R14_ARTIFACT_CONTENT_SHA256,
        },
        downstream_replacement_paths=downstream_replacement_paths,
    )


def _verify_dynamic_cohort_capture_source_successor_r16(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> dict[str, object]:
    return _verify_dynamic_cohort_capture_pinned_successor(
        repository_root,
        predecessor=predecessor,
        effective_bindings=effective_bindings,
        revision="r16",
        discover=_discover_dynamic_cohort_capture_source_successor_r16,
        artifact_path=DYNAMIC_CAPTURE_R16_ARTIFACT_PATH,
        artifact_byte_sha256=DYNAMIC_CAPTURE_R16_ARTIFACT_BYTE_SHA256,
        artifact_content_sha256=DYNAMIC_CAPTURE_R16_ARTIFACT_CONTENT_SHA256,
        approved_at_utc=DYNAMIC_CAPTURE_R16_APPROVED_AT_UTC,
        reason=DYNAMIC_CAPTURE_R16_REASON,
        source_revision_pin=DYNAMIC_CAPTURE_R16_SOURCE_REVISION,
        replacement_pins=DYNAMIC_CAPTURE_R16_REPLACEMENT_PINS,
        binding_groups=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_BINDINGS,
        expected_predecessor={
            "path": DYNAMIC_CAPTURE_R15_ARTIFACT_PATH,
            "manifest_byte_sha256": DYNAMIC_CAPTURE_R15_ARTIFACT_BYTE_SHA256,
            "content_sha256": DYNAMIC_CAPTURE_R15_ARTIFACT_CONTENT_SHA256,
        },
        downstream_replacement_paths=downstream_replacement_paths,
    )


def _verify_dynamic_cohort_capture_source_successor_r17(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> dict[str, object]:
    return _verify_dynamic_cohort_capture_pinned_successor(
        repository_root,
        predecessor=predecessor,
        effective_bindings=effective_bindings,
        revision="r17",
        discover=_discover_dynamic_cohort_capture_source_successor_r17,
        artifact_path=DYNAMIC_CAPTURE_R17_ARTIFACT_PATH,
        artifact_byte_sha256=DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256,
        artifact_content_sha256=DYNAMIC_CAPTURE_R17_ARTIFACT_CONTENT_SHA256,
        approved_at_utc=DYNAMIC_CAPTURE_R17_APPROVED_AT_UTC,
        reason=DYNAMIC_CAPTURE_R17_REASON,
        source_revision_pin=DYNAMIC_CAPTURE_R17_SOURCE_REVISION,
        replacement_pins=DYNAMIC_CAPTURE_R17_REPLACEMENT_PINS,
        binding_groups=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_BINDINGS,
        expected_predecessor={
            "path": DYNAMIC_CAPTURE_R16_ARTIFACT_PATH,
            "manifest_byte_sha256": DYNAMIC_CAPTURE_R16_ARTIFACT_BYTE_SHA256,
            "content_sha256": DYNAMIC_CAPTURE_R16_ARTIFACT_CONTENT_SHA256,
        },
        downstream_replacement_paths=downstream_replacement_paths,
    )


def _verify_dynamic_cohort_capture_source_successor_r21(
    repository_root: Path,
    *,
    predecessor: Mapping[str, object],
    effective_bindings: Mapping[str, tuple[str, object]],
    downstream_replacement_paths: frozenset[str] = frozenset(),
) -> dict[str, object]:
    return _verify_dynamic_cohort_capture_pinned_successor(
        repository_root,
        predecessor=predecessor,
        effective_bindings=effective_bindings,
        revision="r21",
        discover=_discover_dynamic_cohort_capture_source_successor_r21,
        artifact_path=DYNAMIC_CAPTURE_R21_ARTIFACT_PATH,
        artifact_byte_sha256=DYNAMIC_CAPTURE_R21_ARTIFACT_BYTE_SHA256,
        artifact_content_sha256=DYNAMIC_CAPTURE_R21_ARTIFACT_CONTENT_SHA256,
        approved_at_utc=DYNAMIC_CAPTURE_R21_APPROVED_AT_UTC,
        reason=DYNAMIC_CAPTURE_R21_REASON,
        source_revision_pin=DYNAMIC_CAPTURE_R21_SOURCE_REVISION,
        replacement_pins=DYNAMIC_CAPTURE_R21_REPLACEMENT_PINS,
        binding_groups=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_BINDINGS,
        expected_predecessor={
            "path": DYNAMIC_CAPTURE_R17_ARTIFACT_PATH,
            "manifest_byte_sha256": DYNAMIC_CAPTURE_R17_ARTIFACT_BYTE_SHA256,
            "content_sha256": DYNAMIC_CAPTURE_R17_ARTIFACT_CONTENT_SHA256,
        },
        downstream_replacement_paths=downstream_replacement_paths,
    )



def _verify_dynamic_cohort_capture_runtime_integrity(
    repository_root: Path,
) -> Mapping[str, object]:
    """Verify the frozen shadow-capture composition before private env access."""

    manifest_path, manifest_byte_sha256, raw = (
        _discover_dynamic_cohort_capture_manifest(repository_root)
    )
    document = _strict_manifest_document(raw)
    integrity = document.get("integrity")
    amendment = document.get("source_binding_amendment")
    parent = document.get("immutable_parent")
    execution = document.get("execution_authority")
    private = document.get("private_material")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(amendment, Mapping)
        or not isinstance(parent, Mapping)
        or not isinstance(execution, Mapping)
        or not isinstance(private, Mapping)
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture manifest structure is invalid"
        )
    material = {key: value for key, value in document.items() if key != "integrity"}
    try:
        canonical = json.dumps(
            material,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise AutonomyServiceError(
            "dynamic cohort capture manifest is not canonicalizable"
        ) from exc
    claimed = str(integrity.get("specification_sha256", ""))
    if (
        document.get("schema_version") != "basic-iex-cohort-cutoff-capture-manifest-v1"
        or document.get("manifest_id")
        != "alpaca-adaptive-basic-iex-cohort-cutoff-capture-v1"
        or document.get("trial_id") != "BASIC_IEX_ESTABLISHED_30_CUTOFF_CAPTURE_V1"
        or document.get("specification_status") != "FROZEN_ENGINEERING_CAPTURE_V1"
        or document.get("authority") != "SHADOW_ONLY"
        or document.get("edge_claim") != "NO_EDGE_CLAIM"
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or _HEX_64.fullmatch(claimed) is None
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or integrity.get("content_address") != f"sha256:{claimed}"
        or parent.get("path") != DYNAMIC_COHORT_PARENT_MANIFEST
        or parent.get("manifest_byte_sha256")
        != PurePosixPath(DYNAMIC_COHORT_PARENT_MANIFEST).stem.rsplit("-", 1)[-1]
        or execution.get("individual_stock_paper_orders") != "DISABLED"
        or execution.get("dynamic_stock_sizing_authority") != "NONE"
        or execution.get("broker_clients") != 0
        or execution.get("order_intents") != 0
        or execution.get("client_order_ids") != 0
        or execution.get("submissions") != 0
        or execution.get("cancellations") != 0
        or execution.get("replacements") != 0
        or execution.get("position_mutations") != 0
        or execution.get("automatic_promotion") is not False
        or execution.get("live_money") != "STRUCTURALLY_FORBIDDEN"
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed_for_manifest") is not False
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture manifest integrity did not verify"
        )

    _verified_repository_file(
        repository_root,
        parent.get("path"),
        parent.get("manifest_byte_sha256"),
        name="dynamic cohort immutable parent",
    )
    replacements = amendment.get("replacements_for_parent_source_bindings")
    bindings = amendment.get("implementation_bindings")
    if not isinstance(replacements, list) or not isinstance(bindings, list):
        raise AutonomyServiceError("dynamic cohort capture source bindings are invalid")
    observed_paths: set[str] = set()
    replacement_paths: set[str] = set()
    implementation_paths: set[str] = set()
    effective_bindings: dict[str, tuple[str, object]] = {}
    for row, hash_key, binding_group in (
        *(
            (
                row,
                "effective_sha256",
                "source_binding_amendment.replacements_for_parent_source_bindings",
            )
            for row in replacements
        ),
        *(
            (
                row,
                "sha256",
                "source_binding_amendment.implementation_bindings",
            )
            for row in bindings
        ),
    ):
        if not isinstance(row, Mapping):
            raise AutonomyServiceError(
                "dynamic cohort capture source binding is invalid"
            )
        relative_path = row.get("path")
        if not isinstance(relative_path, str) or relative_path in observed_paths:
            raise AutonomyServiceError(
                "dynamic cohort capture source binding is invalid"
            )
        observed_paths.add(relative_path)
        if hash_key == "sha256":
            implementation_paths.add(relative_path)
        else:
            replacement_paths.add(relative_path)
        effective_bindings[relative_path] = (binding_group, row.get(hash_key))
    if (
        replacement_paths != DYNAMIC_COHORT_REQUIRED_REPLACEMENT_PATHS
        or implementation_paths != DYNAMIC_COHORT_REQUIRED_IMPLEMENTATION_PATHS
        or observed_paths
        != (
            DYNAMIC_COHORT_REQUIRED_REPLACEMENT_PATHS
            | DYNAMIC_COHORT_REQUIRED_IMPLEMENTATION_PATHS
        )
    ):
        raise AutonomyServiceError(
            "dynamic cohort capture source binding set is invalid"
        )

    source_amendment = _verify_dynamic_cohort_capture_source_amendment(
        repository_root,
        predecessor_path=manifest_path,
        predecessor_byte_sha256=manifest_byte_sha256,
        predecessor_specification_sha256=claimed,
        implementation_bindings=bindings,
    )
    source_amendment_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_amendment["replacements"],
    )
    for relative_path, row in source_amendment_replacements.items():
        predecessor_binding = effective_bindings.get(relative_path)
        if (
            predecessor_binding is None
            or predecessor_binding[0]
            != "source_binding_amendment.implementation_bindings"
            or predecessor_binding[1] != row.get("prior_sha256")
        ):
            raise AutonomyServiceError(
                "dynamic cohort capture source amendment prior binding did not verify"
            )
        effective_bindings[relative_path] = (
            "source_binding_amendment.replacements",
            row.get("effective_sha256"),
        )

    source_successor_r5 = _verify_dynamic_cohort_capture_source_successor_r5(
        repository_root,
        predecessor=source_amendment,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=(
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PATHS | (DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS)
        ),
    )
    source_successor_r5_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r5["replacements"],
    )
    for relative_path, row in source_successor_r5_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )

    source_successor = _verify_dynamic_cohort_capture_source_successor(
        repository_root,
        predecessor=source_successor_r5,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=(
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R7_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PATHS | (DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS)
        ),
    )
    source_successor_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor["replacements"],
    )
    for relative_path, row in source_successor_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r7 = _verify_dynamic_cohort_capture_source_successor_r7(
        repository_root,
        predecessor=source_successor,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=(
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R8_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PATHS | (DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS)
            # r24 is the authenticated successor for the relay-specific
            # static-guard policy.  Its complete closure is verified below by
            # _verified_repository_file_with_r24_successor after every legacy
            # successor has been authenticated in order.
            | frozenset({"alpaca_bot/static_guard.py"})
        ),
    )
    source_successor_r7_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r7["replacements"],
    )
    for relative_path, row in source_successor_r7_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r8 = _verify_dynamic_cohort_capture_source_successor_r8(
        repository_root,
        predecessor=source_successor_r7,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=(
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R9_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PATHS | (DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS)
        ),
    )
    source_successor_r8_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r8["replacements"],
    )
    for relative_path, row in source_successor_r8_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r9 = _verify_dynamic_cohort_capture_source_successor_r9(
        repository_root,
        predecessor=source_successor_r8,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=(
            DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R10_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_PATHS
            | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PATHS | (DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS)
        ),
    )
    source_successor_r9_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r9["replacements"],
    )
    for relative_path, row in source_successor_r9_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r10 = _verify_dynamic_cohort_capture_source_successor_r10(
        repository_root,
        predecessor=source_successor_r9,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R11_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PATHS | (DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS)),
    )
    source_successor_r10_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r10["replacements"],
    )
    for relative_path, row in source_successor_r10_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r11 = _verify_dynamic_cohort_capture_source_successor_r11(
        repository_root,
        predecessor=source_successor_r10,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R12_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PATHS | (DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS)),
    )
    source_successor_r11_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r11["replacements"],
    )
    for relative_path, row in source_successor_r11_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r12 = _verify_dynamic_cohort_capture_source_successor_r12(
        repository_root,
        predecessor=source_successor_r11,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R13_PATHS | (DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS)),
    )
    source_successor_r12_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r12["replacements"],
    )
    for relative_path, row in source_successor_r12_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r13 = _verify_dynamic_cohort_capture_source_successor_r13(
        repository_root,
        predecessor=source_successor_r12,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R14_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS),
    )
    source_successor_r13_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r13["replacements"],
    )
    for relative_path, row in source_successor_r13_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r14 = _verify_dynamic_cohort_capture_source_successor_r14(
        repository_root,
        predecessor=source_successor_r13,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=(DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R15_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS),
    )
    source_successor_r14_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r14["replacements"],
    )
    for relative_path, row in source_successor_r14_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r15 = _verify_dynamic_cohort_capture_source_successor_r15(
        repository_root,
        predecessor=source_successor_r14,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R16_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS,
    )
    source_successor_r15_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r15["replacements"],
    )
    for relative_path, row in source_successor_r15_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r16 = _verify_dynamic_cohort_capture_source_successor_r16(
        repository_root,
        predecessor=source_successor_r15,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R17_PATHS | DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS,
    )
    source_successor_r16_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r16["replacements"],
    )
    for relative_path, row in source_successor_r16_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r17 = _verify_dynamic_cohort_capture_source_successor_r17(
        repository_root,
        predecessor=source_successor_r16,
        effective_bindings=effective_bindings,
        downstream_replacement_paths=DYNAMIC_COHORT_CAPTURE_SOURCE_SUCCESSOR_R21_PATHS,
    )
    source_successor_r17_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r17["replacements"],
    )
    for relative_path, row in source_successor_r17_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    source_successor_r21 = _verify_dynamic_cohort_capture_source_successor_r21(
        repository_root,
        predecessor=source_successor_r17,
        effective_bindings=effective_bindings,
    )
    source_successor_r21_replacements = cast(
        Mapping[str, Mapping[str, object]],
        source_successor_r21["replacements"],
    )
    for relative_path, row in source_successor_r21_replacements.items():
        effective_bindings[relative_path] = (
            cast(str, row["binding_group"]),
            row.get("effective_sha256"),
        )
    for relative_path, (_binding_group, expected_sha256) in effective_bindings.items():
        _verified_repository_file_with_r24_successor(
            repository_root,
            relative_path,
            expected_sha256,
            name="dynamic cohort effective source binding",
        )
    return {
        "manifest_path": manifest_path,
        "manifest_byte_sha256": manifest_byte_sha256,
        "specification_sha256": claimed,
        "verified_bound_file_count": len(observed_paths),
        "verified_implementation_binding_count": len(implementation_paths),
        "source_amendment_path": source_amendment["path"],
        "source_amendment_manifest_byte_sha256": source_amendment[
            "manifest_byte_sha256"
        ],
        "source_amendment_content_sha256": source_amendment["content_sha256"],
        "source_successor_path": source_successor["path"],
        "source_successor_manifest_byte_sha256": source_successor[
            "manifest_byte_sha256"
        ],
        "source_successor_content_sha256": source_successor["content_sha256"],
        "source_successor_predecessor_path": source_successor_r5["path"],
        "source_successor_predecessor_manifest_byte_sha256": source_successor_r5[
            "manifest_byte_sha256"
        ],
        "source_successor_predecessor_content_sha256": source_successor_r5[
            "content_sha256"
        ],
        "source_successor_r7_path": source_successor_r7["path"],
        "source_successor_r7_manifest_byte_sha256": source_successor_r7[
            "manifest_byte_sha256"
        ],
        "source_successor_r7_content_sha256": source_successor_r7["content_sha256"],
        "source_successor_r7_predecessor_path": source_successor["path"],
        "source_successor_r7_predecessor_manifest_byte_sha256": source_successor[
            "manifest_byte_sha256"
        ],
        "source_successor_r7_predecessor_content_sha256": source_successor[
            "content_sha256"
        ],
        "source_successor_r8_path": source_successor_r8["path"],
        "source_successor_r8_manifest_byte_sha256": source_successor_r8[
            "manifest_byte_sha256"
        ],
        "source_successor_r8_content_sha256": source_successor_r8["content_sha256"],
        "source_successor_r8_predecessor_path": source_successor_r7["path"],
        "source_successor_r8_predecessor_manifest_byte_sha256": source_successor_r7[
            "manifest_byte_sha256"
        ],
        "source_successor_r8_predecessor_content_sha256": source_successor_r7[
            "content_sha256"
        ],
        "source_successor_r9_path": source_successor_r9["path"],
        "source_successor_r9_manifest_byte_sha256": source_successor_r9[
            "manifest_byte_sha256"
        ],
        "source_successor_r9_content_sha256": source_successor_r9["content_sha256"],
        "source_successor_r9_predecessor_path": source_successor_r8["path"],
        "source_successor_r9_predecessor_manifest_byte_sha256": source_successor_r8[
            "manifest_byte_sha256"
        ],
        "source_successor_r9_predecessor_content_sha256": source_successor_r8[
            "content_sha256"
        ],
        "source_successor_r11_path": source_successor_r11["path"],
        "source_successor_r11_manifest_byte_sha256": source_successor_r11["manifest_byte_sha256"],
        "source_successor_r11_content_sha256": source_successor_r11["content_sha256"],
        "source_successor_r11_predecessor_path": source_successor_r10["path"],
        "source_successor_r11_predecessor_manifest_byte_sha256": source_successor_r10["manifest_byte_sha256"],
        "source_successor_r11_predecessor_content_sha256": source_successor_r10["content_sha256"],
        "source_successor_r12_path": source_successor_r12["path"],
        "source_successor_r12_manifest_byte_sha256": source_successor_r12["manifest_byte_sha256"],
        "source_successor_r12_content_sha256": source_successor_r12["content_sha256"],
        "source_successor_r12_predecessor_path": source_successor_r11["path"],
        "source_successor_r12_predecessor_manifest_byte_sha256": source_successor_r11["manifest_byte_sha256"],
        "source_successor_r12_predecessor_content_sha256": source_successor_r11["content_sha256"],
        "source_successor_r10_path": source_successor_r10["path"],
        "source_successor_r10_manifest_byte_sha256": source_successor_r10[
            "manifest_byte_sha256"
        ],
        "source_successor_r10_content_sha256": source_successor_r10[
            "content_sha256"
        ],
        "source_successor_r10_predecessor_path": source_successor_r9["path"],
        "source_successor_r10_predecessor_manifest_byte_sha256": source_successor_r9[
            "manifest_byte_sha256"
        ],
        "source_successor_r10_predecessor_content_sha256": source_successor_r9[
            "content_sha256"
        ],
        "authority": "SHADOW_ONLY",
        "credentials_read": False,
        "broker_clients_created": 0,
        "orders_submitted": 0,
        "live_money": "STRUCTURALLY_FORBIDDEN",
        "source_successor_r13_path": source_successor_r13["path"],
        "source_successor_r13_manifest_byte_sha256": source_successor_r13["manifest_byte_sha256"],
        "source_successor_r13_content_sha256": source_successor_r13["content_sha256"],
        "source_successor_r13_predecessor_path": source_successor_r12["path"],
        "source_successor_r13_predecessor_manifest_byte_sha256": source_successor_r12["manifest_byte_sha256"],
        "source_successor_r13_predecessor_content_sha256": source_successor_r12["content_sha256"],

        "source_successor_r14_path": source_successor_r14["path"],
        "source_successor_r14_manifest_byte_sha256": source_successor_r14["manifest_byte_sha256"],
        "source_successor_r14_content_sha256": source_successor_r14["content_sha256"],
        "source_successor_r14_predecessor_path": source_successor_r13["path"],
        "source_successor_r14_predecessor_manifest_byte_sha256": source_successor_r13["manifest_byte_sha256"],
        "source_successor_r14_predecessor_content_sha256": source_successor_r13["content_sha256"],
        "source_successor_r15_path": source_successor_r15["path"],
        "source_successor_r15_manifest_byte_sha256": source_successor_r15["manifest_byte_sha256"],
        "source_successor_r15_content_sha256": source_successor_r15["content_sha256"],
        "source_successor_r15_predecessor_path": source_successor_r14["path"],
        "source_successor_r15_predecessor_manifest_byte_sha256": source_successor_r14["manifest_byte_sha256"],
        "source_successor_r15_predecessor_content_sha256": source_successor_r14["content_sha256"],
        "source_successor_r16_path": source_successor_r16["path"],
        "source_successor_r16_manifest_byte_sha256": source_successor_r16["manifest_byte_sha256"],
        "source_successor_r16_content_sha256": source_successor_r16["content_sha256"],
        "source_successor_r16_predecessor_path": source_successor_r15["path"],
        "source_successor_r16_predecessor_manifest_byte_sha256": source_successor_r15["manifest_byte_sha256"],
        "source_successor_r16_predecessor_content_sha256": source_successor_r15["content_sha256"],

        "source_successor_r17_path": source_successor_r17["path"],
        "source_successor_r17_manifest_byte_sha256": source_successor_r17["manifest_byte_sha256"],
        "source_successor_r17_content_sha256": source_successor_r17["content_sha256"],
        "source_successor_r17_predecessor_path": source_successor_r16["path"],
        "source_successor_r17_predecessor_manifest_byte_sha256": source_successor_r16["manifest_byte_sha256"],
        "source_successor_r17_predecessor_content_sha256": source_successor_r16["content_sha256"],

        "source_successor_r21_path": source_successor_r21["path"],
        "source_successor_r21_manifest_byte_sha256": source_successor_r21["manifest_byte_sha256"],
        "source_successor_r21_content_sha256": source_successor_r21["content_sha256"],
        "source_successor_r21_predecessor_path": source_successor_r17["path"],
        "source_successor_r21_predecessor_manifest_byte_sha256": source_successor_r17["manifest_byte_sha256"],
        "source_successor_r21_predecessor_content_sha256": source_successor_r17["content_sha256"],

    }


def _parse_utc(value: str, name: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise AutonomyServiceError(f"{name} must be an ISO-8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise AutonomyServiceError(f"{name} must include a UTC offset")
    return parsed.astimezone(UTC)


def _load_local_document(path: Path, name: str) -> Mapping[str, object]:
    candidate = Path(path)
    if candidate.is_symlink():
        raise AutonomyServiceError(f"{name} cannot be a symbolic link")
    try:
        size = candidate.stat().st_size
    except OSError as exc:
        raise AutonomyServiceError(f"{name} is unavailable") from exc
    if size <= 0 or size > MAX_EVIDENCE_BYTES:
        raise AutonomyServiceError(f"{name} has an invalid bounded size")
    try:
        # Windows PowerShell 5.1 writes a UTF-8 signature for ``-Encoding
        # UTF8``.  Accepting that signature does not weaken the strict JSON
        # schema or bounded-size checks.
        value = json.loads(candidate.read_text(encoding="utf-8-sig"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise AutonomyServiceError(f"{name} is not valid UTF-8 JSON") from exc
    if not isinstance(value, Mapping):
        raise AutonomyServiceError(f"{name} must contain one JSON object")
    return value


def _bounded_regular_file_sha256(
    path: Path,
    name: str,
    *,
    max_bytes: int = 4 * 1024 * 1024,
) -> str:
    """Hash one fixed no-link regular file without following its leaf."""

    candidate = Path(path)
    if path_has_link_component(candidate):
        raise AutonomyServiceError(f"{name} contains a link or reparse component")
    flags = (
        os.O_RDONLY
        | int(getattr(os, "O_BINARY", 0))
        | int(getattr(os, "O_NOFOLLOW", 0))
    )
    try:
        descriptor = os.open(candidate, flags)
    except OSError as exc:
        raise AutonomyServiceError(f"{name} is unavailable") from exc
    digest = hashlib.sha256()
    total = 0
    try:
        metadata = os.fstat(descriptor)
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > max_bytes:
            raise AutonomyServiceError(f"{name} is not a bounded regular file")
        while True:
            block = os.read(descriptor, 64 * 1024)
            if not block:
                break
            total += len(block)
            if total > max_bytes:
                raise AutonomyServiceError(f"{name} exceeds its fixed byte bound")
            digest.update(block)
    finally:
        os.close(descriptor)
    if path_has_link_component(candidate):
        raise AutonomyServiceError(f"{name} changed path identity while hashing")
    return digest.hexdigest()


def _atomic_json(path: Path, payload: Mapping[str, object]) -> None:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(f".{destination.name}.{os.getpid()}.tmp")
    encoded = _canonical(payload) + "\n"
    try:
        with temporary.open("x", encoding="utf-8", newline="\n") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, destination)
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass


def _contains_forbidden_key(value: object) -> bool:
    if isinstance(value, Mapping):
        for raw_key, item in value.items():
            key = str(raw_key).lower()
            if any(marker in key for marker in _FORBIDDEN_KEYS):
                return True
            if _contains_forbidden_key(item):
                return True
    elif isinstance(value, list):
        return any(_contains_forbidden_key(item) for item in value)
    return False


def _normalized_windows_path(value: object) -> str:
    return ntpath.normcase(ntpath.normpath(str(value).strip().strip('"')))


def _windows_system_directory() -> Path:
    """Return the kernel-selected System32 directory without environment input.

    Process environment path variables are process-controlled inputs.  The
    installed task action and the service's independent re-query must instead
    bind to the Win32 system directory.  The deterministic fallback exists only for
    non-Windows unit tests; Windows production calls fail closed if the API is
    unavailable or returns an invalid result.
    """

    if sys.platform != "win32":
        return Path(r"C:\Windows\System32")
    try:
        import ctypes

        buffer = ctypes.create_unicode_buffer(32768)
        length = ctypes.windll.kernel32.GetSystemDirectoryW(buffer, len(buffer))
    except (AttributeError, OSError) as exc:
        raise AutonomyServiceError(
            "the Win32 system directory could not be resolved"
        ) from exc
    if not 1 <= length < len(buffer):
        raise AutonomyServiceError("the Win32 system directory is invalid")
    directory = Path(buffer.value)
    if (
        _normalized_windows_path(directory)
        != _normalized_windows_path(Path(r"C:\Windows\System32"))
        and directory.name.casefold() != "system32"
    ):
        raise AutonomyServiceError("the Win32 system directory is invalid")
    return directory


def _windows_trusted_manifest_paths() -> Mapping[str, Path]:
    """Return every immutable executable/import boundary named in V2 evidence."""

    system_directory = _windows_system_directory()
    return {
        "bootstrap_launcher_path": WINDOWS_BOOTSTRAP_LAUNCHER,
        "bootstrap_contract_path": WINDOWS_BOOTSTRAP_CONTRACT,
        "native_cmd_path": Path(ntpath.join(str(system_directory), "cmd.exe")),
        "system_powershell_path": Path(
            ntpath.join(
                str(system_directory), "WindowsPowerShell", "v1.0", "powershell.exe"
            )
        ),
        "native_launcher_path": WINDOWS_NATIVE_LAUNCHER,
        "trusted_python_path": WINDOWS_TRUSTED_PYTHON,
        "trusted_entrypoint_path": WINDOWS_TRUSTED_ENTRYPOINT,
        "trusted_source_map_path": WINDOWS_TRUSTED_SOURCE_MAP,
        "trusted_dependency_entries_path": WINDOWS_TRUSTED_DEPENDENCY_ENTRIES,
        "trusted_image_inventory_path": WINDOWS_TRUSTED_IMAGE_INVENTORY,
    }


def _windows_trusted_manifest_expectations() -> dict[str, object]:
    """Stable V2 facts which cannot be supplied by a task installer loosely."""

    return {
        **{
            field: str(path)
            for field, path in _windows_trusted_manifest_paths().items()
        },
        "python_isolated_flags": list(WINDOWS_PYTHON_ISOLATED_FLAGS),
        "allowed_entry_ids": list(WINDOWS_ALLOWED_ENTRY_IDS),
        "trusted_offline_image_root": str(WINDOWS_OFFLINE_IMAGE_ROOT),
        "trusted_offline_committed_manifest_path": str(
            WINDOWS_OFFLINE_RUNTIME_MANIFEST
        ),
        "trusted_release_manifest_path": str(WINDOWS_RELEASE_SOURCE_MANIFEST),
        "trusted_offline_sealed_manifest_path": str(WINDOWS_OFFLINE_INSTALLED_MANIFEST),
        "trusted_offline_runtime_root": str(
            Path(ntpath.join(str(WINDOWS_OFFLINE_IMAGE_ROOT), "runtime"))
        ),
        "trusted_offline_dependency_root": str(
            Path(ntpath.join(str(WINDOWS_OFFLINE_IMAGE_ROOT), "dependencies"))
        ),
        "trusted_offline_runtime_inventory_path": str(
            WINDOWS_OFFLINE_INSTALLED_MANIFEST
        ),
        "trusted_offline_dependency_inventory_path": str(
            WINDOWS_OFFLINE_INSTALLED_MANIFEST
        ),
        "trusted_runtime_root": str(WINDOWS_TRUSTED_PYTHON_ROOT),
        "trusted_runtime_file_count": WINDOWS_TRUSTED_RUNTIME_FILE_COUNT,
        "trusted_dependency_root": str(WINDOWS_TRUSTED_DEPENDENCY_ROOT),
    }


def _valid_windows_inventory_relative_path(value: object) -> bool:
    """Accept one canonical non-ADS child path for a protected Windows tree."""

    if not isinstance(value, str) or not value or "\\" in value or ":" in value:
        return False
    candidate = PurePosixPath(value)
    if not (
        not candidate.is_absolute()
        and value == candidate.as_posix()
        and all(part not in {"", ".", ".."} for part in candidate.parts)
    ):
        return False
    reserved_device_names = {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{number}" for number in range(1, 10)),
        *(f"LPT{number}" for number in range(1, 10)),
    }
    return all(
        part.rstrip(". ") == part
        and not any(
            character in '<>:"\\|?*' or ord(character) < 32 for character in part
        )
        and part.split(".", 1)[0].upper() not in reserved_device_names
        for part in candidate.parts
    )


def _inventory_sha256(
    entries: Sequence[Mapping[str, object]], fields: Sequence[str]
) -> str:
    """Return the frozen UTF-8/LF/NUL aggregate for protected image rows."""

    rows = ["\0".join(str(entry[field]) for field in fields) for entry in entries]
    return hashlib.sha256("\n".join(sorted(rows)).encode("utf-8")).hexdigest()


def _trusted_offline_cp312_manifest(
    expected_sha256: str,
) -> tuple[Mapping[str, object], str]:
    """Load and structurally verify the committed offline CPython trust root."""

    path = WINDOWS_OFFLINE_RUNTIME_MANIFEST
    if _HEX_64.fullmatch(expected_sha256) is None:
        raise AutonomyServiceError("offline CPython manifest pin is invalid")
    actual_sha256 = _bounded_regular_file_sha256(path, "offline CPython manifest")
    if not secrets.compare_digest(actual_sha256, expected_sha256):
        raise AutonomyServiceError("offline CPython manifest integrity did not verify")
    raw = _verified_repository_file(
        path.parents[2],
        "ops/autonomy/windows-cp312-offline-runtime-manifest.json",
        expected_sha256,
        name="offline CPython manifest",
    )
    document = _strict_manifest_document(raw)
    required_keys = {
        "schema_version",
        "manifest_type",
        "python_version",
        "python_tag",
        "abi_tag",
        "platform_tag",
        "requirements_lock_sha256",
        "python_archive",
        "python_sigstore_sha256",
        "python_sigstore_filename",
        "python_sigstore_size",
        "python_sigstore_identity",
        "python_sigstore_issuer",
        "python_sigstore_verification",
        "wheel_count",
        "wheel_inventory_sha256",
        "runtime_file_count",
        "dependency_file_count",
        "runtime_inventory_sha256",
        "dependency_inventory_sha256",
        "wheels",
        "runtime_files",
        "dependency_files",
    }
    if set(document) != required_keys:
        raise AutonomyServiceError("offline CPython manifest shape is invalid")
    if (
        document.get("schema_version") != 1
        or document.get("manifest_type") != "AAB4_WINDOWS_CP312_OFFLINE_IMAGE_V1"
        or document.get("python_version") != "3.12.10"
        or document.get("python_tag") != "cp312"
        or document.get("abi_tag") != "cp312"
        or document.get("platform_tag") != "win_amd64"
    ):
        raise AutonomyServiceError("offline CPython manifest header is invalid")
    digest_keys = (
        "requirements_lock_sha256",
        "python_sigstore_sha256",
        "wheel_inventory_sha256",
        "runtime_inventory_sha256",
        "dependency_inventory_sha256",
    )
    if any(
        not isinstance(document.get(key), str)
        or _HEX_64.fullmatch(cast(str, document.get(key))) is None
        for key in digest_keys
    ):
        raise AutonomyServiceError("offline CPython manifest digest is invalid")
    requirements_lock = path.parents[2] / "requirements.lock"
    if not secrets.compare_digest(
        _bounded_regular_file_sha256(requirements_lock, "offline requirements lock"),
        cast(str, document["requirements_lock_sha256"]),
    ) or not secrets.compare_digest(
        cast(str, document["requirements_lock_sha256"]),
        "131a763b9dfb50e511d7ac5bc682f8d15bcf2eb93dab4a9993fe00228a023e73",
    ):
        raise AutonomyServiceError("offline CPython requirements lock drifted")
    archive = document.get("python_archive")
    wheels = document.get("wheels")
    runtime_files = document.get("runtime_files")
    dependency_files = document.get("dependency_files")
    if (
        not isinstance(archive, Mapping)
        or not isinstance(wheels, list)
        or not isinstance(runtime_files, list)
        or not isinstance(dependency_files, list)
        or document.get("wheel_count") != 31
        or len(wheels) != 31
        or not isinstance(document.get("runtime_file_count"), int)
        or isinstance(document.get("runtime_file_count"), bool)
        or not isinstance(document.get("dependency_file_count"), int)
        or isinstance(document.get("dependency_file_count"), bool)
        or document["runtime_file_count"] != len(runtime_files)
        or document["dependency_file_count"] != len(dependency_files)
        or document["runtime_file_count"] != WINDOWS_TRUSTED_RUNTIME_FILE_COUNT
        or not 1 <= len(runtime_files) <= 10_000
        or not 1 <= len(dependency_files) <= 100_000
    ):
        raise AutonomyServiceError("offline CPython manifest inventory is invalid")

    def valid_name(value: object) -> bool:
        return (
            isinstance(value, str)
            and bool(value)
            and "/" not in value
            and "\\" not in value
            and value not in {".", ".."}
        )

    def valid_size(value: object, *, allow_zero: bool = False) -> bool:
        return (
            isinstance(value, int)
            and not isinstance(value, bool)
            and value >= (0 if allow_zero else 1)
        )

    def valid_digest(value: object) -> bool:
        return isinstance(value, str) and _HEX_64.fullmatch(value) is not None

    if not (
        archive.get("filename") == "python-3.12.10-embed-amd64.zip"
        and archive.get("size") == 11_133_606
        and valid_digest(archive.get("sha256"))
    ):
        raise AutonomyServiceError("offline CPython archive manifest is invalid")
    if (
        document.get("python_sigstore_filename")
        != "python-3.12.10-embed-amd64.zip.sigstore"
        or document.get("python_sigstore_size") != 4_915
        or not valid_digest(document.get("python_sigstore_sha256"))
        or document.get("python_sigstore_identity") != "thomas@python.org"
        or document.get("python_sigstore_issuer") != "https://accounts.google.com"
        or document.get("python_sigstore_verification")
        != "NOT_PERFORMED_PINNED_BUNDLE_ONLY"
    ):
        raise AutonomyServiceError("offline CPython Sigstore provenance is invalid")
    wheel_names: set[str] = set()
    for wheel in wheels:
        if (
            not isinstance(wheel, Mapping)
            or set(wheel) != {"distribution", "version", "filename", "size", "sha256"}
            or not all(
                isinstance(wheel.get(key), str) and bool(wheel.get(key))
                for key in ("distribution", "version")
            )
            or not valid_name(wheel.get("filename"))
            or not valid_size(wheel.get("size"))
            or not valid_digest(wheel.get("sha256"))
        ):
            raise AutonomyServiceError("offline CPython wheel manifest is invalid")
        wheel_filename = cast(str, wheel["filename"])
        if wheel_filename in wheel_names:
            raise AutonomyServiceError("offline CPython wheel manifest is invalid")
        wheel_names.add(wheel_filename)
    wheel_rows = [
        "\0".join(
            (
                cast(str, wheel["distribution"]),
                cast(str, wheel["version"]),
                cast(str, wheel["filename"]),
                str(wheel["size"]),
                cast(str, wheel["sha256"]),
            )
        )
        for wheel in wheels
    ]
    wheel_inventory_sha256 = hashlib.sha256(
        "\n".join(sorted(wheel_rows)).encode("utf-8")
    ).hexdigest()
    if not secrets.compare_digest(
        cast(str, document["wheel_inventory_sha256"]), wheel_inventory_sha256
    ) or not secrets.compare_digest(
        wheel_inventory_sha256, WINDOWS_OFFLINE_WHEEL_INVENTORY_SHA256
    ):
        raise AutonomyServiceError("offline CPython wheel inventory drifted")

    runtime_paths: set[str] = set()
    runtime_windows_paths: set[str] = set()
    for entry in runtime_files:
        if (
            not isinstance(entry, Mapping)
            or set(entry) != {"relative_path", "size", "sha256"}
            or not _valid_windows_inventory_relative_path(entry.get("relative_path"))
            or not valid_size(entry.get("size"), allow_zero=True)
            or not valid_digest(entry.get("sha256"))
        ):
            raise AutonomyServiceError("offline CPython runtime inventory is invalid")
        relative_path = cast(str, entry["relative_path"])
        windows_relative_path = relative_path.casefold()
        if (
            relative_path in runtime_paths
            or windows_relative_path in runtime_windows_paths
        ):
            raise AutonomyServiceError("offline CPython runtime inventory is invalid")
        runtime_paths.add(relative_path)
        runtime_windows_paths.add(windows_relative_path)
    dependency_paths: set[str] = set()
    dependency_windows_paths: set[str] = set()
    for entry in dependency_files:
        if (
            not isinstance(entry, Mapping)
            or set(entry)
            != {
                "relative_path",
                "size",
                "sha256",
                "wheel_filename",
                "archive_path",
                "install_scheme",
            }
            or not _valid_windows_inventory_relative_path(entry.get("relative_path"))
            or not valid_size(entry.get("size"), allow_zero=True)
            or not valid_digest(entry.get("sha256"))
            or not valid_name(entry.get("wheel_filename"))
            or cast(str, entry.get("wheel_filename")) not in wheel_names
            or not _valid_windows_inventory_relative_path(entry.get("archive_path"))
            or not isinstance(entry.get("install_scheme"), str)
            or not bool(entry.get("install_scheme"))
        ):
            raise AutonomyServiceError(
                "offline CPython dependency inventory is invalid"
            )
        relative_path = cast(str, entry["relative_path"])
        windows_relative_path = relative_path.casefold()
        if (
            relative_path in dependency_paths
            or windows_relative_path in dependency_windows_paths
        ):
            raise AutonomyServiceError(
                "offline CPython dependency inventory is invalid"
            )
        dependency_paths.add(relative_path)
        dependency_windows_paths.add(windows_relative_path)
    runtime_inventory_sha256 = _inventory_sha256(
        cast(Sequence[Mapping[str, object]], runtime_files),
        ("relative_path", "size", "sha256"),
    )
    dependency_inventory_sha256 = _inventory_sha256(
        cast(Sequence[Mapping[str, object]], dependency_files),
        (
            "relative_path",
            "size",
            "sha256",
            "wheel_filename",
            "archive_path",
            "install_scheme",
        ),
    )
    if not secrets.compare_digest(
        cast(str, document["runtime_inventory_sha256"]), runtime_inventory_sha256
    ) or not secrets.compare_digest(
        cast(str, document["dependency_inventory_sha256"]),
        dependency_inventory_sha256,
    ):
        raise AutonomyServiceError("offline CPython inventory aggregate drifted")
    return document, actual_sha256


def _verify_offline_image_tree(
    root: Path,
    entries: Sequence[Mapping[str, object]],
    *,
    name: str,
    excluded_subtrees: Sequence[Path] = (),
) -> None:
    """Prove one sealed ProgramData image tree is exactly its pinned inventory."""

    candidate_root = Path(root)
    if path_has_link_component(candidate_root):
        raise AutonomyServiceError(f"{name} contains a link or reparse component")
    try:
        resolved_root = candidate_root.resolve(strict=True)
    except OSError as exc:
        raise AutonomyServiceError(f"{name} is unavailable") from exc
    if resolved_root != candidate_root or not candidate_root.is_dir():
        raise AutonomyServiceError(f"{name} root is unsafe")
    expected: dict[str, tuple[int, str]] = {}
    for entry in entries:
        relative_path = cast(str, entry["relative_path"])
        expected[relative_path] = (
            cast(int, entry["size"]),
            cast(str, entry["sha256"]),
        )
    observed: set[str] = set()
    excluded = {Path(path) for path in excluded_subtrees}
    try:
        for directory, directories, filenames in os.walk(candidate_root):
            directory_path = Path(directory)
            if path_has_link_component(directory_path):
                raise AutonomyServiceError(
                    f"{name} contains a link or reparse component"
                )
            for child in list(directories):
                child_path = directory_path / child
                if child_path in excluded:
                    directories.remove(child)
                    continue
                if path_has_link_component(child_path):
                    raise AutonomyServiceError(
                        f"{name} contains a link or reparse component"
                    )
            for filename in filenames:
                path = directory_path / filename
                if path_has_link_component(path):
                    raise AutonomyServiceError(
                        f"{name} contains a link or reparse component"
                    )
                relative_path = path.relative_to(candidate_root).as_posix()
                if (
                    not _valid_windows_inventory_relative_path(relative_path)
                    or relative_path not in expected
                    or relative_path in observed
                ):
                    raise AutonomyServiceError(f"{name} contains an untrusted file")
                before = path.stat()
                if (
                    not stat.S_ISREG(before.st_mode)
                    or before.st_size > MAX_OFFLINE_IMAGE_MEMBER_BYTES
                ):
                    raise AutonomyServiceError(
                        f"{name} member is not a bounded regular file"
                    )
                digest = _bounded_regular_file_sha256(
                    path,
                    f"{name} member",
                    max_bytes=MAX_OFFLINE_IMAGE_MEMBER_BYTES,
                )
                after = path.stat()
                expected_size, expected_sha256 = expected[relative_path]
                if (
                    before.st_size != expected_size
                    or after.st_size != expected_size
                    or before.st_size != after.st_size
                    or not secrets.compare_digest(digest, expected_sha256)
                ):
                    raise AutonomyServiceError(f"{name} member integrity drifted")
                observed.add(relative_path)
    except OSError as exc:
        raise AutonomyServiceError(f"{name} cannot be enumerated safely") from exc
    if observed != set(expected):
        raise AutonomyServiceError(f"{name} inventory is incomplete")


def _trusted_release_source_manifest(
    expected_sha256: str,
) -> tuple[Mapping[str, object], str]:
    """Verify the exact held source closure that feeds the staged runtime image."""

    path = WINDOWS_RELEASE_SOURCE_MANIFEST
    if _HEX_64.fullmatch(expected_sha256) is None:
        raise AutonomyServiceError("release source manifest digest is invalid")
    actual_sha256 = _bounded_regular_file_sha256(path, "release source manifest")
    if not secrets.compare_digest(actual_sha256, expected_sha256):
        raise AutonomyServiceError("release source manifest integrity did not verify")
    raw = _verified_repository_file(
        path.parents[2],
        "ops/autonomy/windows-release-source-manifest.json",
        expected_sha256,
        name="release source manifest",
    )
    document = _strict_manifest_document(raw)
    if set(document) != {
        "schema_version",
        "manifest_type",
        "file_count",
        "aggregate_sha256",
        "files",
    }:
        raise AutonomyServiceError("release source manifest shape is invalid")
    files = document.get("files")
    if (
        document.get("schema_version") != 1
        or document.get("manifest_type") != "AAB4_WINDOWS_RELEASE_SOURCE_V1"
        or not isinstance(files, list)
        or document.get("file_count") != len(files)
        or not 10 <= len(files) <= 4096
        or not isinstance(document.get("aggregate_sha256"), str)
        or _HEX_64.fullmatch(cast(str, document.get("aggregate_sha256"))) is None
    ):
        raise AutonomyServiceError("release source manifest header is invalid")
    required_wrappers = {
        "ops/autonomy/Invoke-AutonomyPhase.ps1",
        "ops/autonomy/run_premarket.ps1",
        "ops/autonomy/run_session.ps1",
        "ops/autonomy/run_session_end.ps1",
        "ops/autonomy/run_nightly_autonomy.ps1",
        "ops/autonomy/run_weekly_autonomy.ps1",
        "ops/autonomy/run_watchdog.ps1",
        "ops/autonomy/run_dynamic_cohort_capture.ps1",
    }
    rows: list[Mapping[str, object]] = []
    seen_paths: set[str] = set()
    wrappers: set[str] = set()
    bootstrap_count = 0
    application_count = 0
    research_binding_count = 0
    r24_binding_count = 0
    r50_binding_count = 0
    r51_binding_count = 0
    r52_binding_count = 0
    r53_binding_count = 0
    r54_binding_count = 0
    r55_binding_count = 0
    r56_binding_count = 0
    r57_binding_count = 0
    r61_binding_count = 0
    root = path.parents[2]
    for entry in files:
        if (
            not isinstance(entry, Mapping)
            or set(entry) != {"relative_path", "role", "size", "sha256"}
            or not _valid_windows_inventory_relative_path(entry.get("relative_path"))
            or not isinstance(entry.get("role"), str)
            or not isinstance(entry.get("size"), int)
            or isinstance(entry.get("size"), bool)
            or not 0 <= cast(int, entry.get("size")) <= 64 * 1024 * 1024
            or not isinstance(entry.get("sha256"), str)
            or _HEX_64.fullmatch(cast(str, entry.get("sha256"))) is None
        ):
            raise AutonomyServiceError("release source manifest row is invalid")
        relative_path = cast(str, entry["relative_path"])
        role = cast(str, entry["role"])
        entry_size = cast(int, entry["size"])
        entry_sha256 = cast(str, entry["sha256"])
        if relative_path.casefold() in seen_paths:
            raise AutonomyServiceError("release source manifest duplicates a path")
        seen_paths.add(relative_path.casefold())
        if role == "bootstrap":
            valid_role_path = (
                relative_path == "ops/autonomy/Invoke-TrustedAutonomyBootstrap.ps1"
            )
            bootstrap_count += 1
        elif role == "wrapper":
            valid_role_path = relative_path in required_wrappers
            wrappers.add(relative_path)
        elif role == "application":
            valid_role_path = (
                re.fullmatch(
                    r"alpaca_bot/(?:[A-Za-z0-9_]+/)*[A-Za-z0-9_]+\.py", relative_path
                )
                is not None
            )
            application_count += 1
        elif role == "research_binding":
            ordinary_research_binding = (
                re.fullmatch(r"artifacts/research/[A-Za-z0-9_.-]+\.json", relative_path)
                is not None
            )
            r24_binding = relative_path == WINDOWS_R24_RELEASE_BINDING
            r50_binding = relative_path == WINDOWS_R50_RELEASE_BINDING
            r51_binding = relative_path == WINDOWS_R51_RELEASE_BINDING
            r52_binding = relative_path == WINDOWS_R52_RELEASE_BINDING
            r53_binding = relative_path == WINDOWS_R53_RELEASE_BINDING
            r54_binding = relative_path == WINDOWS_R54_RELEASE_BINDING
            r55_binding = relative_path == WINDOWS_R55_RELEASE_BINDING
            r56_binding = relative_path == WINDOWS_R56_RELEASE_BINDING
            r57_binding = relative_path == WINDOWS_R57_RELEASE_BINDING
            r61_binding = relative_path == WINDOWS_R61_RELEASE_BINDING
            valid_role_path = (
                ordinary_research_binding
                or r24_binding
                or r50_binding
                or r51_binding
                or r52_binding
                or r53_binding
                or r54_binding
                or r55_binding
                or r56_binding
                or r57_binding
                or r61_binding
            )
            research_binding_count += 1
            if r24_binding:
                r24_binding_count += 1
            if r50_binding:
                r50_binding_count += 1
            if r51_binding:
                r51_binding_count += 1
            if r52_binding:
                r52_binding_count += 1
            if r53_binding:
                r53_binding_count += 1
            if r54_binding:
                r54_binding_count += 1
            if r55_binding:
                r55_binding_count += 1
            if r56_binding:
                r56_binding_count += 1
            if r57_binding:
                r57_binding_count += 1
            if r61_binding:
                r61_binding_count += 1
        else:
            valid_role_path = False
        if not valid_role_path:
            raise AutonomyServiceError("release source manifest role is invalid")
        candidate = root.joinpath(*PurePosixPath(relative_path).parts)
        if path_has_link_component(candidate):
            raise AutonomyServiceError("release source manifest member is unsafe")
        try:
            resolved_root = root.resolve(strict=True)
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(resolved_root)
            metadata = candidate.stat()
        except (OSError, ValueError) as exc:
            raise AutonomyServiceError(
                "release source manifest member is unavailable"
            ) from exc
        if (
            resolved != candidate
            or not stat.S_ISREG(metadata.st_mode)
            or metadata.st_size != entry_size
            or not secrets.compare_digest(
                _bounded_regular_file_sha256(
                    candidate,
                    "release source manifest member",
                    max_bytes=64 * 1024 * 1024,
                ),
                entry_sha256,
            )
        ):
            raise AutonomyServiceError("release source manifest member drifted")
        rows.append(cast(Mapping[str, object], entry))
    if (
        wrappers != required_wrappers
        or bootstrap_count != 1
        or application_count < 1
        or research_binding_count < 1
        or r24_binding_count != 1
        or r50_binding_count != 1
        or r51_binding_count != 1
        or r52_binding_count != 1
        or r53_binding_count != 1
        or r54_binding_count != 1
        or r55_binding_count != 1
        or r56_binding_count != 1
        or r57_binding_count != 1
        or r61_binding_count != 1
        or not secrets.compare_digest(
            cast(str, document["aggregate_sha256"]),
            _inventory_sha256(rows, ("relative_path", "role", "size", "sha256")),
        )
    ):
        raise AutonomyServiceError("release source manifest inventory drifted")
    return document, actual_sha256


def _trusted_installed_image_inventory(
    manifest: Mapping[str, object],
    offline_manifest: Mapping[str, object],
    *,
    verifier: Callable[[Path, str], bool],
) -> Mapping[str, object]:
    """Verify the sealed Bootstrap image inventory against the offline source map."""

    path = WINDOWS_TRUSTED_IMAGE_INVENTORY
    expected_sha256 = manifest.get("trusted_image_inventory_sha256")
    if (
        not isinstance(expected_sha256, str)
        or _HEX_64.fullmatch(expected_sha256) is None
    ):
        raise AutonomyServiceError("protected Python image inventory digest is invalid")
    if not verifier(path, expected_sha256):
        raise AutonomyServiceError("protected Python image inventory did not verify")
    actual_sha256 = _bounded_regular_file_sha256(
        path, "protected Python image inventory"
    )
    if not secrets.compare_digest(actual_sha256, expected_sha256):
        raise AutonomyServiceError("protected Python image inventory did not verify")
    try:
        raw = path.read_bytes()
    except OSError as exc:
        raise AutonomyServiceError(
            "protected Python image inventory is unavailable"
        ) from exc
    if not secrets.compare_digest(hashlib.sha256(raw).hexdigest(), expected_sha256):
        raise AutonomyServiceError(
            "protected Python image inventory changed while reading"
        )
    document = _strict_manifest_document(raw)
    required_keys = {
        "schema_version",
        "inventory_type",
        "runtime_root",
        "dependency_root",
        "source_root",
        "runtime_file_count",
        "runtime_inventory_sha256",
        "dependency_file_count",
        "dependency_content_inventory_sha256",
        "source_file_count",
        "file_count",
        "aggregate_sha256",
        "files",
    }
    if set(document) != required_keys:
        raise AutonomyServiceError("protected Python image inventory shape is invalid")
    if (
        document.get("schema_version") != 2
        or document.get("inventory_type") != "AAB4_PROTECTED_PYTHON_IMAGE_V2"
        or _normalized_windows_path(document.get("runtime_root"))
        != _normalized_windows_path(WINDOWS_TRUSTED_PYTHON_ROOT)
        or _normalized_windows_path(document.get("dependency_root"))
        != _normalized_windows_path(WINDOWS_TRUSTED_DEPENDENCY_ROOT)
        or _normalized_windows_path(document.get("source_root"))
        != _normalized_windows_path(WINDOWS_TRUSTED_SOURCE_ROOT)
    ):
        raise AutonomyServiceError("protected Python image inventory header is invalid")
    files = document.get("files")
    if not isinstance(files, list):
        raise AutonomyServiceError("protected Python image inventory rows are invalid")
    count_fields = (
        "runtime_file_count",
        "dependency_file_count",
        "source_file_count",
        "file_count",
    )
    digest_fields = (
        "runtime_inventory_sha256",
        "dependency_content_inventory_sha256",
        "aggregate_sha256",
    )
    if (
        any(
            not isinstance(document.get(field), int)
            or isinstance(document.get(field), bool)
            or cast(int, document.get(field)) < 1
            for field in count_fields
        )
        or any(
            not isinstance(document.get(field), str)
            or _HEX_64.fullmatch(cast(str, document.get(field))) is None
            for field in digest_fields
        )
        or document["file_count"] != len(files)
        or not 1 <= len(files) <= 100_000
    ):
        raise AutonomyServiceError(
            "protected Python image inventory bounds are invalid"
        )
    rows_by_scope: dict[str, list[Mapping[str, object]]] = {
        "runtime": [],
        "dependency": [],
        "source": [],
    }
    seen_paths: dict[str, set[str]] = {scope: set() for scope in rows_by_scope}
    prior_sort_key: tuple[str, str] | None = None
    for row in files:
        if (
            not isinstance(row, Mapping)
            or set(row) != {"scope", "relative_path", "size", "sha256"}
            or row.get("scope") not in rows_by_scope
            or not _valid_windows_inventory_relative_path(row.get("relative_path"))
            or not isinstance(row.get("size"), int)
            or isinstance(row.get("size"), bool)
            or cast(int, row.get("size")) < 0
            or not isinstance(row.get("sha256"), str)
            or _HEX_64.fullmatch(cast(str, row.get("sha256"))) is None
        ):
            raise AutonomyServiceError(
                "protected Python image inventory row is invalid"
            )
        scope = cast(str, row["scope"])
        relative_path = cast(str, row["relative_path"])
        sort_key = (scope, relative_path)
        if prior_sort_key is not None and sort_key <= prior_sort_key:
            raise AutonomyServiceError(
                "protected Python image inventory order is invalid"
            )
        prior_sort_key = sort_key
        folded_path = relative_path.casefold()
        if folded_path in seen_paths[scope]:
            raise AutonomyServiceError(
                "protected Python image inventory duplicates a path"
            )
        seen_paths[scope].add(folded_path)
        rows_by_scope[scope].append(cast(Mapping[str, object], row))
    expected_runtime_count = offline_manifest["runtime_file_count"]
    expected_dependency_count = offline_manifest["dependency_file_count"]
    expected_runtime_inventory = offline_manifest["runtime_inventory_sha256"]
    expected_dependency_content_inventory = _inventory_sha256(
        cast(Sequence[Mapping[str, object]], offline_manifest["dependency_files"]),
        ("relative_path", "size", "sha256"),
    )
    if (
        expected_runtime_count != WINDOWS_TRUSTED_RUNTIME_FILE_COUNT
        or document["runtime_file_count"] != expected_runtime_count
        or document["dependency_file_count"] != expected_dependency_count
        or document["source_file_count"] != len(rows_by_scope["source"])
        or document["runtime_file_count"] != len(rows_by_scope["runtime"])
        or document["dependency_file_count"] != len(rows_by_scope["dependency"])
        or not secrets.compare_digest(
            cast(str, document["runtime_inventory_sha256"]),
            cast(str, expected_runtime_inventory),
        )
        or not secrets.compare_digest(
            cast(str, document["runtime_inventory_sha256"]),
            _inventory_sha256(
                rows_by_scope["runtime"], ("relative_path", "size", "sha256")
            ),
        )
        or not secrets.compare_digest(
            cast(str, document["dependency_content_inventory_sha256"]),
            expected_dependency_content_inventory,
        )
        or not secrets.compare_digest(
            cast(str, document["dependency_content_inventory_sha256"]),
            _inventory_sha256(
                rows_by_scope["dependency"], ("relative_path", "size", "sha256")
            ),
        )
        or not secrets.compare_digest(
            cast(str, document["aggregate_sha256"]),
            _inventory_sha256(
                cast(Sequence[Mapping[str, object]], files),
                ("scope", "relative_path", "size", "sha256"),
            ),
        )
    ):
        raise AutonomyServiceError("protected Python image inventory drifted")
    _verify_offline_image_tree(
        WINDOWS_TRUSTED_PYTHON_ROOT,
        rows_by_scope["runtime"],
        name="sealed Bootstrap CPython runtime",
        excluded_subtrees=(WINDOWS_TRUSTED_DEPENDENCY_ROOT,),
    )
    _verify_offline_image_tree(
        WINDOWS_TRUSTED_DEPENDENCY_ROOT,
        rows_by_scope["dependency"],
        name="sealed Bootstrap CPython dependencies",
    )
    _verify_offline_image_tree(
        WINDOWS_TRUSTED_SOURCE_ROOT,
        rows_by_scope["source"],
        name="sealed Bootstrap Python source",
    )
    return document


def _windows_trusted_manifest_integrity_is_valid(
    manifest: Mapping[str, object],
    *,
    verifier: Callable[[Path, str], bool],
) -> bool:
    """Prove every executable and Python import artifact before task trust.

    This is deliberately independent of the Scheduler re-query.  A valid task
    which points at a valid administrator-owned launcher is insufficient if the
    launcher's cmd/PowerShell/Python/import-map chain has drifted.
    """

    try:
        for field, expected in _windows_trusted_manifest_expectations().items():
            observed = manifest.get(field)
            if field.endswith(("_path", "_root")):
                if _normalized_windows_path(observed) != _normalized_windows_path(
                    expected
                ):
                    return False
            elif observed != expected:
                return False
        image_file_count = manifest.get("trusted_image_file_count")
        if (
            not isinstance(image_file_count, int)
            or isinstance(image_file_count, bool)
            or not 1 <= image_file_count <= 100_000
        ):
            return False
        for path_field, path in _windows_trusted_manifest_paths().items():
            digest_field = path_field.removesuffix("_path") + "_sha256"
            digest = manifest.get(digest_field)
            if not isinstance(digest, str) or _HEX_64.fullmatch(digest) is None:
                return False
            if not verifier(path, digest):
                return False
        committed_manifest_sha256 = str(
            manifest.get("trusted_offline_committed_manifest_sha256", "")
        )
        sealed_manifest_sha256 = str(
            manifest.get("trusted_offline_sealed_manifest_sha256", "")
        )
        if (
            not secrets.compare_digest(
                committed_manifest_sha256,
                WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256,
            )
            or not secrets.compare_digest(
                sealed_manifest_sha256,
                WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256,
            )
            or not secrets.compare_digest(
                committed_manifest_sha256, sealed_manifest_sha256
            )
        ):
            return False
        offline_manifest, offline_manifest_sha256 = _trusted_offline_cp312_manifest(
            WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256
        )
        release_manifest, release_manifest_sha256 = _trusted_release_source_manifest(
            str(manifest.get("trusted_release_manifest_sha256", ""))
        )
        _verify_offline_image_tree(
            WINDOWS_OFFLINE_IMAGE_ROOT / "runtime",
            cast(Sequence[Mapping[str, object]], offline_manifest["runtime_files"]),
            name="sealed offline CPython runtime",
        )
        _verify_offline_image_tree(
            WINDOWS_OFFLINE_IMAGE_ROOT / "dependencies",
            cast(Sequence[Mapping[str, object]], offline_manifest["dependency_files"]),
            name="sealed offline CPython dependencies",
        )
        if not verifier(
            WINDOWS_OFFLINE_INSTALLED_MANIFEST,
            WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256,
        ) or not secrets.compare_digest(
            _bounded_regular_file_sha256(
                WINDOWS_OFFLINE_INSTALLED_MANIFEST,
                "sealed offline CPython manifest",
            ),
            WINDOWS_OFFLINE_RUNTIME_MANIFEST_SHA256,
        ):
            return False
        installed_inventory = _trusted_installed_image_inventory(
            manifest, offline_manifest, verifier=verifier
        )
        offline_archive = offline_manifest.get("python_archive")
        if not isinstance(offline_archive, Mapping):
            return False
        expected_offline_fields = {
            "trusted_offline_committed_manifest_sha256": offline_manifest_sha256,
            "trusted_offline_sealed_manifest_sha256": offline_manifest_sha256,
            "trusted_offline_requirements_lock_sha256": offline_manifest[
                "requirements_lock_sha256"
            ],
            "trusted_offline_python_archive_filename": offline_archive["filename"],
            "trusted_offline_python_archive_size": offline_archive["size"],
            "trusted_offline_python_archive_sha256": offline_archive["sha256"],
            "trusted_offline_python_sigstore_sha256": offline_manifest[
                "python_sigstore_sha256"
            ],
            "trusted_offline_python_sigstore_filename": offline_manifest[
                "python_sigstore_filename"
            ],
            "trusted_offline_python_sigstore_size": offline_manifest[
                "python_sigstore_size"
            ],
            "trusted_offline_python_sigstore_identity": offline_manifest[
                "python_sigstore_identity"
            ],
            "trusted_offline_python_sigstore_issuer": offline_manifest[
                "python_sigstore_issuer"
            ],
            "trusted_offline_python_sigstore_verification": (
                "NOT_PERFORMED_PINNED_BUNDLE_ONLY"
            ),
            "trusted_offline_wheel_count": offline_manifest["wheel_count"],
            "trusted_offline_wheel_inventory_sha256": offline_manifest[
                "wheel_inventory_sha256"
            ],
            "trusted_offline_runtime_file_count": offline_manifest[
                "runtime_file_count"
            ],
            "trusted_offline_dependency_file_count": offline_manifest[
                "dependency_file_count"
            ],
            "trusted_offline_runtime_inventory_sha256": offline_manifest[
                "runtime_inventory_sha256"
            ],
            "trusted_offline_dependency_inventory_sha256": offline_manifest[
                "dependency_inventory_sha256"
            ],
            "trusted_runtime_file_count": installed_inventory["runtime_file_count"],
            "trusted_runtime_inventory_sha256": installed_inventory[
                "runtime_inventory_sha256"
            ],
            "trusted_dependency_file_count": installed_inventory[
                "dependency_file_count"
            ],
            "trusted_dependency_content_inventory_sha256": installed_inventory[
                "dependency_content_inventory_sha256"
            ],
            "trusted_image_file_count": installed_inventory["file_count"],
            "trusted_image_inventory_aggregate_sha256": installed_inventory[
                "aggregate_sha256"
            ],
            "trusted_release_manifest_sha256": release_manifest_sha256,
            "trusted_release_file_count": release_manifest["file_count"],
            "trusted_release_inventory_sha256": release_manifest["aggregate_sha256"],
        }
        if any(
            manifest.get(field) != expected
            for field, expected in expected_offline_fields.items()
        ):
            return False
    except (AutonomyServiceError, OSError, ValueError):
        return False
    return True


def _trigger_local_time(trigger: Mapping[str, object]) -> tuple[int, int] | None:
    raw = str(trigger.get("StartBoundary", ""))
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError:
        return None
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone()
    if parsed.second != 0 or parsed.microsecond != 0:
        return None
    return parsed.hour, parsed.minute


def _watchdog_start_boundary_is_valid(value: object) -> bool:
    """Accept the exact registered watchdog instant, including its seconds."""

    raw = str(value)
    if _WINDOWS_TRIGGER_BOUNDARY.fullmatch(raw) is None:
        return False
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.microsecond == 0


def _validate_windows_task_payload(
    payload: object,
    *,
    repository_root: Path,
    system_directory: Path,
    expected_watchdog_start_boundary: str,
    expected_contract_sha256: str,
) -> bool:
    """Validate the complete, sanitized Task Scheduler query result."""

    if not isinstance(payload, Mapping):
        return False
    current_user_sid = str(payload.get("CurrentUserSid", "")).strip()
    raw_tasks = payload.get("Tasks")
    if _WINDOWS_SID.fullmatch(current_user_sid) is None or not isinstance(
        raw_tasks, list
    ):
        return False
    if len(raw_tasks) != len(REQUIRED_TASK_NAMES) or any(
        not isinstance(item, Mapping) for item in raw_tasks
    ):
        return False
    tasks = {str(item.get("Name", "")): item for item in raw_tasks}
    if set(tasks) != set(REQUIRED_TASK_NAMES):
        return False

    del repository_root
    expected_execute = _normalized_windows_path(
        Path(ntpath.join(str(system_directory), "cmd.exe"))
    )
    if _HEX_64.fullmatch(expected_contract_sha256) is None:
        return False
    expected_working_directory = _normalized_windows_path(WINDOWS_BOOTSTRAP_ROOT)
    expected_launcher = WINDOWS_NATIVE_LAUNCHER

    for name in REQUIRED_TASK_NAMES:
        item = tasks[name]
        expected_arguments = (
            "/D /Q /V:OFF /C "
            f'""{expected_launcher}" "{name}" '
            f'"{expected_contract_sha256}" """'
        )
        raw_task_security_rules = item.get("TaskSecurityRules")
        if not isinstance(raw_task_security_rules, list) or any(
            not isinstance(rule, Mapping) for rule in raw_task_security_rules
        ):
            return False
        security_rules = {
            str(rule.get("IdentitySid", "")): rule for rule in raw_task_security_rules
        }
        expected_security_masks = {
            "S-1-5-18": 0x10000000,
            "S-1-5-32-544": 0x10000000,
            current_user_sid: 0xA0000000,
        }
        security_valid = (
            str(item.get("TaskSecurityOwnerSid", "")) == "S-1-5-32-544"
            and item.get("TaskSecurityProtected") is True
            and set(security_rules) == set(expected_security_masks)
            and all(
                str(security_rules[sid].get("AceQualifier", "")) == "AccessAllowed"
                and security_rules[sid].get("IsInherited") is False
                and int(security_rules[sid].get("AccessMaskUnsigned", -1)) == mask
                for sid, mask in expected_security_masks.items()
            )
        )
        if (
            str(item.get("Path", "")) != TASK_PATH
            or _WINDOWS_SID.fullmatch(str(item.get("UserSid", ""))) is None
            or str(item.get("UserSid", "")) != current_user_sid
            or str(item.get("RunLevel", "")).casefold() != "limited"
            or str(item.get("LogonType", "")).casefold() != "s4u"
            or str(item.get("State", "")).casefold() == "disabled"
            or item.get("Enabled") is not True
            or int(item.get("ActionCount", 0)) != 1
            or _normalized_windows_path(item.get("Execute", "")) != expected_execute
            or str(item.get("Arguments", "")) != expected_arguments
            or _normalized_windows_path(item.get("WorkingDirectory", ""))
            != expected_working_directory
            or not security_valid
            or str(item.get("MultipleInstances", "")).casefold() != "ignorenew"
            or int(item.get("RestartCount", 0)) != 3
            or int(item.get("RestartIntervalSeconds", 0)) != 60
            or int(item.get("ExecutionTimeLimitSeconds", 0)) != 8 * 60 * 60
            or item.get("StartWhenAvailable") is not True
            or item.get("WakeToRun") is not True
            or item.get("DisallowStartIfOnBatteries") is not False
            or item.get("StopIfGoingOnBatteries") is not False
            or str(item.get("Description", "")) != f"Alpaca paper-only autonomy: {name}"
        ):
            return False

        raw_triggers = item.get("Triggers")
        if not isinstance(raw_triggers, list) or any(
            not isinstance(trigger, Mapping) for trigger in raw_triggers
        ):
            return False
        triggers = list(raw_triggers)
        if any(trigger.get("Enabled") is not True for trigger in triggers):
            return False
        if name == "Watchdog":
            if len(triggers) != 2:
                return False
            by_type = {str(trigger.get("Type", "")): trigger for trigger in triggers}
            if set(by_type) != {"MSFT_TaskBootTrigger", "MSFT_TaskTimeTrigger"}:
                return False
            boot = by_type["MSFT_TaskBootTrigger"]
            repeated = by_type["MSFT_TaskTimeTrigger"]
            if (
                int(boot.get("DelaySeconds", 0)) != 0
                or bool(str(boot.get("StartBoundary", "")))
                or int(boot.get("RandomDelaySeconds", 0)) != 0
                or int(boot.get("RepetitionIntervalSeconds", 0)) != 0
                or int(boot.get("RepetitionDurationSeconds", 0)) != 0
                or str(repeated.get("StartBoundary", ""))
                != expected_watchdog_start_boundary
                or not _watchdog_start_boundary_is_valid(
                    repeated.get("StartBoundary", "")
                )
                or int(repeated.get("DelaySeconds", 0)) != 0
                or int(repeated.get("RandomDelaySeconds", 0)) != 0
                or int(repeated.get("RepetitionIntervalSeconds", 0)) != 5 * 60
                or int(repeated.get("RepetitionDurationSeconds", 0))
                != 3650 * 24 * 60 * 60
                or repeated.get("StopAtDurationEnd") is not True
            ):
                return False
            continue

        if len(triggers) != 1:
            return False
        trigger = triggers[0]
        expected_time = TASK_LOCAL_TIMES[name]
        if _trigger_local_time(trigger) != expected_time:
            return False
        if name == "Weekly":
            if (
                str(trigger.get("Type", "")) != "MSFT_TaskWeeklyTrigger"
                or int(trigger.get("DaysOfWeek", 0)) != 1
                or int(trigger.get("WeeksInterval", 0)) != 1
            ):
                return False
        elif (
            str(trigger.get("Type", "")) != "MSFT_TaskDailyTrigger"
            or int(trigger.get("DaysInterval", 0)) != 1
        ):
            return False
        if (
            int(trigger.get("DelaySeconds", 0)) != 0
            or int(trigger.get("RandomDelaySeconds", 0)) != 0
            or int(trigger.get("RepetitionIntervalSeconds", 0)) != 0
            or int(trigger.get("RepetitionDurationSeconds", 0)) != 0
        ):
            return False
    return True


@dataclass(frozen=True, slots=True)
class ServicePaths:
    state_root: Path

    @property
    def autonomy_root(self) -> Path:
        return self.state_root / "autonomy"

    @property
    def autonomy_database(self) -> Path:
        return self.autonomy_root / "autonomy.sqlite3"

    @property
    def scheduler_database(self) -> Path:
        return self.state_root / "scheduler.sqlite3"

    @property
    def task_receipt(self) -> Path:
        return self.autonomy_root / "windows_tasks.json"

    @property
    def heartbeat(self) -> Path:
        return self.autonomy_root / "heartbeat.json"

    @property
    def latest_status(self) -> Path:
        return self.autonomy_root / "latest_status.json"


@dataclass(frozen=True, slots=True)
class PrivateAclVerification:
    """Sanitized result of the bounded private-state ACL proof."""

    valid: bool
    reason_code: str
    enumerated_entry_count: int = 0
    acl_target_count: int = 0

    def __bool__(self) -> bool:
        return self.valid


class AutonomyService:
    """Durable, sanitized orchestration around the broker-neutral controller."""

    def __init__(
        self,
        state_root: Path,
        *,
        now: Callable[[], datetime] | None = None,
        phase_runner: object | None = None,
        task_verifier: Callable[[str, str], bool] | None = None,
        task_absence_verifier: Callable[[], bool] | None = None,
        private_acl_verifier: Callable[[], bool | PrivateAclVerification] | None = None,
        bootstrap_integrity_verifier: Callable[[Path, str], bool] | None = None,
        dynamic_capture_integrity_verifier: (
            Callable[[Path], Mapping[str, object]] | None
        ) = None,
    ) -> None:
        selected_state_root = Path(state_root)
        # Linux host proof is deliberately first: no controller, scheduler,
        # phase store, .env reader, or client-capable composition may run first.
        if sys.platform.startswith("linux"):
            from .render_host_contract import is_render_background_worker

            if is_render_background_worker():
                from .render_host_contract import (
                    RenderHostContractError,
                    require_render_runtime_contract,
                )

                try:
                    require_render_runtime_contract(selected_state_root)
                except RenderHostContractError as exc:
                    raise AutonomyServiceError(
                        "the Render runtime host contract did not verify"
                    ) from exc
            else:
                from .linux_host_contract import (
                    LinuxHostContractError,
                    require_linux_runtime_contract,
                )

                try:
                    require_linux_runtime_contract(selected_state_root)
                except LinuxHostContractError as exc:
                    raise AutonomyServiceError(
                        "the Linux runtime host contract did not verify"
                    ) from exc
        elif sys.platform != "win32":
            raise AutonomyServiceError("the autonomy host platform is unsupported")
        self.paths = ServicePaths(selected_state_root.resolve())
        self._now = now or (lambda: datetime.now(UTC))
        self.controller = AutonomyController(
            self.paths.autonomy_database, now=self._now
        )
        self.scheduler = LocalScheduler(self.paths.scheduler_database, now=self._now)
        self._task_verifier = task_verifier or self._verify_windows_task_set
        self._task_absence_verifier = (
            task_absence_verifier or self._verify_windows_task_set_absent
        )
        self._private_acl_verifier = (
            private_acl_verifier or self._verify_private_acl_contract
        )
        self._bootstrap_integrity_verifier = bootstrap_integrity_verifier or (
            lambda path, expected: (
                _bounded_regular_file_sha256(path, "trusted Windows bootstrap file")
                == expected
            )
        )
        self._dynamic_capture_integrity_verifier = (
            dynamic_capture_integrity_verifier
            or _verify_dynamic_cohort_capture_runtime_integrity
        )
        if phase_runner is None:
            # Lazy import preserves a broker-free/read-only import boundary for
            # status and bootstrap.  The production runner itself invokes only
            # fixed local CLI workflows and never accepts external gate facts.
            from .autonomy_runtime import (
                AutonomyOwnedResearchWorkflowInvoker,
                ProductionPhaseRunner,
            )

            phase_runner = ProductionPhaseRunner(
                state_root=self.paths.state_root,
                repository_root=REPOSITORY_ROOT,
                now=self._now,
                controller=self.controller,
                runtime_entry_authority_refresher=(
                    self._require_current_runtime_contract
                ),
                invoker=AutonomyOwnedResearchWorkflowInvoker(
                    repository_root=REPOSITORY_ROOT,
                    state_root=self.paths.state_root,
                ),
            )
        self.phase_runner = phase_runner

    @staticmethod
    def _run_windows_json_query_with_status(
        script: str,
        *,
        timeout_seconds: int = WINDOWS_JSON_QUERY_TIMEOUT_SECONDS,
    ) -> tuple[object | None, str]:
        if os.name != "nt":
            return None, "WINDOWS_QUERY_UNAVAILABLE"
        try:
            powershell = Path(
                ntpath.join(
                    str(_windows_system_directory()),
                    "WindowsPowerShell",
                    "v1.0",
                    "powershell.exe",
                )
            )
            completed = subprocess.run(
                [
                    str(powershell),
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    "Invoke-Expression ([Console]::In.ReadToEnd())",
                ],
                check=False,
                capture_output=True,
                input=script,
                text=True,
                timeout=timeout_seconds,
            )
            if completed.returncode != 0:
                return None, "WINDOWS_QUERY_FAILED"
            return json.loads(completed.stdout), "WINDOWS_QUERY_SUCCEEDED"
        except subprocess.TimeoutExpired:
            return None, "WINDOWS_QUERY_TIMEOUT"
        except (OSError, subprocess.SubprocessError, json.JSONDecodeError):
            return None, "WINDOWS_QUERY_FAILED"

    @staticmethod
    def _run_windows_json_query(script: str) -> object | None:
        payload, _reason_code = AutonomyService._run_windows_json_query_with_status(
            script
        )
        return payload

    @staticmethod
    def _verify_windows_task_set(
        expected_watchdog_start_boundary: str,
        expected_contract_sha256: str,
    ) -> bool:
        """Independently re-query and prove the complete scheduler contract."""

        script = (
            "$ErrorActionPreference='Stop';"
            "function Get-Seconds($value){"
            "if([string]::IsNullOrWhiteSpace([string]$value)){return 0};"
            "try{return [int64][Xml.XmlConvert]::ToTimeSpan([string]$value).TotalSeconds}"
            "catch{return -1}};"
            "function Get-Sid($value){"
            "if([string]::IsNullOrWhiteSpace([string]$value)){return ''};"
            "try{return ([Security.Principal.NTAccount]::new([string]$value))."
            "Translate([Security.Principal.SecurityIdentifier]).Value}"
            "catch{try{return ([Security.Principal.SecurityIdentifier]::new("
            "[string]$value)).Value}catch{return ''}}};"
            "$currentIdentity=[Security.Principal.WindowsIdentity]::GetCurrent();"
            "$scheduler=New-Object -ComObject 'Schedule.Service';"
            "$scheduler.Connect();"
            f"$taskFolder=$scheduler.GetFolder('{TASK_PATH}');"
            f"$tasks=@(Get-ScheduledTask -TaskPath '{TASK_PATH}' -ErrorAction Stop);"
            "$items=@();"
            "foreach($task in $tasks){"
            "$registered=$taskFolder.GetTask([string]$task.TaskName);"
            "$rawSecurity=[Security.AccessControl.RawSecurityDescriptor]::new("
            "[string]$registered.GetSecurityDescriptor(7));"
            "$securityRules=@();foreach($ace in @($rawSecurity.DiscretionaryAcl)){"
            "$securityRules += [pscustomobject]@{"
            "IdentitySid=[string]$ace.SecurityIdentifier.Value;"
            "AceQualifier=[string]$ace.AceQualifier;"
            "IsInherited=[bool]$ace.IsInherited;"
            "AccessMaskUnsigned=[uint64]([uint32]$ace.AccessMask)}};"
            "$actions=@($task.Actions);$triggers=@();"
            "foreach($trigger in @($task.Triggers)){"
            "$triggers += [pscustomobject]@{"
            "Type=[string]$trigger.CimClass.CimClassName;"
            "Enabled=[bool]$trigger.Enabled;"
            "StartBoundary=[string]$trigger.StartBoundary;"
            "DaysInterval=[int]$trigger.DaysInterval;"
            "DaysOfWeek=[int]$trigger.DaysOfWeek;"
            "WeeksInterval=[int]$trigger.WeeksInterval;"
            "DelaySeconds=(Get-Seconds $trigger.Delay);"
            "RandomDelaySeconds=(Get-Seconds $trigger.RandomDelay);"
            "RepetitionIntervalSeconds=(Get-Seconds $trigger.Repetition.Interval);"
            "RepetitionDurationSeconds=(Get-Seconds $trigger.Repetition.Duration);"
            "StopAtDurationEnd=[bool]$trigger.Repetition.StopAtDurationEnd}};"
            "$action=if($actions.Count -eq 1){$actions[0]}else{$null};"
            "$items += [pscustomobject]@{"
            "Name=[string]$task.TaskName;Path=[string]$task.TaskPath;"
            "Description=[string]$task.Description;State=[string]$task.State;"
            "UserId=[string]$task.Principal.UserId;"
            "UserSid=(Get-Sid $task.Principal.UserId);"
            "RunLevel=[string]$task.Principal.RunLevel;"
            "LogonType=[string]$task.Principal.LogonType;"
            "Enabled=[bool]$task.Settings.Enabled;"
            "MultipleInstances=[string]$task.Settings.MultipleInstances;"
            "RestartCount=[int]$task.Settings.RestartCount;"
            "RestartIntervalSeconds=(Get-Seconds $task.Settings.RestartInterval);"
            "ExecutionTimeLimitSeconds=(Get-Seconds $task.Settings.ExecutionTimeLimit);"
            "StartWhenAvailable=[bool]$task.Settings.StartWhenAvailable;"
            "WakeToRun=[bool]$task.Settings.WakeToRun;"
            "DisallowStartIfOnBatteries=[bool]$task.Settings.DisallowStartIfOnBatteries;"
            "StopIfGoingOnBatteries=[bool]$task.Settings.StopIfGoingOnBatteries;"
            "ActionCount=$actions.Count;Execute=[string]$action.Execute;"
            "Arguments=[string]$action.Arguments;"
            "WorkingDirectory=[string]$action.WorkingDirectory;"
            "TaskSecurityOwnerSid=[string]$rawSecurity.Owner.Value;"
            "TaskSecurityProtected=[bool](($rawSecurity.ControlFlags -band "
            "[Security.AccessControl.ControlFlags]::DiscretionaryAclProtected) -ne 0);"
            "TaskSecurityRules=@($securityRules);"
            "Triggers=@($triggers)};"
            "};"
            "$payload=[pscustomobject]@{"
            "CurrentUser=$currentIdentity.Name;"
            "CurrentUserSid=$currentIdentity.User.Value;"
            "Tasks=@($items)};"
            "$payload | ConvertTo-Json -Depth 8 -Compress"
        )
        payload = AutonomyService._run_windows_json_query(script)
        try:
            return _validate_windows_task_payload(
                payload,
                repository_root=REPOSITORY_ROOT,
                system_directory=_windows_system_directory(),
                expected_watchdog_start_boundary=expected_watchdog_start_boundary,
                expected_contract_sha256=expected_contract_sha256,
            )
        except (TypeError, ValueError, OSError):
            return False

    @staticmethod
    def _verify_windows_task_set_absent() -> bool:
        script = (
            "$ErrorActionPreference='Stop';"
            f"$tasks=@(Get-ScheduledTask -TaskPath '{TASK_PATH}' "
            "-ErrorAction SilentlyContinue);"
            "[pscustomobject]@{Absent=($tasks.Count -eq 0)} | "
            "ConvertTo-Json -Compress"
        )
        payload = AutonomyService._run_windows_json_query(script)
        return isinstance(payload, Mapping) and payload.get("Absent") is True

    def _private_acl_boundary_targets(
        self,
    ) -> tuple[
        tuple[tuple[Path, bool], ...],
        tuple[tuple[Path, bool], ...],
    ]:
        """Return the fixed Windows execution boundary, never cold evidence.

        Required targets exist before an installed scheduled invocation can be
        trusted.  Optional targets are mutable runtime objects that are created
        lazily; if present, their exact handle, final path, owner, and DACL are
        verified.  No descendant tree is enumerated.  Private mutable parents
        protect bounded session buffers, while cold evidence is independently
        hash/provenance verified at each consumption boundary.
        """

        state_root = self.paths.state_root
        autonomy_root = self.paths.autonomy_root
        repository_targets = (
            (REPOSITORY_ROOT, True),
            (REPOSITORY_ROOT / "ops" / "autonomy" / "Invoke-AutonomyPhase.ps1", False),
            *(
                (REPOSITORY_ROOT / "ops" / "autonomy" / wrapper, False)
                for wrapper in TASK_WRAPPERS.values()
            ),
            (REPOSITORY_ROOT / "alpaca_bot" / "autonomy_service.py", False),
            (REPOSITORY_ROOT / "alpaca_bot" / "autonomy.py", False),
            (REPOSITORY_ROOT / "alpaca_bot" / "autonomy_runtime.py", False),
            (REPOSITORY_ROOT / "alpaca_bot" / "autonomous_session.py", False),
            (REPOSITORY_ROOT / "alpaca_bot" / "domain.py", False),
            (
                REPOSITORY_ROOT / "alpaca_bot" / "dynamic_capture_r7_pins.py",
                False,
            ),
            (
                REPOSITORY_ROOT / "alpaca_bot" / "dynamic_capture_r8_pins.py",
                False,
            ),
            (
                REPOSITORY_ROOT / "alpaca_bot" / "dynamic_capture_r9_pins.py",
                False,
            ),
            (
                REPOSITORY_ROOT / "alpaca_bot" / "dynamic_capture_r10_pins.py",
                False,
            ),
            (
                REPOSITORY_ROOT / "alpaca_bot" / "dynamic_capture_r11_pins.py",
                False,
            ),
            (
                REPOSITORY_ROOT / "alpaca_bot" / "dynamic_capture_r12_pins.py",
                False,
            ),
            (
                REPOSITORY_ROOT / "alpaca_bot" / "dynamic_capture_r13_pins.py",
                False,
            ),
            (
                REPOSITORY_ROOT / "alpaca_bot" / "dynamic_capture_r14_pins.py",
                False,
            ),
            (
                REPOSITORY_ROOT / "alpaca_bot" / "dynamic_capture_r15_pins.py",
                False,
            ),
            (REPOSITORY_ROOT / "alpaca_bot" / "path_identity.py", False),
            (REPOSITORY_ROOT / "alpaca_bot" / "percent_equity_risk.py", False),
            (REPOSITORY_ROOT / "alpaca_bot" / "production_session_engine.py", False),
            (REPOSITORY_ROOT / "alpaca_bot" / "scheduler.py", False),
        )
        required: tuple[tuple[Path, bool], ...] = (
            (state_root, True),
            (autonomy_root, True),
            *repository_targets,
            (self.paths.scheduler_database, False),
            (self.paths.autonomy_database, False),
            (REPOSITORY_ROOT / ".env", False),
        )
        critical_databases = (
            state_root / "core.sqlite3",
            autonomy_root / "session_engine.sqlite3",
            autonomy_root / "phase_work.sqlite3",
            autonomy_root / "adaptive_governance.sqlite3",
        )
        # Once an installation receipt exists, deleting any critical database
        # must be a mismatch rather than permission to recreate empty truth.
        if self.paths.task_receipt.exists():
            required = (
                *required,
                *((database, False) for database in critical_databases),
            )
        mutable_databases = (
            *critical_databases,
            self.paths.scheduler_database,
            self.paths.autonomy_database,
        )
        optional: list[tuple[Path, bool]] = [
            (self.paths.task_receipt, False),
            (self.paths.heartbeat, False),
            (self.paths.latest_status, False),
            (autonomy_root / "session_evidence", True),
            (autonomy_root / "session_evidence" / "nightly_inbox", True),
            (state_root / "session_market_data", True),
            (state_root / "session_market_data" / "buffers", True),
            (state_root / "session_market_data" / "latest_health.json", False),
            (state_root / "production_risk", True),
            (state_root / "production_risk" / "governance", True),
            (state_root / "production_risk" / "governance" / "head.json", False),
            (state_root / "production_risk" / "startup_anchors", True),
            (state_root / "production_risk" / "startup_anchors" / "by_session", True),
            (state_root / "evolution" / "governance", True),
        ]
        optional.extend(self._active_session_buffer_acl_targets())
        for database in mutable_databases:
            if (
                database not in critical_databases
                or not self.paths.task_receipt.exists()
            ):
                optional.append((database, False))
            optional.extend(
                (Path(f"{database}{suffix}"), False)
                for suffix in ("-wal", "-shm", "-journal")
            )
        return required, tuple(optional)

    def _active_session_buffer_acl_targets(self) -> tuple[tuple[Path, bool], ...]:
        """Resolve only lifecycle-active buffer leaves, never historical state."""

        engine = self.paths.autonomy_root / "session_engine.sqlite3"
        if not engine.exists():
            return ()
        try:
            with closing(
                sqlite3.connect(f"file:{engine.as_posix()}?mode=ro", uri=True)
            ) as connection:
                rows = connection.execute(
                    "SELECT session_date FROM autonomous_sessions_v1 "
                    "WHERE state NOT IN ('COMPLETE','NO_TRADE') "
                    "ORDER BY session_date DESC LIMIT 5"
                ).fetchall()
        except sqlite3.Error as exc:
            raise AutonomyServiceError(
                "active session-buffer scope could not be resolved"
            ) from exc
        if len(rows) > 4:
            raise AutonomyServiceError(
                "active session-buffer scope exceeds the fixed lifecycle bound"
            )
        buffer_root = self.paths.state_root / "session_market_data" / "buffers"
        targets: list[tuple[Path, bool]] = []
        for row in rows:
            session_date = str(row[0])
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", session_date) is None:
                raise AutonomyServiceError("active session-buffer date is invalid")
            session_root = buffer_root / session_date
            if not session_root.exists():
                continue
            if path_has_link_component(session_root) or not session_root.is_dir():
                raise AutonomyServiceError("active session-buffer directory is unsafe")
            targets.append((session_root, True))
            entries = 0
            main_databases = 0
            with os.scandir(session_root) as children:
                for child in children:
                    entries += 1
                    if entries > 16:
                        raise AutonomyServiceError(
                            "active session-buffer file bound was exceeded"
                        )
                    if (
                        child.is_symlink()
                        or not child.is_file(follow_symlinks=False)
                        or re.fullmatch(
                            r"[0-9a-f]{64}\.sqlite3(?:-(?:wal|shm|journal))?",
                            child.name,
                        )
                        is None
                    ):
                        raise AutonomyServiceError(
                            "active session-buffer contains an unexpected entry"
                        )
                    if child.name.endswith(".sqlite3"):
                        main_databases += 1
                    targets.append((Path(child.path), False))
            if main_databases > 1:
                raise AutonomyServiceError(
                    "active session-buffer contains multiple database identities"
                )
        return tuple(targets)

    def _verify_private_acl_contract(self) -> PrivateAclVerification:
        required, optional = self._private_acl_boundary_targets()
        required_targets_json = json.dumps(
            [str(path) for path, _is_directory in required],
            separators=(",", ":"),
        ).replace("'", "''")
        required_directories_json = json.dumps(
            [is_directory for _path, is_directory in required],
            separators=(",", ":"),
        ).replace("'", "''")
        optional_targets_json = json.dumps(
            [str(path) for path, _is_directory in optional],
            separators=(",", ":"),
        ).replace("'", "''")
        optional_directories_json = json.dumps(
            [is_directory for _path, is_directory in optional],
            separators=(",", ":"),
        ).replace("'", "''")
        repository_root_ps = str(REPOSITORY_ROOT).replace("'", "''")
        verifier_source = r"""
using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.AccessControl;
using System.Security.Principal;
using System.Text;
using Microsoft.Win32.SafeHandles;

public sealed class PrivateAclResult
{
    public string Status { get; set; }
    public string ReasonCode { get; set; }
    public int EnumeratedEntryCount { get; set; }
    public int AclTargetCount { get; set; }
}

public sealed class PrivateAclTarget
{
    public string FullPath { get; set; }
    public string Identity { get; set; }
    public bool IsDirectory { get; set; }
    public bool IsReparse { get; set; }
}

public static class PrivateAclContractVerifier
{
    private const int Valid = 0;
    private const int Mismatch = 1;
    private const int QueryFailed = 2;
    private const uint OpenExisting = 3;
    private const uint FileFlagBackupSemantics = 0x02000000;
    private const uint FileFlagOpenReparsePoint = 0x00200000;
    private const uint FileShareRead = 0x00000001;
    private const uint FileShareWrite = 0x00000002;
    private const uint FileShareDelete = 0x00000004;
    private const uint ReadControl = 0x00020000;
    private const uint FileReadAttributes = 0x00000080;
    private const uint DeleteAccess = 0x00010000;
    private const int OwnerSecurityInformation = 0x00000001;
    private const int DaclSecurityInformation = 0x00000004;

    [StructLayout(LayoutKind.Sequential)]
    private struct ByHandleFileInformation
    {
        public uint FileAttributes;
        public System.Runtime.InteropServices.ComTypes.FILETIME CreationTime;
        public System.Runtime.InteropServices.ComTypes.FILETIME LastAccessTime;
        public System.Runtime.InteropServices.ComTypes.FILETIME LastWriteTime;
        public uint VolumeSerialNumber;
        public uint FileSizeHigh;
        public uint FileSizeLow;
        public uint NumberOfLinks;
        public uint FileIndexHigh;
        public uint FileIndexLow;
    }

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern SafeFileHandle CreateFile(
        string fileName,
        uint desiredAccess,
        uint shareMode,
        IntPtr securityAttributes,
        uint creationDisposition,
        uint flagsAndAttributes,
        IntPtr templateFile);

    [DllImport("kernel32.dll", SetLastError = true)]
    private static extern bool GetFileInformationByHandle(
        SafeFileHandle file,
        out ByHandleFileInformation information);

    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    private static extern uint GetFinalPathNameByHandle(
        SafeFileHandle file,
        StringBuilder path,
        uint pathLength,
        uint flags);

    [DllImport("advapi32.dll", SetLastError = true)]
    private static extern bool GetKernelObjectSecurity(
        SafeFileHandle handle,
        int requestedInformation,
        byte[] securityDescriptor,
        uint length,
        out uint lengthNeeded);

    public static PrivateAclResult Verify(
        string[] requiredTargets,
        bool[] requiredDirectories,
        string[] optionalTargets,
        bool[] optionalDirectories,
        string repositoryRootValue)
    {
        HashSet<string> allowed = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        SecurityIdentifier current = WindowsIdentity.GetCurrent().User;
        allowed.Add(current.Value);
        allowed.Add("S-1-5-18");
        allowed.Add("S-1-5-32-544");
        HashSet<string> protectedTargets = new HashSet<string>(
            StringComparer.OrdinalIgnoreCase);
        HashSet<string> seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        if (requiredTargets == null || requiredDirectories == null ||
            optionalTargets == null || optionalDirectories == null ||
            String.IsNullOrEmpty(repositoryRootValue) ||
            requiredTargets.Length < 6 ||
            requiredTargets.Length != requiredDirectories.Length ||
            optionalTargets.Length != optionalDirectories.Length)
        {
            return Result(QueryFailed, 0, 0);
        }

        for (int index = 0; index < requiredTargets.Length; index++)
        {
            protectedTargets.Add(Path.GetFullPath(requiredTargets[index]));
        }
        string stateRoot = Path.GetFullPath(requiredTargets[0]);
        string repositoryRoot = Path.GetFullPath(repositoryRootValue);
        if (!String.Equals(
                Path.GetFullPath(requiredTargets[2]), repositoryRoot,
                StringComparison.OrdinalIgnoreCase))
        {
            return Result(QueryFailed, 0, 0);
        }

        List<SafeFileHandle> ancestorHandles = new List<SafeFileHandle>();
        List<PrivateAclTarget> ancestors = new List<PrivateAclTarget>();
        List<string> ancestorRoots = new List<string>();
        int entryCount = 0;
        try
        {
            for (int index = 0; index < requiredTargets.Length; index++)
            {
                PrivateAclTarget expected = new PrivateAclTarget {
                    FullPath = Path.GetFullPath(requiredTargets[index]),
                    Identity = String.Empty,
                    IsDirectory = requiredDirectories[index],
                    IsReparse = false
                };
                PrivateAclTarget verified;
                int errorCode;
                string trustedRoot = IsPathWithin(
                    expected.FullPath, repositoryRoot) ? repositoryRoot : stateRoot;
                int state;
                if (index < 3)
                {
                    SafeFileHandle handle;
                    state = OpenAndValidateTarget(
                        expected, trustedRoot, allowed, protectedTargets,
                        true, out handle, out verified, out errorCode);
                    if (state == Valid)
                    {
                        ancestorHandles.Add(handle);
                        ancestors.Add(verified);
                        ancestorRoots.Add(trustedRoot);
                    }
                    else if (handle != null)
                    {
                        handle.Dispose();
                    }
                }
                else
                {
                    state = CheckTarget(
                        expected, trustedRoot, allowed, protectedTargets,
                        out verified, out errorCode);
                }
                if (state != Valid || verified == null)
                {
                    return Result(state == Valid ? QueryFailed : state,
                        entryCount, seen.Count);
                }
                seen.Add(verified.FullPath);
            }

            for (int index = 0; index < optionalTargets.Length; index++)
            {
                PrivateAclTarget expected = new PrivateAclTarget {
                    FullPath = Path.GetFullPath(optionalTargets[index]),
                    Identity = String.Empty,
                    IsDirectory = optionalDirectories[index],
                    IsReparse = false
                };
                PrivateAclTarget verified;
                int errorCode;
                int state = CheckTarget(
                    expected, stateRoot, allowed, protectedTargets,
                    out verified, out errorCode);
                if (state == QueryFailed && (errorCode == 2 || errorCode == 3))
                {
                    continue;
                }
                if (state != Valid || verified == null)
                {
                    return Result(state == Valid ? QueryFailed : state,
                        entryCount, seen.Count);
                }
                seen.Add(verified.FullPath);
            }

            for (int index = 0; index < ancestorHandles.Count; index++)
            {
                PrivateAclTarget verified;
                int state = ValidateOpenHandle(
                    ancestors[index], ancestorRoots[index], ancestorHandles[index], allowed,
                    protectedTargets, out verified);
                if (state != Valid || verified == null ||
                    !SameTarget(ancestors[index], verified))
                {
                    return Result(state == Valid ? QueryFailed : state,
                        entryCount, seen.Count);
                }
            }
            return Result(Valid, entryCount, seen.Count);
        }
        finally
        {
            foreach (SafeFileHandle handle in ancestorHandles)
            {
                handle.Dispose();
            }
        }
    }

    private static PrivateAclTarget Capture(string path)
    {
        int ignoredError;
        return Capture(path, out ignoredError);
    }

    private static PrivateAclTarget Capture(string path, out int errorCode)
    {
        string fullPath;
        errorCode = 0;
        try
        {
            fullPath = Path.GetFullPath(path);
        }
        catch
        {
            errorCode = -1;
            return null;
        }
        using (SafeFileHandle handle = CreateFile(
            fullPath,
            0,
            FileShareRead | FileShareWrite | FileShareDelete,
            IntPtr.Zero,
            OpenExisting,
            FileFlagBackupSemantics | FileFlagOpenReparsePoint,
            IntPtr.Zero))
        {
            if (handle.IsInvalid)
            {
                errorCode = Marshal.GetLastWin32Error();
                return null;
            }
            PrivateAclTarget captured = CaptureFromHandle(fullPath, handle);
            if (captured == null)
            {
                errorCode = Marshal.GetLastWin32Error();
            }
            return captured;
        }
    }

    private static PrivateAclTarget CaptureFromHandle(
        string fullPath,
        SafeFileHandle handle)
    {
        ByHandleFileInformation information;
        if (handle.IsInvalid || !GetFileInformationByHandle(handle, out information))
        {
            return null;
        }
        bool isDirectory =
            (information.FileAttributes & (uint)FileAttributes.Directory) != 0;
        bool isReparse =
            (information.FileAttributes & (uint)FileAttributes.ReparsePoint) != 0;
        string identity = String.Format(
            "{0:X8}:{1:X8}{2:X8}:{3}",
            information.VolumeSerialNumber,
            information.FileIndexHigh,
            information.FileIndexLow,
            isDirectory ? "D" : "F");
        return new PrivateAclTarget {
            FullPath = fullPath,
            Identity = identity,
            IsDirectory = isDirectory,
            IsReparse = isReparse
        };
    }

    private static FileSystemSecurity ReadSecurity(
        SafeFileHandle handle,
        bool isDirectory)
    {
        int sections = OwnerSecurityInformation | DaclSecurityInformation;
        uint lengthNeeded;
        GetKernelObjectSecurity(handle, sections, null, 0, out lengthNeeded);
        if (lengthNeeded == 0)
        {
            return null;
        }
        byte[] descriptor = new byte[lengthNeeded];
        if (!GetKernelObjectSecurity(
                handle, sections, descriptor, (uint)descriptor.Length,
                out lengthNeeded))
        {
            return null;
        }
        FileSystemSecurity acl = isDirectory
            ? (FileSystemSecurity)new DirectorySecurity()
            : new FileSecurity();
        acl.SetSecurityDescriptorBinaryForm(
            descriptor,
            AccessControlSections.Access | AccessControlSections.Owner);
        return acl;
    }

    private static bool SameTarget(PrivateAclTarget expected, PrivateAclTarget observed)
    {
        return observed != null &&
            String.Equals(expected.FullPath, observed.FullPath,
                StringComparison.OrdinalIgnoreCase) &&
            String.Equals(expected.Identity, observed.Identity,
                StringComparison.Ordinal) &&
            expected.IsDirectory == observed.IsDirectory;
    }

    private static bool MatchesExpectedTarget(
        PrivateAclTarget expected,
        PrivateAclTarget observed)
    {
        return observed != null &&
            String.Equals(expected.FullPath, observed.FullPath,
                StringComparison.OrdinalIgnoreCase) &&
            expected.IsDirectory == observed.IsDirectory &&
            (String.IsNullOrEmpty(expected.Identity) ||
             String.Equals(expected.Identity, observed.Identity,
                StringComparison.Ordinal));
    }

    private static string CanonicalFinalPath(SafeFileHandle handle)
    {
        int capacity = 512;
        for (int attempt = 0; attempt < 2; attempt++)
        {
            StringBuilder buffer = new StringBuilder(capacity);
            uint length = GetFinalPathNameByHandle(
                handle, buffer, (uint)buffer.Capacity, 0);
            if (length == 0)
            {
                return null;
            }
            if (length >= buffer.Capacity)
            {
                capacity = checked((int)length + 1);
                continue;
            }
            string value = buffer.ToString();
            if (value.StartsWith(@"\\?\UNC\", StringComparison.OrdinalIgnoreCase))
            {
                value = @"\\" + value.Substring(8);
            }
            else if (value.StartsWith(@"\\?\", StringComparison.OrdinalIgnoreCase))
            {
                value = value.Substring(4);
                if (value.StartsWith("Volume{", StringComparison.OrdinalIgnoreCase))
                {
                    return null;
                }
            }
            else
            {
                return null;
            }
            try
            {
                return Path.GetFullPath(value);
            }
            catch
            {
                return null;
            }
        }
        return null;
    }

    private static bool IsExpectedContainedPath(
        string expectedPath,
        string finalPath,
        string trustedRoot)
    {
        string expected = Path.GetFullPath(expectedPath);
        string observed = Path.GetFullPath(finalPath);
        string root = Path.GetFullPath(trustedRoot);
        string rootPrefix = root.TrimEnd(
            Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar) +
            Path.DirectorySeparatorChar;
        return String.Equals(expected, observed, StringComparison.OrdinalIgnoreCase) &&
            (String.Equals(observed, root, StringComparison.OrdinalIgnoreCase) ||
             observed.StartsWith(rootPrefix, StringComparison.OrdinalIgnoreCase));
    }

    private static bool IsPathWithin(string path, string trustedRoot)
    {
        string selected = Path.GetFullPath(path);
        string root = Path.GetFullPath(trustedRoot);
        string rootPrefix = root.TrimEnd(
            Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar) +
            Path.DirectorySeparatorChar;
        return String.Equals(selected, root, StringComparison.OrdinalIgnoreCase) ||
            selected.StartsWith(rootPrefix, StringComparison.OrdinalIgnoreCase);
    }

    private static int CheckTarget(
        PrivateAclTarget target,
        string trustedRoot,
        HashSet<string> allowed,
        HashSet<string> protectedTargets,
        out PrivateAclTarget verifiedTarget,
        out int errorCode)
    {
        SafeFileHandle handle;
        int state = OpenAndValidateTarget(
            target, trustedRoot, allowed, protectedTargets, false,
            out handle, out verifiedTarget, out errorCode);
        if (handle != null)
        {
            handle.Dispose();
        }
        return state;
    }

    private static int OpenAndValidateTarget(
        PrivateAclTarget target,
        string trustedRoot,
        HashSet<string> allowed,
        HashSet<string> protectedTargets,
        bool holdAgainstReplacement,
        out SafeFileHandle openedHandle,
        out PrivateAclTarget verifiedTarget,
        out int errorCode)
    {
        openedHandle = null;
        verifiedTarget = null;
        errorCode = 0;
        try
        {
            string fullPath = Path.GetFullPath(target.FullPath);
            uint desiredAccess = ReadControl;
            uint shareMode = FileShareRead | FileShareWrite | FileShareDelete;
            if (holdAgainstReplacement)
            {
                desiredAccess |= FileReadAttributes | DeleteAccess;
                shareMode = FileShareRead | FileShareWrite;
            }
            SafeFileHandle handle = CreateFile(
                fullPath,
                desiredAccess,
                shareMode,
                IntPtr.Zero,
                OpenExisting,
                FileFlagBackupSemantics | FileFlagOpenReparsePoint,
                IntPtr.Zero);
            if (handle.IsInvalid)
            {
                errorCode = Marshal.GetLastWin32Error();
                handle.Dispose();
                return QueryFailed;
            }
            openedHandle = handle;
            int state = ValidateOpenHandle(
                target, trustedRoot, handle, allowed, protectedTargets,
                out verifiedTarget);
            if (state != Valid)
            {
                handle.Dispose();
                openedHandle = null;
                return state;
            }
            return Valid;
        }
        catch
        {
            if (openedHandle != null)
            {
                openedHandle.Dispose();
                openedHandle = null;
            }
            return QueryFailed;
        }
    }

    private static int ValidateOpenHandle(
        PrivateAclTarget target,
        string trustedRoot,
        SafeFileHandle handle,
        HashSet<string> allowed,
        HashSet<string> protectedTargets,
        out PrivateAclTarget verifiedTarget)
    {
        verifiedTarget = null;
        string finalPath = CanonicalFinalPath(handle);
        if (finalPath == null)
        {
            return QueryFailed;
        }
        if (!IsExpectedContainedPath(target.FullPath, finalPath, trustedRoot))
        {
            return Mismatch;
        }
        PrivateAclTarget before = CaptureFromHandle(target.FullPath, handle);
        if (before == null || !MatchesExpectedTarget(target, before))
        {
            return QueryFailed;
        }
        if (before.IsReparse)
        {
            return Mismatch;
        }
        FileSystemSecurity acl = ReadSecurity(handle, target.IsDirectory);
        PrivateAclTarget handleAfter = CaptureFromHandle(target.FullPath, handle);
        if (acl == null || handleAfter == null || !SameTarget(before, handleAfter))
        {
            return QueryFailed;
        }
        if (handleAfter.IsReparse)
        {
            return Mismatch;
        }
        SecurityIdentifier owner = (SecurityIdentifier)acl.GetOwner(
            typeof(SecurityIdentifier));
        if ((protectedTargets.Contains(target.FullPath) &&
             !acl.AreAccessRulesProtected) || !allowed.Contains(owner.Value))
        {
            return Mismatch;
        }
        HashSet<string> observed = new HashSet<string>(
            StringComparer.OrdinalIgnoreCase);
        AuthorizationRuleCollection rules = acl.GetAccessRules(
            true, true, typeof(SecurityIdentifier));
        foreach (AuthorizationRule authorizationRule in rules)
        {
            FileSystemAccessRule rule = authorizationRule as FileSystemAccessRule;
            if (rule == null)
            {
                return Mismatch;
            }
            SecurityIdentifier identity =
                rule.IdentityReference as SecurityIdentifier;
            if (identity == null ||
                rule.AccessControlType != AccessControlType.Allow ||
                !allowed.Contains(identity.Value) ||
                (rule.FileSystemRights & FileSystemRights.FullControl) !=
                    FileSystemRights.FullControl)
            {
                return Mismatch;
            }
            observed.Add(identity.Value);
        }
        foreach (string sid in allowed)
        {
            if (!observed.Contains(sid))
            {
                return Mismatch;
            }
        }
        verifiedTarget = before;
        return Valid;
    }

    private static PrivateAclResult Result(int state, int entries, int targets)
    {
        string status = "QUERY_FAILED";
        string reason = "PRIVATE_ACL_QUERY_FAILED";
        if (state == Valid)
        {
            status = "VALID";
            reason = "PRIVATE_ACL_CONTRACT_VALID";
        }
        else if (state == Mismatch)
        {
            status = "MISMATCH";
            reason = "PRIVATE_ACL_CONTRACT_MISMATCH";
        }
        return new PrivateAclResult {
            Status = status,
            ReasonCode = reason,
            EnumeratedEntryCount = entries,
            AclTargetCount = targets
        };
    }
}
"""
        script = (
            "$ErrorActionPreference='Stop';"
            "$source=@'\n"
            f"{verifier_source}"
            "\n'@;"
            "Add-Type -TypeDefinition $source -Language CSharp;"
            f"$requiredTargets=[string[]](ConvertFrom-Json '{required_targets_json}');"
            f"$requiredDirectories=[bool[]](ConvertFrom-Json '{required_directories_json}');"
            f"$optionalTargets=[string[]](ConvertFrom-Json '{optional_targets_json}');"
            f"$optionalDirectories=[bool[]](ConvertFrom-Json '{optional_directories_json}');"
            f"[PrivateAclContractVerifier]::Verify($requiredTargets,"
            "$requiredDirectories,$optionalTargets,$optionalDirectories,"
            f"'{repository_root_ps}')|ConvertTo-Json -Compress"
        )
        payload, query_reason = self._run_windows_json_query_with_status(
            script,
            timeout_seconds=PRIVATE_ACL_QUERY_TIMEOUT_SECONDS,
        )
        if query_reason == "WINDOWS_QUERY_TIMEOUT":
            return PrivateAclVerification(False, "PRIVATE_ACL_QUERY_TIMEOUT")
        if query_reason != "WINDOWS_QUERY_SUCCEEDED" or not isinstance(
            payload, Mapping
        ):
            return PrivateAclVerification(False, "PRIVATE_ACL_QUERY_FAILED")
        reason_code = str(payload.get("ReasonCode", ""))
        status = str(payload.get("Status", ""))
        allowed_results = {
            ("VALID", "PRIVATE_ACL_CONTRACT_VALID"),
            ("MISMATCH", "PRIVATE_ACL_CONTRACT_MISMATCH"),
            ("QUERY_FAILED", "PRIVATE_ACL_QUERY_FAILED"),
        }
        if (status, reason_code) not in allowed_results:
            return PrivateAclVerification(False, "PRIVATE_ACL_QUERY_FAILED")
        try:
            enumerated_count = int(payload.get("EnumeratedEntryCount", 0))
            acl_target_count = int(payload.get("AclTargetCount", 0))
        except (TypeError, ValueError):
            return PrivateAclVerification(False, "PRIVATE_ACL_QUERY_FAILED")
        if enumerated_count < 0 or acl_target_count < 0:
            return PrivateAclVerification(False, "PRIVATE_ACL_QUERY_FAILED")
        return PrivateAclVerification(
            status == "VALID",
            reason_code,
            enumerated_entry_count=enumerated_count,
            acl_target_count=acl_target_count,
        )

    def _private_acl_status(self) -> PrivateAclVerification:
        try:
            result = self._private_acl_verifier()
        except Exception:
            return PrivateAclVerification(False, "PRIVATE_ACL_QUERY_FAILED")
        if isinstance(result, PrivateAclVerification):
            valid_reason = result.reason_code == "PRIVATE_ACL_CONTRACT_VALID"
            invalid_reason = result.reason_code in {
                "PRIVATE_ACL_CONTRACT_MISMATCH",
                "PRIVATE_ACL_QUERY_FAILED",
                "PRIVATE_ACL_QUERY_LIMIT_EXCEEDED",
                "PRIVATE_ACL_QUERY_TIMEOUT",
            }
            if (result.valid and valid_reason) or (not result.valid and invalid_reason):
                return result
            return PrivateAclVerification(False, "PRIVATE_ACL_QUERY_FAILED")
        if result is True:
            return PrivateAclVerification(True, "PRIVATE_ACL_CONTRACT_VALID")
        if result is False:
            return PrivateAclVerification(False, "PRIVATE_ACL_CONTRACT_MISMATCH")
        return PrivateAclVerification(False, "PRIVATE_ACL_QUERY_FAILED")

    def _now_utc(self) -> datetime:
        value = self._now()
        if not isinstance(value, datetime) or value.tzinfo is None:
            raise AutonomyServiceError("autonomy service clock must be timezone-aware")
        return value.astimezone(UTC)

    def _task_receipt_status(self) -> dict[str, object]:
        if not self.paths.task_receipt.exists():
            return {
                "status": "NOT_INSTALLED",
                "receipt_valid": False,
                "task_count": 0,
            }
        try:
            document = _load_local_document(
                self.paths.task_receipt, "Windows task receipt"
            )
            claimed = str(document.get("receipt_sha256", ""))
            material = {
                key: value for key, value in document.items() if key != "receipt_sha256"
            }
            task_names = material.get("task_names")
            acl_principals = material.get("acl_principals")
            installed_claim = material.get("status") == "INSTALLED"
            bootstrap_contract_target_count = material.get(
                "bootstrap_contract_target_count"
            )
            trusted_runtime_file_count = material.get("trusted_runtime_file_count")
            trusted_dependency_file_count = material.get(
                "trusted_dependency_file_count"
            )
            minimum_bootstrap_contract_target_count = (
                trusted_runtime_file_count
                + trusted_dependency_file_count
                + WINDOWS_BOOTSTRAP_CONTRACT_FIXED_TARGET_MINIMUM
                if (
                    isinstance(trusted_runtime_file_count, int)
                    and not isinstance(trusted_runtime_file_count, bool)
                    and isinstance(trusted_dependency_file_count, int)
                    and not isinstance(trusted_dependency_file_count, bool)
                )
                else None
            )
            bootstrap_valid = not installed_claim or (
                material.get("trusted_prepython_bootstrap") is True
                and isinstance(bootstrap_contract_target_count, int)
                and not isinstance(bootstrap_contract_target_count, bool)
                and 1
                <= bootstrap_contract_target_count
                <= WINDOWS_BOOTSTRAP_CONTRACT_MAX_TARGET_COUNT
                and isinstance(minimum_bootstrap_contract_target_count, int)
                and bootstrap_contract_target_count
                >= minimum_bootstrap_contract_target_count
                and material.get("bootstrap_root_administrator_owned") is True
                and material.get("bootstrap_principal_read_execute_only") is True
                and material.get("task_objects_administrator_owned") is True
                and material.get("task_object_dacl_protected") is True
                and material.get("task_principal_action_mutation_denied") is True
                and _windows_trusted_manifest_integrity_is_valid(
                    material,
                    verifier=self._bootstrap_integrity_verifier,
                )
            )
            valid = (
                _HEX_64.fullmatch(claimed) is not None
                and _sha256(material) == claimed
                and material.get("schema_version") == 3
                and material.get("task_set_id") == TASK_SET_ID
                and material.get("task_path") == TASK_PATH
                and isinstance(task_names, list)
                and tuple(task_names) == REQUIRED_TASK_NAMES
                and material.get("run_level") == "LIMITED"
                and material.get("logon_type") == "S4U"
                and material.get("multiple_instances") == "IGNORE_NEW"
                and material.get("principal_current_user") is True
                and material.get("tasks_enabled") is True
                and material.get("exact_action_trigger_settings") is True
                and material.get("restart_count") == 3
                and material.get("restart_interval_seconds") == 60
                and material.get("execution_time_limit_seconds") == 28800
                and isinstance(acl_principals, list)
                and tuple(acl_principals) == PRIVATE_ACL_PRINCIPALS
                and material.get("runtime_parent_acl_applied") is True
                and material.get("private_state_acl_applied") is True
                and material.get("private_credential_acl_applied") is True
                and material.get("paper_only") is True
                and material.get("live_endpoint_absent") is True
                and material.get("loopback_dashboard") is True
                and isinstance(material.get("watchdog_repeat_start_boundary"), str)
                and bool(str(material.get("watchdog_repeat_start_boundary", "")))
                and material.get("status") in {"INSTALLED", "NOT_INSTALLED"}
                and bootstrap_valid
            )
        except AutonomyServiceError:
            valid = False
            material = {}
        if not valid:
            return {
                "status": "TAMPERED_FAIL_CLOSED",
                "receipt_valid": False,
                "task_count": 0,
            }
        installed = material.get("status") == "INSTALLED"
        task_contract_valid = False
        acl_status = PrivateAclVerification(False, "PRIVATE_ACL_QUERY_FAILED")
        if installed:
            task_contract_valid = self._task_verifier(
                str(material["watchdog_repeat_start_boundary"]),
                str(material["bootstrap_contract_sha256"]),
            )
            acl_status = self._private_acl_status()
        else:
            task_contract_valid = self._task_absence_verifier()
            acl_status = PrivateAclVerification(True, "PRIVATE_ACL_NOT_APPLICABLE")
        if not task_contract_valid or not acl_status.valid:
            return {
                "status": (
                    "INSTALLATION_NOT_REPROVED" if installed else "REMOVAL_NOT_REPROVED"
                ),
                "receipt_valid": True,
                "task_count": 0,
                "task_contract_valid": task_contract_valid,
                "private_acl_contract_valid": acl_status.valid,
                "private_acl_reason_code": acl_status.reason_code,
                "private_acl_enumerated_entry_count": (
                    acl_status.enumerated_entry_count
                ),
                "private_acl_target_count": acl_status.acl_target_count,
            }
        return {
            "status": "INSTALLED" if installed else "NOT_INSTALLED",
            "receipt_valid": True,
            "task_count": len(REQUIRED_TASK_NAMES) if installed else 0,
            "receipt_sha256": str(document["receipt_sha256"]),
            "task_contract_valid": task_contract_valid,
            "private_acl_contract_valid": acl_status.valid,
            "private_acl_reason_code": acl_status.reason_code,
            "private_acl_enumerated_entry_count": acl_status.enumerated_entry_count,
            "private_acl_target_count": acl_status.acl_target_count,
            "principal_current_user": installed,
            "tasks_enabled": installed,
        }

    def _runtime_installation_status(self) -> dict[str, object]:
        """Return the fixed host-specific installation proof."""

        if sys.platform == "win32":
            return self._task_receipt_status()
        if sys.platform.startswith("linux"):
            from .render_host_contract import (
                RenderHostContractError,
                is_render_background_worker,
                require_render_runtime_contract,
            )

            if is_render_background_worker():
                try:
                    return require_render_runtime_contract(self.paths.state_root)
                except RenderHostContractError:
                    return {
                        "status": "INSTALLATION_NOT_REPROVED",
                        "receipt_valid": False,
                        "task_contract_valid": False,
                        "private_acl_contract_valid": False,
                        "private_acl_reason_code": "RENDER_HOST_CONTRACT_UNVERIFIED",
                        "platform": "RENDER_BACKGROUND_WORKER",
                    }
            from .linux_host_contract import (
                LinuxHostContractError,
                require_linux_runtime_contract,
            )

            try:
                require_linux_runtime_contract(self.paths.state_root)
            except LinuxHostContractError:
                return {
                    "status": "INSTALLATION_NOT_REPROVED",
                    "receipt_valid": False,
                    "task_contract_valid": False,
                    "private_acl_contract_valid": False,
                    "private_acl_reason_code": "LINUX_HOST_CONTRACT_UNVERIFIED",
                    "platform": "LINUX_SYSTEMD",
                }
            return {
                "status": "INSTALLED",
                "receipt_valid": True,
                "task_contract_valid": True,
                "private_acl_contract_valid": True,
                "private_acl_reason_code": "LINUX_HOST_CONTRACT_VALID",
                "platform": "LINUX_SYSTEMD",
            }
        raise AutonomyServiceError("the autonomy host platform is unsupported")

    def _heartbeat_status(self) -> dict[str, object]:
        if not self.paths.heartbeat.exists():
            return {"status": "NOT_OBSERVED", "fresh": False}
        try:
            document = _load_local_document(self.paths.heartbeat, "autonomy heartbeat")
            claimed = str(document.get("heartbeat_sha256", ""))
            material = {
                key: value
                for key, value in document.items()
                if key != "heartbeat_sha256"
            }
            observed = _parse_utc(
                str(material.get("observed_at_utc")), "observed_at_utc"
            )
            age = self._now_utc() - observed
            valid = (
                _HEX_64.fullmatch(claimed) is not None
                and _sha256(material) == claimed
                and material.get("schema_version") == 1
                and material.get("policy_hash") == POLICY_HASH
                and material.get("phase") in PHASES
                and timedelta(0) <= age <= HEARTBEAT_FRESHNESS
            )
        except AutonomyServiceError:
            valid = False
            observed = None
        if not valid:
            return {"status": "STALE_OR_INVALID", "fresh": False}
        return {
            "status": "FRESH",
            "fresh": True,
            "observed_at_utc": observed.isoformat() if observed else None,
            "phase": material["phase"],
        }

    def _scheduler_executor_worker_status(self) -> dict[str, object]:
        """Re-prove a long-running session worker from its fenced lane lease."""

        method = getattr(self.scheduler, "active_lane", None)
        if not callable(method):
            return {"status": "UNAVAILABLE", "active": False}
        try:
            value = method("executor")
        except Exception:
            return {"status": "INVALID", "active": False}
        if not isinstance(value, Mapping):
            return {"status": "INVALID", "active": False}
        job_name = str(value.get("job_name", ""))
        exact_session_worker = bool(
            value.get("active") is True and job_name.startswith("autonomy_session_")
        )
        return {
            "status": "ACTIVE_SESSION_WORKER"
            if exact_session_worker
            else str(value.get("status", "INACTIVE")),
            "active": exact_session_worker,
            "lane": "executor",
            "job_id": value.get("job_id") if exact_session_worker else None,
            "job_name": job_name if exact_session_worker else None,
            "started_at_utc": (
                value.get("started_at_utc") if exact_session_worker else None
            ),
            "heartbeat_at_utc": (
                value.get("heartbeat_at_utc") if exact_session_worker else None
            ),
            "expires_at_utc": (
                value.get("expires_at_utc") if exact_session_worker else None
            ),
        }

    def _phase_work_status(self) -> dict[str, object]:
        status_method = getattr(self.phase_runner, "status", None)
        if not callable(status_method):
            return {
                "integrity_ok": False,
                "due_job_count": 0,
                "latest_receipt": None,
                "reason_code": "TRUSTED_PHASE_RUNNER_STATUS_UNAVAILABLE",
            }
        try:
            value = status_method()
        except Exception:
            return {
                "integrity_ok": False,
                "due_job_count": 0,
                "latest_receipt": None,
                "reason_code": "TRUSTED_PHASE_RUNNER_STATUS_FAILED",
            }
        if not isinstance(value, Mapping):
            return {
                "integrity_ok": False,
                "due_job_count": 0,
                "latest_receipt": None,
                "reason_code": "TRUSTED_PHASE_RUNNER_STATUS_INVALID",
            }
        return dict(value)

    def _full_autonomy_status(
        self,
        *,
        phase_work: Mapping[str, object],
        scheduler_active: bool,
        session_worker_active: bool,
    ) -> dict[str, object]:
        receipt = phase_work.get("latest_receipt")
        by_phase = phase_work.get("latest_receipts_by_phase")
        if isinstance(by_phase, Mapping) and isinstance(
            by_phase.get("session"), Mapping
        ):
            receipt = by_phase["session"]
        fresh = False
        if isinstance(receipt, Mapping):
            try:
                observed = _parse_utc(
                    str(receipt.get("observed_at_utc")), "phase receipt observed_at_utc"
                )
                age = self._now_utc() - observed
                fresh = timedelta(0) <= age <= FULL_AUTONOMY_HEARTBEAT_FRESHNESS
            except AutonomyServiceError:
                fresh = False
        receipt_risk_stage = (
            receipt.get("effective_risk_stage")
            if isinstance(receipt, Mapping)
            else None
        )
        receipt_risk_policy_sha256 = (
            receipt.get("risk_policy_sha256") if isinstance(receipt, Mapping) else None
        )
        expected_risk_policy_sha256 = (
            _REGISTERED_DAY_RISK_POLICIES.get(receipt_risk_stage)
            if isinstance(receipt_risk_stage, str)
            else None
        )
        risk_policy_bound = bool(
            expected_risk_policy_sha256 is not None
            and receipt_risk_policy_sha256 == expected_risk_policy_sha256
        )
        percentage_risk_proven = bool(
            risk_policy_bound
            and isinstance(receipt, Mapping)
            and isinstance(receipt.get("risk_budget_snapshot_sha256"), str)
            and _HEX_64.fullmatch(str(receipt.get("risk_budget_snapshot_sha256")))
            is not None
            and isinstance(receipt.get("percentage_risk_decision_sha256"), str)
            and _HEX_64.fullmatch(str(receipt.get("percentage_risk_decision_sha256")))
            is not None
            and receipt.get("percentage_risk_authority") is True
        )
        durable_lifecycle_proven = bool(
            phase_work.get("integrity_ok") is True
            and isinstance(receipt, Mapping)
            and receipt.get("producer_id") == "AAB4_TRUSTED_PHASE_RUNTIME_V1"
            and receipt.get("policy_hash") == POLICY_HASH
            and receipt.get("phase") == "session"
            and receipt.get("status") == "TRUSTED_SESSION_COMPLETE"
            and receipt.get("durable_lifecycle_proven") is True
            and receipt.get("execution_profile") == INITIAL_CANARY_PROFILE_ID
            and percentage_risk_proven
            and receipt.get("github_runtime_authority") == GITHUB_RUNTIME_AUTHORITY
            and receipt.get("automatic_git_pull") is False
            and receipt.get("automatic_source_mutation") is False
            and receipt.get("automatic_pr_merge") is False
        )
        current_session_active = bool(scheduler_active and session_worker_active)
        return {
            "status": (
                "ACTIVE"
                if current_session_active and durable_lifecycle_proven
                else "RUNNING"
                if current_session_active
                else "LIFECYCLE_PROVEN"
                if durable_lifecycle_proven
                else "NOT_PROVEN"
            ),
            "proven": durable_lifecycle_proven,
            "durable_lifecycle_proven": durable_lifecycle_proven,
            "operational_readiness_proven": durable_lifecycle_proven,
            "current_session_active": current_session_active,
            "fresh_execution_lease_receipt": current_session_active,
            "session_worker_lease_active": current_session_active,
            "effective_risk_stage": (
                receipt_risk_stage if risk_policy_bound else "PAPER_CANARY"
            ),
            "risk_policy_sha256": (
                receipt_risk_policy_sha256
                if risk_policy_bound
                else PAPER_CANARY_RISK_POLICY_HASH
            ),
            "risk_policy_bound": risk_policy_bound,
            "current_risk_budget_and_percentage_decision_proven": (
                percentage_risk_proven and fresh and current_session_active
            ),
            "reason_code": (
                "FULL_AUTONOMY_ACTIVE"
                if current_session_active and durable_lifecycle_proven
                else (
                    "SESSION_WORKER_ACTIVE_LIFECYCLE_NOT_YET_PROVEN"
                    if current_session_active
                    else (
                        "FULL_LIFECYCLE_PROVEN_WORKER_IDLE"
                        if durable_lifecycle_proven
                        else "SESSION_ENGINE_AND_ACTIVE_LEASE_NOT_PROVEN"
                    )
                )
            ),
        }

    def _persist_latest_status(self, payload: Mapping[str, object]) -> None:
        material = dict(payload)
        material.pop("status_sha256", None)
        _atomic_json(
            self.paths.latest_status,
            {**material, "status_sha256": _sha256(material)},
        )

    def status(self) -> dict[str, object]:
        return self._status()

    def _status(
        self,
        *,
        verified_task_status: Mapping[str, object] | None = None,
    ) -> dict[str, object]:
        controller_status = self.controller.status()
        task_status = (
            dict(verified_task_status)
            if verified_task_status is not None
            else self._runtime_installation_status()
        )
        # The shutdown-fence marker controls entry authority during this
        # invocation, but is not part of the fixed Render installation-proof
        # schema.  Persisting it in task_installation makes an otherwise valid
        # host proof look malformed to the strict status projection.  Preserve
        # unknown fields for fail-closed validation; remove only this known,
        # transient execution marker.
        task_status.pop("shutdown_reconciliation_required", None)
        heartbeat = self._heartbeat_status()
        executor_worker = self._scheduler_executor_worker_status()
        control_plane_active = task_status["status"] == "INSTALLED" and (
            heartbeat.get("fresh") is True or executor_worker.get("active") is True
        )
        phase_work = self._phase_work_status()
        full_autonomy = self._full_autonomy_status(
            phase_work=phase_work,
            scheduler_active=control_plane_active,
            session_worker_active=(
                executor_worker.get("active") is True
                and controller_status.state
                in {
                    AutonomyState.DETERMINISTIC_CANARY_READY,
                    AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                    AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                    AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                    AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
                }
            ),
        )
        full_autonomy_active = full_autonomy["proven"] is True
        current_session_active = full_autonomy["current_session_active"] is True
        current_risk_authority = (
            full_autonomy["current_risk_budget_and_percentage_decision_proven"] is True
        )
        active_risk_stage = str(full_autonomy["effective_risk_stage"])
        active_risk_policy_sha256 = str(full_autonomy["risk_policy_sha256"])
        state = controller_status.state
        execution_validated = state in {
            AutonomyState.DETERMINISTIC_CANARY_READY,
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        deterministic_active = state in {
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        adaptive_shadow = state in {
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        entry_capable_state = state in {
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }
        paper_authority_active = bool(
            current_session_active
            and current_risk_authority
            and entry_capable_state
            and controller_status.paper_order_authority != "DISABLED"
        )
        paper_authority = (
            f"ENABLED_{active_risk_stage}_FIXED_FRACTIONAL_STOP_RISK"
            if paper_authority_active
            else controller_status.paper_order_authority
        )
        if not control_plane_active:
            paper_authority = "DISABLED_AUTOMATION_NOT_HEALTHY"
        elif (
            entry_capable_state
            and controller_status.paper_order_authority == "DISABLED"
        ):
            paper_authority = "DISABLED_RUNTIME_CONTRACT_UNVERIFIED"
        elif entry_capable_state and not paper_authority_active:
            paper_authority = (
                "DISABLED_CURRENT_RISK_SNAPSHOT_OR_DECISION_NOT_PROVEN"
                if current_session_active or full_autonomy_active
                else "DISABLED_FULL_AUTONOMY_NOT_PROVEN"
            )
        latest_receipt = phase_work.get("latest_receipt")
        latest = latest_receipt if isinstance(latest_receipt, Mapping) else {}
        active_risk_profile = active_production_paper_risk_profile(
            active_risk_stage=active_risk_stage,
            risk_policy_sha256=active_risk_policy_sha256,
        )
        current_execution_profile = (
            str(active_risk_profile["current_risk_profile_id"])
            if paper_authority_active
            else "NO_ORDER_AUTHORITY"
        )
        payload = {
            **controller_status.as_dict(),
            "schema_version": 1,
            "strategy_specification": "FROZEN_V1",
            "paper_execution_path": "VALIDATED"
            if execution_validated
            else "AWAITING_MACHINE_EVIDENCE",
            "deterministic_canary": (
                "ACTIVE_AUTONOMOUS_PAPER"
                if deterministic_active and current_session_active
                else (
                    "RUNNING_AWAITING_CANDIDATE"
                    if state is AutonomyState.DETERMINISTIC_CANARY_READY
                    and current_session_active
                    else (
                        "READY"
                        if state is AutonomyState.DETERMINISTIC_CANARY_READY
                        else (
                            "BOOTSTRAP_REQUIRED"
                            if state is AutonomyState.BOOTSTRAP_REQUIRED
                            else "NOT_ACTIVE"
                        )
                    )
                )
            ),
            "adaptive_shadow": "ACTIVE"
            if adaptive_shadow and current_session_active
            else "NOT_ACTIVE",
            "adaptive_champion": "NO_TRADE",
            "autonomous_scheduler": (
                "ACTIVE"
                if current_session_active
                else (
                    "CONTROL_PLANE_ACTIVE_LIFECYCLE_PROVEN_IDLE"
                    if control_plane_active and full_autonomy_active
                    else (
                        "CONTROL_PLANE_ACTIVE_FULL_AUTONOMY_NOT_PROVEN"
                        if control_plane_active
                        else (
                            "INSTALLED_NOT_ACTIVE"
                            if task_status["status"] == "INSTALLED"
                            else task_status["status"]
                        )
                    )
                )
            ),
            "paper_order_authority": paper_authority,
            "active_risk_stage": active_risk_stage,
            "risk_policy_sha256": active_risk_policy_sha256,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
            "edge_claim": "NO_EDGE_CLAIM",
            # Normalize the public status label without changing the durable
            # controller policy hash, whose legacy field is sealed as NONE.
            "strategy_edge_claim": "NO_EDGE_CLAIM",
            "execution_profiles": {
                "current_authorized_profile": current_execution_profile,
                "broker_plumbing_validation": {
                    "profile_id": "OWNER_SCOPED_MAX_25_BROKER_PLUMBING",
                    "purpose": "ONE_TIME_EXECUTOR_PATH_VALIDATION_ONLY",
                    "maximum_notional_usd": "25",
                    "permanent_production_sizing": False,
                },
                "initial_deterministic_canary": {
                    "profile_id": INITIAL_CANARY_PROFILE_ID,
                    "purpose": "PAPER_CANARY_FIXED_FRACTIONAL_STOP_RISK",
                    "limits": PRODUCTION_PAPER_RISK_PROFILE,
                    "risk_policy_sha256": PAPER_CANARY_RISK_POLICY_HASH,
                    "risk_budget_snapshot_required": True,
                    "percentage_risk_decision_required": True,
                    "permanent_production_sizing": False,
                    "currently_authorized": (
                        paper_authority_active and active_risk_stage == "PAPER_CANARY"
                    ),
                },
                "production_paper": {
                    **active_risk_profile,
                    "active_risk_stage": active_risk_stage,
                    "risk_policy_sha256": active_risk_policy_sha256,
                    "executor_composition_profile": INITIAL_CANARY_PROFILE_ID,
                },
            },
            "github_runtime": {
                "authority": GITHUB_RUNTIME_AUTHORITY,
                "automatic_git_pull": False,
                "automatic_source_mutation": False,
                "automatic_pr_merge": False,
            },
            "task_installation": task_status,
            "scheduler_heartbeat": heartbeat,
            "scheduler_executor_worker": executor_worker,
            "control_plane": {
                "status": "ACTIVE" if control_plane_active else "NOT_ACTIVE",
                "task_installation": task_status,
                "heartbeat": heartbeat,
                "executor_worker": executor_worker,
            },
            "full_autonomy": full_autonomy,
            "phase_work": phase_work,
            "credentials_read": bool(latest.get("credentials_read", False)),
            "broker_clients_created": latest.get("broker_clients_created", 0),
            "orders_submitted": latest.get("orders_submitted", 0),
            "sanitized": True,
        }
        serialized = cast(dict[str, object], _jsonable(payload))
        self._persist_latest_status(serialized)
        return serialized

    def record_tasks_installed(
        self, manifest: Mapping[str, object]
    ) -> dict[str, object]:
        if _contains_forbidden_key(manifest):
            raise AutonomyServiceError("task manifest contains a forbidden key")
        expected = {
            "schema_version": 3,
            "task_set_id": TASK_SET_ID,
            "task_path": TASK_PATH,
            "task_names": list(REQUIRED_TASK_NAMES),
            "run_level": "LIMITED",
            "logon_type": "S4U",
            "multiple_instances": "IGNORE_NEW",
            "principal_current_user": True,
            "tasks_enabled": True,
            "exact_action_trigger_settings": True,
            "trusted_prepython_bootstrap": True,
            "bootstrap_launcher_path": str(WINDOWS_BOOTSTRAP_LAUNCHER),
            "bootstrap_contract_path": str(WINDOWS_BOOTSTRAP_CONTRACT),
            "bootstrap_root_administrator_owned": True,
            "bootstrap_principal_read_execute_only": True,
            "task_objects_administrator_owned": True,
            "task_object_dacl_protected": True,
            "task_principal_action_mutation_denied": True,
            "restart_count": 3,
            "restart_interval_seconds": 60,
            "execution_time_limit_seconds": 28800,
            "acl_principals": list(PRIVATE_ACL_PRINCIPALS),
            "runtime_parent_acl_applied": True,
            "private_state_acl_applied": True,
            "private_credential_acl_applied": True,
            "paper_only": True,
            "live_endpoint_absent": True,
            "loopback_dashboard": True,
            **_windows_trusted_manifest_expectations(),
        }
        for key, value in expected.items():
            if key.endswith("_path"):
                # Windows path identity is case-insensitive.  The independent
                # V2 verifier below compares the canonical Windows spelling.
                continue
            if manifest.get(key) != value:
                raise AutonomyServiceError(f"task installation evidence failed: {key}")
        watchdog_start = str(manifest.get("watchdog_repeat_start_boundary", ""))
        if not _watchdog_start_boundary_is_valid(watchdog_start):
            raise AutonomyServiceError(
                "task installation evidence failed: watchdog_repeat_start_boundary"
            )
        contract_sha256 = str(manifest.get("bootstrap_contract_sha256", ""))
        target_count = manifest.get("bootstrap_contract_target_count")
        trusted_runtime_file_count = manifest.get("trusted_runtime_file_count")
        trusted_dependency_file_count = manifest.get("trusted_dependency_file_count")
        minimum_target_count = (
            trusted_runtime_file_count
            + trusted_dependency_file_count
            + WINDOWS_BOOTSTRAP_CONTRACT_FIXED_TARGET_MINIMUM
            if (
                isinstance(trusted_runtime_file_count, int)
                and not isinstance(trusted_runtime_file_count, bool)
                and isinstance(trusted_dependency_file_count, int)
                and not isinstance(trusted_dependency_file_count, bool)
            )
            else None
        )
        if (
            _HEX_64.fullmatch(contract_sha256) is None
            or not isinstance(target_count, int)
            or isinstance(target_count, bool)
            or not 1 <= target_count <= WINDOWS_BOOTSTRAP_CONTRACT_MAX_TARGET_COUNT
            or not isinstance(minimum_target_count, int)
            or target_count < minimum_target_count
            or not _windows_trusted_manifest_integrity_is_valid(
                manifest,
                verifier=self._bootstrap_integrity_verifier,
            )
        ):
            raise AutonomyServiceError(
                "task installation evidence failed: trusted pre-Python bootstrap"
            )
        if not self._task_verifier(watchdog_start, contract_sha256):
            raise AutonomyServiceError(
                "the exact Windows task set could not be independently re-verified"
            )
        acl_status = self._private_acl_status()
        if not acl_status.valid:
            raise AutonomyServiceError(
                "the exact private Windows ACL contract could not be independently "
                f"re-verified ({acl_status.reason_code})"
            )
        installed_at = _parse_utc(
            str(manifest.get("installed_at_utc")), "installed_at_utc"
        )
        material = {
            **expected,
            **{
                path_field.removesuffix("_path") + "_sha256": str(
                    manifest.get(path_field.removesuffix("_path") + "_sha256", "")
                )
                for path_field in _windows_trusted_manifest_paths()
            },
            "bootstrap_contract_target_count": target_count,
            "trusted_image_file_count": manifest["trusted_image_file_count"],
            "trusted_image_inventory_aggregate_sha256": manifest[
                "trusted_image_inventory_aggregate_sha256"
            ],
            "trusted_runtime_file_count": manifest["trusted_runtime_file_count"],
            "trusted_runtime_inventory_sha256": manifest[
                "trusted_runtime_inventory_sha256"
            ],
            "trusted_dependency_file_count": manifest["trusted_dependency_file_count"],
            "trusted_dependency_content_inventory_sha256": manifest[
                "trusted_dependency_content_inventory_sha256"
            ],
            "trusted_offline_committed_manifest_sha256": manifest[
                "trusted_offline_committed_manifest_sha256"
            ],
            "trusted_offline_sealed_manifest_sha256": manifest[
                "trusted_offline_sealed_manifest_sha256"
            ],
            "trusted_release_manifest_sha256": manifest[
                "trusted_release_manifest_sha256"
            ],
            "trusted_release_file_count": manifest["trusted_release_file_count"],
            "trusted_release_inventory_sha256": manifest[
                "trusted_release_inventory_sha256"
            ],
            "trusted_offline_image_root": manifest["trusted_offline_image_root"],
            "trusted_offline_requirements_lock_sha256": manifest[
                "trusted_offline_requirements_lock_sha256"
            ],
            "trusted_offline_python_archive_filename": manifest[
                "trusted_offline_python_archive_filename"
            ],
            "trusted_offline_python_archive_size": manifest[
                "trusted_offline_python_archive_size"
            ],
            "trusted_offline_python_archive_sha256": manifest[
                "trusted_offline_python_archive_sha256"
            ],
            "trusted_offline_python_sigstore_sha256": manifest[
                "trusted_offline_python_sigstore_sha256"
            ],
            "trusted_offline_python_sigstore_filename": manifest[
                "trusted_offline_python_sigstore_filename"
            ],
            "trusted_offline_python_sigstore_size": manifest[
                "trusted_offline_python_sigstore_size"
            ],
            "trusted_offline_python_sigstore_identity": manifest[
                "trusted_offline_python_sigstore_identity"
            ],
            "trusted_offline_python_sigstore_issuer": manifest[
                "trusted_offline_python_sigstore_issuer"
            ],
            "trusted_offline_python_sigstore_verification": manifest[
                "trusted_offline_python_sigstore_verification"
            ],
            "trusted_offline_wheel_count": manifest["trusted_offline_wheel_count"],
            "trusted_offline_wheel_inventory_sha256": manifest[
                "trusted_offline_wheel_inventory_sha256"
            ],
            "trusted_offline_runtime_root": manifest["trusted_offline_runtime_root"],
            "trusted_offline_runtime_file_count": manifest[
                "trusted_offline_runtime_file_count"
            ],
            "trusted_offline_dependency_file_count": manifest[
                "trusted_offline_dependency_file_count"
            ],
            "trusted_offline_runtime_inventory_sha256": manifest[
                "trusted_offline_runtime_inventory_sha256"
            ],
            "trusted_offline_dependency_root": manifest[
                "trusted_offline_dependency_root"
            ],
            "trusted_offline_dependency_inventory_sha256": manifest[
                "trusted_offline_dependency_inventory_sha256"
            ],
            "status": "INSTALLED",
            "watchdog_repeat_start_boundary": watchdog_start,
            "installed_at_utc": installed_at,
            "recorded_at_utc": self._now_utc(),
        }
        document = {**material, "receipt_sha256": _sha256(material)}
        _atomic_json(self.paths.task_receipt, document)
        return self._task_receipt_status()

    def initialize_windows_runtime_boundary(self) -> dict[str, object]:
        """Create only fixed broker-free control databases before ACL sealing."""

        if sys.platform != "win32":
            raise AutonomyServiceError(
                "Windows runtime-boundary initialization requires Windows"
            )
        from .autonomous_session import SessionStateStore
        from .storage import CoreStore

        core = CoreStore(self.paths.state_root / "core.sqlite3")
        core.close()
        SessionStateStore(self.paths.autonomy_root / "session_engine.sqlite3")
        required, _optional = self._private_acl_boundary_targets()
        return {
            "status": "WINDOWS_RUNTIME_BOUNDARY_INITIALIZED",
            "required_target_count": len(required),
            "credentials_read": False,
            "broker_clients_created": 0,
            "orders_submitted": 0,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
        }

    def prepare_tasks_uninstall(self) -> dict[str, object]:
        state = self.controller.status().state
        if state not in {
            AutonomyState.BOOTSTRAP_REQUIRED,
            AutonomyState.NO_NEW_ENTRIES,
            AutonomyState.RECONCILE,
            AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            AutonomyState.SAFE_DISABLED_STATE,
        }:
            self.controller.trip_safety(
                reason_code="WINDOWS_AUTOMATION_DISABLED",
                facts={
                    "safety_failure_detected": True,
                    "windows_automation_enabled": False,
                },
            )
        return {
            "status": "TASK_REMOVAL_PREPARED_FAIL_CLOSED",
            "new_entries_disabled": True,
            "credentials_read": False,
            "orders_submitted": 0,
        }

    def record_tasks_uninstalled(self) -> dict[str, object]:
        self.prepare_tasks_uninstall()
        if not self._task_absence_verifier():
            raise AutonomyServiceError(
                "the Windows task set is still present; removal was not recorded"
            )
        material = {
            "schema_version": 3,
            "task_set_id": TASK_SET_ID,
            "task_path": TASK_PATH,
            "task_names": list(REQUIRED_TASK_NAMES),
            "run_level": "LIMITED",
            "logon_type": "S4U",
            "multiple_instances": "IGNORE_NEW",
            "principal_current_user": True,
            "tasks_enabled": True,
            "exact_action_trigger_settings": True,
            "trusted_prepython_bootstrap": False,
            "bootstrap_launcher_path": None,
            "bootstrap_launcher_sha256": None,
            "bootstrap_contract_path": None,
            "bootstrap_contract_sha256": None,
            "bootstrap_contract_target_count": 0,
            "native_cmd_path": None,
            "native_cmd_sha256": None,
            "system_powershell_path": None,
            "system_powershell_sha256": None,
            "native_launcher_path": None,
            "native_launcher_sha256": None,
            "trusted_python_path": None,
            "trusted_python_sha256": None,
            "trusted_entrypoint_path": None,
            "trusted_entrypoint_sha256": None,
            "trusted_source_map_path": None,
            "trusted_source_map_sha256": None,
            "trusted_dependency_entries_path": None,
            "trusted_dependency_entries_sha256": None,
            "trusted_image_inventory_path": None,
            "trusted_image_inventory_sha256": None,
            "trusted_image_file_count": 0,
            "trusted_image_inventory_aggregate_sha256": None,
            "trusted_runtime_root": None,
            "trusted_runtime_file_count": 0,
            "trusted_runtime_inventory_sha256": None,
            "trusted_dependency_root": None,
            "trusted_dependency_file_count": 0,
            "trusted_dependency_content_inventory_sha256": None,
            "trusted_offline_committed_manifest_path": None,
            "trusted_offline_committed_manifest_sha256": None,
            "trusted_offline_sealed_manifest_path": None,
            "trusted_offline_sealed_manifest_sha256": None,
            "trusted_release_manifest_path": None,
            "trusted_release_manifest_sha256": None,
            "trusted_release_file_count": 0,
            "trusted_release_inventory_sha256": None,
            "trusted_offline_image_root": None,
            "trusted_offline_requirements_lock_sha256": None,
            "trusted_offline_python_archive_filename": None,
            "trusted_offline_python_archive_size": None,
            "trusted_offline_python_archive_sha256": None,
            "trusted_offline_python_sigstore_sha256": None,
            "trusted_offline_python_sigstore_filename": None,
            "trusted_offline_python_sigstore_size": None,
            "trusted_offline_python_sigstore_identity": None,
            "trusted_offline_python_sigstore_issuer": None,
            "trusted_offline_python_sigstore_verification": None,
            "trusted_offline_wheel_count": 0,
            "trusted_offline_wheel_inventory_sha256": None,
            "trusted_offline_runtime_root": None,
            "trusted_offline_runtime_file_count": 0,
            "trusted_offline_runtime_inventory_path": None,
            "trusted_offline_dependency_file_count": 0,
            "trusted_offline_runtime_inventory_sha256": None,
            "trusted_offline_dependency_root": None,
            "trusted_offline_dependency_inventory_path": None,
            "trusted_offline_dependency_inventory_sha256": None,
            "python_isolated_flags": [],
            "allowed_entry_ids": [],
            "bootstrap_root_administrator_owned": False,
            "bootstrap_principal_read_execute_only": False,
            "task_objects_administrator_owned": False,
            "task_object_dacl_protected": False,
            "task_principal_action_mutation_denied": False,
            "restart_count": 3,
            "restart_interval_seconds": 60,
            "execution_time_limit_seconds": 28800,
            "acl_principals": list(PRIVATE_ACL_PRINCIPALS),
            "runtime_parent_acl_applied": True,
            "private_state_acl_applied": True,
            "private_credential_acl_applied": True,
            "paper_only": True,
            "live_endpoint_absent": True,
            "loopback_dashboard": True,
            "status": "NOT_INSTALLED",
            "watchdog_repeat_start_boundary": "NOT_INSTALLED",
            "installed_at_utc": None,
            "recorded_at_utc": self._now_utc(),
        }
        document = {**material, "receipt_sha256": _sha256(material)}
        _atomic_json(self.paths.task_receipt, document)
        return self._task_receipt_status()

    def acknowledge_bootstrap(
        self,
        *,
        exact_acknowledgement: str,
        credential_rotation_confirmed: bool,
        private_credentials_present: bool,
    ) -> dict[str, object]:
        tasks = self._runtime_installation_status()
        if tasks.get("status") != "INSTALLED" or tasks.get("receipt_valid") is not True:
            raise AutonomyServiceError(
                "a verified host-specific automation installation is required"
            )
        receipt = self.controller.acknowledge_bootstrap(
            exact_acknowledgement=exact_acknowledgement,
            credential_rotation_confirmed=credential_rotation_confirmed,
            private_credentials_present=private_credentials_present,
            platform_automation_enabled=True,
        )
        return {
            "status": "BOOTSTRAP_ACKNOWLEDGED",
            "receipt_id": receipt.receipt_id,
            "policy_hash": receipt.policy_hash,
            "acknowledged_at_utc": receipt.acknowledged_at_utc,
            "registration_origin": receipt.registration_origin,
            "paper_only": True,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
            "credentials_read": False,
            "orders_submitted": 0,
        }

    def _bootstrap_transition_if_ready(
        self,
        *,
        verified_task_status: Mapping[str, object] | None = None,
    ) -> bool:
        status = self.controller.status()
        if status.state is not AutonomyState.BOOTSTRAP_REQUIRED:
            return False
        if not status.bootstrap_complete:
            return False
        tasks = (
            dict(verified_task_status)
            if verified_task_status is not None
            else self._runtime_installation_status()
        )
        if tasks.get("status") != "INSTALLED" or tasks.get("receipt_valid") is not True:
            return False
        self.controller.transition(
            AutonomyState.READ_ONLY_PREFLIGHT,
            facts={
                "bootstrap_receipt_valid": True,
                "credential_rotation_confirmed": True,
                "private_credentials_present": True,
                "platform_automation_enabled": True,
                "paper_host_exact": PAPER_HOST == "https://paper-api.alpaca.markets",
                "live_endpoint_absent": True,
            },
            reason_code="BOOTSTRAP_RECEIPT_VERIFIED",
        )
        return True

    def _require_current_windows_runtime_contract(self) -> dict[str, object]:
        """Re-prove the installed task and private ACL boundary before work.

        The content-addressed receipt is historical evidence, not a perpetual
        capability.  Every scheduled invocation must independently prove that
        the exact six tasks and the private runtime/credential ACL still match
        before a trusted workflow can read credentials or construct a client.
        """

        tasks = self._task_receipt_status()
        if (
            tasks.get("status") == "INSTALLED"
            and tasks.get("receipt_valid") is True
            and tasks.get("task_contract_valid") is True
            and tasks.get("private_acl_contract_valid") is True
        ):
            self.controller.set_runtime_entry_authority(
                verified=True,
                reason_code="WINDOWS_RUNTIME_CONTRACT_VERIFIED",
            )
            return tasks

        current = self.controller.status()
        already_fail_closed = current.state in {
            AutonomyState.BOOTSTRAP_REQUIRED,
            AutonomyState.NO_NEW_ENTRIES,
            AutonomyState.RECONCILE,
            AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            AutonomyState.SAFE_DISABLED_STATE,
        }
        acl_reason = str(tasks.get("private_acl_reason_code", ""))
        acl_mismatch = acl_reason == "PRIVATE_ACL_CONTRACT_MISMATCH"
        acl_availability_failure = acl_reason in {
            "PRIVATE_ACL_QUERY_FAILED",
            "PRIVATE_ACL_QUERY_LIMIT_EXCEEDED",
            "PRIVATE_ACL_QUERY_TIMEOUT",
        }
        task_mismatch = tasks.get("task_contract_valid") is not True
        self.controller.set_runtime_entry_authority(
            verified=False,
            reason_code=(
                "WINDOWS_RUNTIME_ACL_UNAVAILABLE"
                if acl_availability_failure and not task_mismatch
                else "WINDOWS_RUNTIME_CONTRACT_REVOKED"
            ),
        )
        # Availability is not evidence of tampering.  The transient execution
        # fence suspends new entries while the existing worker/session remains
        # intact for the next bounded verification attempt.
        if acl_availability_failure and not task_mismatch:
            raise AutonomyServiceError(
                "the current Windows private ACL contract is temporarily "
                f"unverified ({acl_reason})"
            )
        if not already_fail_closed and (task_mismatch or acl_mismatch):
            self.controller.trip_safety(
                reason_code=(
                    "WINDOWS_RUNTIME_PRIVATE_ACL_MISMATCH"
                    if acl_mismatch and not task_mismatch
                    else "WINDOWS_RUNTIME_CONTRACT_FAILED"
                ),
                facts={
                    "safety_failure_detected": True,
                    "windows_task_contract_valid": (
                        tasks.get("task_contract_valid") is True
                    ),
                    "private_acl_contract_valid": (
                        tasks.get("private_acl_contract_valid") is True
                    ),
                },
            )
        raise AutonomyServiceError(
            "the current Windows task and private ACL contract did not verify "
            f"({acl_reason or 'WINDOWS_RUNTIME_CONTRACT_FAILED'})"
        )

    def _require_current_runtime_contract(self) -> dict[str, object]:
        """Re-prove the non-configurable host boundary for this platform."""

        if sys.platform == "win32":
            return self._require_current_windows_runtime_contract()
        if sys.platform.startswith("linux"):
            status = self._runtime_installation_status()
            render_runtime = status.get("platform") == "RENDER_BACKGROUND_WORKER"
            if (
                status.get("status") == "INSTALLED"
                and status.get("receipt_valid") is True
                and status.get("task_contract_valid") is True
                and status.get("private_acl_contract_valid") is True
            ):
                if render_runtime:
                    from .render_shutdown import (
                        require_render_shutdown_fence,
                        require_render_shutdown_no_exposure_recovery,
                    )

                    try:
                        shutdown_fence = require_render_shutdown_fence(
                            self.paths.state_root
                        )
                    except Exception:
                        self.controller.set_runtime_entry_authority(
                            verified=False,
                            reason_code="RENDER_SHUTDOWN_FENCE_UNVERIFIED",
                        )
                        raise AutonomyServiceError(
                            "the Render shutdown reconciliation fence did not verify"
                        ) from None
                    if shutdown_fence is not None:
                        self.controller.set_runtime_entry_authority(
                            verified=False,
                            reason_code="RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
                        )
                        return {
                            **status,
                            "shutdown_reconciliation_required": True,
                        }
                    current = self.controller.status()
                    render_recovery_in_progress = bool(
                        (
                            current.state
                            in {
                                AutonomyState.NO_NEW_ENTRIES,
                                AutonomyState.RECONCILE,
                                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                                AutonomyState.SAFE_DISABLED_STATE,
                            }
                            and current.last_reason_code.startswith(
                                "RENDER_SHUTDOWN_NO_EXPOSURE_"
                            )
                        )
                        or (
                            current.state is AutonomyState.NO_NEW_ENTRIES
                            and current.last_reason_code
                            == "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED"
                        )
                    )
                    if render_recovery_in_progress:
                        try:
                            shutdown_recovery = (
                                require_render_shutdown_no_exposure_recovery(
                                    self.paths.state_root
                                )
                            )
                        except Exception:
                            shutdown_recovery = None
                        if shutdown_recovery is None:
                            self.controller.set_runtime_entry_authority(
                                verified=False,
                                reason_code="RENDER_SHUTDOWN_FENCE_UNVERIFIED",
                            )
                            raise AutonomyServiceError(
                                "the Render shutdown recovery receipt did not verify"
                            )
                        self.controller.set_runtime_entry_authority(
                            verified=False,
                            reason_code="RENDER_SHUTDOWN_RECOVERY_IN_PROGRESS",
                        )
                        return {
                            **status,
                            "shutdown_reconciliation_required": True,
                        }
                self.controller.set_runtime_entry_authority(
                    verified=True,
                    reason_code=(
                        "RENDER_RUNTIME_CONTRACT_VERIFIED"
                        if render_runtime
                        else "LINUX_RUNTIME_CONTRACT_VERIFIED"
                    ),
                )
                return status
            self.controller.set_runtime_entry_authority(
                verified=False,
                reason_code=(
                    "RENDER_RUNTIME_CONTRACT_UNVERIFIED"
                    if render_runtime
                    else "LINUX_RUNTIME_CONTRACT_UNVERIFIED"
                ),
            )
            raise AutonomyServiceError(
                "the Render runtime contract did not verify"
                if render_runtime
                else "the Linux runtime contract did not verify"
            )
        raise AutonomyServiceError("the autonomy host platform is unsupported")

    def _integrity_ok(self) -> bool:
        self.controller.verify_event_chain()
        for database in (self.paths.autonomy_database, self.paths.scheduler_database):
            with closing(sqlite3.connect(database)) as connection:
                row = connection.execute("PRAGMA quick_check").fetchone()
                if row is None or str(row[0]).lower() != "ok":
                    return False
        return True

    def _write_heartbeat(
        self, *, phase: str, job_id: str, result: Mapping[str, object]
    ) -> None:
        material = {
            "schema_version": 1,
            "policy_hash": POLICY_HASH,
            "phase": phase,
            "job_id": job_id,
            "job_status": str(result.get("status", "UNKNOWN")),
            "state": self.controller.status().state.value,
            "observed_at_utc": self._now_utc(),
            "live_money_authority": LIVE_MONEY_AUTHORITY,
        }
        _atomic_json(
            self.paths.heartbeat,
            {**material, "heartbeat_sha256": _sha256(material)},
        )

    def run_phase(
        self,
        phase: str,
        *,
        evidence_path: Path | None = None,
        scheduled_for_utc: datetime | None = None,
    ) -> dict[str, object]:
        if phase not in PHASES:
            raise AutonomyServiceError("autonomy phase is not allowlisted")
        from .render_host_contract import is_render_background_worker

        if is_render_background_worker():
            from .render_worker import require_bootstrap_approval
            from .render_shutdown import require_render_shutdown_fence

            try:
                require_bootstrap_approval()
                shutdown_fence = require_render_shutdown_fence(self.paths.state_root)
            except Exception:
                raise AutonomyServiceError(
                    "Render owner bootstrap approval did not verify"
                ) from None
            if shutdown_fence is not None:
                current = self.controller.status()
                self.controller.set_runtime_entry_authority(
                    verified=False,
                    reason_code="RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
                )
                if current.state in {
                    AutonomyState.DETERMINISTIC_CANARY_READY,
                    AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                    AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                    AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                    AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
                }:
                    self.controller.trip_safety(
                        reason_code="RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
                        facts={
                            "safety_failure_detected": True,
                            "trusted_phase_workflow_valid": False,
                        },
                    )
        if phase == "premarket":
            self._dynamic_capture_integrity_verifier(REPOSITORY_ROOT)
        if evidence_path is not None:
            raise AutonomyServiceError(
                "external transition evidence is disabled; trusted workflows produce receipts"
            )
        verified_task_status: dict[str, object] | None = None
        if phase in {"session", "watchdog"}:
            worker = self._scheduler_executor_worker_status()
            worker_state = self.controller.status().state
            if worker.get("active") is True and worker_state in {
                AutonomyState.DETERMINISTIC_CANARY_READY,
                AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
            }:
                if not self._integrity_ok():
                    raise AutonomyServiceError("durable state integrity check failed")
                verified_task_status = self._require_current_runtime_contract()
                job_id = str(worker.get("job_id", ""))
                healthy = {
                    "status": "SESSION_WORKER_HEALTHY",
                    "reason_code": "FENCED_SESSION_WORKER_ALREADY_ACTIVE",
                    "state": self.controller.status().state.value,
                    "state_integrity_verified": True,
                    "credentials_read": False,
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                    "execution_lease_active": True,
                    "durable_lifecycle_proven": False,
                }
                self._write_heartbeat(phase=phase, job_id=job_id, result=healthy)
                payload = {
                    "schema_version": 1,
                    "phase": phase,
                    "job_id": job_id,
                    "job_status": "running",
                    "reused": True,
                    "result": healthy,
                    "paper_host": PAPER_HOST,
                    "live_money_authority": LIVE_MONEY_AUTHORITY,
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                }
                self._status(verified_task_status=verified_task_status)
                return payload
            if worker.get("active") is True and worker_state in {
                AutonomyState.NO_NEW_ENTRIES,
                AutonomyState.RECONCILE,
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                AutonomyState.SAFE_DISABLED_STATE,
            }:
                if not self._integrity_ok():
                    raise AutonomyServiceError("durable state integrity check failed")
                verified_task_status = self._require_current_runtime_contract()
                job_id = str(worker.get("job_id", ""))
                pending = {
                    "status": "SESSION_RECOVERY_PENDING",
                    "reason_code": "SESSION_WORKER_EXIT_REQUIRED_FOR_RECOVERY",
                    "state": worker_state.value,
                    "state_integrity_verified": True,
                    "credentials_read": False,
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                    "execution_lease_active": True,
                    "recovery_required": True,
                    "durable_lifecycle_proven": False,
                }
                self._write_heartbeat(phase=phase, job_id=job_id, result=pending)
                payload = {
                    "schema_version": 1,
                    "phase": phase,
                    "job_id": job_id,
                    "job_status": "running",
                    "reused": True,
                    "result": pending,
                    "paper_host": PAPER_HOST,
                    "live_money_authority": LIVE_MONEY_AUTHORITY,
                    "broker_clients_created": 0,
                    "orders_submitted": 0,
                }
                self._status(verified_task_status=verified_task_status)
                return payload
        initial = self.controller.status()
        invocation_key = f"r{initial.revision}_{initial.state.value.lower()}"
        recovery_worker = bool(
            phase == "watchdog"
            and initial.state
            in {
                AutonomyState.READ_ONLY_PREFLIGHT,
                AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                AutonomyState.DETERMINISTIC_CANARY_READY,
                AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
                AutonomyState.NO_NEW_ENTRIES,
                AutonomyState.RECONCILE,
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            }
        )
        job_phase = "session_recovery" if recovery_worker else phase.replace("-", "_")
        job_name = f"autonomy_{job_phase}_{invocation_key}"
        lane = "research" if phase in {"nightly", "weekly"} else "executor"
        scheduled = scheduled_for_utc or self._stable_slot(phase)

        def handler(job_id: str) -> Mapping[str, object]:
            nonlocal verified_task_status
            if not self._integrity_ok():
                raise AutonomyServiceError("durable state integrity check failed")
            verified_task_status = self._require_current_runtime_contract()
            bootstrap_advanced = False
            if phase in {"premarket", "session", "watchdog"}:
                bootstrap_advanced = self._bootstrap_transition_if_ready(
                    verified_task_status=verified_task_status
                )
            run_method = getattr(self.phase_runner, "run_phase", None)
            if not callable(run_method):
                raise AutonomyServiceError("trusted phase runner is unavailable")
            transitions = 0
            while True:
                current = self.controller.status()
                try:
                    trusted = run_method(
                        phase,
                        state=current.state,
                        scheduled_for_utc=scheduled,
                    )
                except Exception as exc:
                    if current.state not in {
                        AutonomyState.BOOTSTRAP_REQUIRED,
                        AutonomyState.READ_ONLY_PREFLIGHT,
                        AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                        AutonomyState.DETERMINISTIC_CANARY_READY,
                        AutonomyState.NO_NEW_ENTRIES,
                        AutonomyState.RECONCILE,
                        AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                        AutonomyState.SAFE_DISABLED_STATE,
                    }:
                        self.controller.trip_safety(
                            reason_code="TRUSTED_PHASE_WORKFLOW_FAILED",
                            facts={
                                "safety_failure_detected": True,
                                "trusted_phase_workflow_valid": False,
                            },
                        )
                    raise AutonomyServiceError(
                        f"trusted phase workflow failed ({type(exc).__name__})"
                    ) from None
                source_state = getattr(trusted, "source_state", None)
                if source_state is not current.state:
                    raise AutonomyServiceError(
                        "trusted phase result source state is stale"
                    )
                target = getattr(trusted, "target_state", None)
                facts = getattr(trusted, "transition_facts", None)
                if getattr(trusted, "safety_trip", False) is True:
                    next_status = self.controller.trip_safety(
                        reason_code=str(getattr(trusted, "reason_code")),
                        facts={
                            "safety_failure_detected": True,
                            "trusted_phase_workflow_valid": False,
                        },
                    )
                elif target is not None:
                    if not isinstance(facts, Mapping) or not facts:
                        raise AutonomyServiceError(
                            "trusted transition facts are missing"
                        )
                    next_status = self.controller.transition(
                        target,
                        facts=facts,
                        reason_code=str(getattr(trusted, "reason_code")),
                    )
                else:
                    next_status = self.controller.status()
                receipt = getattr(trusted, "receipt", None)
                if not isinstance(receipt, Mapping):
                    raise AutonomyServiceError("trusted phase receipt is missing")
                result = {
                    "status": str(getattr(trusted, "status", "BLOCKED_SAFE")),
                    "reason_code": str(
                        getattr(trusted, "reason_code", "TRUSTED_RESULT_INVALID")
                    ),
                    "bootstrap_advanced": bootstrap_advanced,
                    "state": next_status.state.value,
                    "revision": next_status.revision,
                    "trusted_receipt_sha256": receipt.get("receipt_sha256"),
                    "due_job_id": getattr(trusted, "due_job_id", None),
                    "state_integrity_verified": True,
                    "credentials_read": bool(
                        getattr(trusted, "credentials_read", False)
                    ),
                    "broker_clients_created": getattr(
                        trusted, "broker_clients_created", None
                    ),
                    "orders_submitted": getattr(trusted, "orders_submitted", None),
                    "execution_lease_active": bool(
                        getattr(trusted, "execution_lease_active", False)
                    ),
                    "full_autonomy_proven": bool(
                        getattr(trusted, "full_autonomy_proven", False)
                    ),
                    "durable_lifecycle_proven": bool(
                        getattr(trusted, "durable_lifecycle_proven", False)
                    ),
                    "execution_profile": str(
                        getattr(trusted, "execution_profile", "NO_ORDER_AUTHORITY")
                    ),
                    "effective_risk_stage": str(
                        getattr(trusted, "effective_risk_stage", "PAPER_CANARY")
                    ),
                    "risk_policy_sha256": getattr(
                        trusted, "risk_policy_sha256", PAPER_CANARY_RISK_POLICY_HASH
                    ),
                    "risk_budget_snapshot_sha256": getattr(
                        trusted, "risk_budget_snapshot_sha256", None
                    ),
                    "percentage_risk_decision_sha256": getattr(
                        trusted, "percentage_risk_decision_sha256", None
                    ),
                    "percentage_risk_authority": bool(
                        getattr(trusted, "percentage_risk_authority", False)
                    ),
                    "shutdown_no_exposure_proven": bool(
                        getattr(trusted, "shutdown_no_exposure_proven", False)
                    ),
                    "shutdown_no_exposure_proof_sha256": getattr(
                        trusted, "shutdown_no_exposure_proof_sha256", None
                    ),
                    "interrupted_shutdown_receipt_sha256": getattr(
                        trusted, "interrupted_shutdown_receipt_sha256", None
                    ),
                }
                continue_session_startup = bool(
                    phase in {"session", "watchdog"}
                    and target is not None
                    and next_status.state
                    in {
                        AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                        AutonomyState.DETERMINISTIC_CANARY_READY,
                    }
                )
                if not continue_session_startup:
                    break
                # A watchdog recovery may own the continuous session process
                # through the close.  Publish each completed startup gate
                # before entering the next (potentially day-long) phase so
                # read-only dashboards do not remain pinned to the earlier
                # READ_ONLY_PREFLIGHT snapshot for the whole session.  The
                # scheduler committed the running job and renewable lease
                # before invoking this handler, so status can re-prove both
                # without granting any additional execution authority.
                self._status(verified_task_status=verified_task_status)
                transitions += 1
                if transitions > 2:
                    raise AutonomyServiceError(
                        "session startup exceeded the fixed trusted transition bound"
                    )
            self._write_heartbeat(phase=phase, job_id=job_id, result=result)
            return result

        result = self.scheduler.run_once(
            job_name=job_name,
            lane=lane,
            scheduled_for=scheduled,
            owner=f"autonomy-service-{os.getpid()}",
            handler=handler,
            lease_ttl=(
                timedelta(minutes=30)
                if lane == "research"
                else SESSION_WORKER_LEASE_TTL
            ),
            market_is_open=False,
        )
        payload = {
            "schema_version": 1,
            "phase": phase,
            "job_id": result.job_id,
            "job_status": result.status,
            "reused": result.reused,
            "result": result.result,
            "paper_host": PAPER_HOST,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
            "broker_clients_created": (
                result.result.get("broker_clients_created")
                if isinstance(result.result, Mapping)
                else None
            ),
            "orders_submitted": (
                result.result.get("orders_submitted")
                if isinstance(result.result, Mapping)
                else None
            ),
        }
        if (
            sys.platform.startswith("linux")
            and isinstance(result.result, Mapping)
            and result.result.get("reason_code")
            == "OWNER_SCOPED_LIFECYCLE_COMPLETE"
            and result.result.get("durable_lifecycle_proven") is True
            and result.result.get("state_integrity_verified") is True
            and result.result.get("execution_lease_active") is False
        ):
            from .render_host_contract import is_render_background_worker

            if is_render_background_worker():
                from .render_shutdown import (
                    require_render_shutdown_fence,
                    resolve_render_shutdown_fence,
                )

                pending = require_render_shutdown_fence(self.paths.state_root)
                trusted_receipt = result.result.get("trusted_receipt_sha256")
                if pending is not None and isinstance(trusted_receipt, str):
                    resolve_render_shutdown_fence(
                        self.paths.state_root,
                        trusted_recovery_receipt_sha256=trusted_receipt,
                    )
        if (
            sys.platform.startswith("linux")
            and isinstance(result.result, Mapping)
            and result.result.get("status") == "NO_EXECUTION_RECONCILIATION_PROVEN"
            and result.result.get("reason_code") == "RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN"
            and result.result.get("shutdown_no_exposure_proven") is True
            and result.result.get("durable_lifecycle_proven") is False
            and result.result.get("full_autonomy_proven") is False
            and result.result.get("percentage_risk_authority") is False
            and result.result.get("execution_profile") == "NO_ORDER_AUTHORITY"
            and result.result.get("state") == AutonomyState.NO_NEW_ENTRIES.value
            and result.result.get("state_integrity_verified") is True
            and result.result.get("execution_lease_active") is False
            and result.result.get("broker_clients_created") == 1
            and result.result.get("orders_submitted") == 0
        ):
            from .render_host_contract import is_render_background_worker

            if is_render_background_worker():
                from .render_shutdown import (
                    resolve_render_shutdown_no_exposure_fence,
                )

                interrupted = result.result.get("interrupted_shutdown_receipt_sha256")
                proof = result.result.get("shutdown_no_exposure_proof_sha256")
                trusted_receipt = result.result.get("trusted_receipt_sha256")
                if all(
                    isinstance(value, str)
                    and re.fullmatch(r"[0-9a-f]{64}", value) is not None
                    for value in (interrupted, proof, trusted_receipt)
                ):
                    resolve_render_shutdown_no_exposure_fence(
                        self.paths.state_root,
                        interrupted_receipt_sha256=cast(str, interrupted),
                        trusted_phase_receipt_sha256=cast(str, trusted_receipt),
                        no_exposure_proof_sha256=cast(str, proof),
                    )
        # Refresh and atomically publish the sanitized dashboard artifact after
        # the scheduler commit, never while a job transaction is in progress.
        self._status(verified_task_status=verified_task_status)
        return payload

    def _stable_slot(self, phase: str) -> datetime:
        now = self._now_utc().replace(second=0, microsecond=0)
        if phase == "watchdog":
            return now.replace(minute=now.minute - (now.minute % 5))
        if phase == "weekly":
            monday = now - timedelta(days=now.weekday())
            return monday.replace(hour=0, minute=0)
        return now.replace(hour=0, minute=0)

    def trip_safety(self, evidence_path: Path) -> dict[str, object]:
        del evidence_path
        raise AutonomyServiceError(
            "external safety evidence is disabled; trusted runtime failures trip safety"
        )

    def recover(self, evidence_path: Path) -> dict[str, object]:
        del evidence_path
        raise AutonomyServiceError(
            "external recovery evidence is disabled; trusted owner-scoped recovery is required"
        )


def _emit(payload: Mapping[str, object]) -> None:
    sys.stdout.write(_canonical(payload) + "\n")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m alpaca_bot.autonomy_service",
        description="Broker-neutral durable autonomy control service",
    )
    parser.add_argument("--state-root", default="runtime")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("status", help="show sanitized autonomy and task status")

    bootstrap = commands.add_parser(
        "acknowledge-bootstrap",
        help="record the one permitted paper-only bootstrap acknowledgement",
    )
    bootstrap.add_argument("--acknowledgement", required=True)
    bootstrap.add_argument("--credential-rotation-confirmed", action="store_true")
    bootstrap.add_argument("--private-credentials-present", action="store_true")

    installed = commands.add_parser(
        "record-tasks-installed", help="record verified generated task installation"
    )
    installed.add_argument("--manifest", required=True)
    commands.add_parser(
        "initialize-windows-runtime-boundary",
        help="create fixed broker-free control databases before ACL sealing",
    )
    commands.add_parser(
        "prepare-tasks-uninstall",
        help="fail closed before removing the exact Windows task set",
    )
    commands.add_parser(
        "record-tasks-uninstalled", help="record removal of the exact task set"
    )

    phase = commands.add_parser(
        "run-phase", help="run one leased fail-closed task phase"
    )
    phase.add_argument("--phase", choices=PHASES, required=True)
    phase.add_argument("--scheduled-for-utc")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        service = AutonomyService(Path(args.state_root))
        if args.command == "status":
            payload = service.status()
        elif args.command == "acknowledge-bootstrap":
            from .render_host_contract import is_render_background_worker

            if is_render_background_worker():
                raise AutonomyServiceError(
                    "Render bootstrap acknowledgement requires the isolated owner launcher"
                )
            payload = service.acknowledge_bootstrap(
                exact_acknowledgement=args.acknowledgement,
                credential_rotation_confirmed=bool(args.credential_rotation_confirmed),
                private_credentials_present=bool(args.private_credentials_present),
            )
        elif args.command == "record-tasks-installed":
            payload = service.record_tasks_installed(
                _load_local_document(Path(args.manifest), "task installation manifest")
            )
        elif args.command == "initialize-windows-runtime-boundary":
            payload = service.initialize_windows_runtime_boundary()
        elif args.command == "prepare-tasks-uninstall":
            payload = service.prepare_tasks_uninstall()
        elif args.command == "record-tasks-uninstalled":
            payload = service.record_tasks_uninstalled()
        elif args.command == "run-phase":
            scheduled = (
                None
                if args.scheduled_for_utc is None
                else _parse_utc(args.scheduled_for_utc, "scheduled_for_utc")
            )
            payload = service.run_phase(
                args.phase,
                scheduled_for_utc=scheduled,
            )
        else:  # pragma: no cover - argparse owns this boundary
            raise AutonomyServiceError("unknown command")
    except (AutonomyError, AutonomyServiceError, JobOverlap, OSError) as exc:
        _emit(
            {
                "status": "BLOCKED_SAFELY",
                "error_type": type(exc).__name__,
                "message": str(exc),
                "credentials_read": False,
                "broker_clients_created": 0,
                "orders_submitted": 0,
                "live_money_authority": LIVE_MONEY_AUTHORITY,
            }
        )
        return EXIT_BLOCKED
    _emit(payload)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "AutonomyService",
    "AutonomyServiceError",
    "PHASES",
    "REQUIRED_TASK_NAMES",
    "TASK_PATH",
    "TASK_SET_ID",
    "main",
]
