"""Trusted production workflow dispatch for paper-only Windows autonomy.

The control plane does not accept transition facts from files.  This module is
the sole producer used by :mod:`alpaca_bot.autonomy_service`: it invokes a
small, fixed set of existing application workflows, validates their sanitized
machine output, and emits a content-addressed receipt.  Missing production
work remains durably due; it never becomes positive gate evidence.

No workflow in this module can select a live trading endpoint.  Credentialed
commands read only the repository-local ``.env`` through the existing CLI
boundary, and the autonomous canary composition below can construct only the
existing guarded Alpaca paper adapter factory.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path, PurePosixPath
from typing import Callable, Iterator, Mapping, Protocol, Sequence, cast

from .autonomy import (
    AUTONOMOUS_CANARY_LIMITS,
    GITHUB_RUNTIME_AUTHORITY,
    INITIAL_CANARY_PROFILE_ID,
    LIVE_MONEY_AUTHORITY,
    PAPER_HOST,
    PAPER_CANARY_RISK_POLICY_HASH,
    POLICY_HASH,
    STRATEGY_ID,
    AutonomyController,
    AutonomyState,
    active_production_paper_risk_profile,
)
from .percent_equity_risk import (
    CanaryStageEvidence,
    paper_canary_policy,
    paper_standard_policy,
)
from .session_evidence_integrity import verify_promotion_session_evidence


UTC = timezone.utc
RUNTIME_PRODUCER_ID = "AAB4_TRUSTED_PHASE_RUNTIME_V1"
MAX_WORKFLOW_OUTPUT_BYTES = 2 * 1024 * 1024
MAX_WORKFLOW_SECONDS = 8 * 60 * 60
MAX_CAPTURE_WORKFLOW_SECONDS = 16 * 60
MAX_WORKFLOW_ARGUMENTS = 512
MAX_WORKFLOW_ARGUMENT_CHARS = 4_096
MAX_WORKFLOW_COMMAND_CHARS = 28_000
MAX_WORKFLOW_DIAGNOSTIC_EXCERPT_CHARS = 2_048
MAX_STRATEGY_MANIFEST_BYTES = 512 * 1024
MAX_STRATEGY_BOUND_FILES = 128
MAX_STRATEGY_BOUND_FILE_BYTES = 4 * 1024 * 1024
MAX_PRIVATE_ENV_BYTES = 64 * 1024
REGISTERED_V1R2_MANIFEST = (
    "artifacts/research/"
    "strategy_specification_v1r2_manifest-"
    "a82b8d531e110188306bc12e21ba3268cf9ff1af6ff0888799634ffa830348ef.json"
)
STRATEGY_EXPERIMENT_LEDGER = "artifacts/research/strategy_experiment_ledger.jsonl"
PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256 = (
    "ef91e39b7511dd959672386919ed2fbc1195bad5b3ec885be9ac5c1593e6be7e"
)
PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256 = (
    "a82b8d531e110188306bc12e21ba3268cf9ff1af6ff0888799634ffa830348ef"
)
PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256 = (
    "4f91d70a04fbf5a40b9f07cf4ca597410dc310a3b4fd1ae6b418a4b1098d80d7"
)
PRODUCTION_RUNTIME_V9_MANIFEST = (
    "artifacts/baselines/production_paper_runtime_v9_manifest.json"
)
PRODUCTION_RUNTIME_V9_FILES = (
    "alpaca_bot/autonomy_runtime.py",
    "alpaca_bot/market_data_adapter.py",
    "alpaca_bot/production_session_engine.py",
    "alpaca_bot/production_session_market_data.py",
)
ROOT_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260723.json"
)
PREVIOUS_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260723_r2.json"
)
R3_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260724_r3.json"
)
R4_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260727_r4.json"
)
R5_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260728_r5.json"
)
R6_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260729_r6.json"
)
R7_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260730_r7.json"
)
R8_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260730_r8.json"
)
R9_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260803_r9.json"
)
R10_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r10.json"
)
R11_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r11.json"
)
R12_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r12.json"
)
R13_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260804_r13.json"
)
R14_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260806_r14.json"
)
R15_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260807_r15.json"
)
R16_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260811_r16.json"
)
R17_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260812_r17.json"
)
SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260812_r17.json"
)
R18_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r18.json"
)
R19_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r19.json"
)
R20_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260813_r20.json"
)
R21_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260814_r21.json"
)
R22_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260818_r22.json"
)
R23_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260819_r23.json"
)
R24_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260824_r24.json"
)
R25_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r25.json"
)
R26_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r26.json"
)
R27_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r27.json"
)
R28_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r28.json"
)
R29_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r29.json"
)
R30_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r30.json"
)
R31_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r31.json"
)
R32_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r32.json"
)
R33_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260901_r33.json"
)
R34_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260901_r34.json"
)
R35_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260901_r35.json"
)
R36_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r36.json"
)
R37_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r37.json"
)
R38_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r38.json"
)
R39_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r39.json"
)
R40_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260903_r40.json"
)
R41_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r41.json"
)
R42_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r42.json"
)
R43_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r43.json"
)
R44_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r44.json"
)
R45_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r45.json"
)
R46_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r46.json"
)
R47_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r47.json"
)
R48_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260905_r48.json"
)
R49_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260905_r49.json"
)
R50_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r50.json"
)
R51_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r51.json"
)
R52_SOURCE_BINDING_AMENDMENT_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r52.json"
)
R53_SOURCE_BINDING_AMENDMENT_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r53.json"
R54_SOURCE_BINDING_AMENDMENT_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r54.json"
R55_SOURCE_BINDING_AMENDMENT_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r55.json"
R56_SOURCE_BINDING_AMENDMENT_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260909_r56.json"
R57_SOURCE_BINDING_AMENDMENT_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260910_r57.json"
R61_SOURCE_BINDING_AMENDMENT_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260914_r61.json"
CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST = R61_SOURCE_BINDING_AMENDMENT_MANIFEST
PINNED_R27_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "55b44108f0e311df7c095cabba7cb67ac67673f9a0a35f88a81657194716d935"
)
PINNED_R27_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "a1dc3a59d6eb878e21e7225fe8ca5a0699ebdc47b7cf96652b0f78b1b5486a41"
)
PINNED_R28_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "b8500f0b0b5448a726e3d43f8448ec996171083911384d4014d4efa69b43b17b"
)
PINNED_R28_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "9ba70a038eaa32e775f3494ed5ea12380057b976c426de3cc2e732fe36437dcd"
)
PINNED_R29_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "81b6e098977a7fd497a5ab2849556080a57397cf4ad663698bc328252a17832b"
)
PINNED_R29_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "4fc592256820b4e980f879fdcacd4636bb83fd85be08d060fb5cdcde839e3a2d"
)
PINNED_R30_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "2ab17cfaa677459981987ee28cb7ab2c3428daa2f99d35acf93ef031fa5ab6c5"
)
PINNED_R30_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "232876be87897fd2f86ffd637fb97f846bc0c62451a8b0796b9b18501def52c8"
)
PINNED_R31_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "fdd0c155d3367ae224673c5cb0b176506e1e241a5a0d59445f8454db2bfe535a"
)
PINNED_R31_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "e27a4de20914acfb0f70faab154696bf0d0b742730ab370c8fb9c6955be3c978"
)
PINNED_R32_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "4abe6fa20d243e11bd5cb3e06aa4cb3f9d0de72b4560ed38f74db60e65dd1f9c"
)
PINNED_R32_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "d4f08d1fed14e3f429c2cbb3171cb0f9e38d9ccd393207542dcc4b347bc1e092"
)
PINNED_R33_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "f3343666a6dbcc7290848626c9bb85d796883992d02183ed94b21b09c2ba37b3"
)
PINNED_R33_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "1f4f6e85860dd672fe5896789ab5846079bb6fc54ba3c1fbf6f460abff088261"
)
PINNED_R34_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "06df198b8e3f42c76e72fd4910f802d733f84e206a66e9f08a29dec92fadda0e"
)
PINNED_R34_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "691ead8d7808d5b238df539524bcf960cb76531e15c8b4876f903514605b5e51"
)
PINNED_R35_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "9998bb5f8f3c2e48955f603def4e4c3080bc25f840b7570a4368870a2baab214"
)
PINNED_R35_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "80ee3278b1b2b5bddae47547573dff4faf2d2b18037f6674088f30fed4d9b0e6"
)
PINNED_R36_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "dd034c052d78d577089f0c4e4b3c176ad374a3c50766f4854870f7fa56276e61"
)
PINNED_R36_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 84_547
PINNED_R36_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "d067b817868b358926c65bd6c70aaa024139e7e3e1ea5a3138cf798790737dbd"
)
PINNED_R37_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "e6e313417c16fbd63633968fbefe53a8261298126f70be81bc4fdc2e22a4a28d"
)
PINNED_R37_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 85_223
PINNED_R37_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "59360b8cb092f3eaa00c32debf505a12f01f3aee5bec47bc3bd1c82ddaba161d"
)
PINNED_R38_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "132febfcb59ba253d9777d0c25f391456f98f1336d14d84ffa3c42293a56f793"
)
PINNED_R38_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 85_857
PINNED_R38_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "a8aabbca10d4818c4e565a6d23a47a7339bdec068dedba13b003bc533f25efb5"
)
PINNED_R39_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "e2d2e4c04b41ca0ad7faf4e14ba400e42f66839fd3a15e4fafb829285fe90a4e"
)
PINNED_R39_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 86_353
PINNED_R39_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "d80cbe3c62a41f866db6502d9d2f92e5d573a0ac190aa7f4fed45390ef7c6e88"
)
PINNED_R40_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "076d0d71dea2f8ef14061169040aac91a52998d827251c8da84a32c42f8c6fab"
)
PINNED_R40_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 87_788
PINNED_R40_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "7ef202d087183f4f6a944c6160aae52d208acdb15196e6d9b222c3ac2e2c05c9"
)
PINNED_R41_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "68416916b18958002881ac537ddfbda0358e88fd807abb270a980013ae00cfb3"
)
PINNED_R41_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 88_434
PINNED_R41_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "13dfbd5323c4a14d43f2a8daf5ee2947d13238b307ed28df4d815ca7c256e41a"
)
PINNED_R42_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "7678de20983a269a083ab7085ce7181201d44f0a2a8b43b9674a1a52d152a65f"
)
PINNED_R42_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 89_018
PINNED_R42_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "ee5e7e33a35584dae731afc630bc82cec40098f1f5e5ad12f85b1a957efaf85e"
)
PINNED_R43_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "46ab09bc7531b1051e76866af249be05dafa4c61efd950ffc14cc384d067c05a"
)
PINNED_R43_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 89_874
PINNED_R43_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "3b616fc899c2ba29a91b219c93ca01302ccea1fb98731f7ae2a829c1aaff3443"
)
PINNED_R44_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "55104fac0dd0e31671f65c8bc622aec77af1d24a9d78457f9496ce236c6d947b"
)
PINNED_R44_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 90_452
PINNED_R44_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "3071c5b2a8ea9a48f94d4594049a82c1dcbff914988f351b0310282a0b4558a1"
)
PINNED_R45_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "2af63e30b06adcc0dde1396f48ae0294515a34ab3371270997a9c867d4b6b5e5"
)
PINNED_R45_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 91_003
PINNED_R45_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "2a13253dfbe773ffc2c84b8a1ea8a5f719266f3301c82ad6a0604fb8369505a5"
)
PINNED_R46_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "3a7f6cc14a07e353c1db70ccbab586f2ee8e46472d24e746bb701471058da6df"
)
PINNED_R46_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 91_544
PINNED_R46_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "e19769d7e9b8eee164f418344dd0c66d5fb5b73430c83e7a2a9cbe0186898049"
)
PINNED_R47_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "106ad4ca7f80f3604f4df2dc1fb1e785dc8b38d913329c90280d65a61eb6d2a2"
)
PINNED_R47_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 92_135
PINNED_R47_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "9525292e71b12ce8f4927b070400c1c57988845ab66d5bca6b95d381932b3887"
)
PINNED_R48_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "1f32e60a85afc148b76c20543ca0b8c7579368cb0534168932e67ba20c7b534d"
)
PINNED_R48_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 92_696
PINNED_R48_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "ea02b4a9fbecc4596f39f019432bd428f970ea34c0ecd673c971586950faf4fe"
)
PINNED_R49_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "f7b1db5c5d50ec121a3a40f4bcd483f40cc2427baf8345c5b59933b133f4d2f1"
)
PINNED_R49_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 93_232
PINNED_R49_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "87f09760a6e4c2223b5f3030ab3d6541e3fa2e4b8cf26819c67b3dbe10080949"
)
PINNED_R54_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = "ce86d12fa60d03d7bd7036e7fe2fce108faa208d271d365fb1b18837f64533cd"
PINNED_R54_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 101759
PINNED_R54_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = "2f0b28195da80924f739db0e1afdf3ddd2899626a190d54876334d9f8d68e41c"
PINNED_R55_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = "7da0d908c9205da29b5ba0b3fa03261da94b41daaf24194e5c008bd4ddcc94dc"
PINNED_R55_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 103_089
PINNED_R55_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = "c2a8c5625818007ee5f0dae8b2f12b3f0d7c007eac6482f083a9532c6a46f1f7"
PINNED_R56_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = "453294862cc454e981382d379cea318eed5c963974b22a835f831bf410eb0fce"
PINNED_R56_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 104_853
PINNED_R56_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = "9a7d92afd5cf756105767c435ad7bca029c873b009381ed0c37c3af30033cfc7"
PINNED_R57_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = "845cebf9dbb3661a24bfab0394a668c8ce267e0c9f46096945571e8480ae08a5"
PINNED_R57_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 107_491
PINNED_R57_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = "0ee6f5086caa3497cff0f7d93c734904f194ea78c3edaa90270c4ace94bf4a1f"
PINNED_R53_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = "ec627974e4e4571510c733df89057ee28794f061c725e1b6a24b2180e905ffff"
PINNED_R53_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 100409
PINNED_R53_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = "859981209fc093e5a7a034591e3abc63cae63c019112a950b6f43945f0192217"
PINNED_R52_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = "7864a6ae15c96ada17699a73bad3a6b9fa4515a3b00b0b0bd45a58777d77f7d6"
PINNED_R52_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 99094
PINNED_R52_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = "7282c0075d0909d8131f355b0d6b964820518655ee1f8397196754e6a69a937c"
PINNED_R51_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = "8e469afe0e88ef7a216bf1f50c56427ffaed13445bc22d05303ef33bb315c06c"
PINNED_R51_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 94659
PINNED_R51_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = "edff6c285b899e8cc3ac32a8a3c05527a3f0da8a87214ebf90e904eecbe57bf4"
PINNED_R50_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "2bb93945f3fb34693342a0dfa65bd3ed08312b78db50fc6d32dda5c06801f5d6"
)
PINNED_R50_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES = 94_121
PINNED_R50_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "f296484feef4953bae74be12dfb2bade47aface40498271b8937d55d1238d99a"
)
PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST = (
    "artifacts/baselines/paper_execution_authority_source_binding_20260814_r1.json"
)
DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST = (
    "artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_"
    "20260814_r7-2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3.json"
)
DYNAMIC_CAPTURE_R7_PINS_MODULE = "alpaca_bot/dynamic_capture_r7_pins.py"
PINNED_ROOT_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "c9ec038be08edf0fdc010cd04e8b35bc33a2ac6cefe4fd893b0122d9ee1f3a1a"
)
PINNED_ROOT_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "0ad0e667b9601da58acfea3b0dd6b377b1aabffa81c8d709f8be42516f8ef1c1"
)
PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "c959c3052270f3bd9356766e75a090867dafb4d46a8478f62a01ad34bbbdd340"
)
PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "049f01ad1970f11aae232a1086cc78094c387cd7e3cf7aa8ab06b96947754e16"
)
PINNED_R3_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "f23d039b673df44be00067108f6a6b0bc123ea06fa9d11d76d345fa9fb52434e"
)
PINNED_R3_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "0e2141a46cab7f2989c682e5b0a0e83ed5d7d8f563c48f60c403871cd068190e"
)
PINNED_R4_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "c2a32eb4b02668aecfcab214033cd853981a68f527b62d2787f75e4a315b3a5c"
)
PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "30289749147ca833eb0da79473976dfe5576d670901fd453dca503df46855ca7"
)
PINNED_R5_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "6444aa0a3ebc2708b978ba9e1f4c129cc5c11311b5e04a584adb19b1ab3d6abd"
)
PINNED_R5_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "1b90fce58d1a617c55910e423ea5f3ef05f6a11de7f0f153aba8b16f535502d6"
)
PINNED_R6_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "5acaff978ac93d6c0d2632ca6a8b5b6eb48881adc2207ac4e68f89b7e50404a2"
)
PINNED_R6_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "a6aa117ddc3cd20a7bb5b3fceeec4b4a4356f63bc3294c8ab20c94e3ed4c3665"
)
PINNED_R7_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "15139699ff2255a8197458b91485c890d2b6ee31132aec4f142c32984027be16"
)
PINNED_R7_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "2f6d20c2e8dd00718a1cff3da4f26eb42f31ed03310bbadce8e3f42b668fd81b"
)
PINNED_R8_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "fbcb62b6aef1a44aa1b02aa81a938f3e6e34b3721133d6f080b8ed07a2f5efcc"
)
PINNED_R8_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "eb7e4fbbc758ba8cd75e066ed66af6c209e6e320b411ddc6af2a7e8b28a86e36"
)
PINNED_R9_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "c0cf3519cb267665559ce6dac3e4962e394fab5de583cb7c25d19c70b01a0a4d"
)
PINNED_R9_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "2b14fb55be6d98bbe9d6ea1e41faad779b7cc13a9011a53b83e3a75ec8242634"
)
PINNED_R10_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "8a0d1a3096100db40bda91d1cb955736fe67e2e7cf6925c27b0205e883a9a78e"
)
PINNED_R10_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "502f4183961bd39706722ebefcc1e636b916a3d034f09fcc0d615bcea6984cf1"
)
PINNED_R11_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "aed8d4a912bcbf1254a3a1dcd257436dc083874d578e3c861e490210d4f4f6c5"
)
PINNED_R11_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "31a9be90e2580a77248c742fa9e7b989497b4855b6858782b1dd73d574da442d"
)
PINNED_R12_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "76d72a0944d43c2277cbbc6d15eb208dad47f03293d3ff85fb8f8bd70350bbfc"
)
PINNED_R12_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "b9450d571aee0b0f9e737f231e3f67f90a912ab739cb0961f6c6a95f6b20c767"
)
PINNED_R13_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "c721c0bc45bff7073661279f49c5f48a60feb9c574827b339b414ea0fe80493a"
)
PINNED_R13_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "37156bd08dd341127402747fbdb547fa6f73c76024c800081ce6500475fcd542"
)
PINNED_R14_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "281a57670e40e365a3a43718f6f9689228c5a0276e33c2d2c102b67b52296c11"
)
PINNED_R14_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "e7d4b0a9d181869b62eef1ec3462870eb8c0d55e1b6c8d6f3f2ea370993401aa"
)
PINNED_R15_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "3603b8bc901fb9529f59faeb00ef37e0c2d75cd346bafaeb49fd51b7f8bd5de9"
)
PINNED_R15_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "198b34e5fa57e7b29e368513ceb215e8e3970fa0581c8c9e5d6dafd8b3b98567"
)
PINNED_R16_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "e9bc0e191a68e3e2557941f305a04244ffe7098ed698a84feb5feec4697f6680"
)
PINNED_R16_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "c22f516070420d9b20714607e468cae58c025b8e40ffbed5e3103a49d6af323a"
)
PINNED_R17_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "79617304d56c5beb5f8e9ce71d12126e2cb5f2030e94a8ce7d9d4a99567a8d5a"
)
PINNED_R17_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "2fbf7249750e8a69df966be7af0e96950d9ac1a548f55144fc88ada6fb8be982"
)
PINNED_R18_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "42afeb3f65fc0af505e147403d84a5564c88901575fc6978ebaa14a4e9a2cdf7"
)
PINNED_R18_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "0654331ada6097837a5b3e0335c895534de23a2283cf01a646393f5822ed1c86"
)
# R20, rather than self-referential r19 code, is the additive root that makes
# these predecessor identities immutable without creating an impossible
# SHA-256 fixed-point cycle.
PINNED_R19_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "dc5dc52ea3c0027e9886567797c588287d599934a75c1ce16c793fee93fbc413"
)
PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "e662c71829277ada3a7aeed3123bb605224c82ea14b0fe6f950846f97fcc42a8"
)
PINNED_R20_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "4e99437a67d03bf576e0d397626f361903131cba6dac2a5dd4be33d064751800"
)
PINNED_R20_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "5fa44a4b4e8e6f1afa4b4b53e9edbc28592e3216bc776cd6c851c0bc94ebef23"
)
# r21 is now an immutable predecessor of r22. Pinning its artifact bytes here
# is safe: r22, not this module, is the live head.
PINNED_R21_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "32127372ce2890ce1719b4270ca2d5f050fec124c8fd13a6060aa9996ea5e618"
)
PINNED_R21_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "328c9cbb4525379a7f96ea370d9523565ab072397024e125e4199e7931eaefce"
)
# r22 is the immutable predecessor of additive r23.
PINNED_R22_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "3dca214ea0a9524c0f0ceab5d9b55637d7cfddd4f868b42e821937108df74743"
)
PINNED_R22_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "29efddb25c97ec93cf1482c3138ecc1d016eb02be29bfa32ab924a8ea6b2a5e1"
)
# r23 is the immutable predecessor of additive Phase 12 r24.  The r24
# artifact is in turn authenticated by the out-of-band Windows release-source
# manifest digest, avoiding a self-referential source-hash fixed point.
PINNED_R23_SOURCE_BINDING_AMENDMENT_BYTE_SHA256 = (
    "495aac7c8a0f967ace2b0334504b010db91b098546495cc77dac21b26c9cf9c6"
)
PINNED_R23_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256 = (
    "8138c238ac274fba9a8ae550d5ce49b1d5c70ffb66953a1a5aa43d952db88fb4"
)
PINNED_PAPER_EXECUTION_AUTHORITY_BYTE_SHA256 = (
    "35c33ce3634d4ee236d49945aecb3b4b77f3dd1a27209256b41fb65a302803aa"
)
PINNED_PAPER_EXECUTION_AUTHORITY_CONTENT_SHA256 = (
    "1a615ceb33ab0e17fac89f4e948a5c71b2f0dc2893cceab28f2efa931be59d54"
)
PINNED_DYNAMIC_CAPTURE_R7_BYTE_SHA256 = (
    "2f47f0877128d2c24818ff9bf8f7be75ad8f64227024b8177cdf83aac08a36a3"
)
PINNED_DYNAMIC_CAPTURE_R7_CONTENT_SHA256 = (
    "182b2348f0041f7e7e6c70fdd74ffaae0d12829b079d1375374c09b9524d4944"
)
PINNED_DYNAMIC_CAPTURE_R7_PINS_SHA256 = (
    "b5a81e87e47cdc698afdf45e26c9b182a61a380c731a0cea3c0bd8b4867b61c7"
)
ADAPTIVE_MACHINE_GATE_POLICY_MANIFEST = (
    "artifacts/baselines/adaptive_machine_gate_policy_v1.json"
)
PINNED_ADAPTIVE_MACHINE_GATE_POLICY_BYTE_SHA256 = (
    "ac746cec2c779bde7a0042efb3a0eee43f214668b3327ca34dc44d9244e8b42c"
)
PINNED_ADAPTIVE_MACHINE_GATE_POLICY_CONTENT_SHA256 = (
    "0981ed9609f405c9d34b796147f92f2546102c2339706fb4fed2ac0286338c48"
)
PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256 = (
    "0b88ceb355b187ac6d547e33a5627a349eef5510145bd5f6097014caae5f12e7"
)
PINNED_STRATEGY_V1_SPECIFICATION_SHA256 = (
    "385f7ce2ef582da3496b69014cd0e2c193170921cf64bf3ba8befac3ab9eebac"
)
PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256 = (
    "8011857d891ad1c2cafef41a2dc9d5e87089bb2083db244e6c235cb2c47fb261"
)
PINNED_RUNTIME_V9_CONTENT_SHA256 = (
    "67a9e196113da74f7cf9ad701b0d820655eb6d1918c2619855ab06d21204c9dd"
)
PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256 = (
    "01b9181ecb5454a4a3d46cd2ba604745bdf25ccb3867446359cd8e702ee2f2ed"
)
SOURCE_BINDING_AMENDMENT_R2_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/cli.py"),
    ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"),
    ("strategy_v1", "test_and_fixture_bindings", "tests/test_cli.py"),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_strategy_manifest.py",
    ),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/market_data_adapter.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/production_session_engine.py"),
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/production_session_market_data.py",
    ),
)
SOURCE_BINDING_AMENDMENT_R3_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_autonomous_session.py",
    ),
)
SOURCE_BINDING_AMENDMENT_R4_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/cli.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R5_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/strategy.py"),
    ("strategy_v1", "source_bindings", "alpaca_bot/cli.py"),
    ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"),
    ("strategy_v1", "source_bindings", "alpaca_bot/percent_equity_risk.py"),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_percent_equity_risk.py",
    ),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R6_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/strategy.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/production_session_engine.py"),
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/production_session_market_data.py",
    ),
)
SOURCE_BINDING_AMENDMENT_R7_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R8_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/cli.py"),
    ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"),
    ("strategy_v1", "source_bindings", "alpaca_bot/percent_equity_risk.py"),
    ("strategy_v1", "source_bindings", "alpaca_bot/production_risk.py"),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_percent_equity_risk.py",
    ),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R9_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_autonomous_session.py",
    ),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/production_session_market_data.py",
    ),
)
SOURCE_BINDING_AMENDMENT_R10_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/production_session_engine.py"),
)
SOURCE_BINDING_AMENDMENT_R11_REPLACEMENTS = (
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R12_REPLACEMENTS = (
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R13_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/cli.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R14_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_autonomous_session.py",
    ),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R15_REPLACEMENTS = (
    ("runtime_v9", "file_bindings", "alpaca_bot/market_data_adapter.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R16_REPLACEMENTS = (
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R17_REPLACEMENTS = (
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
)
SOURCE_BINDING_AMENDMENT_R18_REPLACEMENTS = (
    ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_autonomous_session.py",
    ),
    ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"),
    ("runtime_v9", "file_bindings", "alpaca_bot/production_session_engine.py"),
)
# These constants intentionally live in the r20 replacement for
# autonomy_runtime.py; placing them in r19 would make r19's own byte binding
# self-referential.
PINNED_R19_COMPANION_BINDINGS: tuple[tuple[str, int, str, int, str, str], ...] = (
    (
        "alpaca_bot/ladder_evidence.py",
        32_669,
        "443783670d981b0410ef0b30b166de1694079a70fc1b8025df5e4a393fbaae1c",
        35_016,
        "3e44de83a52412673b7ca38b79b9382abc2ff8fe009125569da118cabeaacd94",
        "HUMAN_AUTHORIZED_NIGHTLY_RUNTIME_COMPANION",
    ),
    (
        "alpaca_bot/status_monitor.py",
        42_012,
        "71dc11c306a44a1631e65fed650a604d69c7c05c47897fc6281e5f34c5710239",
        52_078,
        "3c14cfca4656e65758e6fa4a9292eb4d71153f4a3d2ad6dc881f23bcb9114989",
        "HUMAN_AUTHORIZED_NIGHTLY_RUNTIME_COMPANION",
    ),
)
PINNED_R19_REPLACEMENT_BINDING = (
    "runtime_v9",
    "file_bindings",
    "alpaca_bot/autonomy_runtime.py",
    451_638,
    "ec1f77e783df3290cefbedcf9da1f55e0d7ce74ace350e55dc91d0e8aa37edb8",
    468_903,
    "bdf14512f0cfaab501c436444302c4ba376fecccfb9b00fd54c195080a81ecc6",
    "HUMAN_AUTHORIZED_NIGHTLY_RUNTIME_REPAIR_PAPER_ONLY",
)
# These rows descend exactly from r19.
PINNED_R20_COMPANION_BINDINGS: tuple[tuple[str, int, str, int, str, str], ...] = (
    (
        "alpaca_bot/ladder_evidence.py",
        35_016,
        "3e44de83a52412673b7ca38b79b9382abc2ff8fe009125569da118cabeaacd94",
        41_600,
        "688c5d8558a0c97a5ad78b79563468c971ef3b29c49de4a9d533e9ffde3a3bf4",
        "HUMAN_AUTHORIZED_R20_SOURCE_BINDING_COMPANION",
    ),
    (
        "alpaca_bot/status_monitor.py",
        52_078,
        "3c14cfca4656e65758e6fa4a9292eb4d71153f4a3d2ad6dc881f23bcb9114989",
        55_766,
        "9e08037ae891c458d97b9975accc6492e69b341d45a7c71c1f27b916a9aec4ec",
        "HUMAN_AUTHORIZED_R20_SOURCE_BINDING_COMPANION",
    ),
)
PINNED_R20_REPLACEMENT_PRIORS = (
    (
        "strategy_v1",
        "source_bindings",
        "alpaca_bot/cli.py",
        204_067,
        "c5a10fc3b9eebf6b88164c37c8933f2739eaaa6c70b29cd9865fca97165bcfec",
        "HUMAN_AUTHORIZED_SOURCE_BINDING_HARDENING_PAPER_ONLY",
    ),
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/autonomy_runtime.py",
        468_903,
        "bdf14512f0cfaab501c436444302c4ba376fecccfb9b00fd54c195080a81ecc6",
        "HUMAN_AUTHORIZED_SOURCE_BINDING_HARDENING_PAPER_ONLY",
    ),
)
# CLI is externally pinnable from the r20 autonomy replacement.
# autonomy_runtime.py itself is intentionally absent because
# pinning the r20 manifest's own source row here would be self-referential.
PINNED_R20_EXTERNAL_REPLACEMENT_EFFECTIVE_BINDINGS = (
    (
        "strategy_v1",
        "source_bindings",
        "alpaca_bot/cli.py",
        213_440,
        "b71a04ed5e210d32852537cf7254f71ba45425e56c0a20ce9fa357dfeaf9af26",
    ),
)
PINNED_R21_REPLACEMENT_BINDINGS = (
    (
        "strategy_v1",
        "source_bindings",
        "alpaca_bot/autonomous_session.py",
        201_732,
        "c853fec1b900457f95ff774da0ff27b6a6f6a77ebabac5b5477820f8a589a111",
        213_818,
        "7f139751385bbcee88dbd71d0a563d25075fa56154d522c9b0bce44c4b1556fb",
        "HUMAN_AUTHORIZED_R21_SESSION_AUTHORITY_AND_TIMESTAMP_REPAIR_PAPER_ONLY",
    ),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_autonomous_session.py",
        93_442,
        "df9a2817b9c81f50176133590aef0e836e5156b743ccd97114a98d59884c89b0",
        163_661,
        "f77952fc6cc1e4ff6cc033a86402fa92860ac64eb84a9ebf6571e2e35081ddae",
        "HUMAN_AUTHORIZED_R21_SESSION_AUTHORITY_VERIFICATION_COMPANION_PAPER_ONLY",
    ),
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/autonomy_runtime.py",
        489_927,
        "e4db799fe3b5887575bec0bfc574990cdec60e28dca3c423f61a8a015bdbd27c",
        None,
        None,
        "HUMAN_AUTHORIZED_R21_RUNTIME_BINDING_AND_FAIL_CLOSED_COMPOSITION_PAPER_ONLY",
    ),
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/production_session_engine.py",
        16_266,
        "4d3ded40c021e16278d416a312af000a985da5dba11cc9cd07ba850010aabc50",
        17_728,
        "36fc7048545cb598cf168260ab2181483639b1458fb39e759000150b233d22e3",
        "HUMAN_AUTHORIZED_R21_CAUSAL_SESSION_TIMESTAMP_BOUNDARY_PAPER_ONLY",
    ),
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/production_session_market_data.py",
        42_712,
        "998a559bf8f3a118775593da00c76f334b0227b14023893814868f42b9c3bd97",
        43_471,
        "de206e839977c9a18e4404394e301c29fa8f93ffeaedceae1916af25dad90f1a",
        "HUMAN_AUTHORIZED_R21_CAUSAL_MARKET_DATA_BOUNDARY_PAPER_ONLY",
    ),
)
PINNED_R21_STATUS_COMPANION_BINDING = (
    "alpaca_bot/status_monitor.py",
    55_766,
    "9e08037ae891c458d97b9975accc6492e69b341d45a7c71c1f27b916a9aec4ec",
    62_725,
    "2aa4fe369d81d343e739a131cbfe8ddd57389a03dce86fed394f9f440aa0bb92",
    "HUMAN_AUTHORIZED_R21_TRUTHFUL_STATUS_COMPANION",
)
PINNED_R21_TIMESTAMP_SUCCESSOR_BINDING = (
    "r18",
    "new_source_bindings",
    "alpaca_bot/timestamp_diagnostics.py",
    3_697,
    "1f076d89370d47c53edad6861dccef3f18ed68fa00519798e40dbe0ea1580c89",
    4_309,
    "17e157830779dcdb87fa921726cb0c21ffaa316a10e74a0e6a3c2ba52165d972",
    "HUMAN_AUTHORIZED_R21_TIMESTAMP_DIAGNOSTIC_SUCCESSOR",
)
PINNED_PAPER_EXECUTION_SOURCE_BINDINGS = (
    (
        "alpaca_bot/autonomy.py",
        65_982,
        "393971cd21805b8f09395973034b9be39f5fe52e279ee1fd36c43f8a7f9029ed",
        "CONTROLLER_AND_DURABLE_DISPATCH_AUTHORITY",
    ),
    (
        "alpaca_bot/autonomous_canary.py",
        103_203,
        "66d7c4f0b8eee7a9cccccc01cade03908c772f55be55eca67b886908192ae76f",
        "OWNER_SCOPED_PAPER_LIFECYCLE",
    ),
    (
        "alpaca_bot/broker.py",
        58_835,
        "c127ee043fd73ac015c8626c0cf3c0e98d06bd8b9fe624517a2ddacf2db9f1d2",
        "FIXED_PAPER_TRANSPORT_BOUNDARY",
    ),
    (
        "alpaca_bot/execution.py",
        100_046,
        "359520e15eeaa29bb80c654651d502e85a81a55af23a67e42f0c762250626499",
        "DURABLE_INTENT_EXECUTOR",
    ),
    (
        "alpaca_bot/storage.py",
        128_776,
        "15b4eee0ce0b395e5202bebccf97da4a1727c7f0ffbeffd1abdb8d0e89a6d407",
        "DURABLE_LEDGER_AND_LEASE_AUTHORITY",
    ),
)
PINNED_PAPER_EXECUTION_VERIFICATION_BINDINGS = (
    (
        "tests/test_alpaca_paper_execution_adapter.py",
        30_624,
        "0a6d93c7b3e44b381f4e674b493c647e7d1efd0965032b2556c7e6e735e9f681",
        "PAPER_ADAPTER_MECHANICS",
    ),
    (
        "tests/test_autonomous_canary.py",
        101_569,
        "6cec9d5797cea61657b063c7c4fc3ac87d5e022babce309758ba58274700730f",
        "OWNER_SCOPED_LIFECYCLE_AND_RECOVERY",
    ),
    (
        "tests/test_autonomy.py",
        17_986,
        "e1c34bf7d17021ced27f8e4e93367926d21bff1fb56d77944a32ad48f5f09b50",
        "CONTROLLER_AND_DISPATCH_FENCES",
    ),
    (
        "tests/test_broker.py",
        3_698,
        "2fe56a4add20f860299b7926e5eed818557d4ee481f5ddf61c2f6913a9c22284",
        "FIXED_PAPER_TRANSPORT",
    ),
    (
        "tests/test_core_execution_reconciliation.py",
        80_729,
        "372ab88ab5e82294c7ab743bbcaea335aa5a71d61a56accba116dcfa7b8c7058",
        "EXECUTION_RECONCILIATION",
    ),
    (
        "tests/test_core_storage_safety.py",
        22_702,
        "48986df59e372a8b205e4c1084f0920eb6b01aae372f2d4063f084f185468754",
        "DURABLE_STORAGE_SAFETY",
    ),
    (
        "tests/test_static_guard.py",
        11_769,
        "8cfd8807b8304c989b2d5bc434dadc38407f7369d8b0189b585f4163b0029dee",
        "STATIC_SUBMIT_CALLSITE_GUARD",
    ),
)
PINNED_DYNAMIC_CAPTURE_R7_REPLACEMENTS = (
    (
        "alpaca_bot/autonomy_service.py",
        "source_binding_amendment.replacements",
        "dfc2b326b3d7c9db2156a45fb53c58a5e3afa02e1c89368e13a2d74612ce413c",
        160_622,
        "a7f84864fb657c960ea011f7b0b8a4391f24dec3ab03025fe0e64ab9edddc6af",
    ),
    (
        "alpaca_bot/dashboard.py",
        "source_binding_amendment.replacements_for_parent_source_bindings",
        "9cdc88c4364085fc67b90736ea3163ecd816b3affc7b4474752d29d8e86f658e",
        103_052,
        "4100258ba4f6aa06137aef7e4fb91c555c90f6fd7afea64ff46f730e8ea4816f",
    ),
    (
        "alpaca_bot/static_guard.py",
        "source_binding_amendment.replacements_for_parent_source_bindings",
        "a2f84809833ca12348b27c7243444eb0d784f848c9e0227006c0592822138acb",
        21_721,
        "c6aa992ced6b0f2c8ef3b4a5dd537c54766c804bc82dca6b5bdda3b73fa6dbe5",
    ),
)
# External rows are pinned here; only this module's r21 self row is deliberately
# left to the reviewed-commit and clean-checkout release gate to avoid a hash cycle.
PINNED_R21_VERIFICATION_COMPANION_BINDINGS: tuple[
    tuple[str, int, str, int, str, str], ...
] = (
    (
        "tests/test_autonomy_runtime.py",
        224_608,
        "f5912cafd4894515c981613438c798c681fa36fb31703a3b1d9b4a6ac58dc5d4",
        247_257,
        "4b6b53606a2ce3cb3b8d42c8d3cab267a8b0967bdbb03934864018748c3fb98d",
        "RUNTIME_BINDING_AND_SIDE_EFFECT_ORDER",
    ),
    (
        "tests/test_production_session_engine.py",
        61_403,
        "c6374d09b814f9180496930c1ef0fc09cfb3a09ed202337548c0e3f1dcfdba4d",
        66_306,
        "7ae236f679cac858b71563ab9496f1fe5aff04c22142f4b747984243bede7b4e",
        "TIMESTAMP_ENGINE_BOUNDARY",
    ),
    (
        "tests/test_production_session_market_data.py",
        25_567,
        "f2eeb86858269ac32555cd143a60aba7bf4098909fd363e5d6956c8cd83f8eb3",
        27_112,
        "91c797d4dfaf4a783debfed367e004db14fb9ef12c25a9d45374ca248661a920",
        "MARKET_DATA_TIMESTAMP_BOUNDARY",
    ),
    (
        "tests/test_status_monitor.py",
        61_618,
        "38672c7a02ace9a1a4fe457220da953c387f1663fb0e99362efdc90ca1c93e13",
        71_245,
        "454a84d5a400ecd149e30ca6d347baa2a55779803269cc56fe432647493a0757",
        "TRUTHFUL_STOPPED_STATUS",
    ),
    (
        "tests/test_dynamic_watchlist_manifest.py",
        23_374,
        "5afc8933956731faec20079491ddbca32a4ac7ccecd1e397a674a316ba5ee9da",
        30_254,
        "9b5d5395f3be18fec085e05915a9bae4218698efc7741e1ecb47749f11d72b4c",
        "DYNAMIC_R7_EXTERNAL_PINS",
    ),
    (
        "tests/test_autonomy_service.py",
        70_627,
        "d56fb21c15a171bd80bd66df985ac380bd2a3471eb2996fdab2ab7bb9ff43c76",
        112_476,
        "f0bd9061961c844c5c3a8caff9096d49c0a32ea002de024f3a2df586ef1edf51",
        "DYNAMIC_R7_SERVICE_VALIDATION",
    ),
    (
        "tools/build_cohort_successor.py",
        10_866,
        "55784d3d6b58131b3a8c5cad898c413bf2babc89a6a28637ba50e0f176a915d7",
        15_575,
        "e251c6c7292ce98efeaea182270ce7b4b74c7fbca5c16d67ab8c0f5a31ef272c",
        "DYNAMIC_SUCCESSOR_BUILDER",
    ),
    (
        "tests/test_build_cohort_successor.py",
        9_287,
        "fe23be8c99c4f95afc39f97bb5cda69dbbca5e6d23ccfee1f773eb0188b2f79b",
        16_106,
        "62db0a5ede120bcb4f30fb933d097ba54212902d2d11d8e46dd04e92d75730ed",
        "DYNAMIC_SUCCESSOR_BUILD_TESTS",
    ),
    (
        "tools/repository_preflight.py",
        24_844,
        "4924e32d3306481fa65c043b53f36c8c32bceb01b1244eb60253e5f0be41ed03",
        27_824,
        "5bddb2fcf5e6e20fcca06d9c5196fcf8fde20758d72c0598b2c41217a612419f",
        "TRACKED_RELEASE_PREFLIGHT",
    ),
    (
        "tests/test_repository_preflight.py",
        14_619,
        "5cfcf8e00a5b855bd6b99ff0f965b6319ac25e553805ac5d53c76ef13f42eab2",
        20_328,
        "057e0f82425fc31dc5f7fc83e73e2a94d2771a7f90d6b0e09de7d7ddb9accee9",
        "TRACKED_PREFLIGHT_TESTS",
    ),
)
PINNED_R21_NEW_VERIFICATION_COMPANION_BINDINGS = (
    (
        "tools/build_paper_execution_authority.py",
        20_833,
        "c919cf573c0424666a8bfb6bebd2f00857f5948039465b21b764710567c28473",
        "PAPER_EXECUTION_AUTHORITY_BUILDER",
    ),
    (
        "tests/test_build_paper_execution_authority.py",
        17_482,
        "1df63016145ffb49ea373bdccc1439e9c47742f697a5ee717daf58204f0a85b9",
        "PAPER_EXECUTION_AUTHORITY_BUILD_TESTS",
    ),
    (
        "tools/build_runtime_source_successor.py",
        45_393,
        "2e09b87f14724af1db54afbdedd691dc18d7d2eb3af83d97267a8e5ec1174404",
        "RUNTIME_R21_SUCCESSOR_BUILDER",
    ),
    (
        "tests/test_build_runtime_source_successor.py",
        35_366,
        "189c282e123196c97e34dd8a55d9f1a17c4ba22d262f638f4719dcc89861427b",
        "RUNTIME_R21_SUCCESSOR_BUILD_TESTS",
    ),
)
PINNED_R22_REPLACEMENT_BINDINGS = (
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/autonomy_runtime.py",
        542_386,
        "340d63956fd1092c2b9e7df79cdffde690de746e9f1aa0ad561a734c7afd0022",
        None,
        None,
        "HUMAN_AUTHORIZED_R22_LEARNING_COHORT_RUNTIME_BINDING_PAPER_ONLY",
    ),
)
PINNED_R22_RESEARCH_COMPANION_BINDING = (
    "alpaca_bot/automated_research.py",
    129_709,
    "8485e2487b7ad33d64caf943835bc2b2c90d354017521bc64213371dda973167",
    130_615,
    "6016fc44ccf7315f1781ba7b4a4597676239cc9ceb9a1dfbcfd668549d54bf7b",
    "HUMAN_AUTHORIZED_R22_LEARNING_COHORT_COMPANION",
)
# Effective hashes for files that change after this constant block are filled
# once those files are final. The r22 self-row for autonomy_runtime.py stays
# unpinned here to avoid a hash cycle; the artifact carries current bytes.
PINNED_R22_VERIFICATION_SUCCESSOR_BINDINGS: tuple[
    tuple[str, int, str, int, str, str], ...
] = (
    (
        "tests/test_autonomy_runtime.py",
        247_257,
        "4b6b53606a2ce3cb3b8d42c8d3cab267a8b0967bdbb03934864018748c3fb98d",
        255_072,
        "97233866be5f251d3fc65f11730ef34e4669a0e194300d773ef95a9dafb90668",
        "RUNTIME_BINDING_AND_SIDE_EFFECT_ORDER",
    ),
    (
        "tools/repository_preflight.py",
        27_824,
        "5bddb2fcf5e6e20fcca06d9c5196fcf8fde20758d72c0598b2c41217a612419f",
        28_045,
        "3c6eca87f7ba75a2d2aef5fc8ea180388724878fd2a5b2229b08e5a8be844399",
        "TRACKED_RELEASE_PREFLIGHT",
    ),
    (
        "tests/test_repository_preflight.py",
        20_328,
        "057e0f82425fc31dc5f7fc83e73e2a94d2771a7f90d6b0e09de7d7ddb9accee9",
        20_421,
        "67c2c7fad4db45f295736e939f21bb8c0bbfda78716647a7614e40e5ec723349",
        "TRACKED_PREFLIGHT_TESTS",
    ),
)
PINNED_R22_NEW_VERIFICATION_COMPANION_BINDINGS: tuple[
    tuple[str, int, str, str], ...
] = (
    (
        "tools/build_runtime_source_successor_r22.py",
        13_063,
        "ab11abba821ad3314a2da6788ad595453d1a5405cdd91de927150be93abb946c",
        "RUNTIME_R22_SUCCESSOR_BUILDER",
    ),
    (
        "tests/test_build_runtime_source_successor_r22.py",
        4_439,
        "6ef3deef8b4496f214aee7d21ea3e3d0e77a902fb2914e1f2623a5a0e826f092",
        "RUNTIME_R22_SUCCESSOR_BUILD_TESTS",
    ),
    (
        "tests/test_automated_research.py",
        63_980,
        "0e1074473963293fa4419fa79014c7ec156803f7ba5a50056e239e5a7754ccfc",
        "LEARNING_COHORT_MINIMUM_TESTS",
    ),
)
PINNED_R23_REPLACEMENT_BINDINGS = (
    (
        "runtime_v9",
        "file_bindings",
        "alpaca_bot/autonomy_runtime.py",
        564_357,
        "8c9928954cfcaffa0c40e13770206adcfef4dedea0bc72de93d0ccd8d1129857",
        None,
        None,
        "HUMAN_AUTHORIZED_R23_NIGHTLY_LEARNING_RUNTIME_BINDING_PAPER_ONLY",
    ),
    (
        "strategy_v1",
        "source_bindings",
        "alpaca_bot/cli.py",
        213_440,
        "b71a04ed5e210d32852537cf7254f71ba45425e56c0a20ce9fa357dfeaf9af26",
        217_532,
        "f1109996e16bfdb543997524df9f5a153d6bfe98d690d713698ce791db9ecbb3",
        "HUMAN_AUTHORIZED_R23_META_LABEL_ACCOUNTING_PAPER_ONLY",
    ),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_cli.py",
        54_022,
        "9d3c4d11896eb4584294de295ed1e6121d2aee12dd7faf295dd5529f23510f8f",
        59_819,
        "52485f963f4c9f17a21674b7736453cfb162836484378528515f0ae37c75485c",
        "HUMAN_AUTHORIZED_R23_META_LABEL_ACCOUNTING_TESTS",
    ),
)
PINNED_R23_COMPANION_SUCCESSOR_BINDINGS = (
    (
        "alpaca_bot/automated_research.py",
        130_615,
        "6016fc44ccf7315f1781ba7b4a4597676239cc9ceb9a1dfbcfd668549d54bf7b",
        140_315,
        "4c81fb24b9e5254656fade28ede0faa08bc57768b07cd3dabf7d67714d1a2f4e",
        "HUMAN_AUTHORIZED_R23_RESEARCH_PLANNER_COMPANION",
    ),
    (
        "alpaca_bot/evolution/real_data.py",
        53_153,
        "fcd617978940aa51b9ee754ce9b13e013cf8f15d18a9f76027937a70489b3c35",
        62_516,
        "2ea2f4a8488d96f9e895c8ae22cbf9ddaf711df670a1b713a8cd4bb8cdb67282",
        "HUMAN_AUTHORIZED_R23_EVOLUTION_COHORT_COMPANION",
    ),
    (
        "alpaca_bot/research_worker.py",
        18_305,
        "66401673befc1ca1f65d3072c51256645a9b05baf04772750298dc7101623499",
        18_934,
        "8adc9fb4b540f302a8d857237580dff487baf909ce2e745cd4c9f87ae2814921",
        "HUMAN_AUTHORIZED_R23_MANIFEST_WORKER_COMPANION",
    ),
)
PINNED_R23_FRAMEWORK_SUCCESSOR_BINDINGS = (
    (
        "alpaca_bot/brain.py",
        32_135,
        "b01727e75a3957ea121b5f1938e30d7eb6b671e48dcfe3a1213714a76fd4c5c3",
        33_997,
        "cce970d3587e3b6296d7cfdef80f203db166f07d432a0af5a122879973828620",
        "HUMAN_AUTHORIZED_R23_FAILURE_LEDGER_FRAMEWORK_SUCCESSOR",
    ),
    (
        "alpaca_bot/evolution/scheduled.py",
        42_430,
        "469324e792d540858f2c50fdc2937ed000524d84669cb6ef2054a18f36e589d2",
        42_438,
        "caf84502c0ca5ad4140f4d09c06ca4f9d61fe38863c5a9f3666132ca91df5448",
        "HUMAN_AUTHORIZED_R23_EVOLUTION_COHORT_FRAMEWORK_SUCCESSOR",
    ),
)
PINNED_R23_DYNAMIC_SUCCESSOR_BINDINGS: tuple[tuple[object, ...], ...] = ()
PINNED_R23_DIRECT_SOURCE_BINDINGS = (
    (
        "alpaca_bot/meta_dataset.py",
        29_059,
        "8922fccb222394601491f0671738b7a58a90815b2366ca507a2e74dc9eb842ef",
        "HUMAN_AUTHORIZED_R23_FIRST_SEALED_CAUSAL_META_DATASET_SOURCE",
    ),
    (
        "alpaca_bot/fixture_manifest.py",
        9_688,
        "55f62c0bfb0f8df8c1e9f9f6625f7e164a485bc87edc5a2d272f18d72af8093e",
        "HUMAN_AUTHORIZED_R23_FIRST_SEALED_FIXTURE_MANIFEST_SOURCE",
    ),
)
PINNED_R23_DOCUMENTATION_BINDINGS = (
    (
        "docs/BRAIN_WIKI.md",
        3_717,
        "b554012f495535b5ae51324daae5dd72c7cdcb6c2c1f47b2c58b0e381f3d2500",
        "R23_DIA_IEX_SPARSITY_FAILURE_LEDGER_DOCUMENTATION",
    ),
)
PINNED_R23_VERIFICATION_SUCCESSOR_BINDINGS = (
    (
        "tests/test_autonomy_runtime.py",
        255_072,
        "97233866be5f251d3fc65f11730ef34e4669a0e194300d773ef95a9dafb90668",
        285_026,
        "82a9c174cea79c8eee0edeeb7f6e26892d4d64a6a8339a5a47199f5cc3ae40a7",
        "R23_RUNTIME_BINDING_AND_SANITIZED_DIAGNOSTICS",
    ),
    (
        "tests/test_automated_research.py",
        63_980,
        "0e1074473963293fa4419fa79014c7ec156803f7ba5a50056e239e5a7754ccfc",
        74_776,
        "134f601912441b99f775a5aa657b249b6576fdead81bbb4bca50e93a373efac7",
        "R23_REALISTIC_SCALE_RESEARCH_PLANNER_TESTS",
    ),
    (
        "tools/repository_preflight.py",
        28_045,
        "3c6eca87f7ba75a2d2aef5fc8ea180388724878fd2a5b2229b08e5a8be844399",
        28_266,
        "cf9b99764fe87c14f1e27bc9547b1e3cc5f347eb6183488734c05b42d04b74cc",
        "TRACKED_RELEASE_PREFLIGHT",
    ),
    (
        "tests/test_repository_preflight.py",
        20_421,
        "67c2c7fad4db45f295736e939f21bb8c0bbfda78716647a7614e40e5ec723349",
        20_491,
        "17ad29d964a9d4afea0023405645b4940aad62341245be8d5e464eb741299e23",
        "TRACKED_PREFLIGHT_TESTS",
    ),
)
PINNED_R23_DIRECT_VERIFICATION_BINDINGS = (
    (
        "tests/test_evolution_real_data.py",
        35_094,
        "53c0d7e9940395a96038e26a96db69330a70f49db54261afa24ce01f182035a3",
        "R23_THREE_OF_FOUR_AND_COMPATIBILITY_TESTS",
    ),
    (
        "tests/test_fixture_manifest.py",
        5_633,
        "71d162400a8a9c750b538faf1e1bd9ed417ef1be0725c30fa5e0394f5417b2d7",
        "R23_SIGNED_FIXTURE_ORDER_TESTS",
    ),
    (
        "tests/test_meta_dataset.py",
        35_365,
        "c227e2a9f31ce445afc72ca85e5a8ec1bbb03f59ab41b9a7b5dc4a54dab6b5fe",
        "R23_CAUSAL_LABEL_AND_QUARANTINE_TESTS",
    ),
    (
        "tests/test_research_worker.py",
        22_822,
        "29fd070135aa5729f14571e95e982acd5111bffb6dee462abc4bed0ce4528a3d",
        "R23_MANIFEST_WORKER_TESTS",
    ),
    (
        "tests/test_scheduled_evolution.py",
        23_199,
        "34faecf1c245df6dbb38132990e730c08c46cfe2c72368a1afe85ca935c91255",
        "R23_SCHEDULED_EVOLUTION_COHORT_TESTS",
    ),
    (
        "tests/test_brain.py",
        9_754,
        "70cb2ad4d2f7ed327dfda4fff0ce2e9a2e81754b2a107338729afb2239e48c09",
        "R23_FAILURE_LEDGER_TESTS",
    ),
    (
        "tools/build_runtime_source_successor_r23.py",
        19_948,
        "bd5ed91fa689c2c4d83c93bc34d16897dfa4ea7c46c46a539f9696058a6949af",
        "RUNTIME_R23_SUCCESSOR_BUILDER",
    ),
    (
        "tests/test_build_runtime_source_successor_r23.py",
        6_782,
        "25d5291e01a12076d49887771637f5b658ae3bb4c86b273e1a2a9d9bc38fd21e",
        "RUNTIME_R23_SUCCESSOR_BUILD_TESTS",
    ),
)
PINNED_R23_COMPATIBLE_IMPLEMENTATION_HASHES = (
    "904e320871b699d4168aa6795439b7df3d3848d0df9d06f0fe522cdd19adc379",
    "a834eadca8c56f5b487530a05097011f2db0460f0013b4dc5200f93aeed0f4fb",
)
R24_EXACT_BOUND_FILES: tuple[tuple[str, str], ...] = (
    (".dockerignore", "RELEASE_CONFIGURATION"),
    (".gitattributes", "RELEASE_CONFIGURATION"),
    (".github/workflows/ci.yml", "CI"),
    ("Dockerfile.render", "OPERATIONS"),
    ("docs/LINUX_SYSTEMD_MIGRATION.md", "DOCUMENTATION"),
    ("docs/RENDER_BACKGROUND_WORKER_MIGRATION.md", "DOCUMENTATION"),
    ("docs/RENDER_OPERATOR_DASHBOARD.md", "DOCUMENTATION"),
    ("docs/WINDOWS_STAGE0_BOOTSTRAP.md", "DOCUMENTATION"),
    (
        "docs/codex/PHASE_12_RUNTIME_RELIABILITY_AND_LINUX_MIGRATION.md",
        "DOCUMENTATION",
    ),
    ("docs/codex/reports/PHASE_12_REPORT.md", "DOCUMENTATION"),
    ("pyproject.toml", "RELEASE_CONFIGURATION"),
    ("README.md", "DOCUMENTATION"),
    ("render.yaml", "OPERATIONS"),
    ("requirements-render.lock", "RELEASE_CONFIGURATION"),
)
R24_BOUND_ROOTS: tuple[tuple[str, frozenset[str], str], ...] = (
    ("alpaca_bot", frozenset({".py"}), "PRODUCTION_SOURCE"),
    ("artifacts/baselines", frozenset({".json"}), "IMMUTABLE_ARTIFACT"),
    ("artifacts/research", frozenset({".json"}), "IMMUTABLE_ARTIFACT"),
    ("ops/autonomy", frozenset({".json", ".ps1"}), "OPERATIONS"),
    ("ops/linux_systemd", frozenset({".in", ".md", ".py"}), "OPERATIONS"),
    ("ops/render_worker", frozenset({".py"}), "OPERATIONS"),
    ("ops/render_dashboard", frozenset({".ps1"}), "OPERATIONS"),
    ("tests", frozenset({".json", ".py"}), "TEST"),
    ("tools", frozenset({".py"}), "BUILDER"),
)
R36_EXACT_BOUND_FILES: tuple[tuple[str, str], ...] = (
    ("requirements-cloud-operator.lock", "RELEASE_CONFIGURATION"),
)
R36_BOUND_ROOTS: tuple[tuple[str, frozenset[str], str], ...] = (
    ("ops/cloud_operator", frozenset({".py"}), "OPERATIONS"),
)
R42_EXACT_BOUND_FILES: tuple[tuple[str, str], ...] = (
    ("test_connection.py", "TEST"),
)
R43_EXACT_BOUND_FILES = R42_EXACT_BOUND_FILES
R44_EXACT_BOUND_FILES = R43_EXACT_BOUND_FILES
R45_EXACT_BOUND_FILES = R44_EXACT_BOUND_FILES
R46_EXACT_BOUND_FILES = R45_EXACT_BOUND_FILES
R47_EXACT_BOUND_FILES = R46_EXACT_BOUND_FILES
R48_EXACT_BOUND_FILES = R47_EXACT_BOUND_FILES
R49_EXACT_BOUND_FILES = R48_EXACT_BOUND_FILES
R50_EXACT_BOUND_FILES = R49_EXACT_BOUND_FILES
R51_EXACT_BOUND_FILES = R50_EXACT_BOUND_FILES
R52_EXACT_BOUND_FILES = R51_EXACT_BOUND_FILES
R53_EXACT_BOUND_FILES = R52_EXACT_BOUND_FILES
R54_EXACT_BOUND_FILES = R53_EXACT_BOUND_FILES
R55_EXACT_BOUND_FILES = R54_EXACT_BOUND_FILES
R56_EXACT_BOUND_FILES = R55_EXACT_BOUND_FILES
R57_EXACT_BOUND_FILES = R56_EXACT_BOUND_FILES
R61_EXACT_BOUND_FILES = (
    *R57_EXACT_BOUND_FILES,
    ("docs/codex/MARKET_RECOVERY_20260914.md", "DOCUMENTATION"),
    ("docs/codex/reports/MARKET_RECOVERY_20260914_REPORT.md", "DOCUMENTATION"),
)
_R36_THROUGH_CURRENT_SOURCE_BINDING_MANIFESTS = (
    R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R37_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R38_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R39_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R40_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R41_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R42_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R43_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R44_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R45_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R46_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R47_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R61_SOURCE_BINDING_AMENDMENT_MANIFEST,
)
R24_EXCLUDED_BOUND_FILES = frozenset(
    {
        R27_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R28_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R29_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R30_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R31_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R32_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R33_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R34_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R35_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R37_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R38_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R39_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R40_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R41_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R42_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R43_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R44_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R45_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R46_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R47_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
        R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
    R61_SOURCE_BINDING_AMENDMENT_MANIFEST,
        "ops/autonomy/windows-release-source-manifest.json",
    }
)
PHASE8_SEALED_FRAMEWORK_BINDINGS = (
    (
        "alpaca_bot/adaptive_governance.py",
        97660,
        "05cf5c02b81ad9fcdbc612e3ae0f2997f0f958a04f1fdef9b74a99d80b3c22e4",
    ),
    (
        "alpaca_bot/adaptive_promotion.py",
        42267,
        "9c262819b737fb34c96fcb037c74bc4fe3c00bd226f1f4d0e9420d9fc599723b",
    ),
    (
        "alpaca_bot/brain.py",
        28572,
        "47b23c3e052fa74aa98c69523b41712ae4ac49fe7cf8384171df0913a6ac5c46",
    ),
    (
        "alpaca_bot/evolution/scheduled.py",
        40378,
        "31cd8b5b5f2091ca31850d8d9b7424830934f3d84f2e92a2ede06e98e8f4a44c",
    ),
)
PHASE8_STAGE2_FRAMEWORK_BINDINGS: tuple[
    tuple[str, int, str, int | None, str | None], ...
] = (
    (
        "alpaca_bot/adaptive_promotion.py",
        44296,
        "75a5fcb0bdf7a7aeddaad35c00e3930d891667173e00dc5c78b7a9f114ba2356",
        42267,
        "9c262819b737fb34c96fcb037c74bc4fe3c00bd226f1f4d0e9420d9fc599723b",
    ),
    (
        "alpaca_bot/brain_operator.py",
        29300,
        "54803e55750913f8116c318e008b846ad0ded32d9e279bd551dadd93c4e0b3ba",
        None,
        None,
    ),
    (
        "alpaca_bot/cli.py",
        204067,
        "c5a10fc3b9eebf6b88164c37c8933f2739eaaa6c70b29cd9865fca97165bcfec",
        202687,
        "de01f9e5351f4f12c81c8f23b5b77fd35e3a7857ab5545cba5f00add8b2bf8ce",
    ),
    (
        "alpaca_bot/evolution/__init__.py",
        4166,
        "a504b96298bebd92b767e5d5027862f74c5a25cf13efe1ba659531a22ddf1bbf",
        None,
        None,
    ),
    (
        "alpaca_bot/evolution/archive.py",
        8737,
        "2f862a99f981fea2b4b775002383b78c7c6c3c739e5996c4e2c83fd38e759359",
        None,
        None,
    ),
    (
        "alpaca_bot/evolution/arena.py",
        36296,
        "500884d4dd052c13d4ec681a9f8c1af9d71c6496fca57520e933685939c62176",
        None,
        None,
    ),
    (
        "alpaca_bot/evolution/campaign.py",
        35507,
        "1e68c177f5141883209f3cd40b9fd19f0f3a5b6dec08b82d86da1f70f5bb9963",
        None,
        None,
    ),
    (
        "alpaca_bot/evolution/evaluator.py",
        16350,
        "255083e528ff42be4480ad1eeaed2291ce38c72267bbfd35eff38098f68a5f71",
        None,
        None,
    ),
    (
        "alpaca_bot/evolution/grammar.py",
        26429,
        "3d6497f20e48fff2c8565d0e475fd69573d07c9ebe5b3667e433bc86e3a72104",
        None,
        None,
    ),
    (
        "alpaca_bot/evolution/grammar_interpreter.py",
        13243,
        "0a89d195bec205f6c9af5605ac6bdc9c08af2b2d7cbe55e8c7578c6c4d6e5e83",
        None,
        None,
    ),
    (
        "alpaca_bot/evolution/holdout.py",
        25172,
        "0394b401a321e14ac2eed24f976c38d434b5e2b5e9e73d0ae71279324865831f",
        None,
        None,
    ),
    (
        "alpaca_bot/evolution/scheduled.py",
        41712,
        "f3c0fd00e25844b82db2981b3050b60e6aa7b106d960335e2841971676e74f6d",
        40378,
        "31cd8b5b5f2091ca31850d8d9b7424830934f3d84f2e92a2ede06e98e8f4a44c",
    ),
)
SOURCE_BINDING_AMENDMENT_REPLACEMENTS = (
    *SOURCE_BINDING_AMENDMENT_R2_REPLACEMENTS,
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_autonomous_session.py",
    ),
)
SOURCE_BINDING_AMENDMENT_R7_CHAIN_REPLACEMENTS = (
    *SOURCE_BINDING_AMENDMENT_REPLACEMENTS,
    ("strategy_v1", "source_bindings", "alpaca_bot/strategy.py"),
    ("strategy_v1", "source_bindings", "alpaca_bot/percent_equity_risk.py"),
    (
        "strategy_v1",
        "test_and_fixture_bindings",
        "tests/test_percent_equity_risk.py",
    ),
)
SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS = (
    *SOURCE_BINDING_AMENDMENT_R7_CHAIN_REPLACEMENTS,
    ("strategy_v1", "source_bindings", "alpaca_bot/production_risk.py"),
)
NO_ORDER_PROFILE = "NO_ORDER_AUTHORITY"
PAPER_VALIDATION_PROFILE = "OWNER_SCOPED_MAX_25_BROKER_PLUMBING"
PRESERVED_PAPER_VALIDATION_RUN_ID = "pval_20260723T142728Z_60efb81ca65e"
PRESERVED_PAPER_VALIDATION_WORKFLOW = "paper-verify-preserved-validation"
PRESERVED_PAPER_VALIDATION_SCOPES = frozenset(
    {
        "LEGACY_PRIVATE_VALIDATION_LEDGER",
        "RENDER_ISOLATED_STATE_WITH_FRESH_GET_ONLY_PREFLIGHT",
    }
)
_REGISTERED_DAY_RISK_POLICIES = {
    policy.stage.value: policy.policy_sha256
    for policy in (paper_canary_policy(), paper_standard_policy())
}

_REQUIRED_PREFLIGHT_GATES = frozenset(
    {
        "account_enrolled",
        "exact_paper_host",
        "account_match",
        "account_active",
        "dedicated_account",
        "account_flat",
        "no_open_orders",
        "market_open",
        "all_assets_active",
        "all_assets_tradable",
        "all_assets_fractionable",
        "all_assets_are_unleveraged_etfs",
        "writer_lease_available",
        "store_not_frozen",
        "database_integrity",
        "local_reconciliation_clear",
        "official_calendar_open",
        "official_calendar_agreement",
        "iex_rest_quote_fresh",
        "iex_stream_health",
        "trade_update_stream_health",
        "stream_reconnect_bounds",
        "rest_reconciliation",
        "strategy_v1_manifest",
        "paper_canary_risk_policy",
        "risk_budget_snapshot",
        "paper_risk_capital_ceiling",
        "live_endpoint_unreachable",
    }
)
_ENV_KEY = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_SESSION_PHASE_STATES = frozenset(
    {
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
_EXECUTION_DUE_PHASES = ("premarket", "session", "session-end", "watchdog")
_DUE_CLAIM_TTL = timedelta(seconds=60)
_CONTROL_PLANE_RECOVERY_FRESHNESS = timedelta(seconds=30)
_AUTONOMOUS_RESTART_CLEANUP_FREEZE = "autonomous_restart_owner_cleanup"
_DISPATCH_RISK_REJECTED_FREEZE = "dispatch_risk_rejected"
_AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED = "AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED"
_AUTONOMOUS_RESTART_CLEANUP_CLEARED = "AUTONOMOUS_RESTART_CLEANUP_CLEARED"
_AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED = "AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED"
_AUTONOMOUS_SESSION_ENGINE_FAILURE_RECONCILIATION_STARTED = (
    "AUTONOMOUS_SESSION_ENGINE_FAILURE_RECONCILIATION_STARTED"
)
_AUTONOMOUS_SESSION_ENGINE_FAILURE_OWNERSHIP_VERIFIED = (
    "AUTONOMOUS_SESSION_ENGINE_FAILURE_OWNERSHIP_VERIFIED"
)
_AUTONOMOUS_SESSION_ENGINE_FAILURE_SAFE_DISABLED = (
    "AUTONOMOUS_SESSION_ENGINE_FAILURE_SAFE_DISABLED"
)
_AUTONOMOUS_SESSION_ENGINE_FAILURE_CLEARED = "AUTONOMOUS_SESSION_ENGINE_FAILURE_CLEARED"
_RENDER_SHUTDOWN_RECONCILIATION_REQUIRED = "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED"
_RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN = "RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN"
_RENDER_SHUTDOWN_NO_EXPOSURE_RECONCILIATION_STARTED = (
    "RENDER_SHUTDOWN_NO_EXPOSURE_RECONCILIATION_STARTED"
)
_RENDER_SHUTDOWN_NO_EXPOSURE_OWNERSHIP_VERIFIED = (
    "RENDER_SHUTDOWN_NO_EXPOSURE_OWNERSHIP_VERIFIED"
)
_RENDER_SHUTDOWN_NO_EXPOSURE_SAFE_DISABLED = "RENDER_SHUTDOWN_NO_EXPOSURE_SAFE_DISABLED"
_RENDER_SHUTDOWN_NO_EXPOSURE_CLEARED = "RENDER_SHUTDOWN_NO_EXPOSURE_CLEARED"


class TrustedRuntimeError(RuntimeError):
    """A fixed production workflow failed validation and cannot advance."""


@dataclass(frozen=True, slots=True)
class FrozenStrategyManifestBinding:
    specification_sha256: str
    manifest_byte_sha256: str
    path: Path


@dataclass(frozen=True, slots=True)
class ProductionRuntimeV9Binding:
    content_sha256: str
    manifest_byte_sha256: str
    strategy_specification_sha256: str
    path: Path


@dataclass(frozen=True, slots=True)
class SourceBindingAmendment:
    content_sha256: str
    manifest_byte_sha256: str
    replacements: Mapping[tuple[str, str, str], Mapping[str, object]]
    path: Path


def _load_r2_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify immutable r1 -> r2 lineage and unsuperseded effective bytes."""

    root = Path(repository_root).resolve()
    path = root.joinpath(
        *PurePosixPath(PREVIOUS_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    predecessor_path = root.joinpath(
        *PurePosixPath(ROOT_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        if (
            predecessor_path.is_symlink()
            or not predecessor_path.is_file()
            or predecessor_path.stat().st_size > MAX_STRATEGY_MANIFEST_BYTES
        ):
            raise TrustedRuntimeError(
                "source-binding amendment predecessor is unavailable"
            )
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "source-binding amendment predecessor is unavailable"
        ) from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    predecessor_material = (
        {
            key: value
            for key, value in predecessor_document.items()
            if key != "integrity"
        }
        if isinstance(predecessor_document, Mapping)
        else {}
    )
    predecessor_canonical = json.dumps(
        predecessor_material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v2"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260723-r2"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_REPAIR"
        or predecessor.get("path") != ROOT_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_ROOT_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_ROOT_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_ROOT_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_ROOT_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or hashlib.sha256(predecessor_canonical).hexdigest()
        != PINNED_ROOT_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or predecessor_document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v1"
        or predecessor_document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260723"
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if key in observed:
            raise TrustedRuntimeError("source-binding amendment contains a duplicate")
        if key not in SOURCE_BINDING_AMENDMENT_R2_REPLACEMENTS:
            raise TrustedRuntimeError("source-binding amendment path set is invalid")
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            isinstance(prior_length, bool)
            or not isinstance(prior_length, int)
            or not 1 <= prior_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(prior_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope")
            != "INFRASTRUCTURE_ONLY_NO_STRATEGY_OR_RISK_PARAMETER_CHANGE"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        successor = successor_replacements.get(key)
        if successor is not None:
            if (
                successor.get("prior_length_bytes") != effective_length
                or successor.get("prior_sha256") != effective_sha256
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment successor lineage did not verify"
                )
        else:
            relative = PurePosixPath(key[2])
            candidate = root.joinpath(*relative.parts)
            try:
                resolved = candidate.resolve(strict=True)
                resolved.relative_to(root)
                if (
                    resolved != candidate
                    or candidate.is_symlink()
                    or not candidate.is_file()
                    or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
                ):
                    raise TrustedRuntimeError(
                        "source-binding amendment file is unavailable or unsafe"
                    )
                body = candidate.read_bytes()
            except (OSError, ValueError) as exc:
                raise TrustedRuntimeError(
                    "source-binding amendment file is unavailable or unsafe"
                ) from exc
            if len(body) != effective_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R2_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=observed,
        path=path,
    )


def _load_r3_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify additive r1 -> r2 -> r3 source lineage without rewriting V1/V9."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R3_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    predecessor_path = root.joinpath(
        *PurePosixPath(PREVIOUS_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        if (
            predecessor_path.is_symlink()
            or not predecessor_path.is_file()
            or predecessor_path.stat().st_size > MAX_STRATEGY_MANIFEST_BYTES
        ):
            raise TrustedRuntimeError(
                "source-binding amendment predecessor is unavailable"
            )
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "source-binding amendment predecessor is unavailable"
        ) from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    predecessor_material = (
        {
            key: value
            for key, value in predecessor_document.items()
            if key != "integrity"
        }
        if isinstance(predecessor_document, Mapping)
        else {}
    )
    predecessor_canonical = json.dumps(
        predecessor_material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v3"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260724-r3"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_REPAIR"
        or predecessor.get("path") != PREVIOUS_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or hashlib.sha256(predecessor_canonical).hexdigest()
        != PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or predecessor_document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v2"
        or predecessor_document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260723-r2"
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if key in observed:
            raise TrustedRuntimeError("source-binding amendment contains a duplicate")
        if key not in SOURCE_BINDING_AMENDMENT_R3_REPLACEMENTS:
            raise TrustedRuntimeError("source-binding amendment path set is invalid")
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            isinstance(prior_length, bool)
            or not isinstance(prior_length, int)
            or not 1 <= prior_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(prior_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope")
            != "INFRASTRUCTURE_ONLY_NO_STRATEGY_OR_RISK_PARAMETER_CHANGE"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        successor = successor_replacements.get(key)
        if successor is not None:
            if (
                successor.get("prior_length_bytes") != effective_length
                or successor.get("prior_sha256") != effective_sha256
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment successor lineage did not verify"
                )
        else:
            relative = PurePosixPath(key[2])
            candidate = root.joinpath(*relative.parts)
            try:
                resolved = candidate.resolve(strict=True)
                resolved.relative_to(root)
                if (
                    resolved != candidate
                    or candidate.is_symlink()
                    or not candidate.is_file()
                    or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
                ):
                    raise TrustedRuntimeError(
                        "source-binding amendment file is unavailable or unsafe"
                    )
                body = candidate.read_bytes()
            except (OSError, ValueError) as exc:
                raise TrustedRuntimeError(
                    "source-binding amendment file is unavailable or unsafe"
                ) from exc
            if len(body) != effective_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R3_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )

    downstream_replacements = dict(successor_replacements)
    downstream_replacements.update(observed)
    previous = _load_r2_source_binding_amendment(
        repository_root=root,
        successor_replacements=downstream_replacements,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256
        != PINNED_PREVIOUS_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor
        else:
            merged[key] = {
                **successor,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r4_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify additive r1 -> r2 -> r3 -> r4 source lineage fail closed."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R4_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    predecessor_path = root.joinpath(
        *PurePosixPath(R3_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        if (
            predecessor_path.is_symlink()
            or not predecessor_path.is_file()
            or predecessor_path.stat().st_size > MAX_STRATEGY_MANIFEST_BYTES
        ):
            raise TrustedRuntimeError(
                "source-binding amendment predecessor is unavailable"
            )
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "source-binding amendment predecessor is unavailable"
        ) from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    predecessor_material = (
        {
            key: value
            for key, value in predecessor_document.items()
            if key != "integrity"
        }
        if isinstance(predecessor_document, Mapping)
        else {}
    )
    predecessor_canonical = json.dumps(
        predecessor_material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v4"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260727-r4"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_SOURCE_BINDING_MINI_PHASE"
        or predecessor.get("path") != R3_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R3_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R3_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_R3_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_R3_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or hashlib.sha256(predecessor_canonical).hexdigest()
        != PINNED_R3_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or predecessor_document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v3"
        or predecessor_document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260724-r3"
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or verification_scope.get("scope") != "SOURCE_BINDING_INTEGRITY_ONLY"
        or verification_scope.get("strategy_runtime_behavior_revalidated") is not False
        or verification_scope.get("paper_execution_revalidated") is not False
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if key in observed:
            raise TrustedRuntimeError("source-binding amendment contains a duplicate")
        if key not in SOURCE_BINDING_AMENDMENT_R4_REPLACEMENTS:
            raise TrustedRuntimeError("source-binding amendment path set is invalid")
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            isinstance(prior_length, bool)
            or not isinstance(prior_length, int)
            or not 1 <= prior_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(prior_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope")
            != "INFRASTRUCTURE_ONLY_NO_STRATEGY_OR_RISK_PARAMETER_CHANGE"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        relative = PurePosixPath(key[2])
        candidate = root.joinpath(*relative.parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            if (
                resolved != candidate
                or candidate.is_symlink()
                or not candidate.is_file()
                or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment file is unavailable or unsafe"
                )
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "source-binding amendment file is unavailable or unsafe"
            ) from exc
        successor = successor_replacements.get(key)
        if successor is None:
            if len(body) != effective_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
        elif successor.get(
            "prior_length_bytes"
        ) != effective_length or not secrets.compare_digest(
            str(successor.get("prior_sha256")),
            str(effective_sha256),
        ):
            raise TrustedRuntimeError(
                "source-binding amendment successor lineage did not verify"
            )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R4_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )

    downstream_replacements = dict(successor_replacements)
    downstream_replacements.update(observed)
    previous = _load_r3_source_binding_amendment(
        repository_root=root,
        successor_replacements=downstream_replacements,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R3_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R3_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor
        else:
            merged[key] = {
                **successor,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r5_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify additive r1 -> r2 -> r3 -> r4 -> r5 lineage fail closed."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R5_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    successor = document.get("registered_strategy_successor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(successor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    predecessor_path = root.joinpath(
        *PurePosixPath(R4_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        if (
            predecessor_path.is_symlink()
            or not predecessor_path.is_file()
            or predecessor_path.stat().st_size > MAX_STRATEGY_MANIFEST_BYTES
        ):
            raise TrustedRuntimeError(
                "source-binding amendment predecessor is unavailable"
            )
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "source-binding amendment predecessor is unavailable"
        ) from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    predecessor_material = (
        {
            key: value
            for key, value in predecessor_document.items()
            if key != "integrity"
        }
        if isinstance(predecessor_document, Mapping)
        else {}
    )
    predecessor_canonical = json.dumps(
        predecessor_material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v5"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260728-r5"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_STRATEGY_REVISION"
        or predecessor.get("path") != R4_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R4_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_R4_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or hashlib.sha256(predecessor_canonical).hexdigest()
        != PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or predecessor_document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v4"
        or predecessor_document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260727-r4"
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or successor.get("path") != REGISTERED_V1R2_MANIFEST
        or successor.get("manifest_byte_sha256")
        != PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256
        or successor.get("specification_sha256")
        != PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256
        or successor.get("ledger_record_sha256")
        != PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("strategy_parameters_changed") is not True
        or authority.get("risk_policy_changed") is not False
        or authority.get("sizing_implementation_changed") is not True
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("swing_execution_authority") != "DISABLED_RESEARCH_ONLY"
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or verification_scope.get("scope") != "SOURCE_BINDING_AND_LOCAL_REGRESSION"
        or verification_scope.get("strategy_runtime_behavior_revalidated") is not True
        or verification_scope.get("paper_execution_revalidated") is not False
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if key in observed:
            raise TrustedRuntimeError("source-binding amendment contains a duplicate")
        if key not in SOURCE_BINDING_AMENDMENT_R5_REPLACEMENTS:
            raise TrustedRuntimeError("source-binding amendment path set is invalid")
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            isinstance(prior_length, bool)
            or not isinstance(prior_length, int)
            or not 1 <= prior_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(prior_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope") != "HUMAN_AUTHORIZED_STRATEGY_REVISION_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            if (
                resolved != candidate
                or candidate.is_symlink()
                or not candidate.is_file()
                or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment file is unavailable or unsafe"
                )
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "source-binding amendment file is unavailable or unsafe"
            ) from exc
        successor_row = successor_replacements.get(key)
        if successor_row is None:
            if len(body) != effective_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
        elif successor_row.get(
            "prior_length_bytes"
        ) != effective_length or not secrets.compare_digest(
            str(successor_row.get("prior_sha256")),
            str(effective_sha256),
        ):
            raise TrustedRuntimeError(
                "source-binding amendment successor lineage did not verify"
            )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R5_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )

    downstream_replacements = dict(successor_replacements)
    downstream_replacements.update(observed)
    previous = _load_r4_source_binding_amendment(
        repository_root=root,
        successor_replacements=downstream_replacements,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R4_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor_row
        else:
            merged[key] = {
                **successor_row,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_R7_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r6_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify immutable r1 -> ... -> r6 lineage and successor continuity."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R6_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    successor = document.get("registered_strategy_successor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(successor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v6"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260729-r6"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_IEX_GAP_TOLERANCE"
        or predecessor.get("path") != R5_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R5_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R5_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or successor.get("path") != REGISTERED_V1R2_MANIFEST
        or successor.get("manifest_byte_sha256")
        != PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256
        or successor.get("specification_sha256")
        != PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256
        or successor.get("ledger_record_sha256")
        != PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("sizing_implementation_changed") is not False
        or authority.get("market_data_normalization_changed") is not True
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("swing_execution_authority") != "DISABLED_RESEARCH_ONLY"
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or verification_scope.get("scope") != "SOURCE_BINDING_AND_LOCAL_REGRESSION"
        or verification_scope.get("strategy_runtime_behavior_revalidated") is not True
        or verification_scope.get("paper_execution_revalidated") is not False
        or verification_scope.get("iex_gap_bounds_regression_tested") is not True
        or verification_scope.get("imputed_decision_exclusion_tested") is not True
        or verification_scope.get("sip_no_imputation_tested") is not True
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if key in observed:
            raise TrustedRuntimeError("source-binding amendment contains a duplicate")
        if key not in SOURCE_BINDING_AMENDMENT_R6_REPLACEMENTS:
            raise TrustedRuntimeError("source-binding amendment path set is invalid")
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            isinstance(prior_length, bool)
            or not isinstance(prior_length, int)
            or not 1 <= prior_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(prior_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope") != "HUMAN_AUTHORIZED_IEX_GAP_TOLERANCE_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            if (
                resolved != candidate
                or candidate.is_symlink()
                or not candidate.is_file()
                or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment file is unavailable or unsafe"
                )
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "source-binding amendment file is unavailable or unsafe"
            ) from exc
        successor_row = successor_replacements.get(key)
        if successor_row is None:
            if len(body) != effective_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
        elif successor_row.get(
            "prior_length_bytes"
        ) != effective_length or not secrets.compare_digest(
            str(successor_row.get("prior_sha256")),
            str(effective_sha256),
        ):
            raise TrustedRuntimeError(
                "source-binding amendment successor lineage did not verify"
            )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R6_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )

    downstream_replacements = dict(successor_replacements)
    downstream_replacements.update(observed)
    previous = _load_r5_source_binding_amendment(
        repository_root=root,
        successor_replacements=downstream_replacements,
    )
    predecessor_path = root.joinpath(
        *PurePosixPath(R5_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R5_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R5_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor_row
        else:
            merged[key] = {
                **successor_row,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_R7_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r7_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify additive r1 -> ... -> r7 lineage and successor continuity."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R7_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    successor = document.get("registered_strategy_successor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    recovery_contract = document.get("recovery_contract")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(successor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
        or not isinstance(recovery_contract, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v7"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260730-r7"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RECOVERY_DEADLOCK_REPAIR"
        or predecessor.get("path") != R6_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R6_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R6_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or successor.get("path") != REGISTERED_V1R2_MANIFEST
        or successor.get("manifest_byte_sha256")
        != PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256
        or successor.get("specification_sha256")
        != PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256
        or successor.get("ledger_record_sha256")
        != PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("sizing_implementation_changed") is not False
        or authority.get("market_data_normalization_changed") is not False
        or authority.get("recovery_composition_changed") is not True
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("swing_execution_authority") != "DISABLED_RESEARCH_ONLY"
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or verification_scope.get("scope") != "SOURCE_BINDING_AND_LOCAL_REGRESSION"
        or verification_scope.get("strategy_runtime_behavior_revalidated") is not True
        or verification_scope.get("paper_execution_revalidated") is not False
        or verification_scope.get("unfrozen_terminal_flat_recovery_regression_tested")
        is not True
        or verification_scope.get("frozen_terminal_flat_recovery_regression_tested")
        is not True
        or verification_scope.get("trusted_runtime_failure_message_regression_tested")
        is not True
        or verification_scope.get("next_session_preflight_regression_tested")
        is not True
        or recovery_contract.get("exact_run_nonempty_ledger_required") is not True
        or recovery_contract.get("all_exact_run_intents_terminal_required") is not True
        or recovery_contract.get("broker_positions_zero_required") is not True
        or recovery_contract.get("broker_open_orders_zero_required") is not True
        or recovery_contract.get("local_owned_positions_zero_required") is not True
        or recovery_contract.get("store_integrity_required") is not True
        or recovery_contract.get("unfrozen_store_allowed") is not True
        or recovery_contract.get("mutation_broker_created") is not False
        or recovery_contract.get("broker_mutations") != 0
        or recovery_contract.get("controller_target_state") != "SAFE_DISABLED"
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if key in observed:
            raise TrustedRuntimeError("source-binding amendment contains a duplicate")
        if key not in SOURCE_BINDING_AMENDMENT_R7_REPLACEMENTS:
            raise TrustedRuntimeError("source-binding amendment path set is invalid")
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            isinstance(prior_length, bool)
            or not isinstance(prior_length, int)
            or not 1 <= prior_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(prior_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope")
            != "HUMAN_AUTHORIZED_RECOVERY_DEADLOCK_REPAIR_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            if (
                resolved != candidate
                or candidate.is_symlink()
                or not candidate.is_file()
                or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment file is unavailable or unsafe"
                )
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "source-binding amendment file is unavailable or unsafe"
            ) from exc
        successor_row = successor_replacements.get(key)
        if successor_row is None:
            if len(body) != effective_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
        elif successor_row.get(
            "prior_length_bytes"
        ) != effective_length or not secrets.compare_digest(
            str(successor_row.get("prior_sha256")),
            str(effective_sha256),
        ):
            raise TrustedRuntimeError(
                "source-binding amendment successor lineage did not verify"
            )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R7_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )

    downstream_replacements = dict(successor_replacements)
    downstream_replacements.update(observed)
    previous = _load_r6_source_binding_amendment(
        repository_root=root,
        successor_replacements=downstream_replacements,
    )
    predecessor_path = root.joinpath(
        *PurePosixPath(R6_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R6_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R6_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor_row
        else:
            merged[key] = {
                **successor_row,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_R7_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r8_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify additive r1 -> ... -> r8 and successor continuity."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R8_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    successor = document.get("registered_strategy_successor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    swing_contract = document.get("swing_execution_contract")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(successor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
        or not isinstance(swing_contract, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v8"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260730-r8"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_SWING_EXECUTION_PAPER_ONLY"
        or predecessor.get("path") != R7_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R7_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R7_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or successor.get("path") != REGISTERED_V1R2_MANIFEST
        or successor.get("manifest_byte_sha256")
        != PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256
        or successor.get("specification_sha256")
        != PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256
        or successor.get("ledger_record_sha256")
        != PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("day_risk_policy_changed") is not False
        or authority.get("swing_risk_policy_activated") is not True
        or authority.get("sizing_implementation_changed") is not True
        or authority.get("market_data_normalization_changed") is not False
        or authority.get("recovery_composition_changed") is not False
        or authority.get("execution_authority_expanded") is not True
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("swing_execution_authority") != "REGISTERED_PAPER_ONLY"
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or verification_scope.get("scope") != "SOURCE_BINDING_AND_LOCAL_REGRESSION"
        or verification_scope.get("strategy_runtime_behavior_revalidated") is not True
        or verification_scope.get("paper_execution_revalidated") is not False
        or verification_scope.get("swing_executor_contract_tested") is not True
        or verification_scope.get("cross_lane_coexistence_tested") is not True
        or verification_scope.get("offline_network_free") is not True
        or swing_contract.get("run_id_prefix") != "swing_"
        or swing_contract.get("order_type") != "market"
        or swing_contract.get("time_in_force") != "day"
        or swing_contract.get("regular_hours_only") is not True
        or swing_contract.get("long_only") is not True
        or swing_contract.get("max_concurrent_positions") != 3
        or swing_contract.get("overnight_holding_enabled") is not True
        or swing_contract.get("resting_gtc_orders_allowed") is not False
        or swing_contract.get("shared_ownership_ledger") is not True
        or swing_contract.get("day_preflight_excludes_swing") is not True
        or swing_contract.get("day_startup_excludes_swing") is not True
        or swing_contract.get("day_exposure_excludes_swing") is not True
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if key in observed or key not in SOURCE_BINDING_AMENDMENT_R8_REPLACEMENTS:
            raise TrustedRuntimeError("source-binding amendment path set is invalid")
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            isinstance(prior_length, bool)
            or not isinstance(prior_length, int)
            or not 1 <= prior_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(prior_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope") != "HUMAN_AUTHORIZED_SWING_EXECUTION_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            if (
                resolved != candidate
                or candidate.is_symlink()
                or not candidate.is_file()
                or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment file is unavailable or unsafe"
                )
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "source-binding amendment file is unavailable or unsafe"
            ) from exc
        successor_row = successor_replacements.get(key)
        if successor_row is None:
            if len(body) != effective_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
        elif successor_row.get(
            "prior_length_bytes"
        ) != effective_length or not secrets.compare_digest(
            str(successor_row.get("prior_sha256")),
            str(effective_sha256),
        ):
            raise TrustedRuntimeError(
                "source-binding amendment successor lineage did not verify"
            )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R8_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )
    downstream_replacements = dict(successor_replacements)
    downstream_replacements.update(observed)
    previous = _load_r7_source_binding_amendment(
        repository_root=root,
        successor_replacements=downstream_replacements,
    )
    predecessor_path = root.joinpath(
        *PurePosixPath(R7_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R7_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R7_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor_row
        else:
            merged[key] = {
                **successor_row,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r9_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify additive r1 -> ... -> r9 and successor continuity."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R9_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    successor = document.get("registered_strategy_successor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    timing_contract = document.get("causal_timestamp_contract")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(successor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
        or not isinstance(timing_contract, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v9"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260803-r9"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_CAUSAL_POST_FETCH_TIMESTAMP_REPAIR"
        or predecessor.get("path") != R8_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R8_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R8_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or successor.get("path") != REGISTERED_V1R2_MANIFEST
        or successor.get("manifest_byte_sha256")
        != PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256
        or successor.get("specification_sha256")
        != PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256
        or successor.get("ledger_record_sha256")
        != PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("day_risk_policy_changed") is not False
        or authority.get("swing_risk_policy_changed") is not False
        or authority.get("sizing_implementation_changed") is not False
        or authority.get("market_data_normalization_changed") is not True
        or authority.get("causal_timestamp_semantics_changed") is not True
        or authority.get("recovery_composition_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("swing_execution_authority") != "REGISTERED_PAPER_ONLY"
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or verification_scope.get("scope") != "SOURCE_BINDING_AND_LOCAL_REGRESSION"
        or verification_scope.get("strategy_runtime_behavior_revalidated") is not True
        or verification_scope.get("paper_execution_revalidated") is not False
        or verification_scope.get("post_fetch_timestamp_regression_tested") is not True
        or verification_scope.get("scan_broker_construction_zero_tested") is not True
        or verification_scope.get("offline_network_free") is not True
        or timing_contract.get("request_timestamp_precedes_fetch") is not True
        or timing_contract.get("response_receipt_time_is_causal") is not True
        or timing_contract.get("bar_availability_not_before_receipt") is not True
        or timing_contract.get("strategy_uses_post_fetch_observation") is not True
        or timing_contract.get("candidate_expiry_unchanged") is not True
        or timing_contract.get("candidate_replacement_forbidden") is not True
        or timing_contract.get("broker_construction_during_scan") != 0
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if key in observed or key not in SOURCE_BINDING_AMENDMENT_R9_REPLACEMENTS:
            raise TrustedRuntimeError("source-binding amendment path set is invalid")
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            isinstance(prior_length, bool)
            or not isinstance(prior_length, int)
            or not 1 <= prior_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(prior_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope") != "HUMAN_AUTHORIZED_CAUSAL_TIMESTAMP_REPAIR_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            if (
                resolved != candidate
                or candidate.is_symlink()
                or not candidate.is_file()
                or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment file is unavailable or unsafe"
                )
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "source-binding amendment file is unavailable or unsafe"
            ) from exc
        successor_row = successor_replacements.get(key)
        if successor_row is None:
            if len(body) != effective_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
        elif successor_row.get(
            "prior_length_bytes"
        ) != effective_length or not secrets.compare_digest(
            str(successor_row.get("prior_sha256")),
            str(effective_sha256),
        ):
            raise TrustedRuntimeError(
                "source-binding amendment successor lineage did not verify"
            )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R9_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )
    downstream_replacements = dict(successor_replacements)
    downstream_replacements.update(observed)
    previous = _load_r8_source_binding_amendment(
        repository_root=root,
        successor_replacements=downstream_replacements,
    )
    predecessor_path = root.joinpath(
        *PurePosixPath(R8_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R8_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R8_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor_row
        else:
            merged[key] = {
                **successor_row,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r10_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify r1 -> ... -> r10 and successor continuity."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R10_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    successor = document.get("registered_strategy_successor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    selection_contract = document.get("quote_completability_contract")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(successor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
        or not isinstance(selection_contract, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v10"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260804-r10"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_QUOTE_COMPLETABILITY_AND_BOUNDED_RELOCK"
        or predecessor.get("path") != R9_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R9_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R9_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or successor.get("path") != REGISTERED_V1R2_MANIFEST
        or successor.get("manifest_byte_sha256")
        != PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256
        or successor.get("specification_sha256")
        != PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256
        or successor.get("ledger_record_sha256")
        != PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("day_risk_policy_changed") is not False
        or authority.get("swing_risk_policy_changed") is not False
        or authority.get("sizing_implementation_changed") is not False
        or authority.get("market_data_normalization_changed") is not False
        or authority.get("causal_timestamp_semantics_changed") is not False
        or authority.get("quote_completability_selection_changed") is not True
        or authority.get("bounded_data_expiry_relock_changed") is not True
        or authority.get("recovery_composition_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("swing_execution_authority") != "REGISTERED_PAPER_ONLY"
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or verification_scope.get("scope") != "SOURCE_BINDING_AND_LOCAL_REGRESSION"
        or verification_scope.get("strategy_runtime_behavior_revalidated") is not True
        or verification_scope.get("paper_execution_revalidated") is not False
        or verification_scope.get("fresh_quote_lock_race_tested") is not True
        or verification_scope.get("single_data_expiry_relock_tested") is not True
        or verification_scope.get("price_expiry_terminal_tested") is not True
        or verification_scope.get("relock_evidence_chain_tested") is not True
        or verification_scope.get("offline_network_free") is not True
        or selection_contract.get("fresh_quote_required_at_lock") is not True
        or selection_contract.get("admitting_quote_event_id_recorded") is not True
        or selection_contract.get("quote_age_within_registered_maximum") is not True
        or selection_contract.get("spread_within_registered_maximum") is not True
        or selection_contract.get("missing_or_stale_expiry_releases_at_most_once")
        is not True
        or selection_contract.get("previously_locked_symbols_excluded") is not True
        or selection_contract.get("second_expiry_terminal") is not True
        or selection_contract.get("price_or_gate_expiry_retry_authority") != "NONE"
        or selection_contract.get("maximum_immutable_anchors_per_symbol_session") != 1
        or selection_contract.get("broker_construction_during_scan") != 0
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if key in observed or key not in SOURCE_BINDING_AMENDMENT_R10_REPLACEMENTS:
            raise TrustedRuntimeError("source-binding amendment path set is invalid")
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            isinstance(prior_length, bool)
            or not isinstance(prior_length, int)
            or not 1 <= prior_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(prior_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope") != "HUMAN_AUTHORIZED_QUOTE_COMPLETABILITY_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            if (
                resolved != candidate
                or candidate.is_symlink()
                or not candidate.is_file()
                or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment file is unavailable or unsafe"
                )
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "source-binding amendment file is unavailable or unsafe"
            ) from exc
        successor_row = successor_replacements.get(key)
        if successor_row is None:
            if len(body) != effective_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
        elif successor_row.get(
            "prior_length_bytes"
        ) != effective_length or not secrets.compare_digest(
            str(successor_row.get("prior_sha256")),
            str(effective_sha256),
        ):
            raise TrustedRuntimeError(
                "source-binding amendment successor lineage did not verify"
            )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R10_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )
    downstream_replacements = dict(successor_replacements)
    downstream_replacements.update(observed)
    previous = _load_r9_source_binding_amendment(
        repository_root=root,
        successor_replacements=downstream_replacements,
    )
    predecessor_path = root.joinpath(
        *PurePosixPath(R9_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R9_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R9_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor_row
        else:
            merged[key] = {
                **successor_row,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r11_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify r1 -> ... -> r11 nightly research recovery lineage."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R11_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    successor = document.get("registered_strategy_successor")
    authority = document.get("authority")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    research_contract = document.get("nightly_research_recovery_contract")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(successor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
        or not isinstance(research_contract, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v11"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260804-r11"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_NIGHTLY_CAPTURE_AND_EVOLUTION_RECOVERY"
        or predecessor.get("path") != R10_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R10_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R10_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or successor.get("path") != REGISTERED_V1R2_MANIFEST
        or successor.get("manifest_byte_sha256")
        != PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256
        or successor.get("specification_sha256")
        != PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256
        or successor.get("ledger_record_sha256")
        != PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("day_risk_policy_changed") is not False
        or authority.get("swing_risk_policy_changed") is not False
        or authority.get("sizing_implementation_changed") is not False
        or authority.get("market_data_normalization_changed") is not False
        or authority.get("causal_timestamp_semantics_changed") is not False
        or authority.get("quote_completability_selection_changed") is not False
        or authority.get("bounded_data_expiry_relock_changed") is not False
        or authority.get("nightly_capture_orchestration_changed") is not True
        or authority.get("scheduled_evolution_fallback_changed") is not True
        or authority.get("recovery_composition_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("swing_execution_authority") != "REGISTERED_PAPER_ONLY"
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or verification_scope.get("scope")
        != "SOURCE_BINDING_AND_REQUIRED_ORCHESTRATOR_REGRESSION"
        or verification_scope.get("implementation_tests_authored") is not True
        or verification_scope.get("orchestrator_verification_required") is not True
        or verification_scope.get("paper_execution_revalidated") is not False
        or verification_scope.get("offline_network_free") is not True
        or research_contract.get("same_day_requires_official_close") is not True
        or research_contract.get("verification_uses_post_capture_cutoff") is not True
        or research_contract.get("failure_reasons_are_sanitized_literals") is not True
        or research_contract.get("normalization_bounds_changed") is not False
        or research_contract.get("full_session_quotes_required") is not True
        or research_contract.get("capture_feed") != "iex"
        or research_contract.get("capture_http_methods") != ["GET"]
        or research_contract.get("incomplete_night_uses_library_only") is not True
        or research_contract.get("partial_date_blocks_excluded") is not True
        or research_contract.get("homogeneous_capture_contract_required") is not True
        or research_contract.get("nightly_holdout_access") != "FORBIDDEN"
        or research_contract.get("weekly_holdout_rules_changed") is not False
        or research_contract.get("evolution_failure_blocks_trading") is not False
        or research_contract.get("broker_construction") != 0
        or research_contract.get("orders_submitted") != 0
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if key in observed or key not in SOURCE_BINDING_AMENDMENT_R11_REPLACEMENTS:
            raise TrustedRuntimeError("source-binding amendment path set is invalid")
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            isinstance(prior_length, bool)
            or not isinstance(prior_length, int)
            or not 1 <= prior_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(prior_sha256)) is None
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope")
            != "HUMAN_AUTHORIZED_NIGHTLY_RESEARCH_RECOVERY_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            if (
                resolved != candidate
                or candidate.is_symlink()
                or not candidate.is_file()
                or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment file is unavailable or unsafe"
                )
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "source-binding amendment file is unavailable or unsafe"
            ) from exc
        successor_row = successor_replacements.get(key)
        if successor_row is None:
            if len(body) != effective_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(effective_sha256)
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
        elif (
            successor_row.get("prior_length_bytes") != effective_length
            or successor_row.get("prior_sha256") != effective_sha256
        ):
            raise TrustedRuntimeError(
                "source-binding amendment successor lineage did not verify"
            )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R11_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )
    downstream_replacements = dict(successor_replacements)
    downstream_replacements.update(observed)
    previous = _load_r10_source_binding_amendment(
        repository_root=root,
        successor_replacements=downstream_replacements,
    )
    predecessor_path = root.joinpath(
        *PurePosixPath(R10_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R10_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R10_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor_row
        else:
            merged[key] = {
                **successor_row,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r12_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify r1 -> ... -> r12 machine-governance and brain lineage."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R12_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    successor = document.get("registered_strategy_successor")
    policy = document.get("adaptive_machine_gate_policy")
    framework_bindings = document.get("phase8_framework_bindings")
    authority = document.get("authority")
    brain_contract = document.get("brain_contract")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(successor, Mapping)
        or not isinstance(policy, Mapping)
        or not isinstance(framework_bindings, list)
        or not isinstance(authority, Mapping)
        or not isinstance(brain_contract, Mapping)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    predecessor_path = root.joinpath(
        *PurePosixPath(R11_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    policy_path = root.joinpath(
        *PurePosixPath(ADAPTIVE_MACHINE_GATE_POLICY_MANIFEST).parts
    )
    if (
        predecessor_path.is_symlink()
        or not predecessor_path.is_file()
        or policy_path.is_symlink()
        or not policy_path.is_file()
    ):
        raise TrustedRuntimeError("r12 sealed predecessor path is unsafe")
    try:
        predecessor_raw = predecessor_path.read_bytes()
        policy_raw = policy_path.read_bytes()
        policy_document = json.loads(policy_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("r12 sealed predecessor is unavailable") from exc
    if not isinstance(policy_document, Mapping):
        raise TrustedRuntimeError("adaptive machine gate policy is invalid")
    policy_integrity = policy_document.get("integrity")
    policy_material = {
        key: value for key, value in policy_document.items() if key != "integrity"
    }
    policy_canonical = json.dumps(
        policy_material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v12"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260804-r12"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PHASE8_MACHINE_EVIDENCE_AND_BRAIN"
        or predecessor.get("path") != R11_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R11_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R11_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_R11_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or successor.get("path") != REGISTERED_V1R2_MANIFEST
        or successor.get("manifest_byte_sha256")
        != PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256
        or successor.get("specification_sha256")
        != PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256
        or successor.get("ledger_record_sha256")
        != PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256
        or policy.get("path") != ADAPTIVE_MACHINE_GATE_POLICY_MANIFEST
        or policy.get("manifest_byte_sha256")
        != PINNED_ADAPTIVE_MACHINE_GATE_POLICY_BYTE_SHA256
        or policy.get("content_sha256")
        != PINNED_ADAPTIVE_MACHINE_GATE_POLICY_CONTENT_SHA256
        or hashlib.sha256(policy_raw).hexdigest()
        != PINNED_ADAPTIVE_MACHINE_GATE_POLICY_BYTE_SHA256
        or hashlib.sha256(policy_canonical).hexdigest()
        != PINNED_ADAPTIVE_MACHINE_GATE_POLICY_CONTENT_SHA256
        or not isinstance(policy_integrity, Mapping)
        or policy_integrity.get("content_sha256")
        != PINNED_ADAPTIVE_MACHINE_GATE_POLICY_CONTENT_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("paper_only") is not True
        or authority.get("long_only") is not True
        or authority.get("no_trade_fallback") != "NO_TRADE"
        or authority.get("holdout_access") != "WEEKLY_ONLY_APPEND_ONLY_LEDGER"
        or authority.get("machine_evidence_authority_configured") is not True
        or authority.get("automatic_shadow_registration") is not True
        or authority.get("automatic_paper_canary_registration") is not True
        or authority.get("automatic_demotion_on_decay") is not True
        or authority.get("maximum_active_paper_challengers") != 1
        or authority.get("strategy_data_interpreter_authority") != "NONE_STAGE_1"
        or authority.get("paper_order_authority") != "NONE_CONTROL_PLANE_ONLY"
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or brain_contract.get("machine_truth") != "CONTENT_ADDRESSED_APPEND_ONLY_JSON"
        or brain_contract.get("wiki_mirror") != "GENERATED_READ_ONLY_DERIVATIVE"
        or brain_contract.get("seeded_failures") != 15
        or brain_contract.get("seeded_lessons") != 8
        or brain_contract.get("seeded_performance_records") != 2
        or brain_contract.get("session_end_hook") is not True
        or brain_contract.get("campaign_end_hook") is not True
        or brain_contract.get("governance_transition_hook") is not True
        or brain_contract.get("secret_values_included") is not False
        or verification_scope.get("scope")
        != "SOURCE_BINDING_AND_REQUIRED_ORCHESTRATOR_REGRESSION"
        or verification_scope.get("implementation_tests_authored") is not True
        or verification_scope.get("orchestrator_verification_required") is not True
        or verification_scope.get("paper_execution_revalidated") is not False
        or verification_scope.get("offline_network_free") is not True
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    if len(framework_bindings) != len(PHASE8_SEALED_FRAMEWORK_BINDINGS):
        raise TrustedRuntimeError("r12 sealed framework binding count is invalid")
    for row, expected_binding in zip(
        framework_bindings,
        PHASE8_SEALED_FRAMEWORK_BINDINGS,
        strict=True,
    ):
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "length_bytes",
            "sha256",
            "scope",
        }:
            raise TrustedRuntimeError("r12 sealed framework binding is invalid")
        expected_path, expected_length, expected_sha256 = expected_binding
        if (
            row.get("path") != expected_path
            or row.get("length_bytes") != expected_length
            or row.get("sha256") != expected_sha256
            or row.get("scope") != "SEALED_ADAPTIVE_GOVERNANCE_FRAMEWORK"
        ):
            raise TrustedRuntimeError("r12 sealed framework binding differs")
        candidate = root.joinpath(*PurePosixPath(expected_path).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "r12 sealed framework file is unavailable or unsafe"
            ) from exc
        successor_binding = successor_framework_bindings.get(expected_path)
        if resolved != candidate or candidate.is_symlink() or not candidate.is_file():
            raise TrustedRuntimeError("r12 sealed framework file integrity differs")
        if successor_binding is None:
            if len(body) != expected_length or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), expected_sha256
            ):
                raise TrustedRuntimeError("r12 sealed framework file integrity differs")
        elif (
            successor_binding.get("prior_length_bytes") != expected_length
            or successor_binding.get("prior_sha256") != expected_sha256
        ):
            raise TrustedRuntimeError("r12 sealed framework successor lineage differs")

    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            key in observed
            or key not in SOURCE_BINDING_AMENDMENT_R12_REPLACEMENTS
            or prior_length != 309605
            or prior_sha256
            != "6cf98b6da91839be22912e3b22d80f47d2e8920d5a976f62f08796adcef9bcb2"
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or row.get("scope")
            != "HUMAN_AUTHORIZED_PHASE8_MACHINE_EVIDENCE_AND_BRAIN_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
            successor_row = successor_replacements.get(key)
            if (
                resolved != candidate
                or candidate.is_symlink()
                or not candidate.is_file()
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment effective file integrity did not verify"
                )
            if successor_row is None:
                if len(body) != effective_length or not secrets.compare_digest(
                    hashlib.sha256(body).hexdigest(), str(effective_sha256)
                ):
                    raise TrustedRuntimeError(
                        "source-binding amendment effective file integrity did not verify"
                    )
            elif (
                successor_row.get("prior_length_bytes") != effective_length
                or successor_row.get("prior_sha256") != effective_sha256
            ):
                raise TrustedRuntimeError(
                    "source-binding amendment successor lineage did not verify"
                )
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "source-binding amendment file is unavailable or unsafe"
            ) from exc
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R12_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )
    downstream_replacements = dict(successor_replacements)
    downstream_replacements.update(observed)
    previous = _load_r11_source_binding_amendment(
        repository_root=root,
        successor_replacements=downstream_replacements,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R11_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R11_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor_row
        else:
            merged[key] = {
                **successor_row,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw.replace(b"\r\n", b"\n")).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r13_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify r1 -> ... -> r13 beneath an optional r14 successor."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R13_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    successor = document.get("registered_strategy_successor")
    authority = document.get("authority")
    grammar_contract = document.get("strategy_grammar_contract")
    operator_contract = document.get("external_operator_contract")
    framework_bindings = document.get("phase8_stage2_framework_bindings")
    private = document.get("private_material")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(successor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(grammar_contract, Mapping)
        or not isinstance(operator_contract, Mapping)
        or not isinstance(framework_bindings, list)
        or not isinstance(private, Mapping)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    predecessor_path = root.joinpath(
        *PurePosixPath(R12_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    if predecessor_path.is_symlink() or not predecessor_path.is_file():
        raise TrustedRuntimeError("r13 sealed predecessor path is unsafe")
    try:
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("r13 sealed predecessor is unavailable") from exc
    if not isinstance(predecessor_document, Mapping):
        raise TrustedRuntimeError("r13 sealed predecessor is invalid")
    predecessor_integrity = predecessor_document.get("integrity")
    normalized_predecessor_raw = predecessor_raw.replace(b"\r\n", b"\n")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v13"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260804-r13"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PHASE8_STRATEGY_GRAMMAR_AND_EXTERNAL_OPERATOR"
        or predecessor.get("path") != R12_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R12_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R12_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or hashlib.sha256(normalized_predecessor_raw).hexdigest()
        != PINNED_R12_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_R12_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or successor.get("path") != REGISTERED_V1R2_MANIFEST
        or successor.get("manifest_byte_sha256")
        != PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256
        or successor.get("specification_sha256")
        != PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256
        or successor.get("ledger_record_sha256")
        != PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("paper_only") is not True
        or authority.get("long_only") is not True
        or authority.get("no_trade_fallback") != "NO_TRADE"
        or authority.get("holdout_access") != "WEEKLY_ONLY_APPEND_ONLY_LEDGER"
        or authority.get("machine_evidence_authority_configured") is not True
        or authority.get("automatic_shadow_registration") is not True
        or authority.get("automatic_paper_canary_registration") is not True
        or authority.get("automatic_demotion_on_decay") is not True
        or authority.get("maximum_active_paper_challengers") != 1
        or authority.get("strategy_data_interpreter_authority")
        != "SEALED_ARENA_ONLY_GRAMMAR_INTERPRETER_V1"
        or authority.get("adaptive_paper_overlay_enabled") is not False
        or authority.get("external_operator_authority") != "DATA_PLANE_ONLY_OUTSIDE_BOT"
        or authority.get("proposal_authority") != "ARENA_ENTRY_ONLY"
        or authority.get("framework_draft_activation") != "EXPLICIT_HUMAN_ACTION_ONLY"
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("paper_order_authority") != "NONE_CONTROL_PLANE_ONLY"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or grammar_contract.get("schema_version") != "strategy-grammar-v1"
        or grammar_contract.get("interpreter_id") != "sealed-grammar-interpreter-v1"
        or grammar_contract.get("artifact_authority") != "ARENA_ENTRY_ONLY"
        or grammar_contract.get("causal_timing") != "CLOSED_BAR_INDEX_OR_EARLIER"
        or grammar_contract.get("maximum_artifact_bytes") != 65_536
        or grammar_contract.get("maximum_depth") != 8
        or grammar_contract.get("maximum_nodes") != 64
        or grammar_contract.get("maximum_complexity") != 512
        or grammar_contract.get("maximum_indicator_window") != 60
        or grammar_contract.get("maximum_feature_lag") != 60
        or grammar_contract.get("maximum_evaluation_steps_per_episode") != 100_000
        or grammar_contract.get("paper_order_authority") != "NONE"
        or grammar_contract.get("runtime_source_authority") != "NONE"
        or operator_contract.get("entry_point") != "brain-operator-sync"
        or operator_contract.get("evidence_access") != "READ_ONLY_FIXED_CORPUS"
        or operator_contract.get("proposal_inbox") != "runtime/brain/proposal_inbox"
        or operator_contract.get("attribution_archive")
        != "runtime/brain/attribution_reports"
        or operator_contract.get("drafts_archive") != "runtime/brain/drafts"
        or operator_contract.get("proposal_authority") != "ARENA_ENTRY_ONLY"
        or operator_contract.get("draft_activation") != "EXPLICIT_HUMAN_ACTION_ONLY"
        or operator_contract.get("bot_invokes_external_agent") is not False
        or operator_contract.get("source_auto_apply") is not False
        or operator_contract.get("git_write_authority") != "NONE"
        or operator_contract.get("network_authority") != "NONE"
        or operator_contract.get("broker_authority") != "NONE"
        or verification_scope.get("scope")
        != "SOURCE_BINDING_AND_REQUIRED_ORCHESTRATOR_REGRESSION"
        or verification_scope.get("implementation_tests_authored") is not True
        or verification_scope.get("orchestrator_verification_required") is not True
        or verification_scope.get("paper_execution_revalidated") is not False
        or verification_scope.get("offline_network_free") is not True
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    if len(framework_bindings) != len(PHASE8_STAGE2_FRAMEWORK_BINDINGS):
        raise TrustedRuntimeError("r13 sealed framework binding count is invalid")
    r13_successor_framework_bindings: dict[str, Mapping[str, object]] = {}
    for row, expected_binding in zip(
        framework_bindings,
        PHASE8_STAGE2_FRAMEWORK_BINDINGS,
        strict=True,
    ):
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "length_bytes",
            "sha256",
            "prior_length_bytes",
            "prior_sha256",
            "scope",
        }:
            raise TrustedRuntimeError("r13 sealed framework binding is invalid")
        (
            expected_path,
            expected_length,
            expected_sha256,
            expected_prior_length,
            expected_prior_sha256,
        ) = expected_binding
        if (
            row.get("path") != expected_path
            or row.get("length_bytes") != expected_length
            or row.get("sha256") != expected_sha256
            or row.get("prior_length_bytes") != expected_prior_length
            or row.get("prior_sha256") != expected_prior_sha256
            or row.get("scope") != "SEALED_PHASE8_STAGE2_FRAMEWORK"
        ):
            raise TrustedRuntimeError("r13 sealed framework binding differs")
        candidate = root.joinpath(*PurePosixPath(expected_path).parts)
        downstream = successor_framework_bindings.get(expected_path)
        current_length = expected_length
        current_sha256 = expected_sha256
        if downstream is not None:
            if (
                downstream.get("prior_length_bytes") != expected_length
                or downstream.get("prior_sha256") != expected_sha256
                or isinstance(downstream.get("length_bytes"), bool)
                or not isinstance(downstream.get("length_bytes"), int)
                or re.fullmatch(r"[0-9a-f]{64}", str(downstream.get("sha256"))) is None
            ):
                raise TrustedRuntimeError(
                    f"r14 framework successor does not descend from r13: {expected_path}"
                )
            current_length = cast(int, downstream["length_bytes"])
            current_sha256 = str(downstream["sha256"])
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "r13 sealed framework file is unavailable or unsafe"
            ) from exc
        if (
            resolved != candidate
            or candidate.is_symlink()
            or not candidate.is_file()
            or len(body) != current_length
            or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), current_sha256
            )
        ):
            raise TrustedRuntimeError("r13 sealed framework file integrity differs")
        if expected_prior_length is not None:
            r13_successor_framework_bindings[expected_path] = row

    expected_priors = {
        ("strategy_v1", "source_bindings", "alpaca_bot/cli.py"): (
            202_687,
            "de01f9e5351f4f12c81c8f23b5b77fd35e3a7857ab5545cba5f00add8b2bf8ce",
        ),
        ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"): (
            330_001,
            "bf4f5d417d14b425a34fd80d028cc1627857f6ee3febfc2ee632539a251b3039",
        ),
        (
            "strategy_v1",
            "test_and_fixture_bindings",
            "tests/test_autonomous_session.py",
        ): (
            93_009,
            "dc1ca1d0f5ddeabad829ebdc66fba6406ad22b068c41338e3d15153b05b54e02",
        ),
    }
    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        prior_length = row.get("prior_length_bytes")
        effective_length = row.get("effective_length_bytes")
        prior_sha256 = row.get("prior_sha256")
        effective_sha256 = row.get("effective_sha256")
        if (
            key in observed
            or key not in SOURCE_BINDING_AMENDMENT_R13_REPLACEMENTS
            or (prior_length, prior_sha256) != expected_priors.get(key)
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                prior_length == effective_length
                and secrets.compare_digest(str(prior_sha256), str(effective_sha256))
            )
            or row.get("scope")
            != "HUMAN_AUTHORIZED_PHASE8_STRATEGY_GRAMMAR_AND_EXTERNAL_OPERATOR_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("source-binding amendment row is invalid")
        downstream = successor_replacements.get(key)
        current_effective_length = int(effective_length)
        current_effective_sha256 = str(effective_sha256)
        if downstream is not None:
            if (
                downstream.get("prior_length_bytes") != effective_length
                or downstream.get("prior_sha256") != effective_sha256
                or isinstance(downstream.get("effective_length_bytes"), bool)
                or not isinstance(downstream.get("effective_length_bytes"), int)
                or re.fullmatch(
                    r"[0-9a-f]{64}",
                    str(downstream.get("effective_sha256")),
                )
                is None
            ):
                raise TrustedRuntimeError("r14 replacement does not descend from r13")
            current_effective_length = cast(int, downstream["effective_length_bytes"])
            current_effective_sha256 = str(downstream["effective_sha256"])
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "source-binding amendment file is unavailable or unsafe"
            ) from exc
        if (
            resolved != candidate
            or candidate.is_symlink()
            or not candidate.is_file()
            or len(body) != current_effective_length
            or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), current_effective_sha256
            )
        ):
            raise TrustedRuntimeError(
                "source-binding amendment effective file integrity did not verify"
            )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R13_REPLACEMENTS:
        raise TrustedRuntimeError(
            "source-binding amendment replacement order is invalid"
        )
    r12_successor_replacements = dict(successor_replacements)
    r12_successor_replacements.update(observed)
    r12_successor_framework_bindings = dict(successor_framework_bindings)
    r12_successor_framework_bindings.update(r13_successor_framework_bindings)
    previous = _load_r12_source_binding_amendment(
        repository_root=root,
        successor_replacements=r12_successor_replacements,
        successor_framework_bindings=r12_successor_framework_bindings,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R12_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R12_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor_row
        else:
            merged[key] = {
                **successor_row,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r14_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify r1 -> ... -> r14 beneath the authorized r15 successor."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R14_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    contract = document.get("phase9_session_resilience_contract")
    framework_bindings = document.get("phase8_framework_successor_bindings")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    private = document.get("private_material")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(contract, Mapping)
        or not isinstance(framework_bindings, list)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
        or not isinstance(private, Mapping)
    ):
        raise TrustedRuntimeError("source-binding amendment structure is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    predecessor_path = root.joinpath(
        *PurePosixPath(R13_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("r14 sealed predecessor is unavailable") from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    operator_states = contract.get("operator_display_states")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v14"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260806-r14"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PHASE9_SESSION_RESILIENCE"
        or predecessor.get("path") != R13_SOURCE_BINDING_AMENDMENT_MANIFEST
        or predecessor.get("manifest_byte_sha256")
        != PINNED_R13_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or predecessor.get("content_sha256")
        != PINNED_R13_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or predecessor_path.is_symlink()
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_R13_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_R13_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or strategy_parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or strategy_parent.get("manifest_byte_sha256")
        != PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256
        or strategy_parent.get("specification_sha256")
        != PINNED_STRATEGY_V1_SPECIFICATION_SHA256
        or not isinstance(runtime_parent, Mapping)
        or runtime_parent.get("path") != PRODUCTION_RUNTIME_V9_MANIFEST
        or runtime_parent.get("manifest_byte_sha256")
        != PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256
        or runtime_parent.get("content_sha256") != PINNED_RUNTIME_V9_CONTENT_SHA256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("paper_only") is not True
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or authority.get("no_trade_fallback") != "NO_TRADE"
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("runtime_git_authority") != "NONE"
        or contract.get("maximum_symbol_locks") != 4
        or contract.get("one_lock_per_symbol") is not True
        or contract.get("expired_symbol_can_relock") is not False
        or contract.get("terminal_on_full_exhaustion") is not True
        or contract.get("terminal_on_entry_cutoff") is not True
        or contract.get("maximum_infrastructure_attempts") != 3
        or contract.get("retry_backoff_seconds") != [0.25, 0.5]
        or contract.get("retry_steps")
        != ["STACK_FACTORY", "DECISION_FENCE", "RISK_SNAPSHOT", "SIZING"]
        or contract.get("candidate_or_quote_refresh_on_retry") is not False
        or contract.get("exception_messages_recorded") is not False
        or contract.get("controller_trip_on_classified_transient") is not False
        or contract.get("maximum_concurrent_positions") != 1
        or contract.get("preregistration_integrity_changed") is not False
        or contract.get("risk_limits_changed") is not False
        or operator_states
        != [
            "SCANNING — <symbol> opportunity expired, N symbols remaining",
            "SESSION COMPLETE — all symbols exhausted",
            "SESSION COMPLETE — entry cutoff reached",
            "BLOCKED — infrastructure retry in progress",
        ]
        or verification_scope.get("scope")
        != "SOURCE_BINDING_AND_REQUIRED_ORCHESTRATOR_REGRESSION"
        or verification_scope.get("implementation_tests_authored") is not True
        or verification_scope.get("orchestrator_verification_required") is not True
        or verification_scope.get("paper_execution_revalidated") is not False
        or verification_scope.get("offline_network_free") is not True
        or validated_execution.get("run_id") != PRESERVED_PAPER_VALIDATION_RUN_ID
        or validated_execution.get("status") != "PAPER_EXECUTION_PATH_VALIDATED"
        or validated_execution.get("artifact_bundle_sha256")
        != PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256
        or validated_execution.get("flat") is not True
        or validated_execution.get("broker_positions") != 0
        or validated_execution.get("broker_open_orders") != 0
        or validated_execution.get("unresolved_intents") != 0
        or validated_execution.get("unowned_objects_modified") != 0
        or private.get("credential_values_included") is not False
        or private.get("private_files_read_or_hashed") is not False
    ):
        raise TrustedRuntimeError("source-binding amendment integrity did not verify")

    if len(framework_bindings) != 1:
        raise TrustedRuntimeError("r14 framework successor count is invalid")
    framework_row = framework_bindings[0]
    if not isinstance(framework_row, Mapping) or set(framework_row) != {
        "path",
        "length_bytes",
        "sha256",
        "prior_length_bytes",
        "prior_sha256",
        "scope",
    }:
        raise TrustedRuntimeError("r14 framework successor is invalid")
    expected_brain_prior = next(
        binding
        for binding in PHASE8_SEALED_FRAMEWORK_BINDINGS
        if binding[0] == "alpaca_bot/brain.py"
    )
    if (
        framework_row.get("path") != "alpaca_bot/brain.py"
        or framework_row.get("prior_length_bytes") != expected_brain_prior[1]
        or framework_row.get("prior_sha256") != expected_brain_prior[2]
        or isinstance(framework_row.get("length_bytes"), bool)
        or not isinstance(framework_row.get("length_bytes"), int)
        or re.fullmatch(r"[0-9a-f]{64}", str(framework_row.get("sha256"))) is None
        or framework_row.get("scope") != "SEALED_PHASE9_BRAIN_FAILURE_LEDGER_SUCCESSOR"
    ):
        raise TrustedRuntimeError("r14 framework successor differs")
    brain_path = root / "alpaca_bot" / "brain.py"
    downstream_framework = successor_framework_bindings.get("alpaca_bot/brain.py")
    current_brain_length = cast(int, framework_row["length_bytes"])
    current_brain_sha256 = str(framework_row["sha256"])
    if downstream_framework is not None:
        if (
            downstream_framework.get("prior_length_bytes")
            != framework_row.get("length_bytes")
            or downstream_framework.get("prior_sha256") != framework_row.get("sha256")
            or isinstance(downstream_framework.get("length_bytes"), bool)
            or not isinstance(downstream_framework.get("length_bytes"), int)
            or re.fullmatch(r"[0-9a-f]{64}", str(downstream_framework.get("sha256")))
            is None
        ):
            raise TrustedRuntimeError("framework successor does not descend from r14")
        current_brain_length = cast(int, downstream_framework["length_bytes"])
        current_brain_sha256 = str(downstream_framework["sha256"])
    try:
        brain_resolved = brain_path.resolve(strict=True)
        brain_resolved.relative_to(root)
        brain_body = brain_path.read_bytes()
    except (OSError, ValueError) as exc:
        raise TrustedRuntimeError("r14 brain successor is unavailable") from exc
    if (
        brain_resolved != brain_path
        or brain_path.is_symlink()
        or len(brain_body) != current_brain_length
        or not secrets.compare_digest(
            hashlib.sha256(brain_body).hexdigest(), current_brain_sha256
        )
    ):
        raise TrustedRuntimeError("r14 brain successor integrity differs")
    r13_successor_framework_bindings = dict(successor_framework_bindings)
    if downstream_framework is None:
        r13_successor_framework_bindings["alpaca_bot/brain.py"] = framework_row
    else:
        r13_successor_framework_bindings["alpaca_bot/brain.py"] = {
            **downstream_framework,
            "prior_length_bytes": framework_row["prior_length_bytes"],
            "prior_sha256": framework_row["prior_sha256"],
        }

    expected_priors = {
        ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"): (
            182_806,
            "dae384b10878e44aeb14d794be51c7366e01bbb173a599332bcf450054857a28",
        ),
        (
            "strategy_v1",
            "test_and_fixture_bindings",
            "tests/test_autonomous_session.py",
        ): (
            86_571,
            "ef5b222b0ba1043cbd05767313393b9defaeb94e141970331333920ece4c28d4",
        ),
        ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"): (
            351_316,
            "c5047be99318ce36ff52b1a0e28cb27facbe7e3fbc8d93120907be3857fe965f",
        ),
    }
    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("r14 replacement row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        effective_length = row.get("effective_length_bytes")
        effective_sha256 = row.get("effective_sha256")
        if (
            key in observed
            or key not in SOURCE_BINDING_AMENDMENT_R14_REPLACEMENTS
            or (row.get("prior_length_bytes"), row.get("prior_sha256"))
            != expected_priors.get(key)
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or row.get("scope")
            != "HUMAN_AUTHORIZED_PHASE9_SESSION_RESILIENCE_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("r14 replacement row is invalid")
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        downstream = successor_replacements.get(key)
        current_effective_length = int(effective_length)
        current_effective_sha256 = str(effective_sha256)
        if downstream is not None:
            if (
                downstream.get("prior_length_bytes") != effective_length
                or downstream.get("prior_sha256") != effective_sha256
                or isinstance(downstream.get("effective_length_bytes"), bool)
                or not isinstance(downstream.get("effective_length_bytes"), int)
                or re.fullmatch(
                    r"[0-9a-f]{64}",
                    str(downstream.get("effective_sha256")),
                )
                is None
            ):
                raise TrustedRuntimeError("r15 replacement does not descend from r14")
            current_effective_length = cast(int, downstream["effective_length_bytes"])
            current_effective_sha256 = str(downstream["effective_sha256"])
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError("r14 replacement file is unavailable") from exc
        if (
            resolved != candidate
            or candidate.is_symlink()
            or len(body) != current_effective_length
            or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), current_effective_sha256
            )
        ):
            raise TrustedRuntimeError(
                f"r14 replacement file integrity differs for {key[2]}"
            )
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R14_REPLACEMENTS:
        raise TrustedRuntimeError("r14 replacement order is invalid")

    r13_successor_replacements = dict(successor_replacements)
    for key, row in observed.items():
        downstream = successor_replacements.get(key)
        if downstream is None:
            r13_successor_replacements[key] = row
        else:
            r13_successor_replacements[key] = {
                **downstream,
                "prior_length_bytes": row["prior_length_bytes"],
                "prior_sha256": row["prior_sha256"],
            }
    previous = _load_r13_source_binding_amendment(
        repository_root=root,
        successor_replacements=r13_successor_replacements,
        successor_framework_bindings=r13_successor_framework_bindings,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R13_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R13_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            merged[key] = successor_row
        else:
            merged[key] = {
                **successor_row,
                "prior_length_bytes": ancestor["prior_length_bytes"],
                "prior_sha256": ancestor["prior_sha256"],
            }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r15_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]],
    successor_companion_bindings: Mapping[str, Mapping[str, object]] | None = None,
) -> SourceBindingAmendment:
    """Verify r1 -> ... -> r15 beneath the authorized r16 successor."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R15_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("source-binding amendment is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("source-binding amendment root is invalid")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "market_data_incident_repair_contract",
        "companion_bindings",
        "replacements",
        "validated_paper_execution",
        "verification_scope",
        "private_material",
        "integrity",
    }:
        raise TrustedRuntimeError("r15 source-binding amendment schema is invalid")

    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    contract = document.get("market_data_incident_repair_contract")
    companion_bindings = document.get("companion_bindings")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    private = document.get("private_material")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(contract, Mapping)
        or not isinstance(companion_bindings, list)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
        or not isinstance(private, Mapping)
    ):
        raise TrustedRuntimeError("r15 source-binding amendment structure is invalid")

    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    predecessor_path = root.joinpath(
        *PurePosixPath(R14_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("r15 sealed predecessor is unavailable") from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    expected_authority = {
        "paper_endpoint": PAPER_HOST,
        "paper_only": True,
        "live_money_execution": LIVE_MONEY_AUTHORITY,
        "no_trade_fallback": "NO_TRADE",
        "strategy_parameters_changed": False,
        "risk_policy_changed": False,
        "execution_authority_expanded": False,
        "production_symbol_universe_changed": False,
        "runtime_git_authority": "NONE",
    }
    expected_contract = {
        "incident_date": "2026-08-07",
        "incident_scope": "PAPER_ONLY_MARKET_DATA_INCLUSIVE_END",
        "provider_end_parameter_semantics": "INCLUSIVE",
        "adapter_request_end_semantics": "LATEST_DEFINITELY_CLOSED_INTERVAL",
        "inclusive_end_adjustment_microseconds": 1,
        "unbound_companion_repair_path": "alpaca_bot/session_market_stream.py",
        "post_fetch_buffer_read_uses_batch_completion": True,
        "closed_bar_validation_preserved": True,
        "timestamp_integrity_validation_preserved": True,
        "provider_payload_logging_added": False,
        "broker_construction_changed": False,
        "order_submission_changed": False,
        "strategy_logic_changed": False,
        "risk_logic_changed": False,
    }
    expected_private = {
        "credential_values_included": False,
        "private_files_read_or_hashed": False,
        "excluded_paths": [".env", "x application.txt", "runtime/"],
    }
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "scope": "canonical_json_excluding_top_level_integrity",
            "content_sha256": claimed,
            "content_address": f"sha256:{claimed}",
        }
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v15"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260807-r15"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_MARKET_DATA_INCIDENT_REPAIR"
        or document.get("approval_timestamp_utc") != "2026-08-07T22:57:30Z"
        or document.get("reason")
        != "Seal the narrow paper-only inclusive-end market-data request repair authorized by the human instruction to fix the 2026-08-07 failure, without changing strategy, risk, universe, or execution authority."
        or dict(predecessor)
        != {
            "path": R14_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R14_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R14_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
        or predecessor_path.is_symlink()
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_R14_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_R14_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or dict(strategy_parent)
        != {
            "path": "artifacts/research/strategy_specification_v1_manifest.json",
            "manifest_byte_sha256": PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
            "specification_sha256": PINNED_STRATEGY_V1_SPECIFICATION_SHA256,
        }
        or not isinstance(runtime_parent, Mapping)
        or dict(runtime_parent)
        != {
            "path": PRODUCTION_RUNTIME_V9_MANIFEST,
            "manifest_byte_sha256": PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
            "content_sha256": PINNED_RUNTIME_V9_CONTENT_SHA256,
        }
        or dict(authority) != expected_authority
        or dict(contract) != expected_contract
        or dict(verification_scope)
        != {
            "scope": "SOURCE_BINDING_AND_REQUIRED_ORCHESTRATOR_REGRESSION",
            "implementation_tests_authored": True,
            "orchestrator_verification_required": True,
            "paper_execution_revalidated": False,
            "offline_network_free": True,
        }
        or dict(validated_execution)
        != {
            "run_id": PRESERVED_PAPER_VALIDATION_RUN_ID,
            "status": "PAPER_EXECUTION_PATH_VALIDATED",
            "artifact_bundle_sha256": PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256,
            "flat": True,
            "broker_positions": 0,
            "broker_open_orders": 0,
            "unresolved_intents": 0,
            "unowned_objects_modified": 0,
            "evidence_origin": "INHERITED_FROM_IMMUTABLE_PREDECESSOR_CHAIN",
        }
        or dict(private) != expected_private
    ):
        raise TrustedRuntimeError(
            "r15 source-binding amendment integrity did not verify"
        )

    if len(companion_bindings) != 1:
        raise TrustedRuntimeError("r15 companion binding count is invalid")
    companion = companion_bindings[0]
    if not isinstance(companion, Mapping) or set(companion) != {
        "path",
        "prior_length_bytes",
        "prior_sha256",
        "effective_length_bytes",
        "effective_sha256",
        "scope",
    }:
        raise TrustedRuntimeError("r15 companion binding is invalid")
    companion_effective_length = companion.get("effective_length_bytes")
    companion_effective_sha256 = companion.get("effective_sha256")
    if (
        companion.get("path") != "alpaca_bot/session_market_stream.py"
        or companion.get("prior_length_bytes") != 63_688
        or companion.get("prior_sha256")
        != "e7d671d968c58e92aaa0ce8b8cca29fae73cf514212ee3dd2ec0dab287e88de3"
        or isinstance(companion_effective_length, bool)
        or not isinstance(companion_effective_length, int)
        or not 1 <= companion_effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
        or re.fullmatch(r"[0-9a-f]{64}", str(companion_effective_sha256)) is None
        or (
            companion_effective_length == companion.get("prior_length_bytes")
            and secrets.compare_digest(
                str(companion_effective_sha256), str(companion.get("prior_sha256"))
            )
        )
        or companion.get("scope")
        != "HUMAN_AUTHORIZED_MARKET_DATA_INCIDENT_REPAIR_UNBOUND_COMPANION"
    ):
        raise TrustedRuntimeError("r15 companion binding is invalid")
    companion_path = root / "alpaca_bot" / "session_market_stream.py"
    downstream_companion = (successor_companion_bindings or {}).get(
        "alpaca_bot/session_market_stream.py"
    )
    current_companion_length = int(companion_effective_length)
    current_companion_sha256 = str(companion_effective_sha256)
    if downstream_companion is not None:
        if (
            downstream_companion.get("prior_length_bytes") != companion_effective_length
            or downstream_companion.get("prior_sha256") != companion_effective_sha256
            or isinstance(downstream_companion.get("effective_length_bytes"), bool)
            or not isinstance(downstream_companion.get("effective_length_bytes"), int)
            or re.fullmatch(
                r"[0-9a-f]{64}",
                str(downstream_companion.get("effective_sha256")),
            )
            is None
        ):
            raise TrustedRuntimeError("successor companion does not descend from r15")
        current_companion_length = cast(
            int, downstream_companion["effective_length_bytes"]
        )
        current_companion_sha256 = str(downstream_companion["effective_sha256"])
    try:
        companion_resolved = companion_path.resolve(strict=True)
        companion_resolved.relative_to(root)
        companion_body = companion_path.read_bytes()
    except (OSError, ValueError) as exc:
        raise TrustedRuntimeError("r15 companion file is unavailable") from exc
    if (
        companion_resolved != companion_path
        or companion_path.is_symlink()
        or not companion_path.is_file()
        or len(companion_body) != current_companion_length
        or not secrets.compare_digest(
            hashlib.sha256(companion_body).hexdigest(),
            current_companion_sha256,
        )
    ):
        raise TrustedRuntimeError("r15 companion file integrity differs")

    expected_priors = {
        ("runtime_v9", "file_bindings", "alpaca_bot/market_data_adapter.py"): (
            45_559,
            "1195febc9fa7ef3a330806e5a8483dc33197afc2bbe6465883d833f9e3739421",
        ),
        ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"): (
            368_890,
            "1c4ddcae2f0fe0164559e84983e5987216c21d5c1ea57fa8bf93cf1d16d9189d",
        ),
    }
    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row in replacements:
        if not isinstance(row, Mapping) or set(row) != {
            "parent_manifest",
            "binding_group",
            "path",
            "prior_length_bytes",
            "prior_sha256",
            "effective_length_bytes",
            "effective_sha256",
            "scope",
        }:
            raise TrustedRuntimeError("r15 replacement row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        effective_length = row.get("effective_length_bytes")
        effective_sha256 = row.get("effective_sha256")
        if (
            key in observed
            or key not in SOURCE_BINDING_AMENDMENT_R15_REPLACEMENTS
            or (row.get("prior_length_bytes"), row.get("prior_sha256"))
            != expected_priors.get(key)
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or (
                effective_length == row.get("prior_length_bytes")
                and secrets.compare_digest(
                    str(effective_sha256), str(row.get("prior_sha256"))
                )
            )
            or row.get("scope")
            != "HUMAN_AUTHORIZED_MARKET_DATA_INCIDENT_REPAIR_PAPER_ONLY"
        ):
            raise TrustedRuntimeError("r15 replacement row is invalid")
        candidate = root.joinpath(*PurePosixPath(key[2]).parts)
        downstream = successor_replacements.get(key)
        current_effective_length = int(effective_length)
        current_effective_sha256 = str(effective_sha256)
        if downstream is not None:
            if (
                downstream.get("prior_length_bytes") != effective_length
                or downstream.get("prior_sha256") != effective_sha256
                or isinstance(downstream.get("effective_length_bytes"), bool)
                or not isinstance(downstream.get("effective_length_bytes"), int)
                or re.fullmatch(
                    r"[0-9a-f]{64}", str(downstream.get("effective_sha256"))
                )
                is None
            ):
                raise TrustedRuntimeError("r16 replacement does not descend from r15")
            current_effective_length = cast(int, downstream["effective_length_bytes"])
            current_effective_sha256 = str(downstream["effective_sha256"])
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError("r15 replacement file is unavailable") from exc
        if (
            resolved != candidate
            or candidate.is_symlink()
            or not candidate.is_file()
            or len(body) != current_effective_length
            or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), current_effective_sha256
            )
        ):
            raise TrustedRuntimeError("r15 replacement file integrity differs")
        observed[key] = row
    if tuple(observed) != SOURCE_BINDING_AMENDMENT_R15_REPLACEMENTS:
        raise TrustedRuntimeError("r15 replacement order is invalid")

    r14_successor_replacements = dict(successor_replacements)
    for key, row in observed.items():
        downstream = successor_replacements.get(key)
        if downstream is None:
            r14_successor_replacements[key] = row
        else:
            r14_successor_replacements[key] = {
                **downstream,
                "prior_length_bytes": row["prior_length_bytes"],
                "prior_sha256": row["prior_sha256"],
            }
    previous = _load_r14_source_binding_amendment(
        repository_root=root,
        successor_replacements=r14_successor_replacements,
        successor_framework_bindings=successor_framework_bindings,
    )
    predecessor_path_expected = root.joinpath(
        *PurePosixPath(R14_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    if (
        previous.path != predecessor_path_expected
        or previous.manifest_byte_sha256
        != PINNED_R14_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R14_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, successor_row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            raise TrustedRuntimeError("r15 replacement ancestor is unavailable")
        merged[key] = {
            **successor_row,
            "prior_length_bytes": ancestor["prior_length_bytes"],
            "prior_sha256": ancestor["prior_sha256"],
        }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r16_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_companion_bindings: Mapping[str, Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]] | None = None,
) -> SourceBindingAmendment:
    """Verify r1 -> ... -> r16 beneath the authorized r17 successor."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R16_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("r16 source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("r16 source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "r16 source-binding amendment is invalid JSON"
        ) from exc
    if not isinstance(document, Mapping) or set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "reason",
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "overnight_learning_pipeline_repair_contract",
        "phase8_stage2_framework_successor_bindings",
        "companion_bindings",
        "replacements",
        "validated_paper_execution",
        "verification_scope",
        "private_material",
        "integrity",
    }:
        raise TrustedRuntimeError("r16 source-binding amendment schema is invalid")

    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    contract = document.get("overnight_learning_pipeline_repair_contract")
    framework_bindings = document.get("phase8_stage2_framework_successor_bindings")
    companion_bindings = document.get("companion_bindings")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    private = document.get("private_material")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(contract, Mapping)
        or not isinstance(framework_bindings, list)
        or not isinstance(companion_bindings, list)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
        or not isinstance(private, Mapping)
    ):
        raise TrustedRuntimeError("r16 source-binding amendment structure is invalid")

    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    predecessor_path = root.joinpath(
        *PurePosixPath(R15_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("r16 sealed predecessor is unavailable") from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    expected_authority = {
        "paper_endpoint": PAPER_HOST,
        "paper_only": True,
        "live_money_execution": LIVE_MONEY_AUTHORITY,
        "no_trade_fallback": "NO_TRADE",
        "strategy_parameters_changed": False,
        "risk_policy_changed": False,
        "execution_authority_expanded": False,
        "production_symbol_universe_changed": False,
        "runtime_git_authority": "NONE",
        "runtime_source_authority": "NONE",
        "source_auto_apply": False,
        "framework_activation": "EXPLICIT_HUMAN_ACTION_ONLY",
    }
    expected_contract = {
        "repair_scope": "OVERNIGHT_LEARNING_PIPELINE_ONLY",
        "brain_operator_repository_cwd_anchored": True,
        "brain_operator_bounded_evidence_manifest": True,
        "brain_operator_model_workspace": (
            "VERIFIED_ISOLATED_SANDBOX_COPY_WITH_REVERIFIED_INPUTS"
        ),
        "brain_operator_model_tools": ["Read", "Glob", "Grep", "Write"],
        "brain_operator_model_bash_or_edit": False,
        "brain_operator_repo_write_authority": "NONE",
        "trusted_post_model_sync_required": True,
        "draft_schema": "SEALED_FRAMEWORK_DRAFT_V1",
        "legacy_unsealed_drafts_accepted": False,
        "approval_visibility_endpoint": "http://127.0.0.1:8765/approvals",
        "capture_history_deadlines_seconds": [900, 300],
        "capture_process_timeout_grace_seconds": 60,
        "historical_catchup": {
            "maximum_gap_symbols": 1,
            "maximum_provider_calls_per_run": 1,
            "selection": "OLDEST_COMPATIBLE_THREE_OF_FOUR_GAP",
            "get_only": True,
            "fixed_symbol_universe": ["SPY", "QQQ", "IWM", "DIA"],
        },
        "cross_date_calendar_normalization": {
            "same_date_exact_calendar_identity_required": True,
            "cross_date_excluded_identity": "DATE_RANGE_CALENDAR_IDENTITY_ONLY",
            "capture_contract_exact": True,
            "availability_contract_exact": True,
            "feature_contract_exact": True,
            "implementation_contract_exact": True,
        },
        "minimum_complete_session_gate": 10,
        "minimum_complete_session_gate_changed": False,
        "synthetic_fixture_fallback": False,
        "promotion_authority_changed": False,
        "historical_catchup_promotion_authority": "NONE",
        "broker_construction_changed": False,
        "order_submission_changed": False,
        "strategy_logic_changed": False,
        "risk_logic_changed": False,
        "production_universe_changed": False,
    }
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "scope": "canonical_json_excluding_top_level_integrity",
            "content_sha256": claimed,
            "content_address": f"sha256:{claimed}",
        }
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v16"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260811-r16"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_OVERNIGHT_LEARNING_PIPELINE_REPAIR"
        or document.get("reason")
        != "Seal the additive paper-only overnight learning pipeline repair without changing strategy, risk, production universe, broker construction, or execution authority."
        or dict(predecessor)
        != {
            "path": R15_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R15_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R15_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
        or predecessor_path.is_symlink()
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_R15_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_R15_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or dict(strategy_parent)
        != {
            "path": "artifacts/research/strategy_specification_v1_manifest.json",
            "manifest_byte_sha256": PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
            "specification_sha256": PINNED_STRATEGY_V1_SPECIFICATION_SHA256,
        }
        or not isinstance(runtime_parent, Mapping)
        or dict(runtime_parent)
        != {
            "path": PRODUCTION_RUNTIME_V9_MANIFEST,
            "manifest_byte_sha256": PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
            "content_sha256": PINNED_RUNTIME_V9_CONTENT_SHA256,
        }
        or dict(authority) != expected_authority
        or dict(contract) != expected_contract
        or dict(verification_scope)
        != {
            "scope": "SOURCE_BINDING_AND_REQUIRED_ORCHESTRATOR_REGRESSION",
            "implementation_tests_authored": True,
            "orchestrator_verification_required": True,
            "paper_execution_revalidated": False,
            "offline_network_free": True,
        }
        or dict(validated_execution)
        != {
            "run_id": PRESERVED_PAPER_VALIDATION_RUN_ID,
            "status": "PAPER_EXECUTION_PATH_VALIDATED",
            "artifact_bundle_sha256": PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256,
            "flat": True,
            "broker_positions": 0,
            "broker_open_orders": 0,
            "unresolved_intents": 0,
            "unowned_objects_modified": 0,
            "evidence_origin": "INHERITED_FROM_IMMUTABLE_PREDECESSOR_CHAIN",
        }
        or dict(private)
        != {
            "credential_values_included": False,
            "private_files_read_or_hashed": False,
            "excluded_paths": [".env", "x application.txt", "runtime/"],
        }
    ):
        raise TrustedRuntimeError(
            "r16 source-binding amendment integrity did not verify"
        )

    downstream_framework_bindings = successor_framework_bindings or {}
    if len(framework_bindings) != 1:
        raise TrustedRuntimeError("r16 framework successor count is invalid")
    framework_row = framework_bindings[0]
    if not isinstance(framework_row, Mapping) or set(framework_row) != {
        "path",
        "length_bytes",
        "sha256",
        "prior_length_bytes",
        "prior_sha256",
        "scope",
    }:
        raise TrustedRuntimeError("r16 framework successor is invalid")
    if (
        framework_row.get("path") != "alpaca_bot/brain_operator.py"
        or framework_row.get("prior_length_bytes") != 29_300
        or framework_row.get("prior_sha256")
        != "54803e55750913f8116c318e008b846ad0ded32d9e279bd551dadd93c4e0b3ba"
        or isinstance(framework_row.get("length_bytes"), bool)
        or not isinstance(framework_row.get("length_bytes"), int)
        or not 1 <= int(framework_row["length_bytes"]) <= MAX_STRATEGY_BOUND_FILE_BYTES
        or re.fullmatch(r"[0-9a-f]{64}", str(framework_row.get("sha256"))) is None
        or framework_row.get("scope")
        != "HUMAN_AUTHORIZED_OVERNIGHT_LEARNING_PIPELINE_REPAIR_FRAMEWORK_SUCCESSOR"
    ):
        raise TrustedRuntimeError("r16 framework successor differs")
    framework_path = root / "alpaca_bot" / "brain_operator.py"
    try:
        framework_resolved = framework_path.resolve(strict=True)
        framework_resolved.relative_to(root)
        framework_body = framework_path.read_bytes()
    except (OSError, ValueError) as exc:
        raise TrustedRuntimeError("r16 framework successor is unavailable") from exc
    downstream_framework = downstream_framework_bindings.get(
        "alpaca_bot/brain_operator.py"
    )
    framework_length = framework_row.get("length_bytes")
    framework_sha256 = str(framework_row.get("sha256"))
    if downstream_framework is not None:
        if (
            downstream_framework.get("prior_length_bytes") != framework_length
            or downstream_framework.get("prior_sha256") != framework_sha256
            or isinstance(downstream_framework.get("length_bytes"), bool)
            or not isinstance(downstream_framework.get("length_bytes"), int)
            or re.fullmatch(r"[0-9a-f]{64}", str(downstream_framework.get("sha256")))
            is None
        ):
            raise TrustedRuntimeError("framework successor does not descend from r16")
        framework_length = downstream_framework["length_bytes"]
        framework_sha256 = str(downstream_framework["sha256"])
    if (
        framework_resolved != framework_path
        or framework_path.is_symlink()
        or not framework_path.is_file()
        or len(framework_body) != framework_length
        or not secrets.compare_digest(
            hashlib.sha256(framework_body).hexdigest(), framework_sha256
        )
    ):
        raise TrustedRuntimeError("r16 framework successor integrity differs")

    expected_companion_priors = (
        (
            "alpaca_bot/automated_research.py",
            110_057,
            "fe9e02babb7bf2cc72c12c450f13220d6a967a0ef5634fbfa8e4a1ca6865d2a8",
        ),
        (
            "alpaca_bot/draft_approvals.py",
            18_343,
            "228d3759eaeaf67fb12759c75f82d095701effce6207f838cda7350f8261ddab",
        ),
        (
            "alpaca_bot/evolution/real_data.py",
            46_947,
            "33ee58782504e0737489d9a6b3283195173eba069e8945fb567961db2c5c1dfa",
        ),
        (
            "alpaca_bot/status_monitor.py",
            42_529,
            "3de349049974682bf5dd64b7f9488db5e9a26876384669f8926d302afdac3252",
        ),
        (
            "ops/autonomy/run_brain_operator.ps1",
            3_450,
            "afe6f4456465f47bb5c30151dc403bb0e2001a863ab92c845509b78f77b4f361",
        ),
        (
            "docs/BRAIN_OPERATOR_RUNBOOK.md",
            5_304,
            "befc167ad56c6ed9fe169a31c785fcf0726a9efaa5bba42e0b2b59ad35a224e6",
        ),
    )
    if len(companion_bindings) != len(expected_companion_priors):
        raise TrustedRuntimeError("r16 companion binding count is invalid")
    for row, (expected_path, expected_prior_length, expected_prior_sha256) in zip(
        companion_bindings,
        expected_companion_priors,
        strict=True,
    ):
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "prior_length_bytes",
            "prior_sha256",
            "effective_length_bytes",
            "effective_sha256",
            "scope",
        }:
            raise TrustedRuntimeError("r16 companion binding is invalid")
        effective_length = row.get("effective_length_bytes")
        effective_sha256 = row.get("effective_sha256")
        if (
            row.get("path") != expected_path
            or row.get("prior_length_bytes") != expected_prior_length
            or row.get("prior_sha256") != expected_prior_sha256
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
            or row.get("scope")
            != "HUMAN_AUTHORIZED_OVERNIGHT_LEARNING_PIPELINE_COMPANION"
        ):
            raise TrustedRuntimeError("r16 companion binding differs")
        candidate = root.joinpath(*PurePosixPath(expected_path).parts)
        downstream_companion = successor_companion_bindings.get(expected_path)
        current_effective_length = int(effective_length)
        current_effective_sha256 = str(effective_sha256)
        if downstream_companion is not None:
            if (
                downstream_companion.get("prior_length_bytes") != effective_length
                or downstream_companion.get("prior_sha256") != effective_sha256
                or isinstance(downstream_companion.get("effective_length_bytes"), bool)
                or not isinstance(
                    downstream_companion.get("effective_length_bytes"), int
                )
                or re.fullmatch(
                    r"[0-9a-f]{64}",
                    str(downstream_companion.get("effective_sha256")),
                )
                is None
            ):
                raise TrustedRuntimeError("r17 companion does not descend from r16")
            current_effective_length = cast(
                int, downstream_companion["effective_length_bytes"]
            )
            current_effective_sha256 = str(downstream_companion["effective_sha256"])
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError("r16 companion file is unavailable") from exc
        if (
            resolved != candidate
            or candidate.is_symlink()
            or not candidate.is_file()
            or len(body) != current_effective_length
            or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), current_effective_sha256
            )
        ):
            raise TrustedRuntimeError("r16 companion file integrity differs")

    if len(replacements) != 1:
        raise TrustedRuntimeError("r16 replacement count is invalid")
    replacement = replacements[0]
    if not isinstance(replacement, Mapping) or set(replacement) != {
        "parent_manifest",
        "binding_group",
        "path",
        "prior_length_bytes",
        "prior_sha256",
        "effective_length_bytes",
        "effective_sha256",
        "scope",
    }:
        raise TrustedRuntimeError("r16 replacement row is invalid")
    key = (
        str(replacement.get("parent_manifest")),
        str(replacement.get("binding_group")),
        str(replacement.get("path")),
    )
    effective_length = replacement.get("effective_length_bytes")
    effective_sha256 = replacement.get("effective_sha256")
    if (
        key != SOURCE_BINDING_AMENDMENT_R16_REPLACEMENTS[0]
        or replacement.get("prior_length_bytes") != 386_290
        or replacement.get("prior_sha256")
        != "1ebdf7ff894281cb53c529d4979a693d059f1bfe83eb3c05c2c41983dfeba716"
        or isinstance(effective_length, bool)
        or not isinstance(effective_length, int)
        or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
        or re.fullmatch(r"[0-9a-f]{64}", str(effective_sha256)) is None
        or replacement.get("scope")
        != "HUMAN_AUTHORIZED_OVERNIGHT_LEARNING_PIPELINE_REPAIR_PAPER_ONLY"
    ):
        raise TrustedRuntimeError("r16 replacement row differs")
    candidate = root.joinpath(*PurePosixPath(key[2]).parts)
    downstream = successor_replacements.get(key)
    current_effective_length = int(effective_length)
    current_effective_sha256 = str(effective_sha256)
    if downstream is not None:
        if (
            downstream.get("prior_length_bytes") != effective_length
            or downstream.get("prior_sha256") != effective_sha256
            or isinstance(downstream.get("effective_length_bytes"), bool)
            or not isinstance(downstream.get("effective_length_bytes"), int)
            or re.fullmatch(r"[0-9a-f]{64}", str(downstream.get("effective_sha256")))
            is None
        ):
            raise TrustedRuntimeError("r17 replacement does not descend from r16")
        current_effective_length = cast(int, downstream["effective_length_bytes"])
        current_effective_sha256 = str(downstream["effective_sha256"])
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(root)
        body = candidate.read_bytes()
    except (OSError, ValueError) as exc:
        raise TrustedRuntimeError("r16 replacement file is unavailable") from exc
    if (
        resolved != candidate
        or candidate.is_symlink()
        or not candidate.is_file()
        or len(body) != current_effective_length
        or not secrets.compare_digest(
            hashlib.sha256(body).hexdigest(), current_effective_sha256
        )
    ):
        raise TrustedRuntimeError("r16 replacement file integrity differs")

    r15_successor_replacements = dict(successor_replacements)
    for successor_key, successor_row in successor_replacements.items():
        if successor_key != key:
            r15_successor_replacements[successor_key] = successor_row
    if downstream is None:
        r15_successor_replacements[key] = replacement
    else:
        r15_successor_replacements[key] = {
            **downstream,
            "prior_length_bytes": replacement["prior_length_bytes"],
            "prior_sha256": replacement["prior_sha256"],
        }
    previous = _load_r15_source_binding_amendment(
        repository_root=root,
        successor_replacements=r15_successor_replacements,
        successor_framework_bindings={
            "alpaca_bot/brain_operator.py": framework_row,
            **{
                key: value
                for key, value in downstream_framework_bindings.items()
                if key != "alpaca_bot/brain_operator.py"
            },
        },
        successor_companion_bindings=successor_companion_bindings,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R15_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R15_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    ancestor = previous.replacements.get(key)
    if ancestor is None:
        raise TrustedRuntimeError("r16 replacement ancestor is unavailable")
    merged[key] = {
        **replacement,
        "prior_length_bytes": ancestor["prior_length_bytes"],
        "prior_sha256": ancestor["prior_sha256"],
    }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r17_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]],
    successor_companion_bindings: Mapping[str, Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify the immutable lineage through r17 beneath r18."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R17_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("r17 source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("r17 source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "r17 source-binding amendment is invalid JSON"
        ) from exc
    expected_keys = {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "historical_catchup_and_market_transport_repair_contract",
        "companion_bindings",
        "replacements",
        "validated_paper_execution",
        "verification_scope",
        "private_material",
        "integrity",
    }
    if not isinstance(document, Mapping) or set(document) != expected_keys:
        raise TrustedRuntimeError("r17 source-binding amendment schema is invalid")

    integrity = document.get("integrity")
    parents = document.get("immutable_parents")
    predecessor = document.get("immutable_predecessor")
    authority = document.get("authority")
    contract = document.get("historical_catchup_and_market_transport_repair_contract")
    companions = document.get("companion_bindings")
    replacements = document.get("replacements")
    validated_execution = document.get("validated_paper_execution")
    verification_scope = document.get("verification_scope")
    private = document.get("private_material")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parents, Mapping)
        or not isinstance(predecessor, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(contract, Mapping)
        or not isinstance(companions, list)
        or not isinstance(replacements, list)
        or not isinstance(validated_execution, Mapping)
        or not isinstance(verification_scope, Mapping)
        or not isinstance(private, Mapping)
    ):
        raise TrustedRuntimeError("r17 source-binding amendment structure is invalid")

    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    predecessor_path = root.joinpath(
        *PurePosixPath(R16_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("r17 sealed predecessor is unavailable") from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    expected_authority = {
        "paper_endpoint": PAPER_HOST,
        "paper_only": True,
        "live_money_execution": LIVE_MONEY_AUTHORITY,
        "no_trade_fallback": "NO_TRADE",
        "strategy_parameters_changed": False,
        "risk_policy_changed": False,
        "execution_authority_expanded": False,
        "production_symbol_universe_changed": False,
        "runtime_git_authority": "NONE",
        "runtime_source_authority": "NONE",
        "source_auto_apply": False,
    }
    expected_contract = {
        "repair_scope": "HISTORICAL_CATCHUP_AND_MARKET_TRANSPORT_ONLY",
        "terminal_exclusion_identity": ("EXACT_SESSION_DATE_SYMBOL_CAPTURE_CONTRACT"),
        "terminal_exclusion_storage": "CANONICAL_APPEND_ONLY",
        "deterministic_normalization_or_data_quality_failure_terminal": True,
        "terminal_data_quality_reasons": [
            "CLOSE_BOUNDARY",
            "FIXTURE_SIZE",
            "QUOTES_INCOMPLETE",
            "NORMALIZATION_BOUNDS",
        ],
        "transient_reasons": ["PROVIDER", "DEADLINE", "PAGINATION"],
        "partial_date_excluded_from_complete_evidence": True,
        "terminal_exclusions_skipped_by_future_catchup": True,
        "next_compatible_one_hole_date_may_be_selected": True,
        "transient_provider_timeout_or_failed_safe_retryable": True,
        "maximum_provider_calls_per_run": 1,
        "decimal_scale_only_duplicate_is_semantically_equal": True,
        "first_observed_provider_record_preserved": True,
        "timestamp_symbol_feed_or_ohlcv_difference_remains_conflict": True,
        "status_monitor_inherits_canonical_fail_closed_brain_projection": True,
        "data_quality_homogeneity_holdout_promotion_gates_changed": False,
        "broker_construction_changed": False,
        "order_submission_changed": False,
        "strategy_logic_changed": False,
        "risk_logic_changed": False,
        "production_universe_changed": False,
    }
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "scope": "canonical_json_excluding_top_level_integrity",
            "content_sha256": claimed,
            "content_address": f"sha256:{claimed}",
        }
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v17"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260812-r17"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_FIX"
        or document.get("approval_timestamp_utc") != "2026-08-12T14:16:31Z"
        or document.get("reason")
        != "Seal the narrow paper-only historical catch-up terminal-exclusion and Decimal-scale market-transport duplicate repairs authorized by the human instruction to fix the failed overnight learning path."
        or dict(predecessor)
        != {
            "path": R16_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R16_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R16_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
        or predecessor_path.is_symlink()
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_R16_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_R16_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or dict(strategy_parent)
        != {
            "path": "artifacts/research/strategy_specification_v1_manifest.json",
            "manifest_byte_sha256": PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
            "specification_sha256": PINNED_STRATEGY_V1_SPECIFICATION_SHA256,
        }
        or not isinstance(runtime_parent, Mapping)
        or dict(runtime_parent)
        != {
            "path": PRODUCTION_RUNTIME_V9_MANIFEST,
            "manifest_byte_sha256": PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
            "content_sha256": PINNED_RUNTIME_V9_CONTENT_SHA256,
        }
        or dict(authority) != expected_authority
        or dict(contract) != expected_contract
        or dict(verification_scope)
        != {
            "scope": "SOURCE_BINDING_AND_REQUIRED_ORCHESTRATOR_REGRESSION",
            "implementation_tests_authored": True,
            "orchestrator_verification_required": True,
            "paper_execution_revalidated": False,
            "offline_network_free": True,
        }
        or dict(validated_execution)
        != {
            "run_id": PRESERVED_PAPER_VALIDATION_RUN_ID,
            "status": "PAPER_EXECUTION_PATH_VALIDATED",
            "artifact_bundle_sha256": PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256,
            "flat": True,
            "broker_positions": 0,
            "broker_open_orders": 0,
            "unresolved_intents": 0,
            "unowned_objects_modified": 0,
            "evidence_origin": "INHERITED_FROM_IMMUTABLE_PREDECESSOR_CHAIN",
        }
        or dict(private)
        != {
            "credential_values_included": False,
            "private_files_read_or_hashed": False,
            "excluded_paths": [".env", "x application.txt", "runtime/"],
        }
    ):
        raise TrustedRuntimeError(
            "r17 source-binding amendment integrity did not verify"
        )

    expected_companion_priors = {
        "alpaca_bot/automated_research.py": (
            118_768,
            "a9dc09a27a39812be27ce8106c8ae85058edbc78a192d316b7f4bc6a18361920",
        ),
        "alpaca_bot/evolution/real_data.py": (
            51_357,
            "78eb791aec6c3753722e3f1efaefcb209f103973e7ebce2d3473cf77119b8613",
        ),
        "alpaca_bot/session_market_stream.py": (
            66_037,
            "aa9af2563f261d82d11f1e1f69fc238509eb270ea7566a09daab57fa9d4ff370",
        ),
        "alpaca_bot/status_monitor.py": (
            42_377,
            "7c4509f0777b41dd274d42e88aa26070ac6e79ccfad85f14436f1a398d1a2a59",
        ),
    }
    if len(companions) != len(expected_companion_priors):
        raise TrustedRuntimeError("r17 companion binding count is invalid")
    observed_companions: dict[str, Mapping[str, object]] = {}
    for row in companions:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "prior_length_bytes",
            "prior_sha256",
            "effective_length_bytes",
            "effective_sha256",
            "scope",
        }:
            raise TrustedRuntimeError("r17 companion binding is invalid")
        relative = str(row.get("path"))
        effective_length = row.get("effective_length_bytes")
        effective_sha256 = str(row.get("effective_sha256"))
        if (
            relative in observed_companions
            or relative not in expected_companion_priors
            or (row.get("prior_length_bytes"), row.get("prior_sha256"))
            != expected_companion_priors.get(relative)
            or isinstance(effective_length, bool)
            or not isinstance(effective_length, int)
            or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", effective_sha256) is None
            or (
                effective_length == row.get("prior_length_bytes")
                and secrets.compare_digest(
                    effective_sha256, str(row.get("prior_sha256"))
                )
            )
            or row.get("scope") != "HUMAN_AUTHORIZED_FIX_COMPANION"
        ):
            raise TrustedRuntimeError("r17 companion binding differs")
        candidate = root.joinpath(*PurePosixPath(relative).parts)
        downstream_companion = successor_companion_bindings.get(relative)
        current_effective_length = int(effective_length)
        current_effective_sha256 = effective_sha256
        if downstream_companion is not None:
            if (
                downstream_companion.get("prior_length_bytes") != effective_length
                or downstream_companion.get("prior_sha256") != effective_sha256
                or isinstance(downstream_companion.get("effective_length_bytes"), bool)
                or not isinstance(
                    downstream_companion.get("effective_length_bytes"), int
                )
                or re.fullmatch(
                    r"[0-9a-f]{64}",
                    str(downstream_companion.get("effective_sha256")),
                )
                is None
            ):
                raise TrustedRuntimeError(
                    "successor companion does not descend from r17"
                )
            current_effective_length = cast(
                int, downstream_companion["effective_length_bytes"]
            )
            current_effective_sha256 = str(downstream_companion["effective_sha256"])
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError("r17 companion file is unavailable") from exc
        if (
            resolved != candidate
            or candidate.is_symlink()
            or not candidate.is_file()
            or len(body) != current_effective_length
            or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), current_effective_sha256
            )
        ):
            raise TrustedRuntimeError("r17 companion file integrity differs")
        if downstream_companion is None:
            observed_companions[relative] = row
        else:
            observed_companions[relative] = {
                **downstream_companion,
                "prior_length_bytes": row["prior_length_bytes"],
                "prior_sha256": row["prior_sha256"],
            }
    if tuple(observed_companions) != tuple(expected_companion_priors):
        raise TrustedRuntimeError("r17 companion binding order is invalid")

    if len(replacements) != 1:
        raise TrustedRuntimeError("r17 replacement count is invalid")
    replacement = replacements[0]
    if not isinstance(replacement, Mapping) or set(replacement) != {
        "parent_manifest",
        "binding_group",
        "path",
        "prior_length_bytes",
        "prior_sha256",
        "effective_length_bytes",
        "effective_sha256",
        "scope",
    }:
        raise TrustedRuntimeError("r17 replacement row is invalid")
    key = (
        str(replacement.get("parent_manifest")),
        str(replacement.get("binding_group")),
        str(replacement.get("path")),
    )
    effective_length = replacement.get("effective_length_bytes")
    effective_sha256 = str(replacement.get("effective_sha256"))
    if (
        key != SOURCE_BINDING_AMENDMENT_R17_REPLACEMENTS[0]
        or replacement.get("prior_length_bytes") != 408_581
        or replacement.get("prior_sha256")
        != "616f16f8958c5aa40ab80f2babb1a3787bee936ae13c677b9ce5ebeb8a728972"
        or isinstance(effective_length, bool)
        or not isinstance(effective_length, int)
        or not 1 <= effective_length <= MAX_STRATEGY_BOUND_FILE_BYTES
        or re.fullmatch(r"[0-9a-f]{64}", effective_sha256) is None
        or replacement.get("scope") != "HUMAN_AUTHORIZED_FIX_PAPER_ONLY"
    ):
        raise TrustedRuntimeError("r17 replacement row differs")
    candidate = root.joinpath(*PurePosixPath(key[2]).parts)
    downstream = successor_replacements.get(key)
    current_effective_length = int(effective_length)
    current_effective_sha256 = effective_sha256
    if downstream is not None:
        if (
            downstream.get("prior_length_bytes") != effective_length
            or downstream.get("prior_sha256") != effective_sha256
            or isinstance(downstream.get("effective_length_bytes"), bool)
            or not isinstance(downstream.get("effective_length_bytes"), int)
            or re.fullmatch(r"[0-9a-f]{64}", str(downstream.get("effective_sha256")))
            is None
        ):
            raise TrustedRuntimeError("r18 replacement does not descend from r17")
        current_effective_length = cast(int, downstream["effective_length_bytes"])
        current_effective_sha256 = str(downstream["effective_sha256"])
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(root)
        body = candidate.read_bytes()
    except (OSError, ValueError) as exc:
        raise TrustedRuntimeError("r17 replacement file is unavailable") from exc
    if (
        resolved != candidate
        or candidate.is_symlink()
        or not candidate.is_file()
        or len(body) != current_effective_length
        or not secrets.compare_digest(
            hashlib.sha256(body).hexdigest(), current_effective_sha256
        )
    ):
        raise TrustedRuntimeError("r17 replacement file integrity differs")

    r16_successor_replacements = dict(successor_replacements)
    if downstream is None:
        r16_successor_replacements[key] = replacement
    else:
        r16_successor_replacements[key] = {
            **downstream,
            "prior_length_bytes": replacement["prior_length_bytes"],
            "prior_sha256": replacement["prior_sha256"],
        }
    predecessor_successors = dict(r16_successor_replacements)
    for downstream_key, downstream_row in successor_replacements.items():
        if downstream_key != key:
            predecessor_successors[downstream_key] = downstream_row
    previous = _load_r16_source_binding_amendment(
        repository_root=root,
        successor_replacements=predecessor_successors,
        successor_companion_bindings=observed_companions,
        successor_framework_bindings=successor_framework_bindings,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R16_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R16_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    ancestor = previous.replacements.get(key)
    if ancestor is None:
        raise TrustedRuntimeError("r17 replacement ancestor is unavailable")
    merged[key] = {
        **replacement,
        "prior_length_bytes": ancestor["prior_length_bytes"],
        "prior_sha256": ancestor["prior_sha256"],
    }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r18_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_companion_bindings: Mapping[str, Mapping[str, object]],
    successor_new_source_bindings: Mapping[str, Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify immutable r18 beneath a narrowly authorized successor."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R18_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("r18 source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("r18 source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "r18 source-binding amendment is invalid JSON"
        ) from exc
    expected_keys = {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "evidence_first_roadmap_contract",
        "phase8_stage2_framework_successor_bindings",
        "companion_bindings",
        "new_source_bindings",
        "frozen_hypothesis",
        "replacements",
        "validated_paper_execution",
        "verification_scope",
        "private_material",
        "integrity",
    }
    if not isinstance(document, Mapping) or set(document) != expected_keys:
        raise TrustedRuntimeError("r18 source-binding amendment schema is invalid")
    integrity = document.get("integrity")
    predecessor = document.get("immutable_predecessor")
    parents = document.get("immutable_parents")
    authority = document.get("authority")
    contract = document.get("evidence_first_roadmap_contract")
    framework_bindings = document.get("phase8_stage2_framework_successor_bindings")
    companions = document.get("companion_bindings")
    new_sources = document.get("new_source_bindings")
    hypothesis = document.get("frozen_hypothesis")
    replacements = document.get("replacements")
    validated = document.get("validated_paper_execution")
    verification = document.get("verification_scope")
    private = document.get("private_material")
    if not all(
        isinstance(value, Mapping)
        for value in (
            integrity,
            predecessor,
            parents,
            authority,
            contract,
            hypothesis,
            validated,
            verification,
            private,
        )
    ) or not all(
        isinstance(value, list)
        for value in (framework_bindings, companions, new_sources, replacements)
    ):
        raise TrustedRuntimeError("r18 source-binding amendment structure is invalid")
    assert isinstance(integrity, Mapping)
    assert isinstance(predecessor, Mapping)
    assert isinstance(parents, Mapping)
    assert isinstance(authority, Mapping)
    assert isinstance(contract, Mapping)
    assert isinstance(hypothesis, Mapping)
    assert isinstance(validated, Mapping)
    assert isinstance(verification, Mapping)
    assert isinstance(private, Mapping)
    assert isinstance(framework_bindings, list)
    assert isinstance(companions, list)
    assert isinstance(new_sources, list)
    assert isinstance(replacements, list)

    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    predecessor_path = root.joinpath(
        *PurePosixPath(R17_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("r18 sealed predecessor is unavailable") from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    expected_authority = {
        "paper_endpoint": PAPER_HOST,
        "paper_only": True,
        "live_money_execution": LIVE_MONEY_AUTHORITY,
        "no_trade_fallback": "NO_TRADE",
        "strategy_parameters_changed": False,
        "risk_policy_changed": False,
        "execution_authority_expanded": False,
        "production_symbol_universe_changed": False,
        "runtime_git_authority": "NONE",
        "runtime_source_authority": "NONE",
        "source_auto_apply": False,
        "shadow_task_activation": "AFTER_FIVE_SESSION_ETF_PROOF_ONLY",
    }
    expected_contract = {
        "target": "TEN_X_TRUSTWORTHY_EVIDENCE_CAPACITY",
        "etf_runtime_repair": "SANITIZED_FAIL_CLOSED_TIMESTAMP_BOUNDARY",
        "separate_ledgers": [
            "CAUSAL_IEX",
            "DELAYED_SIP",
            "PAPER_OPERATIONS",
            "LIFETIME_GLOBAL_RESEARCH_TRIALS",
        ],
        "new_strategy_id": "EOD_LIQUID_CATALYST_SWING_V1",
        "new_strategy_authority": "SHADOW_ONLY",
        "minimum_denominator_rows_per_planned_session": 40,
        "dsr_confidence_minimum": "0.95",
        "pbo_maximum": "0.20",
        "feature_ablation_required": True,
        "five_etf_sessions_required_before_task_activation": True,
        "research_due": "OFFICIAL_CLOSE_PLUS_20_MINUTES",
        "delayed_sip_minimum_age_minutes": 15,
        "paper_fills_are_alpha_labels": False,
        "broker_construction_changed": False,
        "order_submission_changed": False,
        "live_or_risk_authority_added": False,
    }
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "scope": "canonical_json_excluding_top_level_integrity",
            "content_sha256": claimed,
            "content_address": f"sha256:{claimed}",
        }
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v18"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260813-r18"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_EVIDENCE_FIRST_10X_ROADMAP"
        or document.get("approval_timestamp_utc") != "2026-08-13T16:02:34Z"
        or document.get("reason")
        != "Seal the evidence-first paper-only timestamp diagnostics, separate immutable ledgers, statistical advancement gates, and EOD liquid catalyst swing shadow research lane explicitly authorized by the user."
        or dict(predecessor)
        != {
            "path": R17_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R17_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R17_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
        or predecessor_path.is_symlink()
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_R17_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_R17_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or dict(strategy_parent)
        != {
            "path": "artifacts/research/strategy_specification_v1_manifest.json",
            "manifest_byte_sha256": PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
            "specification_sha256": PINNED_STRATEGY_V1_SPECIFICATION_SHA256,
        }
        or not isinstance(runtime_parent, Mapping)
        or dict(runtime_parent)
        != {
            "path": PRODUCTION_RUNTIME_V9_MANIFEST,
            "manifest_byte_sha256": PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
            "content_sha256": PINNED_RUNTIME_V9_CONTENT_SHA256,
        }
        or dict(authority) != expected_authority
        or dict(contract) != expected_contract
        or dict(validated)
        != {
            "run_id": PRESERVED_PAPER_VALIDATION_RUN_ID,
            "status": "PAPER_EXECUTION_PATH_VALIDATED",
            "artifact_bundle_sha256": PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256,
            "flat": True,
            "broker_positions": 0,
            "broker_open_orders": 0,
            "unresolved_intents": 0,
            "unowned_objects_modified": 0,
            "evidence_origin": "INHERITED_FROM_IMMUTABLE_PREDECESSOR_CHAIN",
        }
        or dict(verification)
        != {
            "scope": "SOURCE_BINDING_AND_FULL_OFFLINE_RELEASE_BATTERY",
            "implementation_tests_authored": True,
            "orchestrator_verification_required": True,
            "paper_execution_revalidated": False,
            "offline_network_free": True,
        }
        or dict(private)
        != {
            "credential_values_included": False,
            "private_files_read_or_hashed": False,
            "raw_provider_payloads_included": False,
            "excluded_paths": [".env", "x application.txt", "runtime/"],
        }
    ):
        raise TrustedRuntimeError(
            "r18 source-binding amendment integrity did not verify"
        )

    def verify_file(
        relative: str, expected_length: object, expected_sha256: object, label: str
    ) -> None:
        if (
            isinstance(expected_length, bool)
            or not isinstance(expected_length, int)
            or not 1 <= expected_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(expected_sha256)) is None
        ):
            raise TrustedRuntimeError(f"r18 {label} identity is invalid")
        candidate = root.joinpath(*PurePosixPath(relative).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(f"r18 {label} is unavailable") from exc
        if (
            resolved != candidate
            or candidate.is_symlink()
            or not candidate.is_file()
            or len(body) != expected_length
            or not secrets.compare_digest(
                hashlib.sha256(body).hexdigest(), str(expected_sha256)
            )
        ):
            raise TrustedRuntimeError(f"r18 {label} integrity differs")

    if len(framework_bindings) != 1:
        raise TrustedRuntimeError("r18 framework successor count is invalid")
    framework = framework_bindings[0]
    if (
        not isinstance(framework, Mapping)
        or set(framework)
        != {
            "path",
            "length_bytes",
            "sha256",
            "prior_length_bytes",
            "prior_sha256",
            "scope",
        }
        or dict(framework)
        != {
            "path": "alpaca_bot/evolution/scheduled.py",
            "length_bytes": framework.get("length_bytes"),
            "sha256": framework.get("sha256"),
            "prior_length_bytes": 41_712,
            "prior_sha256": "f3c0fd00e25844b82db2981b3050b60e6aa7b106d960335e2841971676e74f6d",
            "scope": "HUMAN_AUTHORIZED_EVIDENCE_FIRST_FRAMEWORK_SUCCESSOR",
        }
    ):
        raise TrustedRuntimeError("r18 framework successor differs")
    framework_path = "alpaca_bot/evolution/scheduled.py"
    effective_framework: Mapping[str, object] = framework
    downstream_framework = successor_framework_bindings.get(framework_path)
    if downstream_framework is not None:
        if downstream_framework.get("prior_length_bytes") != framework.get(
            "length_bytes"
        ) or downstream_framework.get("prior_sha256") != framework.get("sha256"):
            raise TrustedRuntimeError("framework successor does not descend from r18")
        effective_framework = downstream_framework
    verify_file(
        framework_path,
        effective_framework.get(
            "effective_length_bytes", effective_framework.get("length_bytes")
        ),
        effective_framework.get("effective_sha256", effective_framework.get("sha256")),
        "framework successor",
    )

    expected_companion_priors = {
        "alpaca_bot/evaluation_bundle.py": (
            138_919,
            "d089bca034538d9babd9c283c49930236c3df794f293617e2e5d24b440bb8c21",
        ),
        "alpaca_bot/research_worker.py": (
            18_304,
            "bb26cd437f08978c0f8a2edb266c187615d04c168772a8d72201a5fbe8d2f7db",
        ),
    }
    if len(companions) != len(expected_companion_priors):
        raise TrustedRuntimeError("r18 companion binding count is invalid")
    observed_r18_companions = dict(successor_companion_bindings)
    for row, relative in zip(companions, expected_companion_priors, strict=True):
        if (
            not isinstance(row, Mapping)
            or set(row)
            != {
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "scope",
            }
            or row.get("path") != relative
            or (row.get("prior_length_bytes"), row.get("prior_sha256"))
            != expected_companion_priors[relative]
            or row.get("scope") != ("HUMAN_AUTHORIZED_EVIDENCE_FIRST_COMPANION")
        ):
            raise TrustedRuntimeError("r18 companion binding differs")
        effective_companion: Mapping[str, object] = row
        downstream_companion = successor_companion_bindings.get(relative)
        if downstream_companion is not None:
            if downstream_companion.get("prior_length_bytes") != row.get(
                "effective_length_bytes"
            ) or downstream_companion.get("prior_sha256") != row.get(
                "effective_sha256"
            ):
                raise TrustedRuntimeError(
                    "companion successor does not descend from r18"
                )
            effective_companion = downstream_companion
        verify_file(
            relative,
            effective_companion.get("effective_length_bytes"),
            effective_companion.get("effective_sha256"),
            "companion file",
        )
        observed_r18_companions[relative] = {
            **effective_companion,
            "prior_length_bytes": row["prior_length_bytes"],
            "prior_sha256": row["prior_sha256"],
        }

    expected_new_sources = (
        "alpaca_bot/eod_catalyst_shadow_runner.py",
        "alpaca_bot/eod_catalyst_swing.py",
        "alpaca_bot/evidence_advancement.py",
        "alpaca_bot/evidence_ledgers.py",
        "alpaca_bot/research_statistics.py",
        "alpaca_bot/sec_edgar_evidence.py",
        "alpaca_bot/timestamp_diagnostics.py",
        "ops/research/eod_catalyst_shadow_task_status.ps1",
        "ops/research/install_eod_catalyst_shadow_task.ps1",
        "ops/research/run_eod_catalyst_shadow.ps1",
    )
    if len(new_sources) != len(expected_new_sources):
        raise TrustedRuntimeError("r18 new source binding count is invalid")
    for row, relative in zip(new_sources, expected_new_sources, strict=True):
        if (
            not isinstance(row, Mapping)
            or set(row)
            != {
                "path",
                "length_bytes",
                "sha256",
                "scope",
            }
            or row.get("path") != relative
            or row.get("scope") != ("HUMAN_AUTHORIZED_EVIDENCE_FIRST_NEW_SOURCE")
        ):
            raise TrustedRuntimeError("r18 new source binding differs")
        effective_row = row
        downstream = successor_new_source_bindings.get(relative)
        if downstream is not None:
            if downstream.get("prior_length_bytes") != row.get(
                "length_bytes"
            ) or downstream.get("prior_sha256") != row.get("sha256"):
                raise TrustedRuntimeError(
                    "new source successor does not descend from r18"
                )
            effective_row = downstream
        verify_file(
            relative,
            effective_row.get(
                "effective_length_bytes", effective_row.get("length_bytes")
            ),
            effective_row.get("effective_sha256", effective_row.get("sha256")),
            "new source",
        )

    if dict(hypothesis) != {
        "path": "artifacts/research/eod_liquid_catalyst_swing_v1_hypothesis_20260813.json",
        "length_bytes": 2_438,
        "sha256": "99ee491250f580273875448a665273b4d17b820c57b9c80820770e75356cd572",
        "authority": "FROZEN_SHADOW_HYPOTHESIS_ONLY",
    }:
        raise TrustedRuntimeError("r18 frozen hypothesis binding differs")
    verify_file(
        str(hypothesis["path"]),
        hypothesis["length_bytes"],
        hypothesis["sha256"],
        "frozen hypothesis",
    )

    expected_priors = {
        ("strategy_v1", "source_bindings", "alpaca_bot/autonomous_session.py"): (
            199_869,
            "08481ed22fe91f00b4ebfc1845c5d9874e132ed8c12721bc0d889bd6248d3cd6",
        ),
        (
            "strategy_v1",
            "test_and_fixture_bindings",
            "tests/test_autonomous_session.py",
        ): (
            93_009,
            "dc1ca1d0f5ddeabad829ebdc66fba6406ad22b068c41338e3d15153b05b54e02",
        ),
        ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py"): (
            428_839,
            "6ee4208898d9e6f16052aa593fd44b0760f1918f34a8d8cdf4dac8bf92119361",
        ),
        (
            "runtime_v9",
            "file_bindings",
            "alpaca_bot/production_session_engine.py",
        ): (
            12_012,
            "a59a4f590467b142977a418e3ddb6155a563e0e6a55ae3212a167ba2d408e3ed",
        ),
    }
    if len(replacements) != len(SOURCE_BINDING_AMENDMENT_R18_REPLACEMENTS):
        raise TrustedRuntimeError("r18 replacement count is invalid")
    observed: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row, expected_key in zip(
        replacements, SOURCE_BINDING_AMENDMENT_R18_REPLACEMENTS, strict=True
    ):
        if not isinstance(row, Mapping) or set(row) != {
            "parent_manifest",
            "binding_group",
            "path",
            "prior_length_bytes",
            "prior_sha256",
            "effective_length_bytes",
            "effective_sha256",
            "scope",
        }:
            raise TrustedRuntimeError("r18 replacement row is invalid")
        key = (
            str(row.get("parent_manifest")),
            str(row.get("binding_group")),
            str(row.get("path")),
        )
        if (
            key != expected_key
            or (row.get("prior_length_bytes"), row.get("prior_sha256"))
            != expected_priors[key]
            or row.get("scope") != ("HUMAN_AUTHORIZED_EVIDENCE_FIRST_PAPER_ONLY")
        ):
            raise TrustedRuntimeError("r18 replacement row differs")
        downstream = successor_replacements.get(key)
        current_length = row.get("effective_length_bytes")
        current_sha256 = row.get("effective_sha256")
        if downstream is not None:
            if (
                downstream.get("prior_length_bytes") != current_length
                or downstream.get("prior_sha256") != current_sha256
            ):
                raise TrustedRuntimeError(
                    "successor replacement does not descend from r18"
                )
            current_length = downstream.get("effective_length_bytes")
            current_sha256 = downstream.get("effective_sha256")
        verify_file(key[2], current_length, current_sha256, "replacement file")
        observed[key] = row

    predecessor_replacements = dict(observed)
    for key, downstream in successor_replacements.items():
        r18_row = observed.get(key)
        if r18_row is not None:
            predecessor_replacements[key] = {
                **downstream,
                "prior_length_bytes": r18_row["prior_length_bytes"],
                "prior_sha256": r18_row["prior_sha256"],
            }
        else:
            predecessor_replacements[key] = downstream
    predecessor_framework_bindings: dict[str, Mapping[str, object]] = {}
    for successor_path, successor_row in successor_framework_bindings.items():
        predecessor_framework_bindings[successor_path] = {
            "path": successor_path,
            "prior_length_bytes": successor_row.get("prior_length_bytes"),
            "prior_sha256": successor_row.get("prior_sha256"),
            "length_bytes": successor_row.get(
                "effective_length_bytes", successor_row.get("length_bytes")
            ),
            "sha256": successor_row.get(
                "effective_sha256", successor_row.get("sha256")
            ),
            "scope": successor_row.get("scope"),
        }
    predecessor_framework_bindings[framework_path] = {
        "path": framework_path,
        "prior_length_bytes": framework["prior_length_bytes"],
        "prior_sha256": framework["prior_sha256"],
        "length_bytes": effective_framework.get(
            "effective_length_bytes", effective_framework.get("length_bytes")
        ),
        "sha256": effective_framework.get(
            "effective_sha256", effective_framework.get("sha256")
        ),
        "scope": effective_framework.get("scope"),
    }
    cli_key = ("strategy_v1", "source_bindings", "alpaca_bot/cli.py")
    cli_successor = successor_replacements.get(cli_key)
    if cli_successor is not None:
        predecessor_framework_bindings["alpaca_bot/cli.py"] = {
            "path": "alpaca_bot/cli.py",
            "prior_length_bytes": cli_successor["prior_length_bytes"],
            "prior_sha256": cli_successor["prior_sha256"],
            "length_bytes": cli_successor["effective_length_bytes"],
            "sha256": cli_successor["effective_sha256"],
            "scope": cli_successor["scope"],
        }
    previous = _load_r17_source_binding_amendment(
        repository_root=root,
        successor_replacements=predecessor_replacements,
        successor_framework_bindings=predecessor_framework_bindings,
        successor_companion_bindings=observed_r18_companions,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R17_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R17_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, row in observed.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            raise TrustedRuntimeError("r18 replacement ancestor is unavailable")
        merged[key] = {
            **row,
            "prior_length_bytes": ancestor["prior_length_bytes"],
            "prior_sha256": ancestor["prior_sha256"],
        }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r19_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_companion_bindings: Mapping[str, Mapping[str, object]],
    successor_new_source_bindings: Mapping[str, Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify immutable r19 beneath its narrowly authorized r20 successor."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R19_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("r19 source-binding amendment is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("r19 source-binding amendment size is invalid")
    if not secrets.compare_digest(
        hashlib.sha256(raw).hexdigest(),
        PINNED_R19_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    ):
        raise TrustedRuntimeError("r19 source-binding amendment bytes changed")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "r19 source-binding amendment is invalid JSON"
        ) from exc
    expected_keys = {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "overnight_runtime_repair_contract",
        "companion_bindings",
        "replacements",
        "validated_paper_execution",
        "verification_scope",
        "private_material",
        "integrity",
    }
    if not isinstance(document, Mapping) or set(document) != expected_keys:
        raise TrustedRuntimeError("r19 source-binding amendment schema is invalid")
    mappings = (
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "overnight_runtime_repair_contract",
        "validated_paper_execution",
        "verification_scope",
        "private_material",
        "integrity",
    )
    if not all(isinstance(document.get(key), Mapping) for key in mappings) or not all(
        isinstance(document.get(key), list)
        for key in ("companion_bindings", "replacements")
    ):
        raise TrustedRuntimeError("r19 source-binding amendment structure is invalid")
    predecessor = cast(Mapping[str, object], document["immutable_predecessor"])
    parents = cast(Mapping[str, object], document["immutable_parents"])
    authority = cast(Mapping[str, object], document["authority"])
    contract = cast(Mapping[str, object], document["overnight_runtime_repair_contract"])
    validated = cast(Mapping[str, object], document["validated_paper_execution"])
    verification = cast(Mapping[str, object], document["verification_scope"])
    private = cast(Mapping[str, object], document["private_material"])
    integrity = cast(Mapping[str, object], document["integrity"])
    companions = cast(list[object], document["companion_bindings"])
    replacements = cast(list[object], document["replacements"])
    claimed = str(integrity.get("content_sha256", ""))
    canonical = json.dumps(
        {key: value for key, value in document.items() if key != "integrity"},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    if not secrets.compare_digest(
        claimed, PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ) or not secrets.compare_digest(
        hashlib.sha256(canonical).hexdigest(),
        PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    ):
        raise TrustedRuntimeError("r19 source-binding amendment content changed")
    predecessor_path = root.joinpath(
        *PurePosixPath(R18_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("r19 sealed predecessor is unavailable") from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    expected_authority = {
        "paper_endpoint": PAPER_HOST,
        "paper_only": True,
        "live_money_execution": LIVE_MONEY_AUTHORITY,
        "no_trade_fallback": "NO_TRADE",
        "strategy_parameters_changed": False,
        "risk_policy_changed": False,
        "execution_authority_expanded": False,
        "production_symbol_universe_changed": False,
        "runtime_git_authority": "NONE",
        "runtime_source_authority": "NONE",
        "source_auto_apply": False,
        "shadow_task_activation": "AFTER_FIVE_SESSION_ETF_PROOF_ONLY",
    }
    expected_contract = {
        "repair_scope": "NIGHTLY_REPORT_BOUND_AND_AFTER_HOURS_STATUS_ONLY",
        "failure_mechanism": "OPTIONAL_LADDER_REPORT_UNBOUNDED_EVIDENCE_SCAN",
        "maximum_session_evidence_artifacts": 10_000,
        "maximum_discovery_entries": 20_000,
        "maximum_artifact_bytes": 1_048_576,
        "maximum_total_bytes": 67_108_864,
        "report_failure_can_replace_nightly_verdict": False,
        "status_projection_source": "READ_ONLY_SQLITE_LEASE_AND_JOB",
        "status_reader_migrates_or_writes_scheduler_database": False,
        "after_hours_states": [
            "ACTIVE",
            "COMPLETED",
            "DUE",
            "MISSED",
            "STALLED",
            "FAILED",
        ],
        "nightly_start_grace_seconds": 300,
        "daytime_session_failure_remains_distinct": True,
        "broker_construction_changed": False,
        "order_submission_changed": False,
        "strategy_logic_changed": False,
        "risk_logic_changed": False,
        "production_universe_changed": False,
    }
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "scope": "canonical_json_excluding_top_level_integrity",
            "content_sha256": claimed,
            "content_address": f"sha256:{claimed}",
        }
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v19"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260813-r19"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_NIGHTLY_RUNTIME_REPAIR"
        or document.get("approval_timestamp_utc") != "2026-08-14T00:02:18Z"
        or document.get("reason")
        != "Seal the bounded report-only evidence scan and truthful read-only after-hours Nightly status repair authorized by the user's instruction to fix the stalled 18:00 autonomous work."
        or dict(predecessor)
        != {
            "path": R18_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R18_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R18_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
        or predecessor_path.is_symlink()
        or hashlib.sha256(predecessor_raw).hexdigest()
        != PINNED_R18_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_R18_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or dict(strategy_parent)
        != {
            "path": "artifacts/research/strategy_specification_v1_manifest.json",
            "manifest_byte_sha256": PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
            "specification_sha256": PINNED_STRATEGY_V1_SPECIFICATION_SHA256,
        }
        or not isinstance(runtime_parent, Mapping)
        or dict(runtime_parent)
        != {
            "path": PRODUCTION_RUNTIME_V9_MANIFEST,
            "manifest_byte_sha256": PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
            "content_sha256": PINNED_RUNTIME_V9_CONTENT_SHA256,
        }
        or dict(authority) != expected_authority
        or dict(contract) != expected_contract
        or dict(validated)
        != {
            "run_id": PRESERVED_PAPER_VALIDATION_RUN_ID,
            "status": "PAPER_EXECUTION_PATH_VALIDATED",
            "artifact_bundle_sha256": PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256,
            "flat": True,
            "broker_positions": 0,
            "broker_open_orders": 0,
            "unresolved_intents": 0,
            "unowned_objects_modified": 0,
            "evidence_origin": "INHERITED_FROM_IMMUTABLE_PREDECESSOR_CHAIN",
        }
        or dict(verification)
        != {
            "scope": "SOURCE_BINDING_AND_FULL_OFFLINE_RELEASE_BATTERY",
            "implementation_tests_authored": True,
            "orchestrator_verification_required": True,
            "paper_execution_revalidated": False,
            "offline_network_free": True,
        }
        or dict(private)
        != {
            "credential_values_included": False,
            "private_files_read_or_hashed": False,
            "raw_provider_payloads_included": False,
            "excluded_paths": [".env", "x application.txt", "runtime/"],
        }
    ):
        raise TrustedRuntimeError(
            "r19 source-binding amendment integrity did not verify"
        )

    def verify_current(row: Mapping[str, object], label: str) -> None:
        relative = str(row.get("path"))
        length = row.get("effective_length_bytes")
        digest = str(row.get("effective_sha256"))
        if (
            isinstance(length, bool)
            or not isinstance(length, int)
            or not 1 <= length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", digest) is None
        ):
            raise TrustedRuntimeError(f"r19 {label} identity is invalid")
        candidate = root.joinpath(*PurePosixPath(relative).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(f"r19 {label} is unavailable") from exc
        if (
            resolved != candidate
            or candidate.is_symlink()
            or not candidate.is_file()
            or len(body) != length
            or not secrets.compare_digest(hashlib.sha256(body).hexdigest(), digest)
        ):
            raise TrustedRuntimeError(f"r19 {label} integrity differs")

    expected_companions = {
        binding[0]: binding[1:] for binding in PINNED_R19_COMPANION_BINDINGS
    }
    if len(companions) != len(expected_companions):
        raise TrustedRuntimeError("r19 companion binding count is invalid")
    observed_companions: dict[str, Mapping[str, object]] = {}
    for row, relative in zip(companions, expected_companions, strict=True):
        if (
            not isinstance(row, Mapping)
            or set(row)
            != {
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "scope",
            }
            or row.get("path") != relative
            or (
                row.get("prior_length_bytes"),
                row.get("prior_sha256"),
                row.get("effective_length_bytes"),
                row.get("effective_sha256"),
                row.get("scope"),
            )
            != expected_companions[relative]
        ):
            raise TrustedRuntimeError("r19 companion binding differs")
        effective_row = row
        downstream = successor_companion_bindings.get(relative)
        if downstream is not None:
            if downstream.get("prior_length_bytes") != row.get(
                "effective_length_bytes"
            ) or downstream.get("prior_sha256") != row.get("effective_sha256"):
                raise TrustedRuntimeError("r20 companion does not descend from r19")
            effective_row = downstream
        verify_current(effective_row, "companion file")
        observed_companions[relative] = row

    key = ("runtime_v9", "file_bindings", "alpaca_bot/autonomy_runtime.py")
    if len(replacements) != 1 or not isinstance(replacements[0], Mapping):
        raise TrustedRuntimeError("r19 replacement count is invalid")
    replacement = cast(Mapping[str, object], replacements[0])
    if (
        set(replacement)
        != {
            "parent_manifest",
            "binding_group",
            "path",
            "prior_length_bytes",
            "prior_sha256",
            "effective_length_bytes",
            "effective_sha256",
            "scope",
        }
        or (
            replacement.get("parent_manifest"),
            replacement.get("binding_group"),
            replacement.get("path"),
            replacement.get("prior_length_bytes"),
            replacement.get("prior_sha256"),
            replacement.get("effective_length_bytes"),
            replacement.get("effective_sha256"),
            replacement.get("scope"),
        )
        != PINNED_R19_REPLACEMENT_BINDING
    ):
        raise TrustedRuntimeError("r19 replacement row differs")
    successor_replacement = successor_replacements.get(key)
    if successor_replacement is None:
        raise TrustedRuntimeError("r20 autonomy replacement is unavailable")
    if successor_replacement.get("prior_length_bytes") != replacement.get(
        "effective_length_bytes"
    ) or successor_replacement.get("prior_sha256") != replacement.get(
        "effective_sha256"
    ):
        raise TrustedRuntimeError("r20 replacement does not descend from r19")
    verify_current(successor_replacement, "replacement file")
    predecessor_successors = dict(successor_replacements)
    predecessor_successors[key] = {
        **successor_replacement,
        "prior_length_bytes": replacement["prior_length_bytes"],
        "prior_sha256": replacement["prior_sha256"],
    }
    status_relative = "alpaca_bot/status_monitor.py"
    r19_status = observed_companions[status_relative]
    downstream_status = successor_companion_bindings.get(status_relative)
    predecessor_status = r19_status
    if downstream_status is not None:
        predecessor_status = {
            **downstream_status,
            "prior_length_bytes": r19_status["prior_length_bytes"],
            "prior_sha256": r19_status["prior_sha256"],
        }
    threaded_companions = dict(successor_companion_bindings)
    threaded_companions[status_relative] = predecessor_status
    previous = _load_r18_source_binding_amendment(
        repository_root=root,
        successor_replacements=predecessor_successors,
        successor_companion_bindings=threaded_companions,
        successor_new_source_bindings=successor_new_source_bindings,
        successor_framework_bindings=successor_framework_bindings,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R18_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R18_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    ancestor = previous.replacements.get(key)
    if ancestor is None:
        raise TrustedRuntimeError("r19 replacement ancestor is unavailable")
    merged[key] = {
        **replacement,
        "prior_length_bytes": ancestor["prior_length_bytes"],
        "prior_sha256": ancestor["prior_sha256"],
    }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _load_r20_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_companion_bindings: Mapping[str, Mapping[str, object]],
    successor_new_source_bindings: Mapping[str, Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify immutable r20 beneath its narrowly authorized r21 successor."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(R20_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("r20 source-binding amendment is unavailable")
    raw = path.read_bytes()
    if len(raw) != 5_514 or not secrets.compare_digest(
        hashlib.sha256(raw).hexdigest(),
        PINNED_R20_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    ):
        raise TrustedRuntimeError("r20 source-binding amendment size is invalid")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "r20 source-binding amendment is invalid JSON"
        ) from exc
    expected_keys = {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "source_binding_hardening_contract",
        "companion_bindings",
        "replacements",
        "validated_paper_execution",
        "verification_scope",
        "private_material",
        "integrity",
    }
    if not isinstance(document, Mapping) or set(document) != expected_keys:
        raise TrustedRuntimeError("r20 source-binding amendment schema is invalid")
    mappings = (
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "source_binding_hardening_contract",
        "validated_paper_execution",
        "verification_scope",
        "private_material",
        "integrity",
    )
    if not all(isinstance(document.get(key), Mapping) for key in mappings) or not all(
        isinstance(document.get(key), list)
        for key in ("companion_bindings", "replacements")
    ):
        raise TrustedRuntimeError("r20 source-binding amendment structure is invalid")
    predecessor = cast(Mapping[str, object], document["immutable_predecessor"])
    parents = cast(Mapping[str, object], document["immutable_parents"])
    authority = cast(Mapping[str, object], document["authority"])
    contract = cast(Mapping[str, object], document["source_binding_hardening_contract"])
    validated = cast(Mapping[str, object], document["validated_paper_execution"])
    verification = cast(Mapping[str, object], document["verification_scope"])
    private = cast(Mapping[str, object], document["private_material"])
    integrity = cast(Mapping[str, object], document["integrity"])
    companions = cast(list[object], document["companion_bindings"])
    replacements = cast(list[object], document["replacements"])
    claimed = str(integrity.get("content_sha256", ""))
    canonical = json.dumps(
        {key: value for key, value in document.items() if key != "integrity"},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    predecessor_path = root.joinpath(
        *PurePosixPath(R19_SOURCE_BINDING_AMENDMENT_MANIFEST).parts
    )
    try:
        predecessor_raw = predecessor_path.read_bytes()
        predecessor_document = json.loads(predecessor_raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("r20 sealed predecessor is unavailable") from exc
    predecessor_integrity = (
        predecessor_document.get("integrity")
        if isinstance(predecessor_document, Mapping)
        else None
    )
    strategy_parent = parents.get("strategy_v1")
    runtime_parent = parents.get("runtime_v9")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or not secrets.compare_digest(
            claimed, PINNED_R20_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        )
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or dict(integrity)
        != {
            "algorithm": "sha256",
            "scope": "canonical_json_excluding_top_level_integrity",
            "content_sha256": claimed,
            "content_address": f"sha256:{claimed}",
        }
        or document.get("schema_version")
        != "strategy-v1-runtime-v9-source-amendment-v20"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260813-r20"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_SOURCE_BINDING_HARDENING"
        or re.fullmatch(
            r"2026-08-14T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or document.get("reason")
        != "Add an immutable successor that externally pins the final r19 manifest and rejects coordinated r19 manifest, companion, or replacement resealing."
        or dict(predecessor)
        != {
            "path": R19_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R19_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
        or predecessor_path.is_symlink()
        or not secrets.compare_digest(
            hashlib.sha256(predecessor_raw).hexdigest(),
            PINNED_R19_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        )
        or not isinstance(predecessor_integrity, Mapping)
        or predecessor_integrity.get("content_sha256")
        != PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
        or not isinstance(strategy_parent, Mapping)
        or dict(strategy_parent)
        != {
            "path": "artifacts/research/strategy_specification_v1_manifest.json",
            "manifest_byte_sha256": PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
            "specification_sha256": PINNED_STRATEGY_V1_SPECIFICATION_SHA256,
        }
        or not isinstance(runtime_parent, Mapping)
        or dict(runtime_parent)
        != {
            "path": PRODUCTION_RUNTIME_V9_MANIFEST,
            "manifest_byte_sha256": PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
            "content_sha256": PINNED_RUNTIME_V9_CONTENT_SHA256,
        }
        or dict(authority)
        != {
            "paper_endpoint": PAPER_HOST,
            "paper_only": True,
            "live_money_execution": LIVE_MONEY_AUTHORITY,
            "no_trade_fallback": "NO_TRADE",
            "strategy_parameters_changed": False,
            "risk_policy_changed": False,
            "execution_authority_expanded": False,
            "production_symbol_universe_changed": False,
            "runtime_git_authority": "NONE",
            "runtime_source_authority": "NONE",
            "source_auto_apply": False,
            "shadow_task_activation": "AFTER_FIVE_SESSION_ETF_PROOF_ONLY",
        }
        or dict(contract)
        != {
            "repair_scope": "R19_IMMUTABLE_SUCCESSOR_SOURCE_BINDING",
            "r19_manifest_byte_identity_pinned": True,
            "r19_manifest_content_identity_pinned": True,
            "r19_companion_effective_rows_pinned": True,
            "r19_replacement_effective_rows_pinned": True,
            "coordinated_r19_reseal_rejected": True,
            "paper_only_authority_unchanged": True,
            "broker_construction_changed": False,
            "order_submission_changed": False,
            "strategy_logic_changed": False,
            "risk_logic_changed": False,
            "production_universe_changed": False,
        }
        or dict(validated)
        != {
            "run_id": PRESERVED_PAPER_VALIDATION_RUN_ID,
            "status": "PAPER_EXECUTION_PATH_VALIDATED",
            "artifact_bundle_sha256": PINNED_PRESERVED_VALIDATION_ARTIFACT_BUNDLE_SHA256,
            "flat": True,
            "broker_positions": 0,
            "broker_open_orders": 0,
            "unresolved_intents": 0,
            "unowned_objects_modified": 0,
            "evidence_origin": "INHERITED_FROM_IMMUTABLE_PREDECESSOR_CHAIN",
        }
        or dict(verification)
        != {
            "scope": "SOURCE_BINDING_AND_FULL_OFFLINE_RELEASE_BATTERY",
            "implementation_tests_authored": True,
            "orchestrator_verification_required": True,
            "paper_execution_revalidated": False,
            "offline_network_free": True,
        }
        or dict(private)
        != {
            "credential_values_included": False,
            "private_files_read_or_hashed": False,
            "raw_provider_payloads_included": False,
            "excluded_paths": [".env", "x application.txt", "runtime/"],
        }
    ):
        raise TrustedRuntimeError(
            "r20 source-binding amendment integrity did not verify"
        )

    def verify_current(row: Mapping[str, object], label: str) -> None:
        relative = str(row.get("path"))
        length = row.get("effective_length_bytes")
        digest = str(row.get("effective_sha256"))
        if (
            isinstance(length, bool)
            or not isinstance(length, int)
            or not 1 <= length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", digest) is None
        ):
            raise TrustedRuntimeError(f"r20 {label} identity is invalid")
        candidate = root.joinpath(*PurePosixPath(relative).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(f"r20 {label} is unavailable") from exc
        if (
            resolved != candidate
            or candidate.is_symlink()
            or not candidate.is_file()
            or len(body) != length
            or not secrets.compare_digest(hashlib.sha256(body).hexdigest(), digest)
        ):
            raise TrustedRuntimeError(f"r20 {label} integrity differs")

    expected_companions = {
        binding[0]: binding[1:] for binding in PINNED_R20_COMPANION_BINDINGS
    }
    if len(companions) != len(expected_companions):
        raise TrustedRuntimeError("r20 companion binding count is invalid")
    observed_companions: dict[str, Mapping[str, object]] = {}
    for row, relative in zip(companions, expected_companions, strict=True):
        if (
            not isinstance(row, Mapping)
            or set(row)
            != {
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "scope",
            }
            or row.get("path") != relative
            or (
                row.get("prior_length_bytes"),
                row.get("prior_sha256"),
                row.get("effective_length_bytes"),
                row.get("effective_sha256"),
                row.get("scope"),
            )
            != expected_companions[relative]
        ):
            raise TrustedRuntimeError("r20 companion binding differs")
        effective_row = row
        downstream = successor_companion_bindings.get(relative)
        if downstream is not None:
            if downstream.get("prior_length_bytes") != row.get(
                "effective_length_bytes"
            ) or downstream.get("prior_sha256") != row.get("effective_sha256"):
                raise TrustedRuntimeError("r21 companion does not descend from r20")
            effective_row = downstream
        verify_current(effective_row, "companion file")
        observed_companions[relative] = {
            **effective_row,
            "prior_length_bytes": row["prior_length_bytes"],
            "prior_sha256": row["prior_sha256"],
        }

    if len(replacements) != len(PINNED_R20_REPLACEMENT_PRIORS):
        raise TrustedRuntimeError("r20 replacement count is invalid")
    r20_replacements: dict[tuple[str, str, str], Mapping[str, object]] = {}
    external_effective_bindings = {
        (binding[0], binding[1], binding[2]): (binding[3], binding[4])
        for binding in PINNED_R20_EXTERNAL_REPLACEMENT_EFFECTIVE_BINDINGS
    }
    for replacement, expected in zip(
        replacements, PINNED_R20_REPLACEMENT_PRIORS, strict=True
    ):
        if not isinstance(replacement, Mapping):
            raise TrustedRuntimeError("r20 replacement row is invalid")
        key = (
            str(replacement.get("parent_manifest")),
            str(replacement.get("binding_group")),
            str(replacement.get("path")),
        )
        if (
            set(replacement)
            != {
                "parent_manifest",
                "binding_group",
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "scope",
            }
            or (
                *key,
                replacement.get("prior_length_bytes"),
                replacement.get("prior_sha256"),
                replacement.get("scope"),
            )
            != expected
            or key in r20_replacements
        ):
            raise TrustedRuntimeError("r20 replacement row differs")
        pinned_effective = external_effective_bindings.get(key)
        if (
            pinned_effective is not None
            and (
                replacement.get("effective_length_bytes"),
                replacement.get("effective_sha256"),
            )
            != pinned_effective
        ):
            raise TrustedRuntimeError("r20 replacement effective row differs")
        effective_row = replacement
        downstream = successor_replacements.get(key)
        if downstream is not None:
            if downstream.get("prior_length_bytes") != replacement.get(
                "effective_length_bytes"
            ) or downstream.get("prior_sha256") != replacement.get("effective_sha256"):
                raise TrustedRuntimeError("r21 replacement does not descend from r20")
            effective_row = downstream
        verify_current(effective_row, "replacement file")
        r20_replacements[key] = {
            **effective_row,
            "prior_length_bytes": replacement["prior_length_bytes"],
            "prior_sha256": replacement["prior_sha256"],
        }
    predecessor_replacements = dict(successor_replacements)
    predecessor_replacements.update(r20_replacements)
    threaded_companions = dict(successor_companion_bindings)
    threaded_companions.update(observed_companions)
    previous = _load_r19_source_binding_amendment(
        repository_root=root,
        successor_replacements=predecessor_replacements,
        successor_companion_bindings=threaded_companions,
        successor_new_source_bindings=successor_new_source_bindings,
        successor_framework_bindings=successor_framework_bindings,
    )
    if (
        previous.path != predecessor_path
        or previous.manifest_byte_sha256
        != PINNED_R19_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError(
            "source-binding amendment predecessor chain did not verify"
        )
    merged = dict(previous.replacements)
    for key, replacement in r20_replacements.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            raise TrustedRuntimeError("r20 replacement ancestor is unavailable")
        merged[key] = {
            **replacement,
            "prior_length_bytes": ancestor["prior_length_bytes"],
            "prior_sha256": ancestor["prior_sha256"],
        }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("source-binding amendment merged order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=path,
    )


def _read_sealed_public_file(
    repository_root: Path,
    relative: str,
    *,
    maximum_bytes: int,
    label: str,
) -> bytes:
    """Read one regular repository file twice without importing bound code."""

    relative_path = PurePosixPath(relative)
    if (
        not relative
        or len(relative) > 240
        or relative_path.is_absolute()
        or relative_path.as_posix() != relative
        or any(part in {"", ".", ".."} for part in relative_path.parts)
        or re.fullmatch(r"[A-Za-z0-9_.\-/]+", relative) is None
    ):
        raise TrustedRuntimeError(f"{label} path is invalid")
    root = Path(repository_root).resolve()
    candidate = root.joinpath(*relative_path.parts)
    try:
        resolved = candidate.resolve(strict=True)
        resolved.relative_to(root)
        if resolved != candidate or candidate.is_symlink() or not candidate.is_file():
            raise TrustedRuntimeError(f"{label} is unavailable or unsafe")
        size = candidate.stat().st_size
        if isinstance(size, bool) or not 1 <= size <= maximum_bytes:
            raise TrustedRuntimeError(f"{label} size is invalid")
        first = candidate.read_bytes()
        second = candidate.read_bytes()
    except (OSError, ValueError) as exc:
        raise TrustedRuntimeError(f"{label} is unavailable or unsafe") from exc
    if len(first) != size or first != second:
        raise TrustedRuntimeError(f"{label} changed while it was read")
    return first


def _parse_sealed_json(raw: bytes, label: str) -> Mapping[str, object]:
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(f"{label} is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError(f"{label} root is invalid")
    return cast(Mapping[str, object], document)


def _verify_canonical_integrity(
    document: Mapping[str, object],
    *,
    expected_content_sha256: str | None,
    label: str,
) -> str:
    integrity = document.get("integrity")
    if not isinstance(integrity, Mapping):
        raise TrustedRuntimeError(f"{label} integrity is unavailable")
    claimed = integrity.get("content_sha256")
    if not isinstance(claimed, str) or re.fullmatch(r"[0-9a-f]{64}", claimed) is None:
        raise TrustedRuntimeError(f"{label} content identity is invalid")
    canonical = json.dumps(
        {key: value for key, value in document.items() if key != "integrity"},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    if (
        (expected_content_sha256 is not None and claimed != expected_content_sha256)
        or not secrets.compare_digest(hashlib.sha256(canonical).hexdigest(), claimed)
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
    ):
        raise TrustedRuntimeError(f"{label} content integrity differs")
    return claimed


def _verify_current_bound_file(
    repository_root: Path,
    *,
    relative: str,
    expected_length: object,
    expected_sha256: object,
    label: str,
) -> None:
    if (
        isinstance(expected_length, bool)
        or not isinstance(expected_length, int)
        or not 1 <= expected_length <= MAX_STRATEGY_BOUND_FILE_BYTES
        or not isinstance(expected_sha256, str)
        or re.fullmatch(r"[0-9a-f]{64}", expected_sha256) is None
    ):
        raise TrustedRuntimeError(f"{label} identity is invalid")
    raw = _read_sealed_public_file(
        repository_root,
        relative,
        maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
        label=label,
    )
    if len(raw) != expected_length or not secrets.compare_digest(
        hashlib.sha256(raw).hexdigest(), expected_sha256
    ):
        raise TrustedRuntimeError(f"{label} integrity differs")


def _load_paper_execution_authority_dependency(
    *, repository_root: Path
) -> Mapping[str, object]:
    """Verify paper-only execution authority as pure repository evidence."""

    raw = _read_sealed_public_file(
        repository_root,
        PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="paper execution authority r1",
    )
    if len(raw) != 7_681 or not secrets.compare_digest(
        hashlib.sha256(raw).hexdigest(),
        PINNED_PAPER_EXECUTION_AUTHORITY_BYTE_SHA256,
    ):
        raise TrustedRuntimeError("paper execution authority r1 bytes changed")
    document = _parse_sealed_json(raw, "paper execution authority r1")
    expected_keys = {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "git_root",
        "authority",
        "historical_validation_reference",
        "dynamic_static_guard_dependency",
        "source_bindings",
        "verification_companion_bindings",
        "verification_scope",
        "private_material",
        "integrity",
    }
    if set(document) != expected_keys:
        raise TrustedRuntimeError("paper execution authority r1 schema differs")
    claimed = _verify_canonical_integrity(
        document,
        expected_content_sha256=PINNED_PAPER_EXECUTION_AUTHORITY_CONTENT_SHA256,
        label="paper execution authority r1",
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "paper-execution-authority-source-binding-v1"
        or document.get("manifest_id")
        != "paper-execution-authority-source-binding-20260814-r1"
        or document.get("status") != "SEALED_CURRENT_SOURCE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PAPER_EXECUTION_SOURCE_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("git_root")
        != {
            "branch": "main",
            "baseline_commit": "d232c63dc418313b60f4d15d0a805c220bd96d46",
            "baseline_tree": "6f984eff31d73fd6b221dce6d962c562f237991e",
            "revision_identity": (
                "BASELINE_GIT_TREE_PLUS_EXACT_EFFECTIVE_SOURCE_HASHES"
            ),
        }
        or document.get("authority")
        != {
            "paper_endpoint": PAPER_HOST,
            "paper_only": True,
            "bounded_paper_execution": "EXISTING_AUTHORITY_ONLY",
            "live_money_execution": LIVE_MONEY_AUTHORITY,
            "no_trade_fallback": "NO_TRADE",
            "long_only": True,
            "leverage_allowed": False,
            "account_wide_cancellation_allowed": False,
            "account_wide_liquidation_allowed": False,
            "strategy_parameters_changed": False,
            "risk_policy_changed": False,
            "execution_authority_expanded": False,
            "production_symbol_universe_changed": False,
            "runtime_git_authority": "NONE",
            "runtime_source_authority": "NONE",
            "current_session_readiness_claimed": False,
            "current_flatness_claimed": False,
            "order_instruction": "NONE",
        }
        or document.get("verification_scope")
        != {
            "offline_network_free": True,
            "credential_reads": 0,
            "broker_clients_created": 0,
            "order_mutations": 0,
            "current_source_hashes_attested": True,
            "paper_execution_revalidated": False,
            "strategy_edge_claimed": False,
        }
        or document.get("private_material")
        != {
            "credential_values_included": False,
            "private_files_read_or_hashed": False,
            "raw_provider_payloads_included": False,
            "excluded_paths": [".env", "x application.txt", "runtime/"],
        }
    ):
        raise TrustedRuntimeError("paper execution authority r1 policy differs")

    historical = document.get("historical_validation_reference")
    if not isinstance(historical, Mapping) or dict(historical) != {
        "path": "artifacts/baselines/paper_execution_validated_20260723.json",
        "length_bytes": 1_897,
        "manifest_byte_sha256": (
            "9d0b4b691ead1d8acb9bf990c506d0fb50238c25e3c6c32e7b3170d6ae448fce"
        ),
        "historical_only": True,
        "current_source_attestation": False,
        "current_paper_readiness_claimed": False,
        "current_flatness_claimed": False,
        "grants_execution_authority": False,
    }:
        raise TrustedRuntimeError("paper historical reference differs")
    historical_raw = _read_sealed_public_file(
        repository_root,
        str(historical["path"]),
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="historical paper validation",
    )
    if len(historical_raw) != 1_897 or hashlib.sha256(historical_raw).hexdigest() != (
        "9d0b4b691ead1d8acb9bf990c506d0fb50238c25e3c6c32e7b3170d6ae448fce"
    ):
        raise TrustedRuntimeError("historical paper validation bytes changed")

    rows = document.get("source_bindings")
    if not isinstance(rows, list) or len(rows) != len(
        PINNED_PAPER_EXECUTION_SOURCE_BINDINGS
    ):
        raise TrustedRuntimeError("paper execution source set differs")
    normalized_rows: list[dict[str, object]] = []
    for row, expected in zip(rows, PINNED_PAPER_EXECUTION_SOURCE_BINDINGS, strict=True):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("paper execution source row is invalid")
        path, length, digest, role = expected
        if (
            set(row)
            != {
                "path",
                "baseline_length_bytes",
                "baseline_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "authority_role",
                "scope",
            }
            or (
                row.get("path"),
                row.get("effective_length_bytes"),
                row.get("effective_sha256"),
                row.get("authority_role"),
            )
            != expected
            or row.get("scope") != "EXISTING_BOUNDED_PAPER_EXECUTION_SOURCE_ONLY"
            or isinstance(row.get("baseline_length_bytes"), bool)
            or not isinstance(row.get("baseline_length_bytes"), int)
            or not 1
            <= cast(int, row["baseline_length_bytes"])
            <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(row.get("baseline_sha256"))) is None
        ):
            raise TrustedRuntimeError("paper execution source row differs")
        _verify_current_bound_file(
            repository_root,
            relative=path,
            expected_length=length,
            expected_sha256=digest,
            label="paper execution source",
        )
        normalized_rows.append(
            {
                "path": path,
                "effective_length_bytes": length,
                "effective_sha256": digest,
                "authority_role": role,
                "scope": "EXISTING_BOUNDED_PAPER_EXECUTION_SOURCE_ONLY",
            }
        )

    companion_rows = document.get("verification_companion_bindings")
    if not isinstance(companion_rows, list) or len(companion_rows) != len(
        PINNED_PAPER_EXECUTION_VERIFICATION_BINDINGS
    ):
        raise TrustedRuntimeError("paper execution verification set differs")
    for row, expected in zip(
        companion_rows, PINNED_PAPER_EXECUTION_VERIFICATION_BINDINGS, strict=True
    ):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("paper execution verification row is invalid")
        path, length, digest, role = expected
        if (
            set(row)
            != {
                "path",
                "baseline_length_bytes",
                "baseline_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "verification_role",
                "evidence_scope",
            }
            or (
                row.get("path"),
                row.get("effective_length_bytes"),
                row.get("effective_sha256"),
                row.get("verification_role"),
            )
            != expected
            or row.get("evidence_scope") != "MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY"
            or isinstance(row.get("baseline_length_bytes"), bool)
            or not isinstance(row.get("baseline_length_bytes"), int)
            or re.fullmatch(r"[0-9a-f]{64}", str(row.get("baseline_sha256"))) is None
        ):
            raise TrustedRuntimeError("paper execution verification row differs")
        _verify_current_bound_file(
            repository_root,
            relative=path,
            expected_length=length,
            expected_sha256=digest,
            label="paper execution verification companion",
        )

    guard = document.get("dynamic_static_guard_dependency")
    expected_guard = {
        "artifact_path": DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST,
        "artifact_manifest_byte_sha256": PINNED_DYNAMIC_CAPTURE_R7_BYTE_SHA256,
        "artifact_content_sha256": PINNED_DYNAMIC_CAPTURE_R7_CONTENT_SHA256,
        "static_guard_binding": {
            "path": "alpaca_bot/static_guard.py",
            "effective_length_bytes": 21_721,
            "effective_sha256": (
                "c6aa992ced6b0f2c8ef3b4a5dd537c54766c804bc82dca6b5bdda3b73fa6dbe5"
            ),
            "authority_role": "STATIC_SUBMIT_CALLSITE_GUARD",
        },
    }
    if guard != expected_guard:
        raise TrustedRuntimeError("paper dynamic static-guard dependency differs")
    return {
        "path": PAPER_EXECUTION_AUTHORITY_SOURCE_BINDING_MANIFEST,
        "manifest_byte_sha256": PINNED_PAPER_EXECUTION_AUTHORITY_BYTE_SHA256,
        "content_sha256": claimed,
        "schema_version": document["schema_version"],
        "manifest_id": document["manifest_id"],
        "source_bindings": normalized_rows,
        "dynamic_static_guard_dependency": expected_guard,
    }


def _load_dynamic_capture_r7_dependency(
    *,
    repository_root: Path,
    successor_replacements: Mapping[str, Mapping[str, object]] | None = None,
) -> Mapping[str, object]:
    """Verify r7 and its external pins without importing the pin module."""

    raw = _read_sealed_public_file(
        repository_root,
        DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="dynamic capture r7",
    )
    if len(raw) != 4_443 or hashlib.sha256(raw).hexdigest() != (
        PINNED_DYNAMIC_CAPTURE_R7_BYTE_SHA256
    ):
        raise TrustedRuntimeError("dynamic capture r7 bytes changed")
    document = _parse_sealed_json(raw, "dynamic capture r7")
    _verify_canonical_integrity(
        document,
        expected_content_sha256=PINNED_DYNAMIC_CAPTURE_R7_CONTENT_SHA256,
        label="dynamic capture r7",
    )
    rows = document.get("replacements")
    if (
        document.get("schema_version")
        != "basic-iex-cohort-cutoff-capture-source-amendment-v7"
        or document.get("manifest_id")
        != "alpaca-adaptive-basic-iex-cohort-cutoff-capture-source-amendment-20260814-r7"
        or document.get("status") != "SEALED_ADDITIVE_SHADOW_INFRASTRUCTURE_ONLY"
        or not isinstance(rows, list)
        or len(rows) != len(PINNED_DYNAMIC_CAPTURE_R7_REPLACEMENTS)
    ):
        raise TrustedRuntimeError("dynamic capture r7 structure differs")
    normalized_rows: list[dict[str, object]] = []
    for row, expected in zip(rows, PINNED_DYNAMIC_CAPTURE_R7_REPLACEMENTS, strict=True):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("dynamic capture r7 row is invalid")
        path, group, prior, length, digest = expected
        if (
            set(row)
            != {
                "path",
                "binding_group",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "scope",
            }
            or (
                row.get("path"),
                row.get("binding_group"),
                row.get("prior_sha256"),
                row.get("effective_length_bytes"),
                row.get("effective_sha256"),
            )
            != expected
            or row.get("scope")
            != "SOURCE_BINDING_ONLY_NO_STRATEGY_RISK_CAPTURE_PARAMETER_OR_AUTHORITY_CHANGE"
        ):
            raise TrustedRuntimeError("dynamic capture r7 row differs")
        effective_length: object = length
        effective_digest: object = digest
        downstream = (successor_replacements or {}).get(path)
        if downstream is not None:
            if (
                downstream.get("prior_length_bytes") != length
                or downstream.get("prior_sha256") != digest
            ):
                raise TrustedRuntimeError(
                    "dynamic capture successor does not descend from r7"
                )
            effective_length = downstream.get("effective_length_bytes")
            effective_digest = downstream.get("effective_sha256")
        _verify_current_bound_file(
            repository_root,
            relative=path,
            expected_length=effective_length,
            expected_sha256=effective_digest,
            label="dynamic capture r7 source",
        )
        normalized_rows.append(
            {
                "path": path,
                "binding_group": group,
                "prior_sha256": prior,
                "effective_length_bytes": length,
                "effective_sha256": digest,
            }
        )
    pins_raw = _read_sealed_public_file(
        repository_root,
        DYNAMIC_CAPTURE_R7_PINS_MODULE,
        maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
        label="dynamic capture r7 external pins",
    )
    if len(pins_raw) != 3_016 or hashlib.sha256(pins_raw).hexdigest() != (
        PINNED_DYNAMIC_CAPTURE_R7_PINS_SHA256
    ):
        raise TrustedRuntimeError("dynamic capture r7 external pins changed")
    return {
        "artifact_path": DYNAMIC_CAPTURE_R7_SOURCE_BINDING_MANIFEST,
        "artifact_manifest_byte_sha256": PINNED_DYNAMIC_CAPTURE_R7_BYTE_SHA256,
        "artifact_content_sha256": PINNED_DYNAMIC_CAPTURE_R7_CONTENT_SHA256,
        "pins_module": {
            "path": DYNAMIC_CAPTURE_R7_PINS_MODULE,
            "length_bytes": 3_016,
            "sha256": PINNED_DYNAMIC_CAPTURE_R7_PINS_SHA256,
        },
        "replacement_pins": normalized_rows,
    }


def _verify_r21_verification_companion_bindings(
    *,
    repository_root: Path,
    rows: object,
    successor_verification_companions: Mapping[str, Mapping[str, object]] | None = None,
) -> None:
    standard_count = len(PINNED_R21_VERIFICATION_COMPANION_BINDINGS)
    expected_count = standard_count + len(
        PINNED_R21_NEW_VERIFICATION_COMPANION_BINDINGS
    )
    if not isinstance(rows, list) or len(rows) != expected_count:
        raise TrustedRuntimeError("r21 verification companion set differs")
    for row, expected in zip(
        rows[:standard_count],
        PINNED_R21_VERIFICATION_COMPANION_BINDINGS,
        strict=True,
    ):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("r21 verification companion row is invalid")
        path, baseline_length, baseline_sha256, length, digest, role = expected
        if (
            set(row)
            != {
                "path",
                "baseline_length_bytes",
                "baseline_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "verification_role",
                "evidence_scope",
            }
            or (
                row.get("path"),
                row.get("baseline_length_bytes"),
                row.get("baseline_sha256"),
                row.get("effective_length_bytes"),
                row.get("effective_sha256"),
                row.get("verification_role"),
            )
            != (
                path,
                baseline_length,
                baseline_sha256,
                length,
                digest,
                role,
            )
            or row.get("evidence_scope")
            != "OFFLINE_MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY"
        ):
            raise TrustedRuntimeError("r21 verification companion row differs")
        downstream = (successor_verification_companions or {}).get(path)
        current_length: object = length
        current_digest: object = digest
        if downstream is not None:
            if (
                downstream.get("prior_length_bytes") != length
                or downstream.get("prior_sha256") != digest
            ):
                raise TrustedRuntimeError(
                    "successor verification companion does not descend from r21"
                )
            current_length = downstream.get("effective_length_bytes")
            current_digest = downstream.get("effective_sha256")
        _verify_current_bound_file(
            repository_root,
            relative=path,
            expected_length=current_length,
            expected_sha256=current_digest,
            label="r21 verification companion",
        )
    for row, expected in zip(
        rows[standard_count:],
        PINNED_R21_NEW_VERIFICATION_COMPANION_BINDINGS,
        strict=True,
    ):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("r21 new verification companion is invalid")
        path, length, digest, role = expected
        if (
            set(row)
            != {
                "path",
                "length_bytes",
                "sha256",
                "verification_role",
                "evidence_scope",
            }
            or (
                row.get("path"),
                row.get("length_bytes"),
                row.get("sha256"),
                row.get("verification_role"),
            )
            != expected
            or row.get("evidence_scope")
            != "NEW_OFFLINE_BUILDER_AND_FAIL_CLOSED_BEHAVIOR_ONLY"
        ):
            raise TrustedRuntimeError("r21 new verification companion differs")
        downstream = (successor_verification_companions or {}).get(path)
        current_length = length
        current_digest = digest
        if downstream is not None:
            if (
                downstream.get("prior_length_bytes") != length
                or downstream.get("prior_sha256") != digest
            ):
                raise TrustedRuntimeError(
                    "successor verification companion does not descend from r21"
                )
            current_length = downstream.get("effective_length_bytes")
            current_digest = downstream.get("effective_sha256")
        _verify_current_bound_file(
            repository_root,
            relative=path,
            expected_length=current_length,
            expected_sha256=current_digest,
            label="r21 new verification companion",
        )


def _load_r21_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_companion_bindings: Mapping[str, Mapping[str, object]],
    successor_new_source_bindings: Mapping[str, Mapping[str, object]],
    successor_verification_companions: Mapping[str, Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]],
    successor_dynamic_replacements: Mapping[str, Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify immutable r21 beneath its narrowly authorized r22 successor."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R21_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r21 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r21 source-binding amendment")
    expected_keys = {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "runtime_repair_contract",
        "paper_execution_authority_dependency",
        "dynamic_capture_r7_dependency",
        "companion_bindings",
        "new_source_successor_bindings",
        "new_source_bindings",
        "verification_companion_bindings",
        "replacements",
        "verification_scope",
        "private_material",
        "integrity",
    }
    if set(document) != expected_keys:
        raise TrustedRuntimeError("r21 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document,
        expected_content_sha256=None,
        label="r21 source-binding amendment",
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v21"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260814-r21"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_SESSION_RUNTIME_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
    ):
        raise TrustedRuntimeError("r21 source-binding amendment identity differs")

    r20_raw = _read_sealed_public_file(
        root,
        R20_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r21 immutable r20 predecessor",
    )
    if len(r20_raw) != 5_514 or hashlib.sha256(r20_raw).hexdigest() != (
        PINNED_R20_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
    ):
        raise TrustedRuntimeError("r21 immutable r20 predecessor bytes changed")
    r20_document = _parse_sealed_json(r20_raw, "r21 immutable r20 predecessor")
    _verify_canonical_integrity(
        r20_document,
        expected_content_sha256=PINNED_R20_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        label="r21 immutable r20 predecessor",
    )
    if (
        document.get("immutable_predecessor")
        != {
            "path": R20_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R20_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R20_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
        or document.get("immutable_parents") != r20_document.get("immutable_parents")
        or document.get("authority") != r20_document.get("authority")
    ):
        raise TrustedRuntimeError("r21 immutable predecessor DAG differs")
    authority = document.get("authority")
    if (
        not isinstance(authority, Mapping)
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("paper_only") is not True
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or authority.get("no_trade_fallback") != "NO_TRADE"
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("runtime_git_authority") != "NONE"
        or authority.get("runtime_source_authority") != "NONE"
    ):
        raise TrustedRuntimeError("r21 paper-only authority differs")
    if document.get("runtime_repair_contract") != {
        "repair_scope": "SESSION_AUTHORITY_TIMESTAMP_STATUS_AND_SOURCE_BINDING",
        "lease_acquisition_generation_required": True,
        "stale_same_owner_lease_proof_rejected": True,
        "expired_signal_rejected_before_quote_request": True,
        "bounded_provider_clock_normalization": True,
        "same_day_terminal_failure_remains_stopped": True,
        "stale_flatness_not_claimed": True,
        "paper_execution_authority_source_bound": True,
        "dynamic_r7_external_pins_source_bound": True,
        "strategy_parameters_changed": False,
        "risk_policy_changed": False,
        "execution_authority_expanded": False,
        "live_money_authority_added": False,
    }:
        raise TrustedRuntimeError("r21 runtime repair contract differs")
    if document.get("verification_scope") != {
        "scope": "SOURCE_BINDING_AND_FULL_OFFLINE_RELEASE_BATTERY",
        "verification_companion_git_root": {
            "branch": "main",
            "baseline_commit": "d232c63dc418313b60f4d15d0a805c220bd96d46",
            "baseline_tree": "6f984eff31d73fd6b221dce6d962c562f237991e",
        },
        "offline_network_free": True,
        "credential_reads": 0,
        "broker_clients_created": 0,
        "order_mutations": 0,
        "paper_execution_revalidated": False,
        "strategy_edge_claimed": False,
        "terminal_head_requires_reviewed_git_commit": True,
    } or document.get("private_material") != {
        "credential_values_included": False,
        "private_files_read_or_hashed": False,
        "raw_provider_payloads_included": False,
        "excluded_paths": [".env", "x application.txt", "runtime/"],
    }:
        raise TrustedRuntimeError("r21 verification policy differs")

    paper_dependency = _load_paper_execution_authority_dependency(repository_root=root)
    dynamic_dependency = _load_dynamic_capture_r7_dependency(
        repository_root=root,
        successor_replacements=successor_dynamic_replacements,
    )
    if document.get("paper_execution_authority_dependency") != paper_dependency:
        raise TrustedRuntimeError("r21 paper authority dependency differs")
    if document.get("dynamic_capture_r7_dependency") != dynamic_dependency:
        raise TrustedRuntimeError("r21 dynamic r7 dependency differs")
    paper_guard = paper_dependency.get("dynamic_static_guard_dependency")
    dynamic_rows = dynamic_dependency.get("replacement_pins")
    if not isinstance(paper_guard, Mapping) or not isinstance(dynamic_rows, list):
        raise TrustedRuntimeError("r21 paper-to-r7 cross-pin is invalid")
    static_rows = [
        row
        for row in dynamic_rows
        if isinstance(row, Mapping) and row.get("path") == "alpaca_bot/static_guard.py"
    ]
    if (
        len(static_rows) != 1
        or paper_guard.get("artifact_path") != dynamic_dependency["artifact_path"]
        or paper_guard.get("artifact_manifest_byte_sha256")
        != dynamic_dependency["artifact_manifest_byte_sha256"]
        or paper_guard.get("artifact_content_sha256")
        != dynamic_dependency["artifact_content_sha256"]
        or not isinstance(paper_guard.get("static_guard_binding"), Mapping)
        or cast(Mapping[str, object], paper_guard["static_guard_binding"]).get(
            "effective_sha256"
        )
        != static_rows[0].get("effective_sha256")
    ):
        raise TrustedRuntimeError("r21 paper-to-r7 cross-pin differs")

    replacements = document.get("replacements")
    if not isinstance(replacements, list) or len(replacements) != len(
        PINNED_R21_REPLACEMENT_BINDINGS
    ):
        raise TrustedRuntimeError("r21 replacement set differs")
    observed_replacements: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row, expected in zip(
        replacements, PINNED_R21_REPLACEMENT_BINDINGS, strict=True
    ):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("r21 replacement row is invalid")
        (
            parent,
            group,
            relative,
            prior_length,
            prior_sha256,
            effective_length,
            effective_sha256,
            scope,
        ) = expected
        if (
            set(row)
            != {
                "parent_manifest",
                "binding_group",
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "scope",
            }
            or (
                row.get("parent_manifest"),
                row.get("binding_group"),
                row.get("path"),
                row.get("prior_length_bytes"),
                row.get("prior_sha256"),
                row.get("scope"),
            )
            != (parent, group, relative, prior_length, prior_sha256, scope)
            or (
                effective_length is not None
                and (
                    row.get("effective_length_bytes"),
                    row.get("effective_sha256"),
                )
                != (effective_length, effective_sha256)
            )
        ):
            raise TrustedRuntimeError("r21 replacement row differs")
        key = (parent, group, relative)
        effective_row: Mapping[str, object] = row
        downstream_replacement = successor_replacements.get(key)
        if downstream_replacement is not None:
            if downstream_replacement.get("prior_length_bytes") != row.get(
                "effective_length_bytes"
            ) or downstream_replacement.get("prior_sha256") != row.get(
                "effective_sha256"
            ):
                raise TrustedRuntimeError("r22 replacement does not descend from r21")
            effective_row = downstream_replacement
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=effective_row.get("effective_length_bytes"),
            expected_sha256=effective_row.get("effective_sha256"),
            label="r21 replacement source",
        )
        observed_replacements[key] = {
            **effective_row,
            "prior_length_bytes": row["prior_length_bytes"],
            "prior_sha256": row["prior_sha256"],
        }

    companions = document.get("companion_bindings")
    if (
        not isinstance(companions, list)
        or len(companions) != 1
        or not isinstance(companions[0], Mapping)
        or set(companions[0])
        != {
            "path",
            "prior_length_bytes",
            "prior_sha256",
            "effective_length_bytes",
            "effective_sha256",
            "scope",
        }
        or tuple(
            companions[0].get(key)
            for key in (
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "scope",
            )
        )
        != PINNED_R21_STATUS_COMPANION_BINDING
    ):
        raise TrustedRuntimeError("r21 status companion differs")
    status_row = cast(Mapping[str, object], companions[0])
    status_path = str(status_row["path"])
    effective_status: Mapping[str, object] = status_row
    downstream_status = successor_companion_bindings.get(status_path)
    if downstream_status is not None:
        if downstream_status.get("prior_length_bytes") != status_row.get(
            "effective_length_bytes"
        ) or downstream_status.get("prior_sha256") != status_row.get(
            "effective_sha256"
        ):
            raise TrustedRuntimeError("r22 companion does not descend from r21")
        effective_status = downstream_status
    _verify_current_bound_file(
        root,
        relative=status_path,
        expected_length=effective_status.get("effective_length_bytes"),
        expected_sha256=effective_status.get("effective_sha256"),
        label="r21 status companion",
    )

    timestamp_rows = document.get("new_source_successor_bindings")
    if (
        not isinstance(timestamp_rows, list)
        or len(timestamp_rows) != 1
        or not isinstance(timestamp_rows[0], Mapping)
        or set(timestamp_rows[0])
        != {
            "ancestor_manifest",
            "ancestor_binding_group",
            "path",
            "prior_length_bytes",
            "prior_sha256",
            "effective_length_bytes",
            "effective_sha256",
            "scope",
        }
        or tuple(
            timestamp_rows[0].get(key)
            for key in (
                "ancestor_manifest",
                "ancestor_binding_group",
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "scope",
            )
        )
        != PINNED_R21_TIMESTAMP_SUCCESSOR_BINDING
    ):
        raise TrustedRuntimeError("r21 timestamp successor differs")
    timestamp_row = cast(Mapping[str, object], timestamp_rows[0])
    timestamp_path = str(timestamp_row["path"])
    effective_timestamp: Mapping[str, object] = timestamp_row
    downstream_timestamp = successor_new_source_bindings.get(timestamp_path)
    if downstream_timestamp is not None:
        if downstream_timestamp.get("prior_length_bytes") != timestamp_row.get(
            "effective_length_bytes"
        ) or downstream_timestamp.get("prior_sha256") != timestamp_row.get(
            "effective_sha256"
        ):
            raise TrustedRuntimeError(
                "r22 timestamp successor does not descend from r21"
            )
        effective_timestamp = downstream_timestamp
    _verify_current_bound_file(
        root,
        relative=timestamp_path,
        expected_length=effective_timestamp.get(
            "effective_length_bytes", effective_timestamp.get("length_bytes")
        ),
        expected_sha256=effective_timestamp.get(
            "effective_sha256", effective_timestamp.get("sha256")
        ),
        label="r21 timestamp successor",
    )
    r18_raw = _read_sealed_public_file(
        root,
        R18_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r21 timestamp r18 ancestor",
    )
    if (
        hashlib.sha256(r18_raw).hexdigest()
        != PINNED_R18_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
    ):
        raise TrustedRuntimeError("r21 timestamp r18 ancestor bytes changed")
    r18_document = _parse_sealed_json(r18_raw, "r21 timestamp r18 ancestor")
    r18_new_sources = r18_document.get("new_source_bindings")
    if not isinstance(r18_new_sources, list) or not any(
        isinstance(row, Mapping)
        and row.get("path") == timestamp_row["path"]
        and row.get("length_bytes") == timestamp_row["prior_length_bytes"]
        and row.get("sha256") == timestamp_row["prior_sha256"]
        for row in r18_new_sources
    ):
        raise TrustedRuntimeError("r21 timestamp does not descend from r18")

    new_sources = document.get("new_source_bindings")
    if not isinstance(new_sources, list) or new_sources != [
        {
            "path": DYNAMIC_CAPTURE_R7_PINS_MODULE,
            "length_bytes": 3_016,
            "sha256": PINNED_DYNAMIC_CAPTURE_R7_PINS_SHA256,
            "scope": "HUMAN_AUTHORIZED_R21_EXTERNAL_DYNAMIC_R7_PINS",
        }
    ]:
        raise TrustedRuntimeError("r21 new source binding differs")

    _verify_r21_verification_companion_bindings(
        repository_root=root,
        rows=document.get("verification_companion_bindings"),
        successor_verification_companions=successor_verification_companions,
    )
    threaded_companions = dict(successor_companion_bindings)
    threaded_companions[status_path] = {
        **effective_status,
        "prior_length_bytes": status_row["prior_length_bytes"],
        "prior_sha256": status_row["prior_sha256"],
    }
    threaded_new_sources = dict(successor_new_source_bindings)
    threaded_new_sources[timestamp_path] = effective_timestamp
    threaded_replacements = dict(successor_replacements)
    threaded_replacements.update(observed_replacements)
    previous = _load_r20_source_binding_amendment(
        repository_root=root,
        successor_replacements=threaded_replacements,
        successor_companion_bindings=threaded_companions,
        successor_new_source_bindings=threaded_new_sources,
        successor_framework_bindings=successor_framework_bindings,
    )
    if (
        previous.path
        != root.joinpath(*PurePosixPath(R20_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
        or previous.manifest_byte_sha256
        != PINNED_R20_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R20_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError("r21 immutable predecessor chain did not verify")
    merged = dict(previous.replacements)
    for key, row in observed_replacements.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            raise TrustedRuntimeError("r21 replacement ancestor is unavailable")
        merged[key] = {
            **row,
            "prior_length_bytes": ancestor["prior_length_bytes"],
            "prior_sha256": ancestor["prior_sha256"],
        }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("r21 merged replacement order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=root.joinpath(*PurePosixPath(R21_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _verify_r22_verification_companion_bindings(
    *,
    repository_root: Path,
    rows: object,
    successor_verification_companions: Mapping[str, Mapping[str, object]],
) -> dict[str, Mapping[str, object]]:
    successor_count = len(PINNED_R22_VERIFICATION_SUCCESSOR_BINDINGS)
    new_count = len(PINNED_R22_NEW_VERIFICATION_COMPANION_BINDINGS)
    if not isinstance(rows, list) or len(rows) != successor_count + new_count:
        raise TrustedRuntimeError("r22 verification companion set differs")
    observed: dict[str, Mapping[str, object]] = {}
    for row, expected in zip(
        rows[:successor_count],
        PINNED_R22_VERIFICATION_SUCCESSOR_BINDINGS,
        strict=True,
    ):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("r22 verification companion row is invalid")
        path, prior_length, prior_sha256, length, digest, role = expected
        if (
            set(row)
            != {
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "verification_role",
                "evidence_scope",
            }
            or (
                row.get("path"),
                row.get("prior_length_bytes"),
                row.get("prior_sha256"),
                row.get("effective_length_bytes"),
                row.get("effective_sha256"),
                row.get("verification_role"),
            )
            != (path, prior_length, prior_sha256, length, digest, role)
            or row.get("evidence_scope")
            != "OFFLINE_MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY"
        ):
            raise TrustedRuntimeError("r22 verification companion row differs")
        effective_row: Mapping[str, object] = row
        downstream = successor_verification_companions.get(path)
        if downstream is not None:
            if (
                downstream.get("prior_length_bytes") != length
                or downstream.get("prior_sha256") != digest
            ):
                raise TrustedRuntimeError(
                    "r23 verification companion does not descend from r22"
                )
            effective_row = downstream
        _verify_current_bound_file(
            repository_root,
            relative=path,
            expected_length=effective_row.get("effective_length_bytes"),
            expected_sha256=effective_row.get("effective_sha256"),
            label="r22 verification companion",
        )
        observed[path] = {
            **effective_row,
            "prior_length_bytes": prior_length,
            "prior_sha256": prior_sha256,
        }
    for row, expected in zip(
        rows[successor_count:],
        PINNED_R22_NEW_VERIFICATION_COMPANION_BINDINGS,
        strict=True,
    ):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("r22 new verification companion is invalid")
        path, length, digest, role = expected
        if (
            set(row)
            != {
                "path",
                "length_bytes",
                "sha256",
                "verification_role",
                "evidence_scope",
            }
            or (
                row.get("path"),
                row.get("length_bytes"),
                row.get("sha256"),
                row.get("verification_role"),
            )
            != expected
            or row.get("evidence_scope")
            != "NEW_OFFLINE_BUILDER_AND_FAIL_CLOSED_BEHAVIOR_ONLY"
        ):
            raise TrustedRuntimeError("r22 new verification companion differs")
        downstream = successor_verification_companions.get(path)
        effective_length: object = length
        effective_digest: object = digest
        effective_row = {
            "path": path,
            "prior_length_bytes": None,
            "prior_sha256": None,
            "effective_length_bytes": length,
            "effective_sha256": digest,
        }
        if downstream is not None:
            if (
                downstream.get("prior_length_bytes") != length
                or downstream.get("prior_sha256") != digest
            ):
                raise TrustedRuntimeError(
                    "r23 new verification companion does not descend from r22"
                )
            effective_length = downstream.get("effective_length_bytes")
            effective_digest = downstream.get("effective_sha256")
            effective_row = {
                **downstream,
                "prior_length_bytes": None,
                "prior_sha256": None,
            }
        _verify_current_bound_file(
            repository_root,
            relative=path,
            expected_length=effective_length,
            expected_sha256=effective_digest,
            label="r22 new verification companion",
        )
        observed[path] = effective_row
    return observed


def _load_r22_source_binding_amendment(
    *,
    repository_root: Path,
    successor_replacements: Mapping[tuple[str, str, str], Mapping[str, object]],
    successor_companion_bindings: Mapping[str, Mapping[str, object]],
    successor_framework_bindings: Mapping[str, Mapping[str, object]],
    successor_dynamic_replacements: Mapping[str, Mapping[str, object]],
    successor_verification_companions: Mapping[str, Mapping[str, object]],
) -> SourceBindingAmendment:
    """Verify immutable r22 beneath its narrowly authorized r23 successor."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R22_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r22 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r22 source-binding amendment")
    expected_keys = {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "learning_cohort_contract",
        "paper_execution_authority_dependency",
        "dynamic_capture_r7_dependency",
        "companion_bindings",
        "verification_companion_bindings",
        "replacements",
        "verification_scope",
        "private_material",
        "integrity",
    }
    if set(document) != expected_keys:
        raise TrustedRuntimeError("r22 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document,
        expected_content_sha256=None,
        label="r22 source-binding amendment",
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v22"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260818-r22"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_LEARNING_COHORT_MINIMUM"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
    ):
        raise TrustedRuntimeError("r22 source-binding amendment identity differs")

    r21_raw = _read_sealed_public_file(
        root,
        R21_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r22 immutable r21 predecessor",
    )
    if len(r21_raw) != 15_291 or hashlib.sha256(r21_raw).hexdigest() != (
        PINNED_R21_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
    ):
        raise TrustedRuntimeError("r22 immutable r21 predecessor bytes changed")
    r21_document = _parse_sealed_json(r21_raw, "r22 immutable r21 predecessor")
    _verify_canonical_integrity(
        r21_document,
        expected_content_sha256=PINNED_R21_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        label="r22 immutable r21 predecessor",
    )
    if (
        document.get("immutable_predecessor")
        != {
            "path": R21_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R21_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R21_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
        or document.get("immutable_parents") != r21_document.get("immutable_parents")
        or document.get("authority") != r21_document.get("authority")
    ):
        raise TrustedRuntimeError("r22 immutable predecessor DAG differs")
    authority = document.get("authority")
    if (
        not isinstance(authority, Mapping)
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("paper_only") is not True
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or authority.get("no_trade_fallback") != "NO_TRADE"
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("runtime_git_authority") != "NONE"
        or authority.get("runtime_source_authority") != "NONE"
    ):
        raise TrustedRuntimeError("r22 paper-only authority differs")
    if document.get("learning_cohort_contract") != {
        "repair_scope": "RESEARCH_CAPTURE_COHORT_MINIMUM_ONLY",
        "fixed_research_universe_unchanged": True,
        "minimum_research_cohort_symbols": 3,
        "max_total_imputed_bars_unchanged": True,
        "missing_symbols_recorded_in_capture_evidence": True,
        "strategy_parameters_changed": False,
        "risk_policy_changed": False,
        "execution_authority_expanded": False,
        "live_money_authority_added": False,
        "broker_construction_changed": False,
        "order_submission_changed": False,
    }:
        raise TrustedRuntimeError("r22 learning cohort contract differs")
    if document.get("verification_scope") != {
        "scope": "SOURCE_BINDING_AND_FULL_OFFLINE_RELEASE_BATTERY",
        "verification_companion_git_root": {
            "branch": "main",
            "baseline_commit": "41e44998de8cfb92bf81cdd92005e369f03aad54",
            "baseline_tree": "e10a8d1a141cd8f98beee545a057ad63629417ca",
        },
        "offline_network_free": True,
        "credential_reads": 0,
        "broker_clients_created": 0,
        "order_mutations": 0,
        "paper_execution_revalidated": False,
        "strategy_edge_claimed": False,
        "terminal_head_requires_reviewed_git_commit": True,
    } or document.get("private_material") != {
        "credential_values_included": False,
        "private_files_read_or_hashed": False,
        "raw_provider_payloads_included": False,
        "excluded_paths": [".env", "x application.txt", "runtime/"],
    }:
        raise TrustedRuntimeError("r22 verification policy differs")

    paper_dependency = _load_paper_execution_authority_dependency(repository_root=root)
    dynamic_dependency = _load_dynamic_capture_r7_dependency(
        repository_root=root,
        successor_replacements=successor_dynamic_replacements,
    )
    if document.get("paper_execution_authority_dependency") != paper_dependency:
        raise TrustedRuntimeError("r22 paper authority dependency differs")
    if document.get("dynamic_capture_r7_dependency") != dynamic_dependency:
        raise TrustedRuntimeError("r22 dynamic r7 dependency differs")

    replacements = document.get("replacements")
    if not isinstance(replacements, list) or len(replacements) != len(
        PINNED_R22_REPLACEMENT_BINDINGS
    ):
        raise TrustedRuntimeError("r22 replacement set differs")
    observed_replacements: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for row, expected in zip(
        replacements, PINNED_R22_REPLACEMENT_BINDINGS, strict=True
    ):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("r22 replacement row is invalid")
        (
            parent,
            group,
            relative,
            prior_length,
            prior_sha256,
            effective_length,
            effective_sha256,
            scope,
        ) = expected
        if (
            set(row)
            != {
                "parent_manifest",
                "binding_group",
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "scope",
            }
            or (
                row.get("parent_manifest"),
                row.get("binding_group"),
                row.get("path"),
                row.get("prior_length_bytes"),
                row.get("prior_sha256"),
                row.get("scope"),
            )
            != (parent, group, relative, prior_length, prior_sha256, scope)
            or (
                effective_length is not None
                and (
                    row.get("effective_length_bytes"),
                    row.get("effective_sha256"),
                )
                != (effective_length, effective_sha256)
            )
        ):
            raise TrustedRuntimeError("r22 replacement row differs")
        key = (parent, group, relative)
        effective_row: Mapping[str, object] = row
        downstream = successor_replacements.get(key)
        if downstream is not None:
            if downstream.get("prior_length_bytes") != row.get(
                "effective_length_bytes"
            ) or downstream.get("prior_sha256") != row.get("effective_sha256"):
                raise TrustedRuntimeError("r23 replacement does not descend from r22")
            effective_row = downstream
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=effective_row.get("effective_length_bytes"),
            expected_sha256=effective_row.get("effective_sha256"),
            label="r22 replacement source",
        )
        observed_replacements[key] = {
            **effective_row,
            "prior_length_bytes": row["prior_length_bytes"],
            "prior_sha256": row["prior_sha256"],
        }

    companions = document.get("companion_bindings")
    if (
        not isinstance(companions, list)
        or len(companions) != 1
        or not isinstance(companions[0], Mapping)
        or set(companions[0])
        != {
            "path",
            "prior_length_bytes",
            "prior_sha256",
            "effective_length_bytes",
            "effective_sha256",
            "scope",
        }
        or tuple(
            companions[0].get(key)
            for key in (
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "scope",
            )
        )
        != PINNED_R22_RESEARCH_COMPANION_BINDING
    ):
        raise TrustedRuntimeError("r22 research companion differs")
    research_row = cast(Mapping[str, object], companions[0])
    research_path = str(research_row["path"])
    effective_research: Mapping[str, object] = research_row
    downstream_research = successor_companion_bindings.get(research_path)
    if downstream_research is not None:
        if downstream_research.get("prior_length_bytes") != research_row.get(
            "effective_length_bytes"
        ) or downstream_research.get("prior_sha256") != research_row.get(
            "effective_sha256"
        ):
            raise TrustedRuntimeError(
                "r23 research companion does not descend from r22"
            )
        effective_research = downstream_research
    _verify_current_bound_file(
        root,
        relative=research_path,
        expected_length=effective_research.get("effective_length_bytes"),
        expected_sha256=effective_research.get("effective_sha256"),
        label="r22 research companion",
    )
    threaded_research = {
        **effective_research,
        "prior_length_bytes": research_row["prior_length_bytes"],
        "prior_sha256": research_row["prior_sha256"],
    }

    successor_verification = _verify_r22_verification_companion_bindings(
        repository_root=root,
        rows=document.get("verification_companion_bindings"),
        successor_verification_companions=successor_verification_companions,
    )
    threaded_replacements = dict(successor_replacements)
    threaded_replacements.update(observed_replacements)
    threaded_companions = dict(successor_companion_bindings)
    threaded_companions[research_path] = threaded_research
    previous = _load_r21_source_binding_amendment(
        repository_root=root,
        successor_replacements=threaded_replacements,
        successor_companion_bindings=threaded_companions,
        successor_new_source_bindings={},
        successor_verification_companions=successor_verification,
        successor_framework_bindings=successor_framework_bindings,
        successor_dynamic_replacements=successor_dynamic_replacements,
    )
    if (
        previous.path
        != root.joinpath(*PurePosixPath(R21_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
        or previous.manifest_byte_sha256
        != PINNED_R21_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R21_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError("r22 immutable predecessor chain did not verify")
    merged = dict(previous.replacements)
    for key, row in observed_replacements.items():
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            raise TrustedRuntimeError("r22 replacement ancestor is unavailable")
        merged[key] = {
            **row,
            "prior_length_bytes": ancestor["prior_length_bytes"],
            "prior_sha256": ancestor["prior_sha256"],
        }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("r22 merged replacement order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=root.joinpath(*PurePosixPath(R22_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_r23_source_binding_amendment(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify additive r23 and its immutable paper-only predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R23_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r23 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r23 source-binding amendment")
    expected_keys = {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "immutable_parents",
        "authority",
        "nightly_learning_repair_contract",
        "paper_execution_authority_dependency",
        "dynamic_capture_r7_dependency",
        "replacements",
        "companion_successor_bindings",
        "phase8_stage2_framework_successor_bindings",
        "dynamic_capture_r7_successor_bindings",
        "direct_source_bindings",
        "documentation_bindings",
        "verification_companion_bindings",
        "verification_scope",
        "private_material",
        "integrity",
    }
    if set(document) != expected_keys:
        raise TrustedRuntimeError("r23 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document,
        expected_content_sha256=None,
        label="r23 source-binding amendment",
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v23"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260819-r23"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_NIGHTLY_LEARNING_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
    ):
        raise TrustedRuntimeError("r23 source-binding amendment identity differs")

    r22_raw = _read_sealed_public_file(
        root,
        R22_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r23 immutable r22 predecessor",
    )
    if len(r22_raw) != 9_762 or not secrets.compare_digest(
        hashlib.sha256(r22_raw).hexdigest(),
        PINNED_R22_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
    ):
        raise TrustedRuntimeError("r23 immutable r22 predecessor bytes changed")
    r22_document = _parse_sealed_json(r22_raw, "r23 immutable r22 predecessor")
    _verify_canonical_integrity(
        r22_document,
        expected_content_sha256=PINNED_R22_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        label="r23 immutable r22 predecessor",
    )
    if (
        document.get("immutable_predecessor")
        != {
            "path": R22_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R22_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R22_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
        or document.get("immutable_parents") != r22_document.get("immutable_parents")
        or document.get("authority") != r22_document.get("authority")
    ):
        raise TrustedRuntimeError("r23 immutable predecessor DAG differs")
    authority = document.get("authority")
    if (
        not isinstance(authority, Mapping)
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("paper_only") is not True
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or authority.get("no_trade_fallback") != "NO_TRADE"
        or authority.get("strategy_parameters_changed") is not False
        or authority.get("risk_policy_changed") is not False
        or authority.get("execution_authority_expanded") is not False
        or authority.get("production_symbol_universe_changed") is not False
        or authority.get("runtime_git_authority") != "NONE"
        or authority.get("runtime_source_authority") != "NONE"
    ):
        raise TrustedRuntimeError("r23 paper-only authority differs")

    expected_contract = {
        "all_invalid_input_rejected": True,
        "broker_construction_changed": False,
        "compatibility_family": {
            "allowed_implementation_sha256s": list(
                PINNED_R23_COMPATIBLE_IMPLEMENTATION_HASHES
            ),
            "availability_contract_hashes_must_match": True,
            "capture_contract_hashes_must_match": True,
            "feature_contract_hashes_must_match": True,
            "future_implementation_hashes_fail_closed": True,
            "membership": "EXACT_ENUMERATED_ALLOWLIST_ONLY",
            "minimum_distinct_session_dates": 10,
            "rationale": (
                "The two implementations differ only in market_data_adapter.py: "
                "commit 5132cd6 added a current-minute bar clamp that is a provable "
                "no-op for already-completed historical sessions."
            ),
        },
        "diagnostics": {
            "bounded_sanitized_stdout_stderr_excerpt": True,
            "credential_bearing_arguments_included": False,
            "environment_values_included": False,
            "exit_code_persisted": True,
            "provider_payloads_included": False,
            "secret_values_included": False,
        },
        "execution_authority_expanded": False,
        "fixed_research_universe_unchanged": True,
        "fixture_accounting": {
            "eligible_fixture_count": 63,
            "explicit_rejection_count": 6,
            "labeled_fixture_count": 28,
            "no_candidate_fixture_count": 29,
            "partition_sum_required": 63,
        },
        "fixture_manifest_signed_input_order_preserved": True,
        "genuinely_imputed_outcome_never_labeled": True,
        "historical_bar_origin_admission": {
            "accepted_origin": "verified_observed_and_imputed",
            "bounded_imputed_no_provider_bars_permitted": True,
            "imputed_only_bar_sets_rejected": True,
            "reconstructed_bars_never_relabelled_observed": True,
            "unknown_bar_origins_rejected": True,
            "verified_observed_provider_bars_required": True,
        },
        "live_money_authority_added": False,
        "max_total_imputed_bars_unchanged": True,
        "minimum_research_cohort_symbols": 3,
        "missing_symbols_recorded_in_capture_evidence": True,
        "non_labelable_fixture_quarantined_with_immutable_reason_codes": True,
        "order_submission_changed": False,
        "paper_fills_are_alpha_labels": False,
        "repair_scope": "NIGHTLY_REAL_FIXTURE_LEARNING_AND_DIAGNOSTICS",
        "risk_policy_changed": False,
        "strategy_parameters_changed": False,
        "temporal_immaturity_rejected": True,
        "time_exit_uses_later_source_bound_maturity_witness": True,
        "two_symbol_cohort_rejected": True,
    }
    if document.get("nightly_learning_repair_contract") != expected_contract:
        raise TrustedRuntimeError("r23 nightly learning repair contract differs")
    if document.get("verification_scope") != {
        "scope": "SOURCE_BINDING_AND_FULL_OFFLINE_RELEASE_BATTERY",
        "verification_companion_git_root": {
            "branch": "main",
            "baseline_commit": "14b0f35958b47e711092f5b6141b87527ac34995",
            "baseline_tree": "91ef2f16690a0e46ae5b8ec6a5995dcb585d57d2",
        },
        "offline_network_free": True,
        "credential_reads": 0,
        "broker_clients_created": 0,
        "order_mutations": 0,
        "paper_execution_revalidated": False,
        "strategy_edge_claimed": False,
        "terminal_head_requires_reviewed_git_commit": True,
    } or document.get("private_material") != {
        "credential_values_included": False,
        "private_files_read_or_hashed": False,
        "raw_provider_payloads_included": False,
        "excluded_paths": [".env", "x application.txt", "runtime/"],
    }:
        raise TrustedRuntimeError("r23 verification policy differs")

    def verify_successor_rows(
        rows: object,
        expected_rows: tuple[tuple[object, ...], ...],
        *,
        label: str,
        ordinary: bool = False,
    ) -> dict[object, Mapping[str, object]]:
        if not isinstance(rows, list) or len(rows) != len(expected_rows):
            raise TrustedRuntimeError(f"r23 {label} set differs")
        observed: dict[object, Mapping[str, object]] = {}
        for row, expected in zip(rows, expected_rows, strict=True):
            if not isinstance(row, Mapping):
                raise TrustedRuntimeError(f"r23 {label} row is invalid")
            if ordinary:
                (
                    parent,
                    group,
                    relative,
                    prior_length,
                    prior_sha256,
                    effective_length,
                    effective_sha256,
                    scope,
                ) = expected
                expected_keys = {
                    "parent_manifest",
                    "binding_group",
                    "path",
                    "prior_length_bytes",
                    "prior_sha256",
                    "effective_length_bytes",
                    "effective_sha256",
                    "scope",
                }
                identity = (
                    row.get("parent_manifest"),
                    row.get("binding_group"),
                    row.get("path"),
                    row.get("prior_length_bytes"),
                    row.get("prior_sha256"),
                    row.get("scope"),
                )
                expected_identity = (
                    parent,
                    group,
                    relative,
                    prior_length,
                    prior_sha256,
                    scope,
                )
                key: object = (parent, group, relative)
            else:
                (
                    relative,
                    prior_length,
                    prior_sha256,
                    effective_length,
                    effective_sha256,
                    scope,
                ) = expected
                expected_keys = {
                    "path",
                    "prior_length_bytes",
                    "prior_sha256",
                    "effective_length_bytes",
                    "effective_sha256",
                    "scope",
                }
                identity = (
                    row.get("path"),
                    row.get("prior_length_bytes"),
                    row.get("prior_sha256"),
                    row.get("scope"),
                )
                expected_identity = (
                    relative,
                    prior_length,
                    prior_sha256,
                    scope,
                )
                key = relative
            if (
                set(row) != expected_keys
                or identity != expected_identity
                or (
                    effective_length is not None
                    and (
                        row.get("effective_length_bytes"),
                        row.get("effective_sha256"),
                    )
                    != (effective_length, effective_sha256)
                )
                or key in observed
            ):
                raise TrustedRuntimeError(f"r23 {label} row differs")
            _verify_current_bound_file(
                root,
                relative=str(relative),
                expected_length=row.get("effective_length_bytes"),
                expected_sha256=row.get("effective_sha256"),
                label=f"r23 {label}",
            )
            observed[key] = row
        return observed

    replacements = verify_successor_rows(
        document.get("replacements"),
        PINNED_R23_REPLACEMENT_BINDINGS,
        label="replacement",
        ordinary=True,
    )
    companion_successors = verify_successor_rows(
        document.get("companion_successor_bindings"),
        PINNED_R23_COMPANION_SUCCESSOR_BINDINGS,
        label="companion successor",
    )
    framework_successors = verify_successor_rows(
        document.get("phase8_stage2_framework_successor_bindings"),
        PINNED_R23_FRAMEWORK_SUCCESSOR_BINDINGS,
        label="framework successor",
    )
    dynamic_successors = verify_successor_rows(
        document.get("dynamic_capture_r7_successor_bindings"),
        PINNED_R23_DYNAMIC_SUCCESSOR_BINDINGS,
        label="dynamic successor",
    )

    def verify_direct_rows(
        rows: object,
        expected_rows: tuple[tuple[str, int, str, str], ...],
        *,
        label: str,
    ) -> None:
        if not isinstance(rows, list) or len(rows) != len(expected_rows):
            raise TrustedRuntimeError(f"r23 {label} set differs")
        for row, expected in zip(rows, expected_rows, strict=True):
            if (
                not isinstance(row, Mapping)
                or set(row) != {"path", "length_bytes", "sha256", "scope"}
                or tuple(
                    row.get(key) for key in ("path", "length_bytes", "sha256", "scope")
                )
                != expected
            ):
                raise TrustedRuntimeError(f"r23 {label} row differs")
            _verify_current_bound_file(
                root,
                relative=expected[0],
                expected_length=expected[1],
                expected_sha256=expected[2],
                label=f"r23 {label}",
            )

    verify_direct_rows(
        document.get("direct_source_bindings"),
        PINNED_R23_DIRECT_SOURCE_BINDINGS,
        label="direct source",
    )
    verify_direct_rows(
        document.get("documentation_bindings"),
        PINNED_R23_DOCUMENTATION_BINDINGS,
        label="documentation",
    )

    verification_rows = document.get("verification_companion_bindings")
    successor_count = len(PINNED_R23_VERIFICATION_SUCCESSOR_BINDINGS)
    direct_count = len(PINNED_R23_DIRECT_VERIFICATION_BINDINGS)
    if (
        not isinstance(verification_rows, list)
        or len(verification_rows) != successor_count + direct_count
    ):
        raise TrustedRuntimeError("r23 verification companion set differs")
    verification_successors: dict[str, Mapping[str, object]] = {}
    for row, expected in zip(
        verification_rows[:successor_count],
        PINNED_R23_VERIFICATION_SUCCESSOR_BINDINGS,
        strict=True,
    ):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("r23 verification successor is invalid")
        path, prior_length, prior_sha256, length, digest, role = expected
        if (
            set(row)
            != {
                "path",
                "prior_length_bytes",
                "prior_sha256",
                "effective_length_bytes",
                "effective_sha256",
                "verification_role",
                "evidence_scope",
            }
            or tuple(
                row.get(key)
                for key in (
                    "path",
                    "prior_length_bytes",
                    "prior_sha256",
                    "effective_length_bytes",
                    "effective_sha256",
                    "verification_role",
                )
            )
            != expected
            or row.get("evidence_scope")
            != "OFFLINE_MECHANICS_AND_FAIL_CLOSED_BEHAVIOR_ONLY"
        ):
            raise TrustedRuntimeError("r23 verification successor differs")
        _verify_current_bound_file(
            root,
            relative=path,
            expected_length=length,
            expected_sha256=digest,
            label="r23 verification successor",
        )
        verification_successors[path] = row
    for row, expected in zip(
        verification_rows[successor_count:],
        PINNED_R23_DIRECT_VERIFICATION_BINDINGS,
        strict=True,
    ):
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError("r23 direct verification binding is invalid")
        path, length, digest, role = expected
        if (
            set(row)
            != {
                "path",
                "length_bytes",
                "sha256",
                "verification_role",
                "evidence_scope",
            }
            or tuple(
                row.get(key)
                for key in ("path", "length_bytes", "sha256", "verification_role")
            )
            != expected
            or row.get("evidence_scope")
            != "NEW_OFFLINE_FAIL_CLOSED_REGRESSION_EVIDENCE_ONLY"
        ):
            raise TrustedRuntimeError("r23 direct verification binding differs")
        _verify_current_bound_file(
            root,
            relative=path,
            expected_length=length,
            expected_sha256=digest,
            label="r23 direct verification binding",
        )

    paper_dependency = _load_paper_execution_authority_dependency(repository_root=root)
    dynamic_dependency = _load_dynamic_capture_r7_dependency(
        repository_root=root,
        successor_replacements=cast(
            Mapping[str, Mapping[str, object]], dynamic_successors
        ),
    )
    if document.get("paper_execution_authority_dependency") != paper_dependency:
        raise TrustedRuntimeError("r23 paper authority dependency differs")
    if document.get("dynamic_capture_r7_dependency") != dynamic_dependency:
        raise TrustedRuntimeError("r23 dynamic r7 dependency differs")

    previous = _load_r22_source_binding_amendment(
        repository_root=root,
        successor_replacements=cast(
            Mapping[tuple[str, str, str], Mapping[str, object]], replacements
        ),
        successor_companion_bindings=cast(
            Mapping[str, Mapping[str, object]], companion_successors
        ),
        successor_framework_bindings=cast(
            Mapping[str, Mapping[str, object]], framework_successors
        ),
        successor_dynamic_replacements=cast(
            Mapping[str, Mapping[str, object]], dynamic_successors
        ),
        successor_verification_companions=verification_successors,
    )
    if (
        previous.path
        != root.joinpath(*PurePosixPath(R22_SOURCE_BINDING_AMENDMENT_MANIFEST).parts)
        or previous.manifest_byte_sha256
        != PINNED_R22_SOURCE_BINDING_AMENDMENT_BYTE_SHA256
        or previous.content_sha256 != PINNED_R22_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256
    ):
        raise TrustedRuntimeError("r23 immutable predecessor chain did not verify")
    merged = dict(previous.replacements)
    for key, row in replacements.items():
        if not isinstance(key, tuple):
            raise TrustedRuntimeError("r23 replacement key is invalid")
        ancestor = previous.replacements.get(key)
        if ancestor is None:
            raise TrustedRuntimeError("r23 replacement ancestor is unavailable")
        merged[key] = {
            **row,
            "prior_length_bytes": ancestor["prior_length_bytes"],
            "prior_sha256": ancestor["prior_sha256"],
        }
    if tuple(merged) != SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        raise TrustedRuntimeError("r23 merged replacement order is invalid")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=merged,
        path=root.joinpath(*PurePosixPath(R23_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _discover_r24_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str] = R24_EXCLUDED_BOUND_FILES,
) -> dict[str, str]:
    """Enumerate the fixed public source closure sealed by additive r24."""

    observed: dict[str, tuple[str, str]] = {}

    def add(relative: str, role: str) -> None:
        if relative in excluded_bound_files:
            return
        folded = relative.casefold()
        if folded in observed:
            raise TrustedRuntimeError("r24 bound-file closure is ambiguous")
        observed[folded] = (relative, role)

    for relative, role in R24_EXACT_BOUND_FILES:
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r24 exact bound file",
        )
        add(relative, role)
    for relative_root, suffixes, role in R24_BOUND_ROOTS:
        directory = root.joinpath(*PurePosixPath(relative_root).parts)
        try:
            resolved_root = root.resolve(strict=True)
            resolved_directory = directory.resolve(strict=True)
            resolved_directory.relative_to(resolved_root)
            if (
                resolved_directory != directory
                or directory.is_symlink()
                or not directory.is_dir()
            ):
                raise TrustedRuntimeError(
                    f"r24 {relative_root} closure root is unavailable or unsafe"
                )
            candidates = sorted(directory.rglob("*"))
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                f"r24 {relative_root} closure root is unavailable or unsafe"
            ) from exc
        for candidate in candidates:
            if candidate.suffix not in suffixes:
                continue
            try:
                relative = candidate.relative_to(root).as_posix()
            except ValueError as exc:
                raise TrustedRuntimeError(
                    "r24 bound file escaped the repository"
                ) from exc
            _read_sealed_public_file(
                root,
                relative,
                maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
                label="r24 discovered bound file",
            )
            add(relative, role)
    return {
        relative: role
        for relative, role in sorted(observed.values(), key=lambda item: item[0])
    }


def _discover_r36_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r24 closure plus the isolated cloud-operator files."""

    observed = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )

    def add(relative: str, role: str) -> None:
        if relative in excluded_bound_files:
            return
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r36 bound-file closure is ambiguous")
        observed[relative] = role

    for relative, role in R36_EXACT_BOUND_FILES:
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r36 exact bound file",
        )
        add(relative, role)
    for relative_root, suffixes, role in R36_BOUND_ROOTS:
        directory = root.joinpath(*PurePosixPath(relative_root).parts)
        try:
            resolved_root = root.resolve(strict=True)
            resolved_directory = directory.resolve(strict=True)
            resolved_directory.relative_to(resolved_root)
            if (
                resolved_directory != directory
                or directory.is_symlink()
                or not directory.is_dir()
            ):
                raise TrustedRuntimeError(
                    f"r36 {relative_root} closure root is unavailable or unsafe"
                )
            candidates = sorted(directory.rglob("*"))
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                f"r36 {relative_root} closure root is unavailable or unsafe"
            ) from exc
        for candidate in candidates:
            if candidate.suffix not in suffixes:
                continue
            try:
                relative = candidate.relative_to(root).as_posix()
            except ValueError as exc:
                raise TrustedRuntimeError("r36 bound file escaped the repository") from exc
            _read_sealed_public_file(
                root,
                relative,
                maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
                label="r36 discovered bound file",
            )
            add(relative, role)
    return dict(sorted(observed.items()))


def _source_binding_topology_exclusions(
    manifest_relative: str,
) -> frozenset[str]:
    """Exclude a seal and every known successor from its historical topology."""

    try:
        revision_index = _R36_THROUGH_CURRENT_SOURCE_BINDING_MANIFESTS.index(
            manifest_relative
        )
    except ValueError as exc:
        raise TrustedRuntimeError(
            "source-binding topology revision is unsupported"
        ) from exc
    return frozenset(
        (
            *_R36_THROUGH_CURRENT_SOURCE_BINDING_MANIFESTS[revision_index:],
            "ops/autonomy/windows-release-source-manifest.json",
        )
    )


def _discover_r42_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r42 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R42_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r42 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r42 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r43_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r43 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R43_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r43 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r43 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r44_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r44 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R44_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r44 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r44 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r45_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r45 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R45_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r45 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r45 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r46_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r46 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R46_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r46 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r46 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r47_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r47 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R47_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r47 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r47 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r48_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r48 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R48_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r48 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r48 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r49_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r49 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R49_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r49 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r49 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r50_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r50 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R50_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r50 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r50 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r51_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r51 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R51_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r51 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r51 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r52_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r52 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R52_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r52 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r52 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r53_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r53 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R53_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r53 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r53 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r54_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r54 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R54_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r54 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r54 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r55_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the r36 closure plus the exact r55 root-level test input."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R55_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r55 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r55 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r56_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the complete R56 closure without self-including its seal."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R56_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r56 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r56 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r57_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate the complete R57 closure without self-including its seal."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R57_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r57 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r57 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _discover_r61_bound_file_roles(
    root: Path,
    *,
    excluded_bound_files: frozenset[str],
) -> dict[str, str]:
    """Enumerate startup-only R61, retaining the full existing source closure."""

    observed = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=excluded_bound_files,
    )
    for relative, role in R61_EXACT_BOUND_FILES:
        if relative in excluded_bound_files:
            continue
        if relative in observed or any(
            existing.casefold() == relative.casefold() for existing in observed
        ):
            raise TrustedRuntimeError("r61 bound-file closure is ambiguous")
        _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
            label="r61 exact bound file",
        )
        observed[relative] = role
    return dict(sorted(observed.items()))


def _verify_r24_predecessor_artifact_dag(
    root: Path,
    *,
    relative: str,
    expected_length: int,
    expected_byte_sha256: str,
    expected_content_sha256: str,
    visited: set[str] | None = None,
) -> Mapping[str, object]:
    """Verify immutable amendment artifacts without reapplying superseded bytes."""

    seen = set() if visited is None else visited
    if relative in seen or len(seen) >= 64:
        raise TrustedRuntimeError("r24 predecessor artifact DAG is cyclic or too deep")
    seen.add(relative)
    revision = re.search(r"_r([0-9]+)\.json$", relative)
    predecessor_label = (
        f"r{revision.group(1)} predecessor"
        if revision is not None
        else "root source-binding predecessor"
    )
    raw = _read_sealed_public_file(
        root,
        relative,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label=predecessor_label,
    )
    if len(raw) != expected_length or not secrets.compare_digest(
        hashlib.sha256(raw).hexdigest(), expected_byte_sha256
    ):
        raise TrustedRuntimeError(f"{predecessor_label} bytes changed")
    document = _parse_sealed_json(raw, predecessor_label)
    _verify_canonical_integrity(
        document,
        expected_content_sha256=expected_content_sha256,
        label=predecessor_label,
    )
    predecessor = document.get("immutable_predecessor")
    if not isinstance(predecessor, Mapping):
        predecessor = document.get("predecessor")
    if isinstance(predecessor, Mapping):
        predecessor_path = predecessor.get("path")
        predecessor_byte_sha256 = predecessor.get("manifest_byte_sha256")
        predecessor_content_sha256 = predecessor.get("content_sha256")
        if (
            not isinstance(predecessor_path, str)
            or not isinstance(predecessor_byte_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", predecessor_byte_sha256) is None
            or not isinstance(predecessor_content_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", predecessor_content_sha256) is None
        ):
            raise TrustedRuntimeError("r24 predecessor artifact identity is invalid")
        predecessor_raw = _read_sealed_public_file(
            root,
            predecessor_path,
            maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
            label="r24 predecessor artifact",
        )
        _verify_r24_predecessor_artifact_dag(
            root,
            relative=predecessor_path,
            expected_length=len(predecessor_raw),
            expected_byte_sha256=predecessor_byte_sha256,
            expected_content_sha256=predecessor_content_sha256,
            visited=seen,
        )
    return document


def _r24_parent_replacements(
    root: Path,
    bound_rows: Mapping[str, Mapping[str, object]],
) -> dict[tuple[str, str, str], Mapping[str, object]]:
    """Project the full r24 closure onto the two immutable parent manifests."""

    parent_documents: dict[str, Mapping[str, object]] = {}
    for parent, relative, length, digest in (
        (
            "runtime_v9",
            PRODUCTION_RUNTIME_V9_MANIFEST,
            3_086,
            PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
        ),
        (
            "strategy_v1",
            "artifacts/research/strategy_specification_v1_manifest.json",
            22_294,
            PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
        ),
    ):
        raw = _read_sealed_public_file(
            root,
            relative,
            maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
            label=f"r24 immutable {parent} parent",
        )
        if len(raw) != length or not secrets.compare_digest(
            hashlib.sha256(raw).hexdigest(), digest
        ):
            raise TrustedRuntimeError(f"r24 immutable {parent} parent bytes changed")
        parent_documents[parent] = _parse_sealed_json(
            raw, f"r24 immutable {parent} parent"
        )

    replacements: dict[tuple[str, str, str], Mapping[str, object]] = {}
    for parent, group, relative in SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS:
        rows = parent_documents[parent].get(group)
        if not isinstance(rows, list):
            raise TrustedRuntimeError("r24 immutable parent binding group is invalid")
        matches = [
            row
            for row in rows
            if isinstance(row, Mapping) and row.get("path") == relative
        ]
        effective = bound_rows.get(relative)
        if len(matches) != 1 or effective is None:
            raise TrustedRuntimeError("r24 parent replacement lineage is incomplete")
        baseline = cast(Mapping[str, object], matches[0])
        replacements[(parent, group, relative)] = {
            "parent_manifest": parent,
            "binding_group": group,
            "path": relative,
            "prior_length_bytes": baseline.get("length_bytes"),
            "prior_sha256": baseline.get("sha256"),
            "effective_length_bytes": effective.get("length_bytes"),
            "effective_sha256": effective.get("sha256"),
            "scope": "PHASE_12_FULL_PUBLIC_SOURCE_CLOSURE_PAPER_ONLY",
        }
    return replacements


def _load_source_binding_amendment_r25(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify additive paper-only r25 and its immutable r24 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R25_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r25 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r25 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r25 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document,
        expected_content_sha256=None,
        label="r25 source-binding amendment",
    )
    reason = document.get("reason")
    predecessor = document.get("immutable_predecessor")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v25"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260828-r25"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin") != "HUMAN_AUTHORIZED_RENDER_AUTHORITY_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or predecessor
        != {
            "path": R24_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": "92f4a7bb882a84995278bdd7e13d92d1bf9d97bceb592374df43c7bc786899c8",
            "content_sha256": "cf9f6106c439ca8db8a16a180a4bfb50de5fc57348f1fcb53884e880ee01cb8c",
        }
    ):
        raise TrustedRuntimeError("r25 source-binding amendment identity differs")
    r24 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R24_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=71_822,
        expected_byte_sha256="92f4a7bb882a84995278bdd7e13d92d1bf9d97bceb592374df43c7bc786899c8",
        expected_content_sha256="cf9f6106c439ca8db8a16a180a4bfb50de5fc57348f1fcb53884e880ee01cb8c",
    )
    if document.get("authority") != r24.get("authority"):
        raise TrustedRuntimeError("r25 paper-only authority differs")
    if document.get("phase12_contract") != {
        "repair_scope": "RUNTIME_RELIABILITY_AND_LINUX_SYSTEMD_MIGRATION",
        "paper_only": True,
        "live_money_authority_added": False,
        "live_endpoint_added": False,
        "order_submission_authority_expanded": False,
        "risk_policy_changed": False,
        "strategy_parameters_changed": False,
        "production_symbol_universe_changed": False,
        "cold_evidence_rewritten_or_deleted": False,
        "windows_recursive_hot_path_acl_scan_removed": True,
        "cold_evidence_verified_by_content_at_consumption": True,
        "bounded_unique_bar_evidence": True,
        "single_owned_stream_per_session_generation": True,
        "quote_age_limit_widened": False,
        "terminal_session_and_watchdog_recovery_rendered_separately": True,
        "linux_service_user_unprivileged": True,
        "linux_activation_requires_explicit_destination": True,
        "render_background_worker_added": True,
        "render_loopback_dashboard_added": True,
        "render_dashboard_public_endpoint_added": False,
        "render_dashboard_mutation_authority_added": False,
        "render_runtime_git_authority_added": False,
        "local_operator_draft_decision_only": True,
        "local_operator_auto_apply": False,
        "render_persistent_single_writer_state": True,
        "render_live_money_authority_added": False,
        "windows_release_manifest_built_after_r24": True,
        "windows_release_manifest_self_inclusion": False,
        "render_fresh_disk_preserved_validation_added": True,
        "fresh_get_only_preflight_required": True,
        "historical_private_broker_identifiers_migrated": False,
    }:
        raise TrustedRuntimeError("r25 Phase 12 contract differs")
    if document.get("private_material") != {
        "credential_values_included": False,
        "private_files_read_or_hashed": False,
        "raw_provider_payloads_included": False,
        "excluded_paths": [".env", "x application.txt", "runtime/"],
    } or document.get("verification_scope") != {
        "offline_network_free": True,
        "credential_reads": 0,
        "broker_clients_created": 0,
        "order_mutations": 0,
        "strategy_edge_claimed": False,
        "ubuntu_runtime_seal_execution": "MANDATORY_CI_PENDING",
        "live_linux_activation": "OWNER_DESTINATION_REQUIRED",
    }:
        raise TrustedRuntimeError("r25 verification policy differs")

    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R25_SOURCE_BINDING_AMENDMENT_MANIFEST,
                R26_SOURCE_BINDING_AMENDMENT_MANIFEST,
                R27_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r25 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r25 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r25 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r25 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r25 bound-file set differs")
    replacements = _r24_parent_replacements(root, observed)
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=replacements,
        path=root.joinpath(*PurePosixPath(R25_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r26(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify additive paper-only r26 and its immutable r25 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R26_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r26 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r26 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r26 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document,
        expected_content_sha256=None,
        label="r26 source-binding amendment",
    )
    reason = document.get("reason")
    predecessor = document.get("immutable_predecessor")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v26"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260828-r26"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RENDER_SESSION_RECOVERY_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or predecessor
        != {
            "path": R25_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": "e1bc409bc3280d98585b2505cc779fe62295692b0a866d01f06af670304e6187",
            "content_sha256": "f20fca76211cec6024ac5d8e224fdd7d22d26fd167c81776b27e01f5fba2918d",
        }
    ):
        raise TrustedRuntimeError("r26 source-binding amendment identity differs")
    r25 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R25_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=72_640,
        expected_byte_sha256="e1bc409bc3280d98585b2505cc779fe62295692b0a866d01f06af670304e6187",
        expected_content_sha256="f20fca76211cec6024ac5d8e224fdd7d22d26fd167c81776b27e01f5fba2918d",
    )
    if document.get("authority") != r25.get("authority"):
        raise TrustedRuntimeError("r26 paper-only authority differs")
    predecessor_contract = r25.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r26 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract["render_watchdog_continuous_session_timeout_aligned"] = True
    expected_contract["render_watchdog_timeout_previous_seconds"] = 240
    expected_contract["render_watchdog_timeout_seconds"] = 27_000
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r26 Phase 12 contract differs")
    if document.get("private_material") != r25.get("private_material") or document.get(
        "verification_scope"
    ) != r25.get("verification_scope"):
        raise TrustedRuntimeError("r26 verification policy differs")

    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R26_SOURCE_BINDING_AMENDMENT_MANIFEST,
                R27_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r26 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r26 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r26 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r26 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r26 bound-file set differs")
    replacements = _r24_parent_replacements(root, observed)
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=replacements,
        path=root.joinpath(*PurePosixPath(R26_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r27(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r27 and its r26 predecessor DAG.

    This loader remains available for historical fixtures and audits.  It is
    intentionally not the production-current loader: current production
    source must authenticate the latest successor chain below.
    """

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R27_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r27 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r27 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r27 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document,
        expected_content_sha256=None,
        label="r27 source-binding amendment",
    )
    reason = document.get("reason")
    predecessor = document.get("immutable_predecessor")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v27"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260828-r27"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RENDER_ENGINE_FAILURE_RECOVERY_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or predecessor
        != {
            "path": R26_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": "23ae02f7859ddf8adb9c88767f8193369938989170524c74414f8e35d052ba3f",
            "content_sha256": "50c12f83c9e308e9744632b727d5dad56efa7214f9e196b89d19de44cbe847bf",
        }
    ):
        raise TrustedRuntimeError("r27 source-binding amendment identity differs")
    r26 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R26_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=73_272,
        expected_byte_sha256="23ae02f7859ddf8adb9c88767f8193369938989170524c74414f8e35d052ba3f",
        expected_content_sha256="50c12f83c9e308e9744632b727d5dad56efa7214f9e196b89d19de44cbe847bf",
    )
    if document.get("authority") != r26.get("authority"):
        raise TrustedRuntimeError("r27 paper-only authority differs")
    predecessor_contract = r26.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r27 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update(
        {
            "render_engine_failure_recovery_added": True,
            "render_engine_failure_recovery_source_reason": (
                "AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED"
            ),
            "render_engine_failure_recovery_requires_get_only_flat_truth": True,
            "render_engine_failure_recovery_direct_rearm": False,
            "render_engine_failure_recovery_broker_mutation_authority_added": False,
        }
    )
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r27 Phase 12 contract differs")
    if document.get("private_material") != r26.get("private_material") or document.get(
        "verification_scope"
    ) != r26.get("verification_scope"):
        raise TrustedRuntimeError("r27 verification policy differs")

    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R27_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r27 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r27 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r27 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r27 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r27 bound-file set differs")
    replacements = _r24_parent_replacements(root, observed)
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=replacements,
        path=root.joinpath(*PurePosixPath(R27_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r28(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r28 and its r27 predecessor DAG.

    Current production source must authenticate the r29 successor below.
    """

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R28_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r28 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r28 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r28 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document,
        expected_content_sha256=None,
        label="r28 source-binding amendment",
    )
    reason = document.get("reason")
    predecessor = document.get("immutable_predecessor")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v28"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260828-r28"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RENDER_SHUTDOWN_NO_EXPOSURE_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or predecessor
        != {
            "path": R27_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R27_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R27_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r28 source-binding amendment identity differs")
    r27 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R27_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=74_191,
        expected_byte_sha256=PINNED_R27_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R27_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r27.get("authority"):
        raise TrustedRuntimeError("r28 paper-only authority differs")
    predecessor_contract = r27.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r28 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update(
        {
            "render_shutdown_no_exposure_reconciliation_added": True,
            "render_shutdown_no_exposure_watchdog_only": True,
            "render_shutdown_no_exposure_requires_get_only_flat_truth": True,
            "render_shutdown_no_exposure_requires_exact_blocked_session_receipt": True,
            "render_shutdown_no_exposure_zero_order_mutation": True,
            "render_shutdown_no_exposure_separate_resolver": True,
            "render_shutdown_no_exposure_preserves_future_due_work": True,
            "render_shutdown_no_exposure_direct_rearm": False,
            "render_shutdown_no_exposure_execution_authority_added": False,
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
        }
    )
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r28 Phase 12 contract differs")
    if document.get("private_material") != r27.get("private_material") or document.get(
        "verification_scope"
    ) != r27.get("verification_scope"):
        raise TrustedRuntimeError("r28 verification policy differs")

    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R28_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r28 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r28 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r28 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r28 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r28 bound-file set differs")
    replacements = _r24_parent_replacements(root, observed)
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=replacements,
        path=root.joinpath(*PurePosixPath(R28_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r29(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r29 and its r28 predecessor DAG.

    Current production source must authenticate the r30 successor below.
    """

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R29_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r29 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r29 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r29 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document,
        expected_content_sha256=None,
        label="r29 source-binding amendment",
    )
    reason = document.get("reason")
    predecessor = document.get("immutable_predecessor")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v29"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260828-r29"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RENDER_SHUTDOWN_CONTROLLER_DATABASE_PATH_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or predecessor
        != {
            "path": R28_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R28_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R28_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r29 source-binding amendment identity differs")
    r28 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R28_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=75_229,
        expected_byte_sha256=PINNED_R28_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R28_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r28.get("authority"):
        raise TrustedRuntimeError("r29 paper-only authority differs")
    predecessor_contract = r28.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r29 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update(
        {
            "render_shutdown_no_exposure_controller_database_path_corrected": True,
            "render_shutdown_no_exposure_controller_database_relative_path": (
                "autonomy/autonomy.sqlite3"
            ),
            "render_shutdown_no_exposure_execution_authority_added": False,
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
        }
    )
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r29 Phase 12 contract differs")
    if document.get("private_material") != r28.get("private_material") or document.get(
        "verification_scope"
    ) != r28.get("verification_scope"):
        raise TrustedRuntimeError("r29 verification policy differs")

    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R29_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r29 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r29 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r29 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r29 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r29 bound-file set differs")
    replacements = _r24_parent_replacements(root, observed)
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=replacements,
        path=root.joinpath(*PurePosixPath(R29_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r30(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r30 and its r29 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R30_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r30 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r30 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r30 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document,
        expected_content_sha256=None,
        label="r30 source-binding amendment",
    )
    reason = document.get("reason")
    predecessor = document.get("immutable_predecessor")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v30"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260831-r30"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RENDER_NIGHTLY_RESEARCH_CAPACITY_UPGRADE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or predecessor
        != {
            "path": R29_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R29_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R29_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r30 source-binding amendment identity differs")
    r29 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R29_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=76_031,
        expected_byte_sha256=PINNED_R29_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R29_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r29.get("authority"):
        raise TrustedRuntimeError("r30 paper-only authority differs")
    predecessor_contract = r29.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r30 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update(
        {
            "render_nightly_research_capacity_upgrade_authorized": True,
            "render_nightly_research_minimum_memory_bytes": 2 * 1024 * 1024 * 1024,
            "render_nightly_research_requires_kernel_proved_memory_limit": True,
            "render_nightly_research_insufficient_memory_metadata_only": True,
            "render_nightly_research_execution_authority_added": False,
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
        }
    )
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r30 Phase 12 contract differs")
    if document.get("private_material") != r29.get("private_material") or document.get(
        "verification_scope"
    ) != r29.get("verification_scope"):
        raise TrustedRuntimeError("r30 verification policy differs")

    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R30_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r30 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r30 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r30 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r30 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r30 bound-file set differs")
    replacements = _r24_parent_replacements(root, observed)
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=replacements,
        path=root.joinpath(*PurePosixPath(R30_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r31(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r31 and its r30 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R31_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r31 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r31 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r31 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r31 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v31"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260831-r31"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RENDER_NIGHTLY_SCHEDULE_CHANGE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R30_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R30_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R30_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r31 source-binding amendment identity differs")
    r30 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R30_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=77_130,
        expected_byte_sha256=PINNED_R30_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R30_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r30.get("authority"):
        raise TrustedRuntimeError("r31 paper-only authority differs")
    predecessor_contract = r30.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r31 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update(
        {
            "render_nightly_schedule_changed": True,
            "render_nightly_schedule_local_time": "19:00:00",
            "render_nightly_schedule_timezone": "America/Chicago",
            "render_nightly_schedule_execution_authority_added": False,
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
        }
    )
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r31 Phase 12 contract differs")
    if document.get("private_material") != r30.get("private_material") or document.get(
        "verification_scope"
    ) != r30.get("verification_scope"):
        raise TrustedRuntimeError("r31 verification policy differs")
    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R31_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r31 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r31 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r31 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r31 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r31 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R31_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r32(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r32 and its r31 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R32_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r32 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r32 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r32 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r32 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v32"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260831-r32"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RENDER_CHILD_REAPING_RACE_FIX"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R31_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R31_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R31_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r32 source-binding amendment identity differs")
    r31 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R31_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=77_833,
        expected_byte_sha256=PINNED_R31_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R31_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r31.get("authority"):
        raise TrustedRuntimeError("r32 paper-only authority differs")
    predecessor_contract = r31.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r32 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update(
        {
            "render_meta_dataset_child_reaping_race_fixed": True,
            "render_meta_dataset_child_waitpid_single_reap": True,
            "render_meta_dataset_child_reaping_execution_authority_added": False,
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
        }
    )
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r32 Phase 12 contract differs")
    if document.get("private_material") != r31.get("private_material") or document.get(
        "verification_scope"
    ) != r31.get("verification_scope"):
        raise TrustedRuntimeError("r32 verification policy differs")
    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R32_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r32 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r32 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r32 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r32 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r32 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R32_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r33(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r33 and its r32 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R33_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r33 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r33 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r33 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r33 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v33"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260901-r33"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RENDER_FIXTURE_CAUSAL_ORDER_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R32_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R32_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R32_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r33 source-binding amendment identity differs")
    r32 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R32_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=78_522,
        expected_byte_sha256=PINNED_R32_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R32_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r32.get("authority"):
        raise TrustedRuntimeError("r33 paper-only authority differs")
    predecessor_contract = r32.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r33 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update(
        {
            "render_fixture_causal_order_repair_added": True,
            "render_nightly_fixture_full_isolated_verification_at_two_gib": True,
            "render_fixture_below_two_gib_metadata_only": True,
            "render_fixture_causal_order_execution_authority_added": False,
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
        }
    )
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r33 Phase 12 contract differs")
    if document.get("private_material") != r32.get("private_material") or document.get(
        "verification_scope"
    ) != r32.get("verification_scope"):
        raise TrustedRuntimeError("r33 verification policy differs")
    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R33_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r33 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r33 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r33 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r33 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r33 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R33_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r34(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r34 and its r33 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R34_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r34 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r34 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r34 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r34 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v34"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260901-r34"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_NIGHTLY_ZERO_CANDIDATE_CONTRACT_FIX"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R33_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R33_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R33_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r34 source-binding amendment identity differs")
    r33 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R33_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=79_350,
        expected_byte_sha256=PINNED_R33_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R33_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r33.get("authority"):
        raise TrustedRuntimeError("r34 paper-only authority differs")
    predecessor_contract = r33.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r34 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update(
        {
            "nightly_all_imputed_dependencies_empty_accounted_dataset": True,
            "nightly_all_rejected_no_trade_status": (
                "NO_ELIGIBLE_CANDIDATES_NO_MODEL_MUTATION"
            ),
            "nightly_zero_candidate_model_mutation_added": False,
            "nightly_zero_candidate_execution_authority_added": False,
            "nightly_zero_candidate_outer_coordinator_gates_allowlisted": True,
            "source_binding_predecessor_verification_max_depth": 64,
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
        }
    )
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r34 Phase 12 contract differs")
    if document.get("private_material") != r33.get("private_material") or document.get(
        "verification_scope"
    ) != r33.get("verification_scope"):
        raise TrustedRuntimeError("r34 verification policy differs")
    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R34_SOURCE_BINDING_AMENDMENT_MANIFEST,
                R35_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r34 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r34 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r34 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r34 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r34 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R34_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r35(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r35 and its r34 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R35_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r35 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r35 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r35 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r35 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v35"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260901-r35"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RUNTIME_ENTRY_AUTHORITY_REPROOF_FIX"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R34_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R34_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R34_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r35 source-binding amendment identity differs")
    r34 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R34_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=80_292,
        expected_byte_sha256=PINNED_R34_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R34_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r34.get("authority"):
        raise TrustedRuntimeError("r35 paper-only authority differs")
    predecessor_contract = r34.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r35 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update(
        {
            "runtime_entry_authority_reproof_before_entry_stack": True,
            "runtime_entry_authority_ttl_changed": False,
            "runtime_entry_authority_cleanup_path_changed": False,
            "runtime_entry_authority_live_money_added": False,
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
        }
    )
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r35 Phase 12 contract differs")
    if document.get("private_material") != r34.get("private_material") or document.get(
        "verification_scope"
    ) != r34.get("verification_scope"):
        raise TrustedRuntimeError("r35 verification policy differs")
    expected_roles = _discover_r24_bound_file_roles(
        root,
        excluded_bound_files=frozenset(
            {
                R35_SOURCE_BINDING_AMENDMENT_MANIFEST,
                R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
                "ops/autonomy/windows-release-source-manifest.json",
            }
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r35 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r35 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r35 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r35 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r35 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R35_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r36(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r36 and its r35 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r36 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r36 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r36 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r36 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v36"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260902-r36"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RESEARCH_OPERATOR_TRUTH_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R35_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R35_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R35_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r36 source-binding amendment identity differs")
    r35 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R35_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=80_986,
        expected_byte_sha256=PINNED_R35_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R35_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r35.get("authority"):
        raise TrustedRuntimeError("r36 paper-only authority differs")
    predecessor_contract = r35.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r36 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update(
        {
            "historical_reconstruction_backfill_added": True,
            "historical_reconstruction_backfill_get_only": True,
            "historical_reconstruction_backfill_bounded": True,
            "historical_reconstruction_classification": (
                "HISTORICAL_RECONSTRUCTION_ONLY"
            ),
            "cloud_ai_attribution_operator_added": True,
            "cloud_ai_operator_one_request_max": True,
            "cloud_ai_operator_credential_isolated": True,
            "cloud_ai_operator_model_authority": "NONE",
            "cloud_ai_operator_source_authority": "NONE",
            "cloud_ai_operator_order_authority": "NONE",
            "cloud_ai_operator_auto_apply": False,
            "nightly_scheduler_research_relay_truth_states_separated": True,
            "render_cloud_operator_cron_added": True,
            "render_cloud_operator_paper_credentials_present": False,
            "paper_only": True,
            "live_money_authority_added": False,
            "live_endpoint_added": False,
            "order_submission_authority_expanded": False,
            "risk_policy_changed": False,
            "strategy_parameters_changed": False,
            "production_symbol_universe_changed": False,
        }
    )
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r36 Phase 12 contract differs")
    if document.get("private_material") != r35.get("private_material") or document.get(
        "verification_scope"
    ) != r35.get("verification_scope"):
        raise TrustedRuntimeError("r36 verification policy differs")
    expected_roles = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R36_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r36 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r36 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r36 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r36 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r36 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R36_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r37(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r37 and its r36 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R37_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r37 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r37 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r37 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r37 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v37"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260902-r37"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_CHECKOUT_STABLE_CLOUD_OPERATOR_LOCK"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R36_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R36_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r37 source-binding amendment identity differs")
    r36 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R36_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R36_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R36_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r36.get("authority"):
        raise TrustedRuntimeError("r37 paper-only authority differs")
    predecessor_contract = r36.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r37 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update({"cloud_operator_lock_checkout_stable": True})
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r37 Phase 12 contract differs")
    if document.get("private_material") != r36.get("private_material") or document.get(
        "verification_scope"
    ) != r36.get("verification_scope"):
        raise TrustedRuntimeError("r37 verification policy differs")
    expected_roles = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R37_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r37 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r37 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r37 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r37 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r37 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R37_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r38(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r38 and its r37 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R38_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r38 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r38 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r38 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r38 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v38"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260902-r38"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_HISTORICAL_FIXTURE_CHECKOUT_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R37_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R37_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R37_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r38 source-binding amendment identity differs")
    r37 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R37_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R37_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R37_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R37_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r37.get("authority"):
        raise TrustedRuntimeError("r38 paper-only authority differs")
    predecessor_contract = r37.get("phase12_contract")
    if not isinstance(predecessor_contract, Mapping):
        raise TrustedRuntimeError("r38 predecessor Phase 12 contract is invalid")
    expected_contract = dict(predecessor_contract)
    expected_contract.update({"historical_r36_fixture_full_history_checkout": True})
    if document.get("phase12_contract") != expected_contract:
        raise TrustedRuntimeError("r38 Phase 12 contract differs")
    if document.get("private_material") != r37.get("private_material") or document.get(
        "verification_scope"
    ) != r37.get("verification_scope"):
        raise TrustedRuntimeError("r38 verification policy differs")
    expected_roles = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R38_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r38 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r38 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r38 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r38 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r38 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R38_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r39(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r39 and its r38 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R39_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r39 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r39 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r39 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r39 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v39"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260902-r39"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_SESSION_RECEIPT_PROJECTION_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R38_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R38_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R38_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r39 source-binding amendment identity differs")
    r38 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R38_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R38_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R38_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R38_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r38.get("authority"):
        raise TrustedRuntimeError("r39 paper-only authority differs")
    if document.get("phase12_contract") != r38.get("phase12_contract"):
        raise TrustedRuntimeError("r39 Phase 12 contract differs")
    if document.get("private_material") != r38.get("private_material") or document.get(
        "verification_scope"
    ) != r38.get("verification_scope"):
        raise TrustedRuntimeError("r39 verification policy differs")
    expected_roles = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R39_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r39 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r39 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r39 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r39 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r39 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R39_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r40(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r40 and its r39 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R40_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r40 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r40 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r40 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r40 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v40"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260903-r40"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_NIGHTLY_AI_GROWTH_GOVERNANCE_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R39_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R39_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R39_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r40 source-binding amendment identity differs")
    r39 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R39_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R39_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R39_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R39_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r39.get("authority"):
        raise TrustedRuntimeError("r40 paper-only authority differs")
    if document.get("phase12_contract") != r39.get("phase12_contract"):
        raise TrustedRuntimeError("r40 Phase 12 contract differs")
    if document.get("private_material") != r39.get("private_material") or document.get(
        "verification_scope"
    ) != r39.get("verification_scope"):
        raise TrustedRuntimeError("r40 verification policy differs")
    expected_roles = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R40_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r40 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r40 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r40 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r40 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r40 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R40_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r41(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r41 and its r40 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R41_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r41 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r41 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r41 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r41 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v41"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260904-r41"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_FINAL_PROTOCOL_PROJECTION_COMPATIBILITY_REPAIR"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R40_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R40_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R40_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r41 source-binding amendment identity differs")
    r40 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R40_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R40_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R40_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R40_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r40.get("authority"):
        raise TrustedRuntimeError("r41 paper-only authority differs")
    if document.get("phase12_contract") != r40.get("phase12_contract"):
        raise TrustedRuntimeError("r41 Phase 12 contract differs")
    if document.get("private_material") != r40.get("private_material") or document.get(
        "verification_scope"
    ) != r40.get("verification_scope"):
        raise TrustedRuntimeError("r41 verification policy differs")
    expected_roles = _discover_r36_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R41_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r41 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r41 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r41 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r41 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r41 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R41_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r42(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r42 and its r41 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R42_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r42 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r42 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r42 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r42 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v42"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260904-r42"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_NIGHTLY_OPERATOR_RELAY_SECURITY_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R41_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R41_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R41_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r42 source-binding amendment identity differs")
    r41 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R41_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R41_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R41_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R41_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r41.get("authority"):
        raise TrustedRuntimeError("r42 paper-only authority differs")
    if document.get("phase12_contract") != r41.get("phase12_contract"):
        raise TrustedRuntimeError("r42 Phase 12 contract differs")
    if document.get("private_material") != r41.get("private_material") or document.get(
        "verification_scope"
    ) != r41.get("verification_scope"):
        raise TrustedRuntimeError("r42 verification policy differs")
    expected_roles = _discover_r42_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R42_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r42 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r42 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r42 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r42 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r42 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R42_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r43(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r43 and its r42 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R43_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r43 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r43 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r43 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r43 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v43"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260904-r43"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_SENSITIVE_OUTPUT_SECURITY_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R42_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R42_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R42_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r43 source-binding amendment identity differs")
    r42 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R42_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R42_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R42_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R42_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r42.get("authority"):
        raise TrustedRuntimeError("r43 paper-only authority differs")
    if document.get("phase12_contract") != r42.get("phase12_contract"):
        raise TrustedRuntimeError("r43 Phase 12 contract differs")
    if document.get("private_material") != r42.get("private_material") or document.get(
        "verification_scope"
    ) != r42.get("verification_scope"):
        raise TrustedRuntimeError("r43 verification policy differs")
    expected_roles = _discover_r43_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R43_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r43 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r43 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r43 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r43 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r43 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R43_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r44(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r44 and its r43 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R44_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r44 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r44 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r44 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r44 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v44"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260904-r44"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_AUXILIARY_CURRENT_LOADER_COMPATIBILITY_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R43_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R43_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R43_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r44 source-binding amendment identity differs")
    r43 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R43_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R43_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R43_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R43_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r43.get("authority"):
        raise TrustedRuntimeError("r44 paper-only authority differs")
    if document.get("phase12_contract") != r43.get("phase12_contract"):
        raise TrustedRuntimeError("r44 Phase 12 contract differs")
    if document.get("private_material") != r43.get("private_material") or document.get(
        "verification_scope"
    ) != r43.get("verification_scope"):
        raise TrustedRuntimeError("r44 verification policy differs")
    expected_roles = _discover_r44_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R44_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r44 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r44 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r44 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r44 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r44 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R44_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r45(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r45 and its r44 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R45_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r45 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r45 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r45 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r45 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v45"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260904-r45"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_LINUX_SOURCE_FIXTURE_COMPATIBILITY_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R44_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R44_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R44_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r45 source-binding amendment identity differs")
    r44 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R44_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R44_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R44_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R44_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r44.get("authority"):
        raise TrustedRuntimeError("r45 paper-only authority differs")
    if document.get("phase12_contract") != r44.get("phase12_contract"):
        raise TrustedRuntimeError("r45 Phase 12 contract differs")
    if document.get("private_material") != r44.get("private_material") or document.get(
        "verification_scope"
    ) != r44.get("verification_scope"):
        raise TrustedRuntimeError("r45 verification policy differs")
    expected_roles = _discover_r45_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R45_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r45 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r45 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r45 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r45 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r45 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R45_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r46(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r46 and its r45 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R46_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r46 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r46 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r46 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r46 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v46"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260904-r46"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_CURRENT_SUCCESSOR_COMPATIBILITY_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R45_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R45_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R45_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r46 source-binding amendment identity differs")
    r45 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R45_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R45_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R45_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R45_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r45.get("authority"):
        raise TrustedRuntimeError("r46 paper-only authority differs")
    if document.get("phase12_contract") != r45.get("phase12_contract"):
        raise TrustedRuntimeError("r46 Phase 12 contract differs")
    if document.get("private_material") != r45.get("private_material") or document.get(
        "verification_scope"
    ) != r45.get("verification_scope"):
        raise TrustedRuntimeError("r46 verification policy differs")
    expected_roles = _discover_r46_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R46_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r46 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r46 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r46 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r46 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r46 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R46_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r47(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r47 and its r46 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R47_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r47 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r47 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r47 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r47 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v47"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260904-r47"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_COMBINED_SECURITY_GOVERNANCE_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R46_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R46_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R46_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r47 source-binding amendment identity differs")
    r46 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R46_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R46_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R46_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R46_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r46.get("authority"):
        raise TrustedRuntimeError("r47 paper-only authority differs")
    if document.get("phase12_contract") != r46.get("phase12_contract"):
        raise TrustedRuntimeError("r47 Phase 12 contract differs")
    if document.get("private_material") != r46.get("private_material") or document.get(
        "verification_scope"
    ) != r46.get("verification_scope"):
        raise TrustedRuntimeError("r47 verification policy differs")
    expected_roles = _discover_r47_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R47_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r47 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r47 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r47 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r47 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r47 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R47_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r48(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r48 and its r47 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r48 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r48 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r48 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r48 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v48"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260905-r48"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_POST_REVIEW_SECURITY_GOVERNANCE_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R47_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R47_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R47_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r48 source-binding amendment identity differs")
    r47 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R47_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R47_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R47_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R47_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r47.get("authority"):
        raise TrustedRuntimeError("r48 paper-only authority differs")
    if document.get("phase12_contract") != r47.get("phase12_contract"):
        raise TrustedRuntimeError("r48 Phase 12 contract differs")
    if document.get("private_material") != r47.get("private_material") or document.get(
        "verification_scope"
    ) != r47.get("verification_scope"):
        raise TrustedRuntimeError("r48 verification policy differs")
    expected_roles = _discover_r48_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R48_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r48 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r48 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r48 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r48 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r48 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R48_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r49(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r49 and its r48 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r49 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r49 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r49 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r49 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v49"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260905-r49"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_LINUX_CI_DIRECTORY_PROVISIONING_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R48_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R48_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r49 source-binding amendment identity differs")
    r48 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R48_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R48_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R48_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r48.get("authority"):
        raise TrustedRuntimeError("r49 paper-only authority differs")
    if document.get("phase12_contract") != r48.get("phase12_contract"):
        raise TrustedRuntimeError("r49 Phase 12 contract differs")
    if document.get("private_material") != r48.get("private_material") or document.get(
        "verification_scope"
    ) != r48.get("verification_scope"):
        raise TrustedRuntimeError("r49 verification policy differs")
    expected_roles = _discover_r49_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R49_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r49 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r49 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r49 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r49 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r49 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R49_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r50(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only r50 and its r49 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r50 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r50 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r50 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r50 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v50"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260908-r50"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_TESTS_ONLY_COVERAGE_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R49_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R49_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r50 source-binding amendment identity differs")
    r49 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R49_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R49_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R49_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r49.get("authority"):
        raise TrustedRuntimeError("r50 paper-only authority differs")
    if document.get("phase12_contract") != r49.get("phase12_contract"):
        raise TrustedRuntimeError("r50 Phase 12 contract differs")
    if document.get("private_material") != r49.get("private_material") or document.get(
        "verification_scope"
    ) != r49.get("verification_scope"):
        raise TrustedRuntimeError("r50 verification policy differs")
    expected_roles = _discover_r50_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R50_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r50 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r50 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r50 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r50 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r50 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R50_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r51(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify current additive paper-only r51 and its r50 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r51 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r51 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r51 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r51 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v51"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260908-r51"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_TESTS_ONLY_COVERAGE_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R50_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R50_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r51 source-binding amendment identity differs")
    r50 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R50_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R50_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R50_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r50.get("authority"):
        raise TrustedRuntimeError("r51 paper-only authority differs")
    if document.get("phase12_contract") != r50.get("phase12_contract"):
        raise TrustedRuntimeError("r51 Phase 12 contract differs")
    if document.get("private_material") != r50.get("private_material") or document.get(
        "verification_scope"
    ) != r50.get("verification_scope"):
        raise TrustedRuntimeError("r51 verification policy differs")
    expected_roles = _discover_r51_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R51_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r51 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r51 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r51 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r51 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r51 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R51_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r52(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify current additive paper-only r52 and its r51 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r52 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r52 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r52 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r52 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v52"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260908-r52"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PHASE_13_RELIABILITY_SCANNER_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R51_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R51_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r52 source-binding amendment identity differs")
    r51 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R51_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R51_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R51_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R51_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r51.get("authority"):
        raise TrustedRuntimeError("r52 paper-only authority differs")
    if document.get("phase12_contract") != r51.get("phase12_contract"):
        raise TrustedRuntimeError("r52 Phase 12 contract differs")
    if document.get("private_material") != r51.get("private_material") or document.get(
        "verification_scope"
    ) != r51.get("verification_scope"):
        raise TrustedRuntimeError("r52 verification policy differs")
    expected_roles = _discover_r52_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R52_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r52 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r52 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r52 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r52 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r52 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R52_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r53(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify current additive paper-only r53 and its r52 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r53 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r53 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r53 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r53 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v53"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260908-r53"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PHASE_13_RELIABILITY_SCANNER_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R52_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R52_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r53 source-binding amendment identity differs")
    r52 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R52_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R52_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R52_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R52_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r52.get("authority"):
        raise TrustedRuntimeError("r53 paper-only authority differs")
    if document.get("phase12_contract") != r52.get("phase12_contract"):
        raise TrustedRuntimeError("r53 Phase 12 contract differs")
    if document.get("private_material") != r52.get("private_material") or document.get(
        "verification_scope"
    ) != r52.get("verification_scope"):
        raise TrustedRuntimeError("r53 verification policy differs")
    expected_roles = _discover_r53_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R53_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r53 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r53 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r53 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r53 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r53 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R53_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r54(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify current additive paper-only r54 and its r53 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r54 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r54 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r54 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r54 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v54"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260908-r54"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PHASE_13_RELIABILITY_SCANNER_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R53_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R53_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r54 source-binding amendment identity differs")
    r53 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R53_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R53_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R53_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R53_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r53.get("authority"):
        raise TrustedRuntimeError("r54 paper-only authority differs")
    if document.get("phase12_contract") != r53.get("phase12_contract"):
        raise TrustedRuntimeError("r54 Phase 12 contract differs")
    if document.get("private_material") != r53.get("private_material") or document.get(
        "verification_scope"
    ) != r53.get("verification_scope"):
        raise TrustedRuntimeError("r54 verification policy differs")
    expected_roles = _discover_r54_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R54_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r54 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r54 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r54 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r54 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r54 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R54_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r55(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify current additive paper-only r55 and its r54 predecessor DAG."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r55 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r55 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r55 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r55 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v55"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260908-r55"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_PHASE_13_RELIABILITY_SCANNER_CLOSURE"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R54_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R54_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r55 source-binding amendment identity differs")
    r54 = _verify_r24_predecessor_artifact_dag(
        root,
        relative=R54_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R54_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R54_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R54_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    if document.get("authority") != r54.get("authority"):
        raise TrustedRuntimeError("r55 paper-only authority differs")
    if document.get("phase12_contract") != r54.get("phase12_contract"):
        raise TrustedRuntimeError("r55 Phase 12 contract differs")
    if document.get("private_material") != r54.get("private_material") or document.get(
        "verification_scope"
    ) != r54.get("verification_scope"):
        raise TrustedRuntimeError("r55 verification policy differs")
    expected_roles = _discover_r55_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R55_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r55 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r55 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r55 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r55 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r55 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R55_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r56(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify historical additive paper-only R56 and its immutable R55 predecessor."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r56 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r56 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r56 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r56 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v56"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260909-r56"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RENDER_SHUTDOWN_RECOVERY_20260909"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R55_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R55_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r56 source-binding amendment identity differs")
    _verify_r24_predecessor_artifact_dag(
        root,
        relative=R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R55_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R55_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R55_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    r55_document = _parse_sealed_json(
        _read_sealed_public_file(
            root,
            R55_SOURCE_BINDING_AMENDMENT_MANIFEST,
            maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
            label="r55 source-binding amendment",
        ),
        "r55 source-binding amendment",
    )
    if document.get("authority") != r55_document.get("authority"):
        raise TrustedRuntimeError("r56 paper-only authority differs")
    if document.get("phase12_contract") != r55_document.get("phase12_contract"):
        raise TrustedRuntimeError("r56 Phase 12 contract differs")
    if document.get("private_material") != r55_document.get("private_material") or document.get(
        "verification_scope"
    ) != r55_document.get("verification_scope"):
        raise TrustedRuntimeError("r56 verification policy differs")
    expected_roles = _discover_r56_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R56_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r56 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r56 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r56 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r56 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r56 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R56_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r57(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify current additive paper-only R57 and its immutable R56 predecessor."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r57 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r57 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r57 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r57 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v57"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260910-r57"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_RENDER_STARTUP_REPAIR_20260910"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not str(document.get("approval_timestamp_utc")).startswith("2026-09-10T")
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R56_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R56_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r57 source-binding amendment identity differs")
    _verify_r24_predecessor_artifact_dag(
        root,
        relative=R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R56_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R56_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R56_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    r56_document = _parse_sealed_json(
        _read_sealed_public_file(
            root,
            R56_SOURCE_BINDING_AMENDMENT_MANIFEST,
            maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
            label="r56 source-binding amendment",
        ),
        "r56 source-binding amendment",
    )
    if document.get("authority") != r56_document.get("authority"):
        raise TrustedRuntimeError("r57 paper-only authority differs")
    if document.get("phase12_contract") != r56_document.get("phase12_contract"):
        raise TrustedRuntimeError("r57 Phase 12 contract differs")
    if document.get("private_material") != r56_document.get("private_material") or document.get(
        "verification_scope"
    ) != r56_document.get("verification_scope"):
        raise TrustedRuntimeError("r57 verification policy differs")
    expected_roles = _discover_r57_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R57_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r57 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r57 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r57 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r57 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r57 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R57_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment_r61(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify current additive paper-only R61 and its immutable R57 predecessor."""

    root = Path(repository_root).resolve()
    raw = _read_sealed_public_file(
        root,
        R61_SOURCE_BINDING_AMENDMENT_MANIFEST,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label="r61 source-binding amendment",
    )
    document = _parse_sealed_json(raw, "r61 source-binding amendment")
    if set(document) != {
        "schema_version",
        "manifest_id",
        "status",
        "approval_origin",
        "approval_timestamp_utc",
        "reason",
        "immutable_predecessor",
        "authority",
        "phase12_contract",
        "bound_files",
        "private_material",
        "verification_scope",
        "integrity",
    }:
        raise TrustedRuntimeError("r61 source-binding amendment schema differs")
    claimed = _verify_canonical_integrity(
        document, expected_content_sha256=None, label="r61 source-binding amendment"
    )
    reason = document.get("reason")
    if (
        document.get("schema_version") != "strategy-v1-runtime-v9-source-amendment-v61"
        or document.get("manifest_id")
        != "strategy-v1-runtime-v9-source-amendment-20260914-r61"
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or document.get("approval_origin")
        != "HUMAN_AUTHORIZED_STARTUP_ONLY_RECOVERY_20260914"
        or re.fullmatch(
            r"20[0-9]{2}-[01][0-9]-[0-3][0-9]T[0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z",
            str(document.get("approval_timestamp_utc")),
        )
        is None
        or not str(document.get("approval_timestamp_utc")).startswith("2026-09-14T")
        or not isinstance(reason, str)
        or not 1 <= len(reason) <= 500
        or any(character in reason for character in "\x00\r\n")
        or document.get("immutable_predecessor")
        != {
            "path": R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
            "manifest_byte_sha256": PINNED_R57_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
            "content_sha256": PINNED_R57_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
        }
    ):
        raise TrustedRuntimeError("r61 source-binding amendment identity differs")
    _verify_r24_predecessor_artifact_dag(
        root,
        relative=R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
        expected_length=PINNED_R57_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES,
        expected_byte_sha256=PINNED_R57_SOURCE_BINDING_AMENDMENT_BYTE_SHA256,
        expected_content_sha256=PINNED_R57_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256,
    )
    r57_document = _parse_sealed_json(
        _read_sealed_public_file(
            root,
            R57_SOURCE_BINDING_AMENDMENT_MANIFEST,
            maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
            label="r57 source-binding amendment",
        ),
        "r57 source-binding amendment",
    )
    if document.get("authority") != r57_document.get("authority"):
        raise TrustedRuntimeError("r61 paper-only authority differs")
    if document.get("phase12_contract") != r57_document.get("phase12_contract"):
        raise TrustedRuntimeError("r61 Phase 12 contract differs")
    if document.get("private_material") != r57_document.get("private_material") or document.get(
        "verification_scope"
    ) != r57_document.get("verification_scope"):
        raise TrustedRuntimeError("r61 verification policy differs")
    expected_roles = _discover_r61_bound_file_roles(
        root,
        excluded_bound_files=_source_binding_topology_exclusions(
            R61_SOURCE_BINDING_AMENDMENT_MANIFEST
        ),
    )
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not 10 <= len(rows) <= 4_096:
        raise TrustedRuntimeError("r61 bound-file set is invalid")
    observed: dict[str, Mapping[str, object]] = {}
    for row in rows:
        if not isinstance(row, Mapping) or set(row) != {
            "path",
            "role",
            "length_bytes",
            "sha256",
        }:
            raise TrustedRuntimeError("r61 bound-file row is invalid")
        relative = row.get("path")
        role = row.get("role")
        if (
            not isinstance(relative, str)
            or relative in observed
            or expected_roles.get(relative) != role
        ):
            raise TrustedRuntimeError("r61 bound-file set is ambiguous or differs")
        _verify_current_bound_file(
            root,
            relative=relative,
            expected_length=row.get("length_bytes"),
            expected_sha256=row.get("sha256"),
            label="r61 bound file",
        )
        observed[relative] = row
    if tuple(observed) != tuple(expected_roles):
        raise TrustedRuntimeError("r61 bound-file set differs")
    return SourceBindingAmendment(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        replacements=_r24_parent_replacements(root, observed),
        path=root.joinpath(*PurePosixPath(R61_SOURCE_BINDING_AMENDMENT_MANIFEST).parts),
    )


def _load_source_binding_amendment(
    *, repository_root: Path
) -> SourceBindingAmendment:
    """Verify the current startup-only source successor without model changes."""

    return _load_source_binding_amendment_r61(repository_root=repository_root)


def _load_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
    manifest_relative: str,
    manifest_label: str,
    loader: Callable[..., SourceBindingAmendment],
) -> bytes:
    """Verify one exact bound row after a selected complete closure passes."""

    root = Path(repository_root).resolve()
    loader(repository_root=root)
    manifest_raw = _read_sealed_public_file(
        root,
        manifest_relative,
        maximum_bytes=MAX_STRATEGY_MANIFEST_BYTES,
        label=manifest_label,
    )
    document = _parse_sealed_json(manifest_raw, manifest_label)
    rows = document.get("bound_files")
    matches = (
        [
            row
            for row in rows
            if isinstance(row, Mapping) and row.get("path") == relative_path
        ]
        if isinstance(rows, list)
        else []
    )
    if len(matches) != 1:
        raise TrustedRuntimeError(f"{manifest_label.removesuffix(' source-binding amendment')} requested bound file is unavailable")
    row = matches[0]
    raw = _read_sealed_public_file(
        root,
        relative_path,
        maximum_bytes=MAX_STRATEGY_BOUND_FILE_BYTES,
        label=f"{manifest_label.removesuffix(' source-binding amendment')} requested bound file",
    )
    expected_length = row.get("length_bytes")
    expected_sha256 = row.get("sha256")
    if (
        isinstance(expected_length, bool)
        or not isinstance(expected_length, int)
        or len(raw) != expected_length
        or not isinstance(expected_sha256, str)
        or re.fullmatch(r"[0-9a-f]{64}", expected_sha256) is None
        or not secrets.compare_digest(hashlib.sha256(raw).hexdigest(), expected_sha256)
    ):
        raise TrustedRuntimeError(f"{manifest_label.removesuffix(' source-binding amendment')} requested bound file integrity differs")
    return raw


def load_latest_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one current file only after the latest complete closure verifies.

    Older research manifests still authenticate their immutable lineage, but
    a later additive runtime seal can legitimately supersede a file they once
    treated as current.  This helper supplies that narrow bridge without
    accepting a self-computed hash: r61's complete fixed closure and every
    current byte are verified first, then this exact row is checked again.
    """

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r61 source-binding amendment",
        loader=_load_source_binding_amendment,
    )


def load_r50_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r50 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R50_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r50 source-binding amendment",
        loader=_load_source_binding_amendment_r50,
    )


def load_r49_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r49 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R49_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r49 source-binding amendment",
        loader=_load_source_binding_amendment_r49,
    )


def load_r48_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r48 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R48_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r48 source-binding amendment",
        loader=_load_source_binding_amendment_r48,
    )


def load_r47_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r47 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R47_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r47 source-binding amendment",
        loader=_load_source_binding_amendment_r47,
    )


def load_r43_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r43 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R43_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r43 source-binding amendment",
        loader=_load_source_binding_amendment_r43,
    )


def load_r42_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r42 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R42_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r42 source-binding amendment",
        loader=_load_source_binding_amendment_r42,
    )


def load_r41_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r41 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R41_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r41 source-binding amendment",
        loader=_load_source_binding_amendment_r41,
    )


def load_r40_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r40 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R40_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r40 source-binding amendment",
        loader=_load_source_binding_amendment_r40,
    )


def load_r39_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r39 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R39_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r39 source-binding amendment",
        loader=_load_source_binding_amendment_r39,
    )


def load_r38_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r38 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R38_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r38 source-binding amendment",
        loader=_load_source_binding_amendment_r38,
    )


def load_r37_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r37 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R37_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r37 source-binding amendment",
        loader=_load_source_binding_amendment_r37,
    )


def load_r36_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Return one file from the immutable historical r36 closure."""

    return _load_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
        manifest_relative=R36_SOURCE_BINDING_AMENDMENT_MANIFEST,
        manifest_label="r36 source-binding amendment",
        loader=_load_source_binding_amendment_r36,
    )


def load_r24_current_bound_file(
    *,
    repository_root: Path,
    relative_path: str,
) -> bytes:
    """Compatibility alias for the latest complete source-closure helper."""

    return load_latest_current_bound_file(
        repository_root=repository_root,
        relative_path=relative_path,
    )


def load_production_runtime_v9_binding(
    *,
    repository_root: Path,
) -> ProductionRuntimeV9Binding:
    """Verify the separately sealed paper-only V9 production composition."""

    root = Path(repository_root).resolve()
    path = root.joinpath(*PurePosixPath(PRODUCTION_RUNTIME_V9_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError(
            "sealed production runtime V9 manifest is unavailable"
        )
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError(
            "sealed production runtime V9 manifest size is invalid"
        )
    if not secrets.compare_digest(
        hashlib.sha256(raw).hexdigest(),
        PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256,
    ):
        raise TrustedRuntimeError("sealed production runtime V9 parent bytes changed")
    amendment = _load_source_binding_amendment(repository_root=root)
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "sealed production runtime V9 manifest is invalid JSON"
        ) from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("sealed production runtime V9 root is invalid")
    integrity = document.get("integrity")
    bindings = document.get("file_bindings")
    if not isinstance(integrity, Mapping) or not isinstance(bindings, list):
        raise TrustedRuntimeError("sealed production runtime V9 binding is invalid")
    claimed = str(integrity.get("content_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    authority = document.get("authority")
    strategy_specification_sha256 = document.get("strategy_specification_sha256")
    if (
        re.fullmatch(r"[0-9a-f]{64}", claimed) is None
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version") != "production-paper-runtime-v9"
        or document.get("manifest_id") != "alpaca-adaptive-production-runtime-v9"
        or document.get("status") != "SEALED_PAPER_ONLY"
        or not isinstance(authority, Mapping)
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("live_money_execution") != LIVE_MONEY_AUTHORITY
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("strategy_edge") != "NO_EDGE_CLAIM"
        or re.fullmatch(r"[0-9a-f]{64}", str(strategy_specification_sha256)) is None
    ):
        raise TrustedRuntimeError(
            "sealed production runtime V9 manifest integrity did not verify"
        )

    observed_paths: list[str] = []
    for row in bindings:
        if not isinstance(row, Mapping):
            raise TrustedRuntimeError(
                "sealed production runtime V9 file row is invalid"
            )
        relative_text = row.get("path")
        expected_length = row.get("length_bytes")
        expected_sha256 = row.get("sha256")
        if not isinstance(relative_text, str):
            raise TrustedRuntimeError("sealed production runtime V9 path is invalid")
        observed_paths.append(relative_text)
        if (
            relative_text not in PRODUCTION_RUNTIME_V9_FILES
            or isinstance(expected_length, bool)
            or not isinstance(expected_length, int)
            or not 1 <= expected_length <= MAX_STRATEGY_BOUND_FILE_BYTES
            or re.fullmatch(r"[0-9a-f]{64}", str(expected_sha256)) is None
        ):
            raise TrustedRuntimeError(
                "sealed production runtime V9 file row is invalid"
            )
        candidate = root.joinpath(*PurePosixPath(relative_text).parts)
        try:
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(root)
            if (
                resolved != candidate
                or candidate.is_symlink()
                or not candidate.is_file()
                or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
            ):
                raise TrustedRuntimeError(
                    "sealed production runtime V9 file is unavailable or unsafe"
                )
            body = candidate.read_bytes()
        except (OSError, ValueError) as exc:
            raise TrustedRuntimeError(
                "sealed production runtime V9 file is unavailable or unsafe"
            ) from exc
        actual_sha256 = hashlib.sha256(body).hexdigest()
        if len(body) != expected_length or not secrets.compare_digest(
            actual_sha256, str(expected_sha256)
        ):
            replacement = amendment.replacements.get(
                ("runtime_v9", "file_bindings", relative_text)
            )
            if (
                not isinstance(replacement, Mapping)
                or replacement.get("prior_length_bytes") != expected_length
                or replacement.get("prior_sha256") != expected_sha256
                or replacement.get("effective_length_bytes") != len(body)
                or replacement.get("effective_sha256") != actual_sha256
            ):
                raise TrustedRuntimeError(
                    "sealed production runtime V9 file integrity did not verify"
                )
    if tuple(observed_paths) != PRODUCTION_RUNTIME_V9_FILES:
        raise TrustedRuntimeError("sealed production runtime V9 file set is invalid")
    return ProductionRuntimeV9Binding(
        content_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        strategy_specification_sha256=str(strategy_specification_sha256),
        path=path,
    )


def _verify_frozen_strategy_file_bindings(
    document: Mapping[str, object],
    *,
    repository_root: Path,
    manifest_path: Path,
    amendment: SourceBindingAmendment,
) -> None:
    """Re-prove every sealed document, source, test, and fixture byte binding."""

    groups = (
        "document_bindings",
        "source_bindings",
        "test_and_fixture_bindings",
    )
    observed_paths: set[str] = set()
    applied_replacements: set[tuple[str, str, str]] = set()
    total = 0
    for group in groups:
        rows = document.get(group)
        if not isinstance(rows, list) or not rows:
            raise TrustedRuntimeError(f"sealed Strategy V1 {group} are unavailable")
        total += len(rows)
        if total > MAX_STRATEGY_BOUND_FILES:
            raise TrustedRuntimeError("sealed Strategy V1 binding count is invalid")
        for row in rows:
            if not isinstance(row, Mapping):
                raise TrustedRuntimeError("sealed Strategy V1 file binding is invalid")
            relative_text = row.get("path")
            expected_length = row.get("length_bytes")
            expected_sha256 = row.get("sha256")
            if (
                not isinstance(relative_text, str)
                or not 1 <= len(relative_text) <= 240
                or re.fullmatch(r"[A-Za-z0-9_.\-/]+", relative_text) is None
            ):
                raise TrustedRuntimeError("sealed Strategy V1 binding path is invalid")
            relative = PurePosixPath(relative_text)
            if (
                relative.is_absolute()
                or relative.as_posix() != relative_text
                or any(part in {"", ".", ".."} for part in relative.parts)
                or relative_text in observed_paths
            ):
                raise TrustedRuntimeError("sealed Strategy V1 binding path is invalid")
            observed_paths.add(relative_text)

            allowed_path = (
                (
                    group == "document_bindings"
                    and relative.parts[0] == "docs"
                    and relative.suffix == ".md"
                )
                or (
                    group == "source_bindings"
                    and (
                        (relative.parts[0] == "alpaca_bot" and relative.suffix == ".py")
                        or relative_text
                        == "artifacts/research/percentage_equity_risk_policy_v8_manifest.json"
                    )
                )
                or (
                    group == "test_and_fixture_bindings"
                    and relative.parts[0] == "tests"
                    and relative.suffix in {".py", ".json"}
                )
            )
            if not allowed_path:
                raise TrustedRuntimeError(
                    "sealed Strategy V1 binding leaves its fixed public scope"
                )
            if (
                isinstance(expected_length, bool)
                or not isinstance(expected_length, int)
                or not 1 <= expected_length <= MAX_STRATEGY_BOUND_FILE_BYTES
                or not isinstance(expected_sha256, str)
                or re.fullmatch(r"[0-9a-f]{64}", expected_sha256) is None
            ):
                raise TrustedRuntimeError("sealed Strategy V1 file binding is invalid")

            candidate = repository_root.joinpath(*relative.parts)
            try:
                resolved = candidate.resolve(strict=True)
                resolved.relative_to(repository_root)
                if (
                    resolved != candidate
                    or resolved == manifest_path
                    or candidate.is_symlink()
                    or not candidate.is_file()
                    or candidate.stat().st_size > MAX_STRATEGY_BOUND_FILE_BYTES
                ):
                    raise TrustedRuntimeError(
                        "sealed Strategy V1 bound file is unavailable or unsafe"
                    )
                body = candidate.read_bytes()
            except (OSError, ValueError) as exc:
                raise TrustedRuntimeError(
                    "sealed Strategy V1 bound file is unavailable or unsafe"
                ) from exc
            actual_sha256 = hashlib.sha256(body).hexdigest()
            if len(body) != expected_length or not secrets.compare_digest(
                actual_sha256, expected_sha256
            ):
                key = ("strategy_v1", group, relative_text)
                replacement = amendment.replacements.get(key)
                if (
                    not isinstance(replacement, Mapping)
                    or replacement.get("prior_length_bytes") != expected_length
                    or replacement.get("prior_sha256") != expected_sha256
                    or replacement.get("effective_length_bytes") != len(body)
                    or replacement.get("effective_sha256") != actual_sha256
                ):
                    raise TrustedRuntimeError(
                        "sealed Strategy V1 bound file integrity did not verify"
                    )
                applied_replacements.add(key)
    expected_replacements = {
        key
        for key in SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS
        if key[0] == "strategy_v1"
    }
    if applied_replacements != expected_replacements:
        raise TrustedRuntimeError(
            "sealed Strategy V1 source amendment application is incomplete"
        )


def load_frozen_strategy_manifest_binding(
    *,
    repository_root: Path,
) -> FrozenStrategyManifestBinding:
    """Verify and return the content binding for the sealed Strategy V1 manifest."""

    path = (
        Path(repository_root).resolve()
        / "artifacts"
        / "research"
        / "strategy_specification_v1_manifest.json"
    )
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("sealed Strategy V1 manifest is unavailable")
    raw = path.read_bytes()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES:
        raise TrustedRuntimeError("sealed Strategy V1 manifest size is invalid")
    if not secrets.compare_digest(
        hashlib.sha256(raw).hexdigest(),
        PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256,
    ):
        raise TrustedRuntimeError("sealed Strategy V1 parent bytes changed")
    amendment = _load_source_binding_amendment(
        repository_root=Path(repository_root).resolve()
    )
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError(
            "sealed Strategy V1 manifest is invalid JSON"
        ) from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("sealed Strategy V1 manifest root is invalid")
    integrity = document.get("integrity")
    if not isinstance(integrity, Mapping):
        raise TrustedRuntimeError("sealed Strategy V1 integrity record is missing")
    claimed = str(integrity.get("specification_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    if (
        len(claimed) != 64
        or any(character not in "0123456789abcdef" for character in claimed)
        or hashlib.sha256(canonical).hexdigest() != claimed
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version") != "strategy-specification-manifest-v1"
        or document.get("manifest_id") != "alpaca-adaptive-strategy-specification-v1"
        or document.get("strategy_id") != STRATEGY_ID
        or document.get("specification_status") != "FROZEN_V1"
        or document.get("research_status") != "PRE_REGISTERED_EXPERIMENT"
        or document.get("edge_status") != "NO_EDGE_CLAIM"
    ):
        raise TrustedRuntimeError(
            "sealed Strategy V1 manifest integrity did not verify"
        )
    _verify_frozen_strategy_file_bindings(
        document,
        repository_root=Path(repository_root).resolve(),
        manifest_path=path,
        amendment=amendment,
    )
    return FrozenStrategyManifestBinding(
        specification_sha256=claimed,
        manifest_byte_sha256=hashlib.sha256(raw).hexdigest(),
        path=path,
    )


def _verify_registered_v1r2_ledger(*, repository_root: Path) -> None:
    """Verify the append-only ledger chain and the exact V1R2 registration."""

    root = Path(repository_root).resolve()
    candidate = root.joinpath(*PurePosixPath(STRATEGY_EXPERIMENT_LEDGER).parts)
    try:
        path = candidate.resolve(strict=True)
        path.relative_to(root)
        if (
            path != candidate
            or candidate.is_symlink()
            or not candidate.is_file()
            or not 1 <= candidate.stat().st_size <= MAX_STRATEGY_MANIFEST_BYTES
        ):
            raise TrustedRuntimeError(
                "strategy experiment ledger is unavailable or unsafe"
            )
        raw = candidate.read_bytes()
    except (OSError, ValueError) as exc:
        raise TrustedRuntimeError(
            "strategy experiment ledger is unavailable or unsafe"
        ) from exc

    previous: str | None = None
    matched: Mapping[str, object] | None = None
    try:
        lines = raw.decode("utf-8").splitlines()
    except UnicodeError as exc:
        raise TrustedRuntimeError("strategy experiment ledger is not UTF-8") from exc
    if not lines or any(not line.strip() for line in lines):
        raise TrustedRuntimeError("strategy experiment ledger framing is invalid")
    for line in lines:
        try:
            record = json.loads(line)
        except json.JSONDecodeError as exc:
            raise TrustedRuntimeError(
                "strategy experiment ledger contains invalid JSON"
            ) from exc
        if not isinstance(record, Mapping):
            raise TrustedRuntimeError("strategy experiment ledger record is invalid")
        claimed = str(record.get("record_sha256", ""))
        material = {
            key: value for key, value in record.items() if key != "record_sha256"
        }
        try:
            canonical = json.dumps(
                material,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise TrustedRuntimeError(
                "strategy experiment ledger record is not canonicalizable"
            ) from exc
        if (
            re.fullmatch(r"[0-9a-f]{64}", claimed) is None
            or not secrets.compare_digest(
                hashlib.sha256(canonical).hexdigest(),
                claimed,
            )
            or record.get("record_hash_scope")
            != "canonical_json_excluding_record_sha256"
            or record.get("previous_record_sha256") != previous
        ):
            raise TrustedRuntimeError(
                "strategy experiment ledger hash chain did not verify"
            )
        if secrets.compare_digest(
            claimed,
            PINNED_REGISTERED_V1R2_LEDGER_RECORD_SHA256,
        ):
            if matched is not None:
                raise TrustedRuntimeError("registered V1R2 ledger record is duplicated")
            matched = record
        previous = claimed

    if (
        matched is None
        or matched.get("ledger_schema_version") != "strategy-experiment-ledger-v1"
        or matched.get("ledger_scope") != "LIFETIME_GLOBAL"
        or matched.get("record_type") != "TRIAL_REGISTERED"
        or matched.get("trial_id") != "ORB_30M_EXPIRY_5M_V1R2"
        or matched.get("registration_origin") != "HUMAN_PRE_REGISTERED"
        or matched.get("result_status") != "NOT_EVALUATED"
        or matched.get("specification_status") != "PRE_REGISTERED_V1R2"
        or matched.get("specification_manifest_path") != REGISTERED_V1R2_MANIFEST
        or matched.get("manifest_byte_sha256")
        != PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256
        or matched.get("specification_sha256")
        != PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256
        or matched.get("adaptive_champion") != "NO_TRADE"
        or matched.get("edge_status") != "NO_EDGE_CLAIM"
        or matched.get("swing_execution_authority") != "DISABLED_RESEARCH_ONLY"
        or matched.get("live_money_execution") != "FORBIDDEN"
    ):
        raise TrustedRuntimeError("registered V1R2 ledger binding did not verify")


def load_registered_v1r2_manifest_binding(
    *,
    repository_root: Path,
) -> FrozenStrategyManifestBinding:
    """Verify the preregistered V1R2 successor and its immutable V1 parent."""

    root = Path(repository_root).resolve()
    predecessor = load_frozen_strategy_manifest_binding(repository_root=root)
    path = root.joinpath(*PurePosixPath(REGISTERED_V1R2_MANIFEST).parts)
    if path.is_symlink() or not path.is_file():
        raise TrustedRuntimeError("registered V1R2 manifest is unavailable")
    raw = path.read_bytes()
    byte_sha256 = hashlib.sha256(raw).hexdigest()
    if not 1 <= len(raw) <= MAX_STRATEGY_MANIFEST_BYTES or not secrets.compare_digest(
        byte_sha256,
        PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256,
    ):
        raise TrustedRuntimeError("registered V1R2 manifest bytes changed")
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise TrustedRuntimeError("registered V1R2 manifest is invalid JSON") from exc
    if not isinstance(document, Mapping):
        raise TrustedRuntimeError("registered V1R2 manifest root is invalid")
    integrity = document.get("integrity")
    parent = document.get("immutable_predecessor")
    registration = document.get("registration")
    authority = document.get("authority")
    fixed = document.get("fixed_parameters")
    if (
        not isinstance(integrity, Mapping)
        or not isinstance(parent, Mapping)
        or not isinstance(registration, Mapping)
        or not isinstance(authority, Mapping)
        or not isinstance(fixed, Mapping)
    ):
        raise TrustedRuntimeError("registered V1R2 manifest structure is invalid")
    claimed = str(integrity.get("specification_sha256", ""))
    material = {key: value for key, value in document.items() if key != "integrity"}
    canonical = json.dumps(
        material,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")
    entry = fixed.get("entry")
    universe = fixed.get("universe")
    session = fixed.get("session")
    exit_policy = fixed.get("exit")
    risk = fixed.get("risk")
    data_feed = document.get("data_feed_assumptions")
    if (
        not isinstance(entry, Mapping)
        or not isinstance(universe, Mapping)
        or not isinstance(session, Mapping)
        or not isinstance(exit_policy, Mapping)
        or not isinstance(risk, Mapping)
        or not isinstance(data_feed, Mapping)
        or not secrets.compare_digest(
            hashlib.sha256(canonical).hexdigest(),
            PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256,
        )
        or not secrets.compare_digest(
            claimed,
            PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256,
        )
        or integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or integrity.get("content_address") != f"sha256:{claimed}"
        or document.get("schema_version") != "strategy-specification-manifest-v1r2"
        or document.get("manifest_id") != "alpaca-adaptive-strategy-specification-v1r2"
        or document.get("strategy_id") != STRATEGY_ID
        or document.get("strategy_version") != "REGISTERED_V1R2"
        or document.get("specification_status") != "PRE_REGISTERED_V1R2"
        or document.get("research_status") != "PRE_REGISTERED_SUCCESSOR_TRIAL"
        or document.get("edge_status") != "NO_EDGE_CLAIM"
        or registration.get("origin") != "HUMAN_PRE_REGISTERED"
        or registration.get("calibration_evidence_used_to_select_parameters")
        is not True
        or registration.get("calibration_evidence_classification")
        != "NON_INDEPENDENT_PARAMETER_SELECTION_EVIDENCE"
        or parent.get("path")
        != "artifacts/research/strategy_specification_v1_manifest.json"
        or parent.get("manifest_byte_sha256") != predecessor.manifest_byte_sha256
        or parent.get("specification_sha256") != predecessor.specification_sha256
        or authority.get("paper_endpoint") != PAPER_HOST
        or authority.get("live_money_execution") != "FORBIDDEN"
        or authority.get("live_money_route") != "STRUCTURALLY_ABSENT_OR_UNREACHABLE"
        or authority.get("adaptive_champion") != "NO_TRADE"
        or authority.get("swing_execution_authority") != "DISABLED_RESEARCH_ONLY"
        or universe.get("symbols") != ["SPY", "QQQ", "IWM", "DIA"]
        or session.get("opening_range_minutes") != 30
        or session.get("bar_interval_seconds") != 60
        or session.get("signal_expiry_minutes") != 5
        or entry.get("minimum_relative_volume") != "1.10"
        or entry.get("eligible_regimes") != ["risk_on", "range_bound"]
        or entry.get("maximum_quote_age_seconds") != 5
        or entry.get("maximum_feature_age_seconds") != 300
        or entry.get("maximum_spread_bps") != "20"
        or exit_policy.get("stop_loss_bps_below_modeled_entry") != "40"
        or exit_policy.get("take_profit_bps_above_modeled_entry") != "80"
        or exit_policy.get("maximum_holding_minutes") != 60
        or risk.get("execution_drift_headroom_factor") != "0.995"
        or data_feed.get("feed") != "IEX"
    ):
        raise TrustedRuntimeError("registered V1R2 manifest integrity did not verify")
    _verify_registered_v1r2_ledger(repository_root=root)
    return FrozenStrategyManifestBinding(
        specification_sha256=claimed,
        manifest_byte_sha256=byte_sha256,
        path=path,
    )


def load_frozen_candidate_authority(
    strategy: object,
    *,
    repository_root: Path,
) -> object:
    """Verify the currently sealed V1 manifest and bind candidate proofs to it."""

    binding = load_frozen_strategy_manifest_binding(repository_root=repository_root)
    from .autonomous_canary import FrozenV1CandidateAuthority

    return FrozenV1CandidateAuthority(
        strategy,
        specification_sha256=binding.specification_sha256,
        manifest_byte_sha256=binding.manifest_byte_sha256,
    )


def _jsonable(value: object) -> object:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise TrustedRuntimeError("runtime timestamps must be timezone-aware")
        return value.astimezone(UTC).isoformat()
    if isinstance(value, Mapping):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_jsonable(item) for item in value]
    if value is None or isinstance(value, (str, int, bool)):
        return value
    raise TrustedRuntimeError("unsupported runtime receipt value")


def _canonical(value: object) -> str:
    return json.dumps(
        _jsonable(value), sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )


def _sha256(value: object) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _require_utc(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise TrustedRuntimeError(f"{name} must be timezone-aware")
    return value.astimezone(UTC)


def _read_private_runtime_env(path: Path) -> dict[str, str]:
    """Parse only the fixed repository file without consulting ambient env."""

    selected = Path(path).resolve()
    if selected.is_symlink() or not selected.is_file():
        raise TrustedRuntimeError("the fixed local credential file is unavailable")
    raw = selected.read_bytes()
    if not 1 <= len(raw) <= MAX_PRIVATE_ENV_BYTES:
        raise TrustedRuntimeError("the fixed local credential file is invalid")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise TrustedRuntimeError(
            "the fixed local credential file is not UTF-8"
        ) from None
    values: dict[str, str] = {}
    for line_number, raw_line in enumerate(text.splitlines(), 1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.lower().startswith("export ") or "=" not in line:
            raise TrustedRuntimeError(
                f"the fixed local credential file has invalid syntax at line {line_number}"
            )
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if not _ENV_KEY.fullmatch(key) or key in values:
            raise TrustedRuntimeError(
                "the fixed local credential file has an invalid or duplicate key"
            )
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[key] = value
    return values


def _require_private_paper_credentials(path: Path) -> tuple[str, str, Decimal | None]:
    values = _read_private_runtime_env(path)
    if values.get("AAB4_CREDENTIALS_ROTATED") != "true":
        raise TrustedRuntimeError("credential rotation is not confirmed")
    api_key = values.get("ALPACA_API_KEY", "")
    secret_key = values.get("ALPACA_SECRET_KEY", "")
    if (
        not api_key
        or not secret_key
        or api_key.startswith("<")
        or secret_key.startswith("<")
    ):
        raise TrustedRuntimeError("rotated Alpaca paper credentials are unavailable")
    ceiling_raw = values.get("AAB4_PAPER_RISK_CAPITAL_CEILING", "")
    if not ceiling_raw:
        ceiling = None
    else:
        try:
            ceiling = Decimal(ceiling_raw)
        except Exception:
            raise TrustedRuntimeError("paper risk capital ceiling is invalid") from None
        if not ceiling.is_finite() or ceiling <= 0:
            raise TrustedRuntimeError("paper risk capital ceiling is invalid")
    return api_key, secret_key, ceiling


def _derive_live_endpoint_reachability_from_local_config() -> bool:
    """Verify the offline config boundary and derive live reachability from it.

    This does not construct a client, inspect credentials, or contact Alpaca.
    It verifies that the one accepted trading origin is the exact paper host
    and that the corresponding live origin is rejected by the same runtime
    validator used by every order-capable configuration.
    """

    from .config import ConfigurationError, PAPER_TRADING_HOST, validate_paper_host

    try:
        selected = validate_paper_host(PAPER_HOST)
    except ConfigurationError as exc:
        raise TrustedRuntimeError(
            "local paper endpoint invariant did not verify"
        ) from exc
    if selected != PAPER_HOST or selected != PAPER_TRADING_HOST:
        raise TrustedRuntimeError("local paper endpoint constants diverged")

    live_candidate = PAPER_HOST.replace("paper-api", "api")
    try:
        validate_paper_host(live_candidate)
    except ConfigurationError:
        live_endpoint_reachable = selected == live_candidate
    else:
        live_endpoint_reachable = True
    if live_endpoint_reachable:
        raise TrustedRuntimeError(
            "local runtime configuration can reach the live trading endpoint"
        )
    return live_endpoint_reachable


def _derive_canary_stage_evidence(
    *,
    state_root: Path,
    specification_sha256: str,
    controller: AutonomyController,
    promotion_evidence_generation: int = 0,
    promotion_evidence_eligible_after_utc: datetime | None = None,
    promotion_governance_state_sha256: str | None = None,
) -> CanaryStageEvidence:
    """Derive promotion facts only from retained, content-addressed evidence."""

    if (
        isinstance(promotion_evidence_generation, bool)
        or not isinstance(promotion_evidence_generation, int)
        or promotion_evidence_generation < 0
    ):
        raise TrustedRuntimeError("promotion evidence generation is invalid")
    if promotion_evidence_generation == 0:
        if (
            promotion_evidence_eligible_after_utc is not None
            or promotion_governance_state_sha256 is not None
        ):
            raise TrustedRuntimeError(
                "initial promotion evidence generation cannot have a cutoff binding"
            )
        eligible_after = None
    else:
        if (
            promotion_evidence_eligible_after_utc is None
            or not isinstance(promotion_governance_state_sha256, str)
            or re.fullmatch(r"[0-9a-f]{64}", promotion_governance_state_sha256) is None
        ):
            raise TrustedRuntimeError("promotion evidence cutoff binding is invalid")
        eligible_after = _require_utc(
            promotion_evidence_eligible_after_utc,
            "promotion evidence cutoff",
        )

    terminals: dict[str, Mapping[str, object]] = {}
    verified_evidence = verify_promotion_session_evidence(
        state_root,
        required_risk_stage="PAPER_CANARY",
        required_risk_policy_sha256=PAPER_CANARY_RISK_POLICY_HASH,
        eligible_after_utc=eligible_after,
    )
    violations = verified_evidence.integrity_violations
    hard_breaches = 0
    specification_unchanged = True
    complete_reports = verified_evidence.complete
    for verified_receipt in verified_evidence.receipts:
        try:
            receipt = verified_receipt.payload
            if not isinstance(receipt, Mapping):
                raise TrustedRuntimeError("session receipt payload is invalid")
            session_date = receipt.get("session_date")
            status = receipt.get("status")
            reasons = receipt.get("reason_codes")
            if (
                not isinstance(session_date, str)
                or not isinstance(reasons, list)
                or any(not isinstance(value, str) for value in reasons)
            ):
                raise TrustedRuntimeError("session receipt fields are invalid")
            recorded_at_value = receipt.get("recorded_at_utc")
            if isinstance(recorded_at_value, Mapping) and set(recorded_at_value) == {
                "$datetime_utc"
            }:
                recorded_at_raw = recorded_at_value["$datetime_utc"]
            else:
                recorded_at_raw = recorded_at_value
            if not isinstance(recorded_at_raw, str):
                raise TrustedRuntimeError(
                    "session receipt recorded timestamp is invalid"
                )
            try:
                recorded_at = _require_utc(
                    datetime.fromisoformat(recorded_at_raw.replace("Z", "+00:00")),
                    "session receipt recorded timestamp",
                )
            except (TypeError, ValueError):
                raise TrustedRuntimeError(
                    "session receipt recorded timestamp is invalid"
                ) from None
            receipt_stage = receipt.get("active_risk_stage")
            receipt_policy_sha256 = receipt.get("risk_policy_sha256")
            registered_policy_sha256 = (
                _REGISTERED_DAY_RISK_POLICIES.get(receipt_stage)
                if isinstance(receipt_stage, str)
                else None
            )
            if (
                registered_policy_sha256 is None
                or receipt_policy_sha256 != registered_policy_sha256
            ):
                raise TrustedRuntimeError(
                    "session receipt risk stage binding is invalid"
                )
            if (
                receipt_stage != "PAPER_CANARY"
                or receipt_policy_sha256 != PAPER_CANARY_RISK_POLICY_HASH
                or (eligible_after is not None and recorded_at <= eligible_after)
            ):
                continue
            if "HARD_DAILY_LOSS_LIMIT" in reasons:
                hard_breaches += 1
            if receipt.get("specification_sha256") != specification_sha256:
                specification_unchanged = False
            if status not in {"COMPLETE", "NO_TRADE"}:
                violations += 1
                continue
            if receipt.get("official_context_session_date") != session_date:
                raise TrustedRuntimeError("session receipt official date differs")
            prior = terminals.get(session_date)
            if prior is not None and prior.get("status") != status:
                raise TrustedRuntimeError("session has conflicting terminal receipts")
            terminals[session_date] = receipt
        except Exception:
            violations += 1
            complete_reports = False

    stressed_shadow_retained = False
    report_path = Path(state_root) / "research" / "latest_report.json"
    if report_path.is_file() and not report_path.is_symlink():
        try:
            from .research import load_research_report

            report = load_research_report(report_path)
            scenarios = report.get("scenarios")
            scenario_names = (
                {
                    str(item.get("scenario"))
                    for item in scenarios
                    if isinstance(item, Mapping)
                }
                if isinstance(scenarios, list)
                else set()
            )
            stressed_shadow_retained = bool(
                {"base", "stressed", "severe"}.issubset(scenario_names)
                and report.get("paper_fills_used_as_alpha_labels") is False
            )
        except Exception:
            stressed_shadow_retained = False

    closed_trades = sum(
        1 for receipt in terminals.values() if receipt.get("status") == "COMPLETE"
    )
    no_trade_sessions = sum(
        1 for receipt in terminals.values() if receipt.get("status") == "NO_TRADE"
    )
    validated_states = {
        AutonomyState.DETERMINISTIC_CANARY_READY,
        AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
        AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
        AutonomyState.ADAPTIVE_CANARY_ACTIVE,
        AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
    }
    return CanaryStageEvidence(
        clean_regular_sessions=len(terminals),
        closed_owner_scoped_trades=closed_trades,
        retained_no_trade_sessions=no_trade_sessions,
        unresolved_integrity_violations=violations,
        complete_session_reports=complete_reports and bool(terminals),
        canary_hard_daily_limit_breaches=hard_breaches,
        strategy_specification_unchanged=(specification_unchanged and bool(terminals)),
        separate_paper_and_stressed_shadow_results=(
            bool(terminals) and stressed_shadow_retained
        ),
        live_endpoint_reachable=(
            _derive_live_endpoint_reachability_from_local_config()
        ),
        paper_lifecycle_validated=controller.status().state in validated_states,
        promotion_evidence_generation=promotion_evidence_generation,
        promotion_evidence_eligible_after_utc=eligible_after,
        promotion_governance_state_sha256=promotion_governance_state_sha256,
    )


@dataclass(frozen=True, slots=True)
class WorkflowSubprocessDiagnostic:
    """Bounded evidence for a worker failure, excluding arguments and raw data."""

    outcome: str
    process_exit_code: int | None
    stdout_bytes: int
    stderr_bytes: int
    stdout_excerpt: str
    stderr_excerpt: str
    stdout_truncated_or_redacted: bool
    stderr_truncated_or_redacted: bool

    def __post_init__(self) -> None:
        if self.outcome not in {"EXITED", "TIMED_OUT"}:
            raise TrustedRuntimeError("workflow diagnostic outcome is invalid")
        if self.outcome == "EXITED" and (
            isinstance(self.process_exit_code, bool)
            or not isinstance(self.process_exit_code, int)
        ):
            raise TrustedRuntimeError("exited workflow diagnostic needs an exit code")
        if self.outcome == "TIMED_OUT" and self.process_exit_code is not None:
            raise TrustedRuntimeError(
                "timed-out workflow diagnostic cannot claim an exit code"
            )
        for name in ("stdout_bytes", "stderr_bytes"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise TrustedRuntimeError("workflow diagnostic byte count is invalid")
        if not isinstance(self.stdout_truncated_or_redacted, bool) or not isinstance(
            self.stderr_truncated_or_redacted, bool
        ):
            raise TrustedRuntimeError("workflow diagnostic redaction flag is invalid")
        _validate_workflow_stdout_excerpt(self.stdout_excerpt)
        if self.stderr_excerpt not in {
            "",
            "[SANITIZED_NON_MACHINE_OUTPUT_REDACTED]",
        }:
            raise TrustedRuntimeError("workflow stderr diagnostic is not sanitized")

    def to_mapping(self) -> dict[str, object]:
        return {
            "schema_version": 1,
            "outcome": self.outcome,
            "process_exit_code": self.process_exit_code,
            "stdout_bytes": self.stdout_bytes,
            "stderr_bytes": self.stderr_bytes,
            "stdout_excerpt": self.stdout_excerpt,
            "stderr_excerpt": self.stderr_excerpt,
            "stdout_truncated_or_redacted": self.stdout_truncated_or_redacted,
            "stderr_truncated_or_redacted": self.stderr_truncated_or_redacted,
            "secret_values_included": False,
            "provider_response_payloads_included": False,
            "credential_bearing_arguments_included": False,
        }


_WORKFLOW_DIAGNOSTIC_MARKERS = frozenset(
    {
        "[NO_MACHINE_OUTPUT]",
        "[MACHINE_OUTPUT_INVALID_OR_OUT_OF_BOUNDS]",
    }
)
_WORKFLOW_DIAGNOSTIC_SAFE_MESSAGE = "offline research worker failed closed"
_WORKFLOW_DIAGNOSTIC_BOOLEAN_KEYS = frozenset(
    {
        "active_model_or_policy_mutated",
        "model_or_policy_mutated",
    }
)
_WORKFLOW_DIAGNOSTIC_INTEGER_VALUES = {
    "broker_clients_created": frozenset({0}),
    "orders_submitted": frozenset({0}),
    "provider_calls": frozenset({0}),
    "provider_writes": frozenset({0}),
    "schema_version": frozenset({1}),
}
_WORKFLOW_DIAGNOSTIC_IDENTIFIER_VALUES = {
    "error_type": frozenset(
        {
            "FixtureManifestError",
            "MetaDatasetCausalityError",
            "MetaDatasetError",
            "MetaTrainingError",
            "ResearchArtifactError",
            "ResearchCausalityError",
            "ResearchError",
            "ResearchStatisticsError",
            "ResearchWorkerError",
            "TimeoutExpired",
            "WorkflowOutputBoundsError",
            "WorkflowOutputFormatError",
            "WorkflowOutputRootError",
        }
    ),
    "reason_code": frozenset(),
    "status": frozenset({"FAILED_SAFE", "completed"}),
}
_WORKFLOW_DIAGNOSTIC_REDACTED_IDENTIFIERS = {
    "error_type": "UNCLASSIFIED_WORKER_FAILURE",
    "reason_code": "UNCLASSIFIED_WORKER_REASON",
    "status": "UNCLASSIFIED_WORKER_STATUS",
}
_WORKFLOW_DIAGNOSTIC_SAFE_KEYS = frozenset(
    {
        "active_model_or_policy_mutated",
        "broker_clients_created",
        "error_type",
        "message",
        "model_or_policy_mutated",
        "orders_submitted",
        "provider_calls",
        "provider_writes",
        "reason_code",
        "schema_version",
        "status",
    }
)


def _validate_workflow_stdout_excerpt(excerpt: str) -> None:
    if (
        not isinstance(excerpt, str)
        or len(excerpt) > MAX_WORKFLOW_DIAGNOSTIC_EXCERPT_CHARS
    ):
        raise TrustedRuntimeError("workflow stdout diagnostic exceeds its bound")
    if excerpt in _WORKFLOW_DIAGNOSTIC_MARKERS:
        return
    try:
        document = json.loads(excerpt)
    except json.JSONDecodeError as exc:
        raise TrustedRuntimeError(
            "workflow stdout diagnostic is not sanitized JSON"
        ) from exc
    if (
        not isinstance(document, dict)
        or not document
        or not set(document).issubset(_WORKFLOW_DIAGNOSTIC_SAFE_KEYS)
    ):
        raise TrustedRuntimeError("workflow stdout diagnostic fields are invalid")
    if json.dumps(document, sort_keys=True, separators=(",", ":")) != excerpt:
        raise TrustedRuntimeError("workflow stdout diagnostic is not canonical")
    for key, value in document.items():
        if key in _WORKFLOW_DIAGNOSTIC_BOOLEAN_KEYS:
            if value is not False:
                raise TrustedRuntimeError(
                    "workflow stdout diagnostic boolean is invalid"
                )
        elif key in _WORKFLOW_DIAGNOSTIC_INTEGER_VALUES:
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value not in _WORKFLOW_DIAGNOSTIC_INTEGER_VALUES[key]
            ):
                raise TrustedRuntimeError("workflow stdout diagnostic count is invalid")
        elif key == "message":
            if value != _WORKFLOW_DIAGNOSTIC_SAFE_MESSAGE:
                raise TrustedRuntimeError(
                    "workflow stdout diagnostic message is not allowlisted"
                )
        elif key in _WORKFLOW_DIAGNOSTIC_IDENTIFIER_VALUES:
            if not isinstance(value, str) or value not in {
                *_WORKFLOW_DIAGNOSTIC_IDENTIFIER_VALUES[key],
                _WORKFLOW_DIAGNOSTIC_REDACTED_IDENTIFIERS[key],
            }:
                raise TrustedRuntimeError(
                    "workflow stdout diagnostic identifier is not allowlisted"
                )


def _sanitized_workflow_stdout_excerpt(stdout: bytes) -> tuple[str, bool]:
    if not stdout:
        return "[NO_MACHINE_OUTPUT]", False
    if len(stdout) > MAX_WORKFLOW_OUTPUT_BYTES:
        return "[MACHINE_OUTPUT_INVALID_OR_OUT_OF_BOUNDS]", True
    try:
        payload = json.loads(stdout.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError):
        return "[MACHINE_OUTPUT_INVALID_OR_OUT_OF_BOUNDS]", True
    if not isinstance(payload, Mapping):
        return "[MACHINE_OUTPUT_INVALID_OR_OUT_OF_BOUNDS]", True
    projected: dict[str, object] = {}
    for key in sorted(_WORKFLOW_DIAGNOSTIC_SAFE_KEYS):
        if key not in payload:
            continue
        value = payload[key]
        if key in _WORKFLOW_DIAGNOSTIC_IDENTIFIER_VALUES and (
            not isinstance(value, str)
            or value not in _WORKFLOW_DIAGNOSTIC_IDENTIFIER_VALUES[key]
        ):
            value = _WORKFLOW_DIAGNOSTIC_REDACTED_IDENTIFIERS[key]
        elif key == "message" and value != _WORKFLOW_DIAGNOSTIC_SAFE_MESSAGE:
            value = _WORKFLOW_DIAGNOSTIC_SAFE_MESSAGE
        candidate = json.dumps(
            {**projected, key: value}, sort_keys=True, separators=(",", ":")
        )
        try:
            _validate_workflow_stdout_excerpt(candidate)
        except TrustedRuntimeError:
            continue
        projected[key] = value
    if not projected:
        return "[MACHINE_OUTPUT_INVALID_OR_OUT_OF_BOUNDS]", True
    excerpt = json.dumps(projected, sort_keys=True, separators=(",", ":"))
    return excerpt, len(projected) != len(payload) or len(excerpt) != len(
        stdout.strip()
    )


def _workflow_subprocess_diagnostic(
    *,
    outcome: str,
    process_exit_code: int | None,
    stdout: bytes,
    stderr: bytes,
) -> WorkflowSubprocessDiagnostic:
    stdout_excerpt, stdout_redacted = _sanitized_workflow_stdout_excerpt(stdout)
    return WorkflowSubprocessDiagnostic(
        outcome=outcome,
        process_exit_code=process_exit_code,
        stdout_bytes=len(stdout),
        stderr_bytes=len(stderr),
        stdout_excerpt=stdout_excerpt,
        stderr_excerpt=(
            "" if not stderr else "[SANITIZED_NON_MACHINE_OUTPUT_REDACTED]"
        ),
        stdout_truncated_or_redacted=stdout_redacted,
        stderr_truncated_or_redacted=bool(stderr),
    )


def _sanitized_research_worker_failure(error_type: str) -> dict[str, object]:
    return {
        "schema_version": 1,
        "status": "FAILED_SAFE",
        "error_type": error_type,
        "message": _WORKFLOW_DIAGNOSTIC_SAFE_MESSAGE,
        "model_or_policy_mutated": False,
        "active_model_or_policy_mutated": False,
        "provider_calls": 0,
        "provider_writes": 0,
        "broker_clients_created": 0,
        "orders_submitted": 0,
    }


def _run_render_research_forked(
    command: Sequence[str],
    *,
    repository_root: Path,
    timeout_seconds: int,
    child_lifecycle: object,
) -> subprocess.CompletedProcess[bytes]:
    """Run the research CLI in a fork so Render shares imported code pages."""

    if len(command) < 4 or command[1:3] != ["-m", "alpaca_bot.research_worker"]:
        raise TrustedRuntimeError("forked research command differs")
    with (
        tempfile.TemporaryFile() as stdout_stream,
        tempfile.TemporaryFile() as stderr_stream,
    ):
        kill_signal = int(getattr(signal, "SIGKILL"))
        wait_nohang = int(getattr(os, "WNOHANG"))
        pid = getattr(os, "fork")()
        if pid == 0:
            exit_code = 1
            try:
                os.chdir(repository_root)
                os.dup2(stdout_stream.fileno(), 1)
                os.dup2(stderr_stream.fileno(), 2)
                signal.signal(signal.SIGTERM, signal.SIG_DFL)
                signal.signal(signal.SIGINT, signal.SIG_DFL)
                from .research_worker import main as research_worker_main

                exit_code = int(research_worker_main(command[3:]))
            except BaseException:
                exit_code = 1
            finally:
                try:
                    sys.stdout.flush()
                    sys.stderr.flush()
                except BaseException:
                    pass
                os._exit(exit_code)

        started = getattr(child_lifecycle, "started", None)
        finished = getattr(child_lifecycle, "finished", None)
        if not callable(started) or not callable(finished):
            os.kill(pid, kill_signal)
            os.waitpid(pid, 0)
            raise TrustedRuntimeError("forked research lifecycle differs")
        started(pid)
        deadline = time.monotonic() + timeout_seconds
        status: int | None = None
        try:
            while status is None:
                observed_pid, observed_status = os.waitpid(pid, wait_nohang)
                if observed_pid == pid:
                    status = observed_status
                    break
                if time.monotonic() >= deadline:
                    os.kill(pid, kill_signal)
                    os.waitpid(pid, 0)
                    stdout_stream.seek(0)
                    stderr_stream.seek(0)
                    raise subprocess.TimeoutExpired(
                        command,
                        timeout_seconds,
                        output=stdout_stream.read(),
                        stderr=stderr_stream.read(),
                    )
                time.sleep(0.1)
        finally:
            finished(pid)
        stdout_stream.seek(0)
        stderr_stream.seek(0)
        stdout = stdout_stream.read()
        stderr = stderr_stream.read()
    assert status is not None
    termination_signal = status & 0x7F
    return_code = -termination_signal if termination_signal else status >> 8
    return subprocess.CompletedProcess(command, return_code, stdout, stderr)


@dataclass(frozen=True, slots=True)
class WorkflowInvocation:
    return_code: int
    payload: Mapping[str, object]
    subprocess_diagnostic: WorkflowSubprocessDiagnostic | None = None


class WorkflowInvoker(Protocol):
    def invoke(self, workflow: str, arguments: Sequence[str]) -> WorkflowInvocation: ...


@dataclass(slots=True)
class _OwnedSessionEngine:
    delegate: object
    close_resources: tuple[Callable[[], object], ...]

    def run(self, *, max_iterations: int | None = None) -> object:
        method = getattr(self.delegate, "run", None)
        if not callable(method):
            raise TrustedRuntimeError("owned session delegate is invalid")
        return method(max_iterations=max_iterations)

    def close(self) -> None:
        for close in reversed(self.close_resources):
            try:
                close()
            except Exception:
                # Resources are ordered by dependency.  A downstream cleanup
                # failure must retain every upstream resource for a safe retry
                # (notably the CoreStore backing a still-held stream lease).
                raise TrustedRuntimeError(
                    "session resources did not close cleanly"
                ) from None


class FixedCliWorkflowInvoker:
    """Invoke only the local fixed CLI with bounded, captured JSON output."""

    _ALLOWLIST = frozenset(
        {
            "paper-preflight",
            PRESERVED_PAPER_VALIDATION_WORKFLOW,
            "capture-history",
            "nightly",
            "weekly",
            "swing-run",
        }
    )

    def __init__(self, *, repository_root: Path, state_root: Path) -> None:
        self.repository_root = Path(repository_root).resolve()
        self.state_root = Path(state_root).resolve()
        if self.state_root == self.repository_root or self.state_root.is_symlink():
            raise TrustedRuntimeError(
                "runtime state root must be a direct private directory"
            )

    def _research_module(self) -> str:
        """Use the independently scheduled CLI outside service composition."""

        return "alpaca_bot.cli"

    def _retain_research_worker_diagnostics(self) -> bool:
        return False

    def invoke(self, workflow: str, arguments: Sequence[str]) -> WorkflowInvocation:
        load_production_runtime_v9_binding(repository_root=self.repository_root)
        if workflow not in self._ALLOWLIST:
            raise TrustedRuntimeError(
                "workflow is not in the fixed production allowlist"
            )
        normalized_arguments = tuple(str(item) for item in arguments)
        if len(normalized_arguments) > MAX_WORKFLOW_ARGUMENTS or any(
            not value
            or len(value) > MAX_WORKFLOW_ARGUMENT_CHARS
            or "\x00" in value
            or "\r" in value
            or "\n" in value
            for value in normalized_arguments
        ):
            raise TrustedRuntimeError("workflow arguments exceed their fixed bounds")
        if workflow == "capture-history":
            expected_options = (
                "--date",
                "--symbol",
                "--feed",
                "--scenario",
                "--seed",
                "--deadline-seconds",
            )
            if (
                len(normalized_arguments) != 12
                or normalized_arguments[::2] != expected_options
                or re.fullmatch(r"\d{4}-\d{2}-\d{2}", normalized_arguments[1]) is None
                or normalized_arguments[3] not in {"SPY", "QQQ", "IWM", "DIA"}
                or normalized_arguments[5] != "iex"
                or normalized_arguments[7] != "base"
                or normalized_arguments[9] != "17"
                or normalized_arguments[11] not in {"900", "300"}
            ):
                raise TrustedRuntimeError(
                    "capture-history arguments differ from the fixed GET-only request"
                )
        if workflow == "swing-run" and normalized_arguments:
            raise TrustedRuntimeError("swing-run does not accept runtime arguments")
        if workflow == "capture-history":
            command = [
                sys.executable,
                "-m",
                "alpaca_bot.scalable_historical_capture",
                "--state-root",
                str(self.state_root),
                *normalized_arguments,
            ]
        elif workflow in {"nightly", "weekly"}:
            command = [
                sys.executable,
                "-m",
                self._research_module(),
                "--state-root",
                str(self.state_root),
                workflow,
                *normalized_arguments,
            ]
        else:
            command = [
                sys.executable,
                "-m",
                "alpaca_bot.cli",
                "--state-root",
                str(self.state_root),
                workflow,
                *normalized_arguments,
            ]
        if sum(len(item) + 1 for item in command) > MAX_WORKFLOW_COMMAND_CHARS:
            raise TrustedRuntimeError(
                "workflow command exceeds the Windows command bound"
            )
        # The child receives the process environment because the existing CLI
        # needs normal Python/Windows runtime variables.  Trading credentials
        # are nevertheless read only from the explicit repository-local file.
        try:
            from .render_host_contract import is_render_background_worker

            timeout_seconds = (
                int(normalized_arguments[11]) + 60
                if workflow == "capture-history"
                else MAX_WORKFLOW_SECONDS
            )
            if is_render_background_worker():
                from .render_shutdown import nested_render_child

                with nested_render_child() as child:
                    if workflow in {"nightly", "weekly"} and hasattr(os, "fork"):
                        completed = _run_render_research_forked(
                            command,
                            repository_root=self.repository_root,
                            timeout_seconds=timeout_seconds,
                            child_lifecycle=child,
                        )
                    else:
                        process = subprocess.Popen(
                            command,
                            cwd=self.repository_root,
                            stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE,
                            text=False,
                        )
                        child.started(process.pid)
                        try:
                            stdout, stderr = process.communicate(
                                timeout=timeout_seconds
                            )
                        except subprocess.TimeoutExpired:
                            process.kill()
                            stdout, stderr = process.communicate()
                            raise subprocess.TimeoutExpired(
                                command,
                                timeout_seconds,
                                output=stdout,
                                stderr=stderr,
                            ) from None
                        finally:
                            child.finished(process.pid)
                        completed = subprocess.CompletedProcess(
                            command,
                            process.returncode,
                            stdout,
                            stderr,
                        )
            else:
                completed = subprocess.run(
                    command,
                    cwd=self.repository_root,
                    check=False,
                    capture_output=True,
                    text=False,
                    timeout=timeout_seconds,
                )
        except subprocess.TimeoutExpired as exc:
            if (
                workflow in {"nightly", "weekly"}
                and self._retain_research_worker_diagnostics()
            ):
                partial_stdout = exc.stdout if isinstance(exc.stdout, bytes) else b""
                partial_stderr = exc.stderr if isinstance(exc.stderr, bytes) else b""
                return WorkflowInvocation(
                    1,
                    _sanitized_research_worker_failure("TimeoutExpired"),
                    _workflow_subprocess_diagnostic(
                        outcome="TIMED_OUT",
                        process_exit_code=None,
                        stdout=partial_stdout,
                        stderr=partial_stderr,
                    ),
                )
            if workflow != "capture-history":
                raise
            return WorkflowInvocation(
                1,
                {
                    "schema_version": 1,
                    "requested_operation": "capture-history",
                    "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
                    "symbol": normalized_arguments[3],
                    "feed": "iex",
                    "fixed_alpaca_get_adapters_only": True,
                    "provider_writes": 0,
                    "orders_submitted": 0,
                    "active_order_authority": "NO_TRADE",
                    "secret_values_included": False,
                    "provider_response_payloads_included": False,
                    "status": "FAILED_SAFE",
                    "session_date": normalized_arguments[1],
                    "error_type": "TimeoutExpired",
                    "reason_code": "CAPTURE_DEADLINE_EXHAUSTED",
                },
            )
        stdout = completed.stdout or b""
        stderr = getattr(completed, "stderr", None) or b""
        research_diagnostic = (
            _workflow_subprocess_diagnostic(
                outcome="EXITED",
                process_exit_code=completed.returncode,
                stdout=stdout,
                stderr=stderr,
            )
            if workflow in {"nightly", "weekly"}
            and self._retain_research_worker_diagnostics()
            else None
        )
        if len(stdout) <= 0 or len(stdout) > MAX_WORKFLOW_OUTPUT_BYTES:
            if research_diagnostic is not None:
                return WorkflowInvocation(
                    completed.returncode if completed.returncode != 0 else 1,
                    _sanitized_research_worker_failure("WorkflowOutputBoundsError"),
                    research_diagnostic,
                )
            raise TrustedRuntimeError("workflow returned no bounded machine output")
        try:
            decoded = stdout.decode("utf-8")
            payload = json.loads(decoded)
        except (UnicodeError, json.JSONDecodeError) as exc:
            if research_diagnostic is not None:
                return WorkflowInvocation(
                    completed.returncode if completed.returncode != 0 else 1,
                    _sanitized_research_worker_failure("WorkflowOutputFormatError"),
                    research_diagnostic,
                )
            raise TrustedRuntimeError(
                "workflow output is not one sanitized JSON object"
            ) from exc
        if not isinstance(payload, Mapping):
            if research_diagnostic is not None:
                return WorkflowInvocation(
                    completed.returncode if completed.returncode != 0 else 1,
                    _sanitized_research_worker_failure("WorkflowOutputRootError"),
                    research_diagnostic,
                )
            raise TrustedRuntimeError("workflow output root must be an object")
        return WorkflowInvocation(
            completed.returncode,
            dict(payload),
            research_diagnostic,
        )


class AutonomyOwnedResearchWorkflowInvoker(FixedCliWorkflowInvoker):
    """Select the unscheduled body only inside ``AutonomyService``'s lease."""

    def _research_module(self) -> str:
        return "alpaca_bot.research_worker"

    def _retain_research_worker_diagnostics(self) -> bool:
        return True


@dataclass(frozen=True, slots=True)
class TrustedPhaseResult:
    phase: str
    status: str
    reason_code: str
    observed_at_utc: datetime
    source_state: AutonomyState
    target_state: AutonomyState | None = None
    transition_facts: Mapping[str, bool] | None = None
    safety_trip: bool = False
    workflow: str | None = None
    due_job_id: str | None = None
    credentials_read: bool = False
    broker_clients_created: int | None = 0
    orders_submitted: int | None = 0
    execution_lease_active: bool = False
    full_autonomy_proven: bool = False
    durable_lifecycle_proven: bool = False
    execution_profile: str = NO_ORDER_PROFILE
    effective_risk_stage: str = "PAPER_CANARY"
    risk_policy_sha256: str = PAPER_CANARY_RISK_POLICY_HASH
    risk_budget_snapshot_sha256: str | None = None
    percentage_risk_decision_sha256: str | None = None
    percentage_risk_authority: bool = False
    research_input_sha256: str | None = None
    research_evidence_sha256: str | None = None
    research_dataset_sha256: str | None = None
    research_fixture_count: int = 0
    shutdown_no_exposure_proven: bool = False
    shutdown_no_exposure_proof_sha256: str | None = None
    interrupted_shutdown_receipt_sha256: str | None = None
    workflow_subprocess_diagnostic: WorkflowSubprocessDiagnostic | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "observed_at_utc",
            _require_utc(self.observed_at_utc, "observed_at_utc"),
        )
        if self.target_state is not None and not self.transition_facts:
            raise TrustedRuntimeError("a transition requires internally verified facts")
        if self.transition_facts is not None and any(
            not isinstance(value, bool) for value in self.transition_facts.values()
        ):
            raise TrustedRuntimeError("trusted transition facts must be boolean")
        if self.full_autonomy_proven and not self.execution_lease_active:
            raise TrustedRuntimeError(
                "full autonomy requires a currently active executor lease"
            )
        if self.execution_profile not in {
            NO_ORDER_PROFILE,
            PAPER_VALIDATION_PROFILE,
            INITIAL_CANARY_PROFILE_ID,
        }:
            raise TrustedRuntimeError(
                "trusted receipt execution profile is not allowlisted"
            )
        if (
            self.full_autonomy_proven or self.durable_lifecycle_proven
        ) and self.execution_profile != INITIAL_CANARY_PROFILE_ID:
            raise TrustedRuntimeError(
                "full autonomy is currently authorized only for the initial bounded canary"
            )
        expected_policy_hash = _REGISTERED_DAY_RISK_POLICIES.get(
            self.effective_risk_stage
        )
        if (
            expected_policy_hash is None
            or self.risk_policy_sha256 != expected_policy_hash
        ):
            raise TrustedRuntimeError(
                "trusted receipt risk stage and policy hash are not an exact registered pair"
            )
        for name in (
            "risk_policy_sha256",
            "risk_budget_snapshot_sha256",
            "percentage_risk_decision_sha256",
            "research_input_sha256",
            "research_evidence_sha256",
            "research_dataset_sha256",
            "shutdown_no_exposure_proof_sha256",
            "interrupted_shutdown_receipt_sha256",
        ):
            value = getattr(self, name)
            if value is not None and (
                len(value) != 64
                or any(character not in "0123456789abcdef" for character in value)
            ):
                raise TrustedRuntimeError(f"{name} must be lowercase SHA-256")
        if self.shutdown_no_exposure_proven:
            if not (
                self.phase == "watchdog"
                and self.status == "NO_EXECUTION_RECONCILIATION_PROVEN"
                and self.reason_code == _RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN
                and self.source_state is AutonomyState.NO_NEW_ENTRIES
                and self.target_state is None
                and self.transition_facts is None
                and self.safety_trip is False
                and self.workflow == "get-only-render-shutdown-no-exposure-recovery"
                and self.broker_clients_created == 1
                and self.orders_submitted == 0
                and self.execution_lease_active is False
                and self.full_autonomy_proven is False
                and self.durable_lifecycle_proven is False
                and self.execution_profile == NO_ORDER_PROFILE
                and self.percentage_risk_authority is False
                and self.risk_budget_snapshot_sha256 is None
                and self.percentage_risk_decision_sha256 is None
                and self.shutdown_no_exposure_proof_sha256 is not None
                and self.interrupted_shutdown_receipt_sha256 is not None
            ):
                raise TrustedRuntimeError(
                    "Render no-exposure proof cannot grant execution authority"
                )
        elif (
            self.shutdown_no_exposure_proof_sha256 is not None
            or self.interrupted_shutdown_receipt_sha256 is not None
        ):
            raise TrustedRuntimeError("Render no-exposure proof identity is untrusted")
        if (
            isinstance(self.research_fixture_count, bool)
            or not isinstance(self.research_fixture_count, int)
            or self.research_fixture_count < 0
        ):
            raise TrustedRuntimeError("research fixture count is invalid")
        if self.workflow_subprocess_diagnostic is not None and not isinstance(
            self.workflow_subprocess_diagnostic, WorkflowSubprocessDiagnostic
        ):
            raise TrustedRuntimeError("workflow subprocess diagnostic is invalid")
        if (self.full_autonomy_proven or self.durable_lifecycle_proven) and (
            not self.percentage_risk_authority
            or self.risk_budget_snapshot_sha256 is None
            or self.percentage_risk_decision_sha256 is None
        ):
            raise TrustedRuntimeError(
                "full autonomy requires current percentage-risk snapshot and decision proofs"
            )

    @property
    def receipt(self) -> dict[str, object]:
        material = {
            "schema_version": 1,
            "producer_id": RUNTIME_PRODUCER_ID,
            "policy_hash": POLICY_HASH,
            "strategy_id": STRATEGY_ID,
            "phase": self.phase,
            "status": self.status,
            "reason_code": self.reason_code,
            "observed_at_utc": self.observed_at_utc,
            "source_state": self.source_state.value,
            "target_state": None
            if self.target_state is None
            else self.target_state.value,
            "workflow": self.workflow,
            "due_job_id": self.due_job_id,
            "credentials_read": self.credentials_read,
            "broker_clients_created": self.broker_clients_created,
            "orders_submitted": self.orders_submitted,
            "execution_lease_active": self.execution_lease_active,
            "full_autonomy_proven": self.full_autonomy_proven,
            "durable_lifecycle_proven": self.durable_lifecycle_proven,
            "execution_profile": self.execution_profile,
            "effective_risk_stage": self.effective_risk_stage,
            "risk_policy_sha256": self.risk_policy_sha256,
            "risk_budget_snapshot_sha256": self.risk_budget_snapshot_sha256,
            "percentage_risk_decision_sha256": self.percentage_risk_decision_sha256,
            "percentage_risk_authority": self.percentage_risk_authority,
            "research_input_sha256": self.research_input_sha256,
            "research_evidence_sha256": self.research_evidence_sha256,
            "research_dataset_sha256": self.research_dataset_sha256,
            "research_fixture_count": self.research_fixture_count,
            "shutdown_no_exposure_proven": self.shutdown_no_exposure_proven,
            "shutdown_no_exposure_proof_sha256": (
                self.shutdown_no_exposure_proof_sha256
            ),
            "interrupted_shutdown_receipt_sha256": (
                self.interrupted_shutdown_receipt_sha256
            ),
            "strategy_edge_claim": "NO_EDGE_CLAIM",
            "automatic_strategy_promotion": False,
            "production_paper_risk_profile": active_production_paper_risk_profile(
                active_risk_stage=self.effective_risk_stage,
                risk_policy_sha256=self.risk_policy_sha256,
            ),
            "github_runtime_authority": GITHUB_RUNTIME_AUTHORITY,
            "automatic_git_pull": False,
            "automatic_source_mutation": False,
            "automatic_pr_merge": False,
            "live_money_authority": LIVE_MONEY_AUTHORITY,
        }
        if self.workflow_subprocess_diagnostic is not None:
            material["workflow_subprocess_diagnostic"] = (
                self.workflow_subprocess_diagnostic.to_mapping()
            )
        return dict(_jsonable({**material, "receipt_sha256": _sha256(material)}))  # type: ignore[arg-type]


@dataclass(frozen=True, slots=True)
class DueWorkClaim:
    job_id: str
    phase: str
    work_kind: str
    scheduled_for_utc: datetime
    claim_token: str


def _stable_due_job_id(work_kind: str) -> str:
    return (
        "autowork_" + _sha256({"policy_hash": POLICY_HASH, "work_kind": work_kind})[:32]
    )


class PhaseWorkStore:
    """Durable, sanitized due-work and trusted-receipt registry."""

    def __init__(self, database: Path) -> None:
        self.database = Path(database)
        self.database.parent.mkdir(parents=True, exist_ok=True)
        with self._connection() as connection:
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS autonomy_due_work_v1 (
                    job_id TEXT PRIMARY KEY,
                    phase TEXT NOT NULL,
                    work_kind TEXT NOT NULL,
                    scheduled_for_utc TEXT NOT NULL,
                    state TEXT NOT NULL,
                    reason_code TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    claim_token TEXT,
                    claim_expires_at_utc TEXT
                );
                CREATE TABLE IF NOT EXISTS autonomy_phase_receipts_v1 (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                    phase TEXT NOT NULL,
                    receipt_sha256 TEXT NOT NULL UNIQUE,
                    receipt_json TEXT NOT NULL,
                    observed_at_utc TEXT NOT NULL
                );
                """
            )
            columns = {
                str(row[1])
                for row in connection.execute("PRAGMA table_info(autonomy_due_work_v1)")
            }
            if "claim_token" not in columns:
                connection.execute(
                    "ALTER TABLE autonomy_due_work_v1 ADD COLUMN claim_token TEXT"
                )
            if "claim_expires_at_utc" not in columns:
                connection.execute(
                    "ALTER TABLE autonomy_due_work_v1 ADD COLUMN claim_expires_at_utc TEXT"
                )
            self._coalesce_existing_due(connection)

    @staticmethod
    def _coalesce_existing_due(connection: sqlite3.Connection) -> None:
        """Migrate timestamp-keyed legacy rows to one stable row per work kind."""

        rows = connection.execute(
            "SELECT job_id,phase,work_kind,scheduled_for_utc,reason_code,"
            "created_at_utc,updated_at_utc FROM autonomy_due_work_v1 "
            "WHERE state='DUE' ORDER BY work_kind,scheduled_for_utc,job_id"
        ).fetchall()
        grouped: dict[str, list[sqlite3.Row]] = {}
        for row in rows:
            grouped.setdefault(str(row["work_kind"]), []).append(row)
        for work_kind, pending in grouped.items():
            canonical_id = _stable_due_job_id(work_kind)
            if len(pending) == 1 and str(pending[0]["job_id"]) == canonical_id:
                continue
            claimed = connection.execute(
                "SELECT 1 FROM autonomy_due_work_v1 WHERE job_id=? AND state='CLAIMED'",
                (canonical_id,),
            ).fetchone()
            connection.execute(
                "UPDATE autonomy_due_work_v1 SET state='COMPLETED',"
                "reason_code='COALESCED_DUPLICATE_DUE_WORK' "
                "WHERE work_kind=? AND state='DUE'",
                (work_kind,),
            )
            if claimed is not None:
                continue
            selected = pending[0]
            connection.execute(
                """
                INSERT INTO autonomy_due_work_v1
                    (job_id,phase,work_kind,scheduled_for_utc,state,reason_code,
                     created_at_utc,updated_at_utc,claim_token,claim_expires_at_utc)
                VALUES(?,?,?,?,?,?,?,?,NULL,NULL)
                ON CONFLICT(job_id) DO UPDATE SET
                    phase=excluded.phase,
                    work_kind=excluded.work_kind,
                    scheduled_for_utc=excluded.scheduled_for_utc,
                    state='DUE',
                    reason_code=excluded.reason_code,
                    updated_at_utc=excluded.updated_at_utc,
                    claim_token=NULL,
                    claim_expires_at_utc=NULL
                """,
                (
                    canonical_id,
                    str(selected["phase"]),
                    work_kind,
                    str(selected["scheduled_for_utc"]),
                    "DUE",
                    str(selected["reason_code"]),
                    str(selected["created_at_utc"]),
                    str(selected["updated_at_utc"]),
                ),
            )

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database, timeout=5.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA journal_mode=WAL")
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            yield connection
            connection.commit()
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    def persist_due(
        self,
        *,
        phase: str,
        work_kind: str,
        scheduled_for_utc: datetime,
        reason_code: str,
        now_utc: datetime,
    ) -> str:
        scheduled = _require_utc(scheduled_for_utc, "scheduled_for_utc")
        now = _require_utc(now_utc, "now_utc")
        # One open row per governed work kind prevents five-minute watchdog
        # ticks from creating an unbounded queue.  A completed row may be
        # reopened for the next official session without losing its identity.
        job_id = _stable_due_job_id(work_kind)
        with self._connection() as connection:
            connection.execute(
                """
                INSERT INTO autonomy_due_work_v1
                    (job_id,phase,work_kind,scheduled_for_utc,state,reason_code,
                     created_at_utc,updated_at_utc,claim_token,claim_expires_at_utc)
                VALUES(?,?,?,?,?,?,?,?,NULL,NULL)
                ON CONFLICT(job_id) DO UPDATE SET
                    phase=excluded.phase,
                    scheduled_for_utc=excluded.scheduled_for_utc,
                    state='DUE',
                    reason_code=excluded.reason_code,
                    updated_at_utc=excluded.updated_at_utc,
                    claim_token=NULL,
                    claim_expires_at_utc=NULL
                """,
                (
                    job_id,
                    phase,
                    work_kind,
                    scheduled.isoformat(),
                    "DUE",
                    reason_code,
                    now.isoformat(),
                    now.isoformat(),
                ),
            )
        return job_id

    def claim_due(
        self,
        *,
        phases: Sequence[str],
        now_utc: datetime,
    ) -> DueWorkClaim | None:
        if not phases:
            raise TrustedRuntimeError("due-work claim requires an eligible phase")
        now = _require_utc(now_utc, "now_utc")
        token = secrets.token_hex(16)
        placeholders = ",".join("?" for _ in phases)
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                f"""
                SELECT job_id,phase,work_kind,scheduled_for_utc
                FROM autonomy_due_work_v1
                WHERE phase IN ({placeholders})
                  AND scheduled_for_utc<=?
                  AND (
                    state='DUE'
                    OR (
                      state='CLAIMED'
                      AND claim_expires_at_utc IS NOT NULL
                      AND claim_expires_at_utc<=?
                    )
                  )
                ORDER BY scheduled_for_utc,job_id
                LIMIT 1
                """,
                (*tuple(phases), now.isoformat(), now.isoformat()),
            ).fetchone()
            if row is None:
                return None
            updated = connection.execute(
                """
                UPDATE autonomy_due_work_v1
                SET state='CLAIMED',claim_token=?,claim_expires_at_utc=?,updated_at_utc=?
                WHERE job_id=? AND (
                  state='DUE'
                  OR (state='CLAIMED' AND claim_expires_at_utc<=?)
                )
                """,
                (
                    token,
                    (now + _DUE_CLAIM_TTL).isoformat(),
                    now.isoformat(),
                    str(row["job_id"]),
                    now.isoformat(),
                ),
            )
            if updated.rowcount != 1:
                raise TrustedRuntimeError("due work changed during claim")
        return DueWorkClaim(
            job_id=str(row["job_id"]),
            phase=str(row["phase"]),
            work_kind=str(row["work_kind"]),
            scheduled_for_utc=_require_utc(
                datetime.fromisoformat(str(row["scheduled_for_utc"])),
                "due scheduled_for_utc",
            ),
            claim_token=token,
        )

    def next_due(self, *, phases: Sequence[str]) -> Mapping[str, object] | None:
        if not phases:
            return None
        placeholders = ",".join("?" for _ in phases)
        with self._connection() as connection:
            row = connection.execute(
                f"""
                SELECT job_id,phase,work_kind,scheduled_for_utc,state
                FROM autonomy_due_work_v1
                WHERE phase IN ({placeholders}) AND state IN ('DUE','CLAIMED')
                ORDER BY scheduled_for_utc,job_id LIMIT 1
                """,
                tuple(phases),
            ).fetchone()
        return None if row is None else dict(row)

    def complete_due(
        self,
        job_id: str,
        *,
        now_utc: datetime,
        claim_token: str | None = None,
    ) -> None:
        now = _require_utc(now_utc, "now_utc")
        condition = "job_id=?"
        arguments: tuple[object, ...] = (now.isoformat(), job_id)
        if claim_token is not None:
            condition += " AND state='CLAIMED' AND claim_token=?"
            arguments = (*arguments, claim_token)
        else:
            condition += " AND state='DUE'"
        with self._connection() as connection:
            connection.execute(
                "UPDATE autonomy_due_work_v1 "
                "SET state='COMPLETED',updated_at_utc=?,claim_token=NULL,"
                f"claim_expires_at_utc=NULL WHERE {condition}",
                arguments,
            )

    def release_due(self, claim: DueWorkClaim, *, now_utc: datetime) -> None:
        now = _require_utc(now_utc, "now_utc")
        with self._connection() as connection:
            connection.execute(
                """
                UPDATE autonomy_due_work_v1
                SET state='DUE',updated_at_utc=?,claim_token=NULL,
                    claim_expires_at_utc=NULL
                WHERE job_id=? AND state='CLAIMED' AND claim_token=?
                """,
                (now.isoformat(), claim.job_id, claim.claim_token),
            )

    def append_receipt(self, receipt: Mapping[str, object]) -> None:
        claimed = str(receipt.get("receipt_sha256", ""))
        material = {
            key: value for key, value in receipt.items() if key != "receipt_sha256"
        }
        if claimed != _sha256(material):
            raise TrustedRuntimeError("trusted phase receipt hash is invalid")
        observed = str(receipt.get("observed_at_utc", ""))
        with self._connection() as connection:
            connection.execute(
                """
                INSERT OR IGNORE INTO autonomy_phase_receipts_v1
                    (phase,receipt_sha256,receipt_json,observed_at_utc)
                VALUES(?,?,?,?)
                """,
                (str(receipt["phase"]), claimed, _canonical(receipt), observed),
            )

    def status(self) -> dict[str, object]:
        with self._connection() as connection:
            integrity = connection.execute("PRAGMA quick_check").fetchone()
            due = connection.execute(
                "SELECT COUNT(*) FROM autonomy_due_work_v1 "
                "WHERE state IN ('DUE','CLAIMED')"
            ).fetchone()
            row = connection.execute(
                "SELECT receipt_json FROM autonomy_phase_receipts_v1 ORDER BY sequence DESC LIMIT 1"
            ).fetchone()
            phase_rows = connection.execute(
                """
                SELECT receipts.phase,receipts.receipt_json
                FROM autonomy_phase_receipts_v1 AS receipts
                INNER JOIN (
                    SELECT phase,MAX(sequence) AS latest_sequence
                    FROM autonomy_phase_receipts_v1 GROUP BY phase
                ) AS latest ON latest.latest_sequence=receipts.sequence
                """
            ).fetchall()
        latest = None if row is None else json.loads(str(row["receipt_json"]))
        if latest is not None:
            claimed = str(latest.get("receipt_sha256", ""))
            material = {
                key: value for key, value in latest.items() if key != "receipt_sha256"
            }
            if claimed != _sha256(material):
                raise TrustedRuntimeError("stored trusted receipt was altered")
        latest_by_phase: dict[str, object] = {}
        for phase_row in phase_rows:
            document = json.loads(str(phase_row["receipt_json"]))
            claimed = str(document.get("receipt_sha256", ""))
            material = {
                key: value for key, value in document.items() if key != "receipt_sha256"
            }
            if claimed != _sha256(material):
                raise TrustedRuntimeError("stored per-phase receipt was altered")
            latest_by_phase[str(phase_row["phase"])] = document
        return {
            "integrity_ok": integrity is not None and str(integrity[0]).lower() == "ok",
            "due_job_count": 0 if due is None else int(due[0]),
            "latest_receipt": latest,
            "latest_receipts_by_phase": latest_by_phase,
        }


class ProductionPhaseRunner:
    """State-aware dispatcher whose positive facts come from fixed validators."""

    def __init__(
        self,
        *,
        state_root: Path,
        repository_root: Path,
        now: Callable[[], datetime] | None = None,
        invoker: WorkflowInvoker | None = None,
        adaptive_governance: object | None = None,
        controller: AutonomyController | None = None,
        session_engine_factory: Callable[[], object] | None = None,
        runtime_entry_authority_refresher: Callable[[], Mapping[str, object]]
        | None = None,
        risk_recovery_observer: Callable[[], Mapping[str, object]] | None = None,
        control_plane_recovery_observer: Callable[[], Mapping[str, object]]
        | None = None,
        automated_research: object | None = None,
    ) -> None:
        repository_root = Path(repository_root).resolve()
        load_production_runtime_v9_binding(repository_root=repository_root)
        self.state_root = Path(state_root).resolve()
        self.repository_root = repository_root
        self._now = now or (lambda: datetime.now(UTC))
        self.invoker = invoker or FixedCliWorkflowInvoker(
            repository_root=self.repository_root,
            state_root=self.state_root,
        )
        self.work = PhaseWorkStore(self.state_root / "autonomy" / "phase_work.sqlite3")
        self.controller = controller
        self._session_engine_factory = session_engine_factory
        self._runtime_entry_authority_refresher = (
            runtime_entry_authority_refresher
        )
        self._risk_recovery_observer = risk_recovery_observer
        self._control_plane_recovery_observer = control_plane_recovery_observer
        if automated_research is None:
            from .automated_research import AutomatedResearchCoordinator

            automated_research = AutomatedResearchCoordinator(
                state_root=self.state_root,
                invoker=self.invoker,
                now=self._now,
            )
        self.automated_research = automated_research
        self._sealed_machine_governance = adaptive_governance is None
        if adaptive_governance is None:
            from .adaptive_promotion import build_sealed_governance

            adaptive_governance, _ = build_sealed_governance(
                state_root=self.state_root,
                repository_root=self.repository_root,
                now=self._now,
            )
        self.adaptive_governance = adaptive_governance

    def _now_utc(self) -> datetime:
        return _require_utc(self._now(), "runtime clock")

    def _require_fresh_runtime_entry_authority(self) -> Mapping[str, object]:
        """Re-prove the host boundary immediately before entry composition."""

        refresh = self._runtime_entry_authority_refresher
        if not callable(refresh):
            raise TrustedRuntimeError(
                "runtime entry-authority reproof is unavailable"
            )
        proof = refresh()
        if (
            not isinstance(proof, Mapping)
            or proof.get("status") != "INSTALLED"
            or proof.get("receipt_valid") is not True
            or proof.get("task_contract_valid") is not True
            or proof.get("private_acl_contract_valid") is not True
            or proof.get("shutdown_reconciliation_required") is True
        ):
            raise TrustedRuntimeError(
                "runtime entry-authority reproof did not authorize entry"
            )
        return proof

    def status(self) -> dict[str, object]:
        return {
            **self.work.status(),
            "adaptive_governance": self._adaptive_governance_status(),
        }

    def _adaptive_artifact_ids(self) -> tuple[str, ...]:
        events_method = getattr(self.adaptive_governance, "ledger_events", None)
        if not callable(events_method):
            raise TrustedRuntimeError("adaptive governance journal is unavailable")
        events = events_method()
        artifact_ids: list[str] = []
        for event in events:
            payload = event.get("payload") if isinstance(event, Mapping) else None
            state = (
                payload.get("artifact_state") if isinstance(payload, Mapping) else None
            )
            artifact_id = (
                state.get("artifact_id") if isinstance(state, Mapping) else None
            )
            if isinstance(artifact_id, str) and artifact_id not in artifact_ids:
                artifact_ids.append(artifact_id)
        return tuple(artifact_ids)

    def _adaptive_governance_status(self) -> dict[str, object]:
        try:
            artifact_ids = self._adaptive_artifact_ids()
            snapshots: list[dict[str, object]] = []
            authority_method = getattr(
                self.adaptive_governance, "authority_snapshot", None
            )
            if not callable(authority_method):
                raise TrustedRuntimeError(
                    "adaptive governance authority is unavailable"
                )
            for artifact_id in artifact_ids:
                value = authority_method(artifact_id)
                snapshots.append(
                    {
                        "artifact_id": str(getattr(value, "artifact_id", artifact_id)),
                        "artifact_sha256": getattr(value, "artifact_sha256", None),
                        "stage": str(getattr(value, "stage", "RESEARCH")),
                        "adaptive_model_authority": str(
                            getattr(value, "adaptive_model_authority", "SHADOW_ONLY")
                        ),
                        "paper_overlay_enabled": bool(
                            getattr(value, "paper_overlay_enabled", False)
                        ),
                        "paper_canary_registered": bool(
                            getattr(value, "paper_canary_registered", False)
                        ),
                        "artifact_kind": str(
                            getattr(value, "artifact_kind", "MODEL_ARTIFACT")
                        ),
                        "reason_code": str(
                            getattr(value, "reason_code", "GOVERNANCE_STATUS_UNKNOWN")
                        ),
                    }
                )
            machine_status_method = getattr(
                self.adaptive_governance,
                "machine_evidence_authority_status",
                None,
            )
            machine_status = (
                machine_status_method()
                if callable(machine_status_method)
                else {"configured": False}
            )
            configured = machine_status.get("configured") is True
            return {
                "status": "VERIFIED" if artifact_ids else "NO_GOVERNED_ARTIFACT",
                "integrity_ok": True,
                "artifact_count": len(artifact_ids),
                "artifacts": snapshots,
                "machine_evidence_authority": (
                    "CONFIGURED_AND_VERIFIED"
                    if configured
                    else "NOT_CONFIGURED_FAIL_CLOSED"
                ),
                "machine_gate_policy_sha256": machine_status.get("policy_sha256"),
                "automatic_advancement": (
                    "ENABLED_BY_SEALED_MACHINE_GATES"
                    if configured
                    else "HELD_SHADOW_ONLY"
                ),
                "automatic_demotion": "ENABLED_FOR_REGISTERED_ARTIFACTS",
            }
        except Exception:
            return {
                "status": "INTEGRITY_FAILED",
                "integrity_ok": False,
                "artifact_count": 0,
                "artifacts": [],
                "machine_evidence_authority": "NOT_CONFIGURED_FAIL_CLOSED",
                "automatic_advancement": "DISABLED_FAIL_CLOSED",
                "automatic_demotion": "UNAVAILABLE",
            }

    def _maintain_adaptive_governance(self) -> dict[str, object]:
        """Recover governed artifacts and consume sealed proposals automatically."""

        recover_method = getattr(self.adaptive_governance, "recover_on_startup", None)
        if not callable(recover_method):
            raise TrustedRuntimeError("adaptive governance recovery is unavailable")
        for artifact_id in self._adaptive_artifact_ids():
            recover_method(artifact_id)
        proposal_counts = {
            "processed": 0,
            "rejected": 0,
            "already_processed": 0,
        }
        if self._sealed_machine_governance:
            from .adaptive_governance import AutomaticAdaptiveGovernance
            from .adaptive_promotion import (
                AutomaticPromotionCoordinator,
                PromotionProposalInbox,
                load_sealed_machine_gate_policy,
            )

            governance_root = self.state_root / "evolution" / "governance"
            policy = load_sealed_machine_gate_policy(self.repository_root)
            inbox = PromotionProposalInbox(
                governance_root / "promotion_inbox",
                governance_root / "artifacts",
                policy=policy,
            )
            from .brain import BrainStore

            brain = BrainStore(self.state_root / "brain", now=self._now)
            try:
                brain.seed_program_history()
            except Exception:
                # Brain memory is observational and never gates governance.
                pass
            coordinator = AutomaticPromotionCoordinator(
                governance=cast(
                    AutomaticAdaptiveGovernance,
                    self.adaptive_governance,
                ),
                inbox=inbox,
                receipt_root=governance_root / "promotion_receipts",
                transition_recorder=brain.record_governance_transition,
            )
            proposal_counts = coordinator.process_pending()
        status = self._adaptive_governance_status()
        if status.get("integrity_ok") is not True:
            raise TrustedRuntimeError("adaptive governance integrity failed")
        status["promotion_inbox"] = proposal_counts
        return status

    def run_phase(
        self,
        phase: str,
        *,
        state: AutonomyState,
        scheduled_for_utc: datetime,
    ) -> TrustedPhaseResult:
        # Every phase is fail-closed on the same reviewed paper/runtime source
        # DAG before controller, durable state, credentials, or clients are read.
        load_production_runtime_v9_binding(repository_root=self.repository_root)
        now = self._now_utc()
        scheduled = _require_utc(scheduled_for_utc, "scheduled_for_utc")
        due_phases = (
            _EXECUTION_DUE_PHASES if phase in _EXECUTION_DUE_PHASES else (phase,)
        )
        restart_cleanup_finalization_required = (
            self._restart_cleanup_session_finalization_required(state)
        )
        recovery_dispatch_candidate = bool(
            phase in {"session", "session-end", "watchdog"}
            and self._windows_runtime_contract_recovery_step(state) is not None
            and not restart_cleanup_finalization_required
        )
        recovery_pending = (
            self.work.next_due(phases=due_phases)
            if recovery_dispatch_candidate
            else None
        )
        repaired_windows_contract = bool(
            recovery_dispatch_candidate
            and (
                recovery_pending is None
                or recovery_pending.get("state") != "CLAIMED"
            )
        )
        claim = (
            None
            if recovery_dispatch_candidate
            else self.work.claim_due(phases=due_phases, now_utc=now)
        )
        pending = (
            recovery_pending
            if recovery_dispatch_candidate
            else self.work.next_due(phases=due_phases)
            if claim is None
            else None
        )
        pending = self._retire_stale_safe_disabled_recovery_work(
            pending, due_phases=due_phases, state=state, now=now
        )
        try:
            if (
                phase == "watchdog"
                and pending is not None
                and not repaired_windows_contract
                and state
                in {
                    AutonomyState.NO_NEW_ENTRIES,
                    AutonomyState.READ_ONLY_PREFLIGHT,
                    AutonomyState.PAPER_LIFECYCLE_VALIDATION,
                    *_SESSION_PHASE_STATES,
                }
            ):
                result = TrustedPhaseResult(
                    phase=phase,
                    status="DUE_WORK_PENDING",
                    reason_code="DUE_WORK_NOT_READY",
                    observed_at_utc=now,
                    source_state=state,
                    workflow="internal-due-work",
                    orders_submitted=0,
                )
            else:
                result = self._dispatch_phase(
                    phase,
                    state=state,
                    scheduled=scheduled,
                    now=now,
                )
        except Exception:
            if claim is not None:
                self.work.release_due(claim, now_utc=self._now_utc())
            raise
        self.work.append_receipt(result.receipt)
        if phase == "session-end":
            try:
                from .brain import BrainStore

                brain = BrainStore(self.state_root / "brain", now=self._now)
                brain.seed_program_history()
                brain.record_session_end(result.receipt)
            except Exception:
                # The brain is observational only and cannot alter a session
                # result, execution authority, or fail-closed trade decision.
                pass
        if claim is not None:
            # A result that rescheduled the same stable job has already reset
            # it to DUE and cleared the claim token, so this fenced completion
            # intentionally becomes a no-op for that row.
            self.work.complete_due(
                claim.job_id,
                now_utc=self._now_utc(),
                claim_token=claim.claim_token,
            )
        return result

    def _dispatch_phase(
        self,
        phase: str,
        *,
        state: AutonomyState,
        scheduled: datetime,
        now: datetime,
    ) -> TrustedPhaseResult:
        if (
            phase in {"session", "session-end", "watchdog"}
            and state is AutonomyState.SAFE_DISABLED_STATE
            and self._restart_cleanup_session_finalization_required(state)
        ):
            # The controller transition may have committed immediately before
            # a process crash prevented the exact transient-freeze CAS.  Run
            # the existing session recovery once more so its exact run ID can
            # reconstruct the GET-only finalization stack.  Do not advance the
            # controller to preflight while that freeze still exists.
            return self._run_autonomous_session(
                phase=phase,
                state=state,
                scheduled=scheduled,
                now=now,
                max_iterations=1 if phase == "session-end" else None,
            )
        if phase in {"session", "session-end", "watchdog"} and state in {
            AutonomyState.NO_NEW_ENTRIES,
            AutonomyState.RECONCILE,
            AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
            AutonomyState.SAFE_DISABLED_STATE,
        }:
            repaired_contract = self._run_windows_runtime_contract_recovery(
                phase=phase,
                state=state,
                now=now,
            )
            if repaired_contract is not None:
                return repaired_contract
        if (
            phase in {"premarket", "session"}
            and state is AutonomyState.READ_ONLY_PREFLIGHT
        ):
            result = self._run_preflight(phase, state, now, scheduled)
        elif phase == "session" and state is AutonomyState.PAPER_LIFECYCLE_VALIDATION:
            result = self._run_paper_validation(state, now, scheduled, phase=phase)
        elif phase == "session" and state in _SESSION_PHASE_STATES:
            result = self._run_autonomous_session(
                phase=phase,
                state=state,
                scheduled=scheduled,
                now=now,
                max_iterations=None,
            )
        elif phase == "session-end" and state in _SESSION_PHASE_STATES:
            result = self._run_autonomous_session(
                phase=phase,
                state=state,
                scheduled=scheduled,
                now=now,
                max_iterations=1,
            )
        elif phase == "nightly":
            result = self._run_learning("nightly", state, now, scheduled)
        elif phase == "weekly":
            result = self._run_learning("weekly", state, now, scheduled)
        elif phase == "watchdog" and state is AutonomyState.READ_ONLY_PREFLIGHT:
            # Task times are wake-up hints only.  The five-minute watchdog can
            # claim a persisted next-RTH preflight after a missed trigger or a
            # host-timezone/DST change; the official provider calendar remains
            # the authority inside the fixed preflight validator.
            result = self._run_preflight(phase, state, now, scheduled)
        elif phase == "watchdog" and state is AutonomyState.PAPER_LIFECYCLE_VALIDATION:
            result = self._run_paper_validation(state, now, scheduled, phase=phase)
        elif (
            phase in {"session-end", "watchdog"}
            and state is AutonomyState.SAFE_DISABLED_STATE
        ):
            result = self._run_safe_disabled_risk_recovery(
                phase=phase,
                state=state,
                scheduled=scheduled,
                now=now,
            )
        elif phase == "watchdog" and state in _SESSION_PHASE_STATES:
            result = self._run_autonomous_session(
                phase=phase,
                state=state,
                scheduled=scheduled,
                now=now,
                max_iterations=None,
            )
        elif phase == "watchdog":
            snapshot = self.work.status()
            result = TrustedPhaseResult(
                phase=phase,
                status="CONTROL_PLANE_INTEGRITY_VERIFIED",
                reason_code="TRUSTED_RUNTIME_INTEGRITY_OK",
                observed_at_utc=now,
                source_state=state,
                workflow="internal-integrity",
                full_autonomy_proven=False,
            )
            if snapshot.get("integrity_ok") is not True:
                result = TrustedPhaseResult(
                    phase=phase,
                    status="BLOCKED_SAFE",
                    reason_code="TRUSTED_RUNTIME_INTEGRITY_FAILED",
                    observed_at_utc=now,
                    source_state=state,
                    safety_trip=state
                    not in {
                        AutonomyState.BOOTSTRAP_REQUIRED,
                        AutonomyState.NO_NEW_ENTRIES,
                        AutonomyState.RECONCILE,
                        AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                        AutonomyState.SAFE_DISABLED_STATE,
                    },
                )
        else:
            result = TrustedPhaseResult(
                phase=phase,
                status="NO_APPLICABLE_WORK",
                reason_code="STATE_PHASE_NOT_APPLICABLE",
                observed_at_utc=now,
                source_state=state,
            )
        return result

    def _observe_windows_runtime_contract_recovery(self) -> Mapping[str, object]:
        """Capture fresh flat broker/local truth through a GET-only client."""

        load_production_runtime_v9_binding(repository_root=self.repository_root)
        api_key, secret_key, risk_cap = _require_private_paper_credentials(
            self.repository_root / ".env"
        )
        from .broker import AlpacaPaperPreflightClient
        from .production_risk import ProductionPaperRiskSnapshotSource
        from .storage import CoreStore

        risk_store = CoreStore(self.state_root / "core.sqlite3")
        try:
            source = ProductionPaperRiskSnapshotSource(
                read_client=AlpacaPaperPreflightClient(
                    api_key=api_key,
                    secret_key=secret_key,
                ),
                store=risk_store,
                state_root=self.state_root,
                clock=self._now,
                paper_risk_capital_ceiling=risk_cap,
            )
            observation = dict(source.capture_flat_drawdown_recovery_observation())
            observation.update(
                {
                    "schema_version": ("flat_control_plane_recovery_observation_v1"),
                    "dedicated_account": True,
                    "live_money_authority": LIVE_MONEY_AUTHORITY,
                    "broker_clients_created": 1,
                    "order_intents_created": 0,
                    "client_order_ids_created": 0,
                    "orders_submitted": 0,
                    "orders_canceled": 0,
                    "orders_replaced": 0,
                    "position_mutations": 0,
                }
            )
            return observation
        finally:
            risk_store.close()

    @staticmethod
    def _validate_render_shutdown_session_receipt(
        record: object,
        evidence: object,
    ) -> None:
        """Verify one exact persisted no-exposure blocked-receipt variant."""

        from .autonomous_session import SessionEngineError

        receipt_sha256 = getattr(record, "receipt_sha256", None)
        read_document = getattr(evidence, "read_document", None)
        if not isinstance(receipt_sha256, str) or not callable(read_document):
            raise SessionEngineError("Render blocked-session receipt is unavailable")
        document = read_document("session_receipt", receipt_sha256)
        payload = document.get("payload") if isinstance(document, Mapping) else None
        expected_open = {
            "$datetime_utc": getattr(record, "open_utc").isoformat()
        }
        expected_close = {
            "$datetime_utc": getattr(record, "close_utc").isoformat()
        }
        if (
            not isinstance(payload, Mapping)
            or payload.get("run_id") != getattr(record, "run_id", None)
            or payload.get("session_date") != getattr(record, "session_date", None)
            or payload.get("official_open_utc") != expected_open
            or payload.get("official_close_utc") != expected_close
            or payload.get("calendar_sha256")
            != getattr(record, "calendar_sha256", None)
            or payload.get("status") != "BLOCKED_SAFE"
            or payload.get("selected_symbol") is not None
            or payload.get("selected_signal_event_id") is not None
            or payload.get("locked_symbols") != []
            or payload.get("candidate_lock_count") != 0
            or payload.get("last_candidate_lock_sha256") is not None
            or payload.get("last_candidate_release_sha256") is not None
            or payload.get("broker_mutations") != 0
            or payload.get("percentage_risk_authority") is not False
            or payload.get("risk_budget_snapshot_sha256") is not None
            or payload.get("percentage_risk_request_sha256") is not None
            or payload.get("percentage_risk_decision_sha256") is not None
            or payload.get("source_candidate_sha256") is not None
            or payload.get("candidate_proof_sha256") is not None
            or payload.get("approved_quantity") is not None
            or payload.get("live_money_authority") != LIVE_MONEY_AUTHORITY
        ):
            raise SessionEngineError("Render blocked-session receipt differs")
        references = payload.get("evidence_references")
        if not isinstance(references, list):
            raise SessionEngineError("Render blocked-session evidence is absent")
        reasons = payload.get("reason_codes")
        if reasons != [getattr(record, "terminal_reason", None)]:
            raise SessionEngineError("Render blocked-session terminal reason differs")
        if reasons == ["SESSION_ENGINE_EXCEPTION_BEFORE_STACK_REFERENCE_ACQUIRED__RenderPhaseInterrupted"]:
            evidence_sha256s = payload.get("evidence_sha256s")
            allowed_kinds = {
                "bar_batch",
                "candidate_quote_admission",
                "risk_budget_snapshot",
                "session_engine_failure",
                "symbol_data_no_trade",
            }
            if (
                not isinstance(evidence_sha256s, list)
                or len(evidence_sha256s) != len(references)
                or any(
                    not isinstance(item, Mapping)
                    or item.get("kind") not in allowed_kinds
                    or not isinstance(item.get("sha256"), str)
                    for item in references
                )
                or [item["sha256"] for item in references] != evidence_sha256s
                or len(set(evidence_sha256s)) != len(evidence_sha256s)
            ):
                raise SessionEngineError("Render pre-stack evidence references differ")
            matching_failure = tuple(
                item for item in references if item["kind"] == "session_engine_failure"
            )
            if len(matching_failure) != 1:
                raise SessionEngineError("Render pre-stack failure evidence differs")
            failure = read_document(
                "session_engine_failure",
                str(matching_failure[0]["sha256"]),
            )
            failure_payload = (
                failure.get("payload") if isinstance(failure, Mapping) else None
            )
            if (
                not isinstance(failure_payload, Mapping)
                or failure_payload.get("run_id") != getattr(record, "run_id", None)
                or failure_payload.get("session_date")
                != getattr(record, "session_date", None)
                or failure_payload.get("failing_step")
                != "BEFORE_STACK_REFERENCE_ACQUIRED"
                or failure_payload.get("failure_boundary")
                != "BEFORE_STACK_FACTORY_INVOCATION"
                or failure_payload.get("exception_class")
                != "_RenderPhaseInterrupted"
                or failure_payload.get("exception_message_recorded") is not False
                or "raw_provider_payload_recorded" in failure_payload
                or failure_payload.get("broker_stack_reference_acquired") is not False
                or failure_payload.get("broker_stack_construction_status")
                != "NOT_STARTED"
                or failure_payload.get("broker_mutations") != 0
                or failure_payload.get("timestamp_diagnostics_available") is not False
                or failure_payload.get("timestamp_diagnostics") != {}
            ):
                raise SessionEngineError("Render pre-stack failure proof differs")
            return
        if reasons != ["SESSION_CONTROLLER_AUTHORITY_REVOKED"]:
            raise SessionEngineError("Render blocked-session reason differs")
        matching = tuple(
            item
            for item in references
            if isinstance(item, Mapping)
            and item.get("kind") == "session_controller_authority_revoked"
        )
        if len(matching) != 1 or not isinstance(matching[0].get("sha256"), str):
            raise SessionEngineError("Render controller-revocation evidence differs")
        revocation = read_document(
            "session_controller_authority_revoked",
            str(matching[0]["sha256"]),
        )
        revocation_payload = (
            revocation.get("payload") if isinstance(revocation, Mapping) else None
        )
        if (
            not isinstance(revocation_payload, Mapping)
            or revocation_payload.get("run_id") != getattr(record, "run_id", None)
            or revocation_payload.get("session_date")
            != getattr(record, "session_date", None)
            or revocation_payload.get("selected_symbol") is not None
            or revocation_payload.get("reason_code")
            != "SESSION_CONTROLLER_AUTHORITY_REVOKED"
            or revocation_payload.get("owner_scoped_recovery_required") is not False
            or revocation_payload.get("owner_scoped_recovery_preserved") is not False
            or revocation_payload.get("new_entry_authority") != "NONE"
            or revocation_payload.get("broker_mutations_before_detection") != 0
            or revocation_payload.get("exception_message_recorded") is not False
        ):
            raise SessionEngineError("Render controller-revocation proof differs")

    def _run_render_shutdown_no_exposure_proof(
        self,
        *,
        phase: str,
        state: AutonomyState,
        now: datetime,
        initial_status: object,
        initial_fence: Mapping[str, object],
    ) -> TrustedPhaseResult:
        """Prove a legacy Render interruption occurred before any trade decision."""

        from .autonomous_session import ImmutableSessionEvidence, SessionStateStore
        from .render_shutdown import require_render_shutdown_fence
        from .storage import CoreStore

        workflow = "get-only-render-shutdown-no-exposure-recovery"

        def blocked(*, credentials_read: bool = False) -> TrustedPhaseResult:
            return TrustedPhaseResult(
                phase=phase,
                status="BLOCKED_SAFE",
                reason_code="RENDER_SHUTDOWN_NO_EXPOSURE_NOT_PROVEN",
                observed_at_utc=self._now_utc(),
                source_state=state,
                workflow=workflow,
                credentials_read=credentials_read,
                broker_clients_created=1 if credentials_read else 0,
                orders_submitted=0,
            )

        try:
            interrupted_sha = initial_fence.get("receipt_sha256")
            interrupted_raw = initial_fence.get("observed_at_utc")
            interrupted = (
                datetime.fromisoformat(interrupted_raw)
                if isinstance(interrupted_raw, str)
                else None
            )
            fence_orders = initial_fence.get("orders_submitted")
            if (
                phase != "watchdog"
                or state is not AutonomyState.NO_NEW_ENTRIES
                or getattr(initial_status, "last_reason_code", None)
                != _RENDER_SHUTDOWN_RECONCILIATION_REQUIRED
                or not isinstance(getattr(initial_status, "revision", None), int)
                or not isinstance(interrupted_sha, str)
                or re.fullmatch(r"[0-9a-f]{64}", interrupted_sha) is None
                or interrupted is None
                or interrupted.tzinfo is None
                or initial_fence.get("phase") not in {"session", "watchdog"}
                or initial_fence.get("source") != "isolated_launcher"
                or not (
                    fence_orders is None
                    or (
                        isinstance(fence_orders, int)
                        and not isinstance(fence_orders, bool)
                        and fence_orders == 0
                    )
                )
                or initial_fence.get("live_money_authority") != LIVE_MONEY_AUTHORITY
            ):
                return blocked()
            sessions = SessionStateStore(
                self.state_root / "autonomy" / "session_engine.sqlite3"
            )
            before = sessions.require_render_shutdown_no_exposure_record(interrupted)
            evidence = ImmutableSessionEvidence(
                self.state_root / "autonomy" / "session_evidence"
            )
            self._validate_render_shutdown_session_receipt(before, evidence)
            core = CoreStore(self.state_root / "core.sqlite3")
            try:
                if (
                    not core.integrity_check()
                    or core.freeze_reason is not None
                    or core.get_lease("order_writer") is not None
                    or core.list_intents(run_id=before.run_id)
                    or core.owned_positions(before.run_id)
                ):
                    return blocked()
            finally:
                core.close()
            if self.work.status().get("integrity_ok") is not True:
                return blocked()
        except Exception:
            return blocked()

        try:
            observer = (
                self._control_plane_recovery_observer
                or self._observe_windows_runtime_contract_recovery
            )
            observation = observer()
        except Exception:
            return blocked(credentials_read=True)
        checked_at = self._now_utc()
        if not self._flat_control_plane_recovery_observation_valid(
            observation,
            checked_at=checked_at,
        ):
            return blocked(credentials_read=True)
        try:
            after_status = (
                self.controller.status() if self.controller is not None else None
            )
            after_fence = require_render_shutdown_fence(self.state_root)
            after = sessions.require_render_shutdown_no_exposure_record(interrupted)
            self._validate_render_shutdown_session_receipt(after, evidence)
            core = CoreStore(self.state_root / "core.sqlite3")
            try:
                local_unchanged = bool(
                    core.integrity_check()
                    and core.freeze_reason is None
                    and core.get_lease("order_writer") is None
                    and not core.list_intents(run_id=before.run_id)
                    and not core.owned_positions(before.run_id)
                )
            finally:
                core.close()
            if (
                after_status is None
                or getattr(after_status, "state", None) is not state
                or getattr(after_status, "revision", None)
                != getattr(initial_status, "revision", None)
                or getattr(after_status, "last_reason_code", None)
                != _RENDER_SHUTDOWN_RECONCILIATION_REQUIRED
                or after != before
                or after_fence is None
                or after_fence.get("receipt_sha256") != interrupted_sha
                or not local_unchanged
            ):
                return blocked(credentials_read=True)
            proof_sha256 = evidence.append(
                "render_shutdown_no_exposure",
                {
                    "interrupted_receipt_sha256": interrupted_sha,
                    "interrupted_at_utc": interrupted,
                    "controller_state": state.value,
                    "controller_revision": getattr(initial_status, "revision"),
                    "controller_reason_code": (
                        _RENDER_SHUTDOWN_RECONCILIATION_REQUIRED
                    ),
                    "run_id": before.run_id,
                    "session_date": before.session_date,
                    "session_revision": before.revision,
                    "session_receipt_sha256": before.receipt_sha256,
                    "session_state": before.state,
                    "session_terminal_reason": before.terminal_reason,
                    "all_candidate_and_risk_fields_absent": True,
                    "exact_run_intents": 0,
                    "exact_run_owned_positions": 0,
                    "core_freeze_reason": None,
                    "writer_lease_present": False,
                    "account_identity_fingerprint": observation[
                        "account_identity_fingerprint"
                    ],
                    "flat_observation_state_sha256": observation["state_sha256"],
                    "flat_observed_at_utc": observation["observed_at_utc"],
                    "broker_positions": 0,
                    "open_orders": 0,
                    "unresolved_intents": 0,
                    "order_intents_created": 0,
                    "client_order_ids_created": 0,
                    "orders_submitted": 0,
                    "orders_canceled": 0,
                    "orders_replaced": 0,
                    "position_mutations": 0,
                    "paper_host": PAPER_HOST,
                    "broker_write_authority": "NONE",
                    "live_money_authority": LIVE_MONEY_AUTHORITY,
                },
            )
            final_status = (
                self.controller.status() if self.controller is not None else None
            )
            final_fence = require_render_shutdown_fence(self.state_root)
            final_record = sessions.require_render_shutdown_no_exposure_record(
                interrupted
            )
            if (
                final_status is None
                or getattr(final_status, "state", None) is not state
                or getattr(final_status, "revision", None)
                != getattr(initial_status, "revision", None)
                or getattr(final_status, "last_reason_code", None)
                != _RENDER_SHUTDOWN_RECONCILIATION_REQUIRED
                or final_fence is None
                or final_fence.get("receipt_sha256") != interrupted_sha
                or final_record != before
            ):
                return blocked(credentials_read=True)
        except Exception:
            return blocked(credentials_read=True)
        observed_at = observation.get("observed_at_utc")
        assert isinstance(observed_at, datetime)
        return TrustedPhaseResult(
            phase=phase,
            status="NO_EXECUTION_RECONCILIATION_PROVEN",
            reason_code=_RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN,
            observed_at_utc=observed_at,
            source_state=state,
            workflow=workflow,
            credentials_read=True,
            broker_clients_created=1,
            orders_submitted=0,
            shutdown_no_exposure_proven=True,
            shutdown_no_exposure_proof_sha256=proof_sha256,
            interrupted_shutdown_receipt_sha256=interrupted_sha,
        )

    @staticmethod
    def _flat_control_plane_recovery_observation_valid(
        observation: Mapping[str, object],
        *,
        checked_at: datetime,
    ) -> bool:
        observed_at = observation.get("observed_at_utc")
        age = (
            checked_at - observed_at
            if isinstance(observed_at, datetime) and observed_at.tzinfo is not None
            else None
        )
        zero_counters = tuple(
            observation.get(name)
            for name in (
                "broker_positions",
                "open_orders",
                "unresolved_intents",
                "order_intents_created",
                "client_order_ids_created",
                "orders_submitted",
                "orders_canceled",
                "orders_replaced",
                "position_mutations",
            )
        )
        return bool(
            observation.get("schema_version")
            == "flat_control_plane_recovery_observation_v1"
            and isinstance(observation.get("state_sha256"), str)
            and re.fullmatch(r"[0-9a-f]{64}", str(observation["state_sha256"]))
            is not None
            and isinstance(observation.get("account_identity_fingerprint"), str)
            and re.fullmatch(
                r"[0-9a-f]{12,64}",
                str(observation["account_identity_fingerprint"]),
            )
            is not None
            and age is not None
            and timedelta(0) <= age <= _CONTROL_PLANE_RECOVERY_FRESHNESS
            and observation.get("dedicated_account") is True
            and isinstance(observation.get("drawdown_lock_active"), bool)
            and isinstance(observation.get("safe_disabled_research_only"), bool)
            and observation.get("executor_lease_active") is False
            and observation.get("reconciled_flat") is True
            and observation.get("paper_host") == PAPER_HOST
            and observation.get("broker_write_authority") == "NONE"
            and observation.get("live_money_authority") == LIVE_MONEY_AUTHORITY
            and observation.get("broker_clients_created") == 1
            and all(
                isinstance(value, int) and not isinstance(value, bool) and value == 0
                for value in zero_counters
            )
        )

    def _windows_runtime_contract_recovery_step(
        self,
        state: AutonomyState,
    ) -> tuple[AutonomyState, str, Mapping[str, bool]] | None:
        """Return one provenance-bound controller step for this exact fault."""

        if self.controller is None:
            return None
        current = self.controller.status()
        if current.state is not state:
            raise TrustedRuntimeError("control-plane recovery state is stale")
        steps: Mapping[
            tuple[AutonomyState, str],
            tuple[AutonomyState, str, Mapping[str, bool]],
        ] = {
            (
                AutonomyState.NO_NEW_ENTRIES,
                "WINDOWS_RUNTIME_CONTRACT_FAILED",
            ): (
                AutonomyState.RECONCILE,
                "WINDOWS_RUNTIME_FAULT_RECONCILIATION_STARTED",
                {
                    "new_entries_disabled": True,
                    "reconciliation_started": True,
                },
            ),
            (
                AutonomyState.NO_NEW_ENTRIES,
                "WINDOWS_RUNTIME_PRIVATE_ACL_UNVERIFIED",
            ): (
                AutonomyState.RECONCILE,
                "WINDOWS_RUNTIME_FAULT_RECONCILIATION_STARTED",
                {
                    "new_entries_disabled": True,
                    "reconciliation_started": True,
                },
            ),
            (
                AutonomyState.NO_NEW_ENTRIES,
                "WINDOWS_RUNTIME_PRIVATE_ACL_MISMATCH",
            ): (
                AutonomyState.RECONCILE,
                "WINDOWS_RUNTIME_FAULT_RECONCILIATION_STARTED",
                {
                    "new_entries_disabled": True,
                    "reconciliation_started": True,
                },
            ),
            (
                AutonomyState.NO_NEW_ENTRIES,
                _AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED,
            ): (
                AutonomyState.RECONCILE,
                _AUTONOMOUS_SESSION_ENGINE_FAILURE_RECONCILIATION_STARTED,
                {
                    "new_entries_disabled": True,
                    "reconciliation_started": True,
                },
            ),
            (
                AutonomyState.NO_NEW_ENTRIES,
                _RENDER_SHUTDOWN_RECONCILIATION_REQUIRED,
            ): (
                AutonomyState.RECONCILE,
                _RENDER_SHUTDOWN_NO_EXPOSURE_RECONCILIATION_STARTED,
                {
                    "new_entries_disabled": True,
                    "reconciliation_started": True,
                },
            ),
            (
                AutonomyState.RECONCILE,
                "WINDOWS_RUNTIME_FAULT_RECONCILIATION_STARTED",
            ): (
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                "WINDOWS_RUNTIME_FAULT_OWNERSHIP_VERIFIED",
                {
                    "broker_state_observed": True,
                    "local_state_observed": True,
                    "ownership_classified": True,
                    "account_wide_cleanup_forbidden": True,
                },
            ),
            (
                AutonomyState.RECONCILE,
                _AUTONOMOUS_SESSION_ENGINE_FAILURE_RECONCILIATION_STARTED,
            ): (
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                _AUTONOMOUS_SESSION_ENGINE_FAILURE_OWNERSHIP_VERIFIED,
                {
                    "broker_state_observed": True,
                    "local_state_observed": True,
                    "ownership_classified": True,
                    "account_wide_cleanup_forbidden": True,
                },
            ),
            (
                AutonomyState.RECONCILE,
                _RENDER_SHUTDOWN_NO_EXPOSURE_RECONCILIATION_STARTED,
            ): (
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                _RENDER_SHUTDOWN_NO_EXPOSURE_OWNERSHIP_VERIFIED,
                {
                    "broker_state_observed": True,
                    "local_state_observed": True,
                    "ownership_classified": True,
                    "account_wide_cleanup_forbidden": True,
                },
            ),
            (
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                "WINDOWS_RUNTIME_FAULT_OWNERSHIP_VERIFIED",
            ): (
                AutonomyState.SAFE_DISABLED_STATE,
                "WINDOWS_RUNTIME_FAULT_SAFE_DISABLED",
                {
                    "owned_orders_terminal_or_absent": True,
                    "owned_positions_flat_or_quarantined": True,
                    "zero_unowned_mutations": True,
                    "executor_lease_released": True,
                },
            ),
            (
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                _AUTONOMOUS_SESSION_ENGINE_FAILURE_OWNERSHIP_VERIFIED,
            ): (
                AutonomyState.SAFE_DISABLED_STATE,
                _AUTONOMOUS_SESSION_ENGINE_FAILURE_SAFE_DISABLED,
                {
                    "owned_orders_terminal_or_absent": True,
                    "owned_positions_flat_or_quarantined": True,
                    "zero_unowned_mutations": True,
                    "executor_lease_released": True,
                },
            ),
            (
                AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
                _RENDER_SHUTDOWN_NO_EXPOSURE_OWNERSHIP_VERIFIED,
            ): (
                AutonomyState.SAFE_DISABLED_STATE,
                _RENDER_SHUTDOWN_NO_EXPOSURE_SAFE_DISABLED,
                {
                    "owned_orders_terminal_or_absent": True,
                    "owned_positions_flat_or_quarantined": True,
                    "zero_unowned_mutations": True,
                    "executor_lease_released": True,
                },
            ),
            (
                AutonomyState.SAFE_DISABLED_STATE,
                "WINDOWS_RUNTIME_FAULT_SAFE_DISABLED",
            ): (
                AutonomyState.READ_ONLY_PREFLIGHT,
                "WINDOWS_RUNTIME_FAULT_CLEARED",
                {
                    "bootstrap_receipt_valid": True,
                    "fault_cleared": True,
                    "state_integrity_verified": True,
                    "paper_host_exact": True,
                    "live_endpoint_absent": True,
                    "executor_lease_available": True,
                },
            ),
            (
                AutonomyState.SAFE_DISABLED_STATE,
                _AUTONOMOUS_SESSION_ENGINE_FAILURE_SAFE_DISABLED,
            ): (
                AutonomyState.READ_ONLY_PREFLIGHT,
                _AUTONOMOUS_SESSION_ENGINE_FAILURE_CLEARED,
                {
                    "bootstrap_receipt_valid": True,
                    "fault_cleared": True,
                    "state_integrity_verified": True,
                    "paper_host_exact": True,
                    "live_endpoint_absent": True,
                    "executor_lease_available": True,
                },
            ),
            (
                AutonomyState.SAFE_DISABLED_STATE,
                _RENDER_SHUTDOWN_NO_EXPOSURE_SAFE_DISABLED,
            ): (
                AutonomyState.READ_ONLY_PREFLIGHT,
                _RENDER_SHUTDOWN_NO_EXPOSURE_CLEARED,
                {
                    "bootstrap_receipt_valid": True,
                    "fault_cleared": True,
                    "state_integrity_verified": True,
                    "paper_host_exact": True,
                    "live_endpoint_absent": True,
                    "executor_lease_available": True,
                },
            ),
            (
                AutonomyState.SAFE_DISABLED_STATE,
                _AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED,
            ): (
                AutonomyState.READ_ONLY_PREFLIGHT,
                _AUTONOMOUS_RESTART_CLEANUP_CLEARED,
                {
                    "bootstrap_receipt_valid": True,
                    "fault_cleared": True,
                    "state_integrity_verified": True,
                    "paper_host_exact": True,
                    "live_endpoint_absent": True,
                    "executor_lease_available": True,
                },
            ),
        }
        return steps.get((state, current.last_reason_code))

    def _restart_cleanup_session_finalization_required(
        self,
        state: AutonomyState,
    ) -> bool:
        """Converge interrupted exact cleanup before controller recovery.

        Two durable writes follow the broker-flat proof: the transient core
        freeze is CAS-cleared, then the exact session row/receipt is persisted.
        A process can stop between either write.  Keep the controller parked
        until both the core freeze and any durable owner-recovery row have
        converged through the GET-only session finalizer.
        """

        if self.controller is None or state is not AutonomyState.SAFE_DISABLED_STATE:
            return False
        current = self.controller.status()
        if current.state is not state or current.last_reason_code not in {
            _AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED,
            _AUTONOMOUS_SESSION_ENGINE_FAILURE_SAFE_DISABLED,
        }:
            return False

        from .autonomous_session import SessionStateStore
        from .storage import CoreStore

        store = None
        try:
            store = CoreStore(self.state_root / "core.sqlite3")
            if store.freeze_reason is not None:
                return True
            sessions = SessionStateStore(
                self.state_root / "autonomy" / "session_engine.sqlite3"
            )
            return sessions.pending_owner_recovery() is not None
        except Exception:
            # Failure to read either durable boundary can never authorize a
            # transition toward execution.  Session recovery fails closed if
            # either store remains unavailable.
            return True
        finally:
            if store is not None:
                store.close()

    def _run_windows_runtime_contract_recovery(
        self,
        *,
        phase: str,
        state: AutonomyState,
        now: datetime,
    ) -> TrustedPhaseResult | None:
        """Advance one repaired task-contract fault step using GET-only truth."""

        step = self._windows_runtime_contract_recovery_step(state)
        if step is None:
            return None
        current = self.controller.status() if self.controller is not None else None
        render_recovery_reasons = {
            _RENDER_SHUTDOWN_RECONCILIATION_REQUIRED,
            _RENDER_SHUTDOWN_NO_EXPOSURE_RECONCILIATION_STARTED,
            _RENDER_SHUTDOWN_NO_EXPOSURE_OWNERSHIP_VERIFIED,
            _RENDER_SHUTDOWN_NO_EXPOSURE_SAFE_DISABLED,
        }
        render_recovery = bool(
            current is not None and current.last_reason_code in render_recovery_reasons
        )
        if render_recovery:
            try:
                from .render_shutdown import (
                    require_render_shutdown_fence,
                    require_render_shutdown_no_exposure_recovery,
                )

                fence = require_render_shutdown_fence(self.state_root)
                if (
                    current is not None
                    and current.state is AutonomyState.NO_NEW_ENTRIES
                    and current.last_reason_code
                    == _RENDER_SHUTDOWN_RECONCILIATION_REQUIRED
                    and fence is not None
                ):
                    return self._run_render_shutdown_no_exposure_proof(
                        phase=phase,
                        state=state,
                        now=now,
                        initial_status=current,
                        initial_fence=fence,
                    )
                resolution = require_render_shutdown_no_exposure_recovery(
                    self.state_root
                )
                if fence is not None or resolution is None:
                    raise TrustedRuntimeError(
                        "Render shutdown no-exposure recovery is not durable"
                    )
            except Exception:
                return TrustedPhaseResult(
                    phase=phase,
                    status="BLOCKED_SAFE",
                    reason_code="RENDER_SHUTDOWN_NO_EXPOSURE_NOT_PROVEN",
                    observed_at_utc=now,
                    source_state=state,
                    workflow="get-only-render-shutdown-no-exposure-recovery",
                    broker_clients_created=0,
                    orders_submitted=0,
                )
        engine_failure_recovery = bool(
            current is not None
            and current.last_reason_code
            in {
                _AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED,
                _AUTONOMOUS_SESSION_ENGINE_FAILURE_RECONCILIATION_STARTED,
                _AUTONOMOUS_SESSION_ENGINE_FAILURE_OWNERSHIP_VERIFIED,
                _AUTONOMOUS_SESSION_ENGINE_FAILURE_SAFE_DISABLED,
            }
        )
        workflow = (
            "get-only-render-shutdown-control-plane-recovery"
            if render_recovery
            else "get-only-autonomous-session-engine-failure-recovery"
            if engine_failure_recovery
            else "get-only-windows-runtime-contract-recovery"
        )
        try:
            observer = (
                self._control_plane_recovery_observer
                or self._observe_windows_runtime_contract_recovery
            )
            observation = observer()
        except Exception:
            return TrustedPhaseResult(
                phase=phase,
                status="BLOCKED_SAFE",
                reason_code=(
                    "RENDER_SHUTDOWN_RECOVERY_OBSERVATION_UNAVAILABLE"
                    if render_recovery
                    else
                    "AUTONOMOUS_SESSION_ENGINE_FAILURE_RECOVERY_OBSERVATION_UNAVAILABLE"
                    if engine_failure_recovery
                    else "WINDOWS_RUNTIME_FAULT_RECOVERY_OBSERVATION_UNAVAILABLE"
                ),
                observed_at_utc=now,
                source_state=state,
                workflow=workflow,
                credentials_read=True,
                broker_clients_created=None,
                orders_submitted=0,
            )

        checked_at = self._now_utc()
        observed_at = observation.get("observed_at_utc")
        valid = self._flat_control_plane_recovery_observation_valid(
            observation,
            checked_at=checked_at,
        )
        if not valid:
            return TrustedPhaseResult(
                phase=phase,
                status="BLOCKED_SAFE",
                reason_code=(
                    "RENDER_SHUTDOWN_RECOVERY_NOT_FLAT"
                    if render_recovery
                    else
                    "AUTONOMOUS_SESSION_ENGINE_FAILURE_RECOVERY_NOT_FLAT"
                    if engine_failure_recovery
                    else "WINDOWS_RUNTIME_FAULT_RECOVERY_NOT_FLAT"
                ),
                observed_at_utc=checked_at,
                source_state=state,
                workflow=workflow,
                credentials_read=True,
                broker_clients_created=1,
                orders_submitted=0,
            )

        assert isinstance(observed_at, datetime)
        target, reason_code, facts = step
        if target is AutonomyState.READ_ONLY_PREFLIGHT and (
            observation["drawdown_lock_active"] is True
            or observation["safe_disabled_research_only"] is True
        ):
            if render_recovery:
                return TrustedPhaseResult(
                    phase=phase,
                    status="BLOCKED_SAFE",
                    reason_code="RENDER_SHUTDOWN_RECOVERY_RISK_LOCKED",
                    observed_at_utc=observed_at,
                    source_state=state,
                    workflow=workflow,
                    credentials_read=True,
                    broker_clients_created=1,
                    orders_submitted=0,
                )
            return None
        return TrustedPhaseResult(
            phase=phase,
            status="TRUSTED_TRANSITION_READY",
            reason_code=reason_code,
            observed_at_utc=observed_at,
            source_state=state,
            target_state=target,
            transition_facts=facts,
            workflow=workflow,
            credentials_read=True,
            broker_clients_created=1,
            orders_submitted=0,
        )

    def _retire_stale_safe_disabled_recovery_work(
        self,
        pending: Mapping[str, object] | None,
        *,
        due_phases: Sequence[str],
        state: AutonomyState,
        now: datetime,
    ) -> Mapping[str, object] | None:
        """Retire recovery appointments left behind by a completed recovery.

        A safe-disabled recovery check persisted before recovery completed is
        obsolete once the controller has left ``SAFE_DISABLED_STATE``; leaving
        it DUE parks every later watchdog tick on DUE_WORK_NOT_READY until the
        stale appointment matures, re-creating the very cooldown the
        zero-mutation recovery removed (observed 2026-08-20T14:11Z, a stale
        row scheduled for 2026-08-21T13:30Z blocking a re-armed runtime).
        Only that exact work kind is retired, and never while the controller
        is still safe-disabled.
        """

        for _ in range(4):
            if (
                pending is None
                or state is AutonomyState.SAFE_DISABLED_STATE
                or str(pending.get("work_kind")) != "GET_ONLY_FIXED_RISK_RECOVERY"
                or str(pending.get("state")) != "DUE"
            ):
                return pending
            self.work.complete_due(str(pending["job_id"]), now_utc=now)
            pending = self.work.next_due(phases=due_phases)
        return pending

    def _zero_mutation_fail_closed_recovery_verified(
        self,
        store: object,
        read_client: object,
        *,
        disabled_at: datetime,
    ) -> bool:
        """True only when durable plus live evidence prove the safe-disable was
        a zero-broker-mutation software fail-closed on a now-flat account.

        The clean-session cooldown enforces discipline after a genuine risk
        event.  A dispatch-stage rejection that submitted nothing, mutated
        nothing, and was owner-verified flat within seconds carries none of
        that risk, and serving a full elapsed market session after one costs a
        whole trading day for zero protective value (2026-08-17 and
        2026-08-19 each did exactly this).  Every check is fail-closed: any
        missing or ambiguous piece of evidence keeps the calendar path, and
        the caller additionally requires ``drawdown_lock_active`` to be
        explicitly ``False`` so genuine risk states never take this branch.
        """

        from .domain import TERMINAL_ORDER_STATES

        window_start = disabled_at - timedelta(minutes=15)
        window_end = disabled_at + timedelta(minutes=15)

        def _windowed(events: tuple) -> list:
            return [
                event
                for event in events
                if window_start <= event.occurred_at_utc <= window_end
            ]

        try:
            if store.is_frozen:
                return False
            blocked = _windowed(store.audit_events("dispatch_blocked"))
            if not blocked or any(
                event.details.get("reason") != "dispatch_risk_rejected"
                for event in blocked
            ):
                return False
            retired = _windowed(store.audit_events("controller_revoked_entry_retired"))
            if not retired or any(
                event.details.get("broker_order_confirmed_absent") is not True
                or event.details.get("submission_attempts") != 0
                or event.details.get("broker_mutations") != 0
                for event in retired
            ):
                return False
            unfrozen = [
                event
                for event in _windowed(store.audit_events("execution_unfrozen"))
                if event.details.get("cleared_freeze_reason")
                == "dispatch_risk_rejected"
                and event.details.get("reason")
                == "verified_flat_owner_scoped_recovery_complete"
            ]
            if not unfrozen:
                return False
            if any(
                item.state not in TERMINAL_ORDER_STATES for item in store.list_intents()
            ):
                return False
            account = read_client.get_account()
            if (
                str(getattr(account, "status", "")).upper() != "ACTIVE"
                or getattr(account, "trading_blocked", True)
                or tuple(read_client.list_open_orders())
                or tuple(read_client.list_positions())
            ):
                return False
        except Exception:
            return False
        return True

    def _observe_safe_disabled_risk_recovery(self) -> Mapping[str, object]:
        """Run one GET-only, official-session recovery observation.

        This composition has no broker write interface. It is used only after
        owner-scoped cleanup has already reached ``SAFE_DISABLED_STATE``.
        """

        load_production_runtime_v9_binding(repository_root=self.repository_root)
        if self.controller is None:
            raise TrustedRuntimeError("risk recovery controller is unavailable")
        api_key, secret_key, risk_cap = _require_private_paper_credentials(
            self.repository_root / ".env"
        )
        from .broker import AlpacaPaperPreflightClient
        from .market_calendar import NEW_YORK
        from .market_data_adapter import AlpacaOfficialCalendarRest
        from .production_risk import ProductionPaperRiskSnapshotSource
        from .storage import CoreStore

        now = self._now_utc()
        risk_store = CoreStore(self.state_root / "core.sqlite3")
        try:
            recovery_read_client = AlpacaPaperPreflightClient(
                api_key=api_key,
                secret_key=secret_key,
            )
            source = ProductionPaperRiskSnapshotSource(
                read_client=recovery_read_client,
                store=risk_store,
                state_root=self.state_root,
                clock=self._now,
                paper_risk_capital_ceiling=risk_cap,
            )
            before = source.governance_status()
            if before.get("safe_disabled_research_only") is True:
                return {
                    "status": "SAFE_DISABLED_RESEARCH_ONLY",
                    "reason_code": "FIVE_PERCENT_DRAWDOWN_RESEARCH_ONLY",
                    "paper_host": PAPER_HOST,
                    "broker_write_authority": "NONE",
                    "next_run_at_utc": None,
                }

            if before.get(
                "drawdown_lock_active"
            ) is False and self._zero_mutation_fail_closed_recovery_verified(
                risk_store,
                recovery_read_client,
                disabled_at=self.controller.status().last_transition_at_utc,
            ):
                return {
                    "status": "RECOVERY_COMPLETE",
                    "reason_code": "ZERO_MUTATION_FAIL_CLOSED_VERIFIED_FLAT",
                    "paper_host": PAPER_HOST,
                    "broker_write_authority": "NONE",
                    "next_run_at_utc": None,
                }

            local_day = now.astimezone(NEW_YORK).date()
            start_day = local_day - timedelta(days=10)
            end_day = local_day + timedelta(days=10)
            calendar = AlpacaOfficialCalendarRest(
                api_key=api_key,
                secret_key=secret_key,
                clock=self._now,
            ).calendar(
                start_day,
                end_day,
                deadline_at_utc=now + timedelta(seconds=10),
            )
            sessions = tuple(
                session
                for offset in range((end_day - start_day).days + 1)
                if (session := calendar.session_on(start_day + timedelta(days=offset)))
                is not None
            )
            disabled_at = self.controller.status().last_transition_at_utc
            eligible = tuple(
                session
                for session in sessions
                if session.open_utc > disabled_at and session.close_utc <= now
            )
            future = tuple(session for session in sessions if session.open_utc > now)
            next_run = min(
                (session.open_utc for session in future),
                default=now + timedelta(days=1),
            )
            if not eligible:
                return {
                    "status": "RECOVERY_PENDING",
                    "reason_code": "NEXT_ELIGIBLE_CLEAN_SESSION_NOT_COMPLETE",
                    "paper_host": PAPER_HOST,
                    "broker_write_authority": "NONE",
                    "next_run_at_utc": next_run,
                }

            after = source.record_completed_clean_session(
                max(eligible, key=lambda x: x.close_utc)
            )
            if after.get("safe_disabled_research_only") is True:
                return {
                    "status": "SAFE_DISABLED_RESEARCH_ONLY",
                    "reason_code": "FIVE_PERCENT_DRAWDOWN_RESEARCH_ONLY",
                    "paper_host": PAPER_HOST,
                    "broker_write_authority": "NONE",
                    "next_run_at_utc": None,
                }
            if after.get("drawdown_lock_active") is True:
                return {
                    "status": "RECOVERY_PENDING",
                    "reason_code": "FIVE_CLEAN_SESSIONS_NOT_YET_COMPLETE",
                    "paper_host": PAPER_HOST,
                    "broker_write_authority": "NONE",
                    "next_run_at_utc": next_run,
                    "clean_recovery_sessions_remaining": after.get(
                        "clean_recovery_sessions_remaining"
                    ),
                }
            return {
                "status": "RECOVERY_COMPLETE",
                "reason_code": "FIXED_RISK_RECOVERY_GATES_COMPLETE",
                "paper_host": PAPER_HOST,
                "broker_write_authority": "NONE",
                "next_run_at_utc": None,
            }
        finally:
            risk_store.close()

    def _run_safe_disabled_risk_recovery(
        self,
        *,
        phase: str,
        state: AutonomyState,
        scheduled: datetime,
        now: datetime,
    ) -> TrustedPhaseResult:
        try:
            observer = (
                self._risk_recovery_observer
                or self._observe_safe_disabled_risk_recovery
            )
            observation = observer()
        except Exception:
            return self._persist_due(
                phase=phase,
                state=state,
                scheduled=scheduled + timedelta(days=1),
                work_kind="GET_ONLY_FIXED_RISK_RECOVERY",
                reason_code="FIXED_RISK_RECOVERY_OBSERVATION_UNAVAILABLE",
                now=now,
            )
        if (
            observation.get("paper_host") != PAPER_HOST
            or observation.get("broker_write_authority") != "NONE"
        ):
            raise TrustedRuntimeError(
                "risk recovery observation lost its GET-only binding"
            )
        status = observation.get("status")
        reason = str(observation.get("reason_code", "RISK_RECOVERY_STATUS_INVALID"))
        if status == "SAFE_DISABLED_RESEARCH_ONLY":
            return TrustedPhaseResult(
                phase=phase,
                status="SAFE_DISABLED",
                reason_code=reason,
                observed_at_utc=now,
                source_state=state,
                workflow="get-only-fixed-risk-recovery",
                credentials_read=True,
                broker_clients_created=1,
                orders_submitted=0,
            )
        if status == "RECOVERY_PENDING":
            due = observation.get("next_run_at_utc")
            next_run = (
                due if isinstance(due, datetime) else scheduled + timedelta(days=1)
            )
            return self._persist_due(
                phase=phase,
                state=state,
                scheduled=_require_utc(next_run, "risk recovery next run"),
                work_kind="GET_ONLY_FIXED_RISK_RECOVERY",
                reason_code=reason,
                now=now,
            )
        if status != "RECOVERY_COMPLETE":
            raise TrustedRuntimeError("risk recovery observation status is invalid")
        return TrustedPhaseResult(
            phase=phase,
            status="TRUSTED_TRANSITION_READY",
            reason_code=reason,
            observed_at_utc=now,
            source_state=state,
            target_state=AutonomyState.READ_ONLY_PREFLIGHT,
            transition_facts={
                "bootstrap_receipt_valid": True,
                "fault_cleared": True,
                "state_integrity_verified": True,
                "paper_host_exact": True,
                "live_endpoint_absent": True,
                "executor_lease_available": True,
            },
            workflow="get-only-fixed-risk-recovery",
            credentials_read=True,
            broker_clients_created=1,
            orders_submitted=0,
        )

    def _run_autonomous_session(
        self,
        *,
        phase: str,
        state: AutonomyState,
        scheduled: datetime,
        now: datetime,
        max_iterations: int | None,
    ) -> TrustedPhaseResult:
        def interrupted_result() -> TrustedPhaseResult | None:
            from .render_host_contract import is_render_background_worker
            from .render_shutdown import (
                render_shutdown_requested,
                write_render_shutdown_receipt,
            )

            if not is_render_background_worker() or not render_shutdown_requested():
                return None
            if self.controller is not None:
                self.controller.set_runtime_entry_authority(
                    verified=False,
                    reason_code="RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
                )
            write_render_shutdown_receipt(
                self.state_root,
                phase=phase,
                source="production_phase_runner",
                orders_submitted=None,
            )
            return TrustedPhaseResult(
                phase=phase,
                status="BLOCKED_SAFE",
                reason_code="RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
                observed_at_utc=now,
                source_state=state,
                safety_trip=state
                in {
                    AutonomyState.DETERMINISTIC_CANARY_READY,
                    AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                    AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                    AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                    AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
                },
                workflow="autonomous-paper-session",
                credentials_read=True,
                broker_clients_created=None,
                orders_submitted=None,
                execution_profile=INITIAL_CANARY_PROFILE_ID,
            )

        interrupted = interrupted_result()
        if interrupted is not None:
            return interrupted
        if self._session_engine_factory is None and self.controller is None:
            return self._persist_due(
                phase=phase,
                state=state,
                scheduled=scheduled,
                work_kind=(
                    "AUTONOMOUS_CANARY_SESSION"
                    if phase == "session"
                    else "OWNER_SCOPED_SESSION_WATCHDOG"
                ),
                reason_code="SESSION_RUNNER_NOT_CONFIGURED",
                now=now,
            )
        if phase == "session":
            # AutonomyService owns the scheduled session lease.  Invoke the
            # bounded CLI subprocess before composing the long-lived day
            # worker, so both lanes still honor the single executor lease.
            # Swing failure never suppresses the day lane; the day preflight
            # independently rejects unresolved broker or ledger state.
            try:
                self.invoker.invoke("swing-run", ())
            except Exception:
                interrupted = interrupted_result()
                if interrupted is not None:
                    return interrupted
            interrupted = interrupted_result()
            if interrupted is not None:
                return interrupted
        try:
            engine = (
                self._session_engine_factory()
                if self._session_engine_factory is not None
                else self._build_production_session_engine()
            )
            run = getattr(engine, "run", None)
            if not callable(run):
                raise TrustedRuntimeError("session engine has no bounded run method")
            try:
                session_result = (
                    run()
                    if max_iterations is None
                    else run(max_iterations=max_iterations)
                )
            finally:
                close = getattr(engine, "close", None)
                if callable(close):
                    close()
            interrupted = interrupted_result()
            if interrupted is not None:
                return interrupted
            return self._trusted_session_result(
                phase=phase,
                state=state,
                scheduled=scheduled,
                now=now,
                session_result=session_result,
            )
        except Exception:
            interrupted = interrupted_result()
            if interrupted is not None:
                return interrupted
            current_state = (
                self.controller.status().state if self.controller is not None else state
            )
            return TrustedPhaseResult(
                phase=phase,
                status="BLOCKED_SAFE",
                reason_code="AUTONOMOUS_SESSION_ENGINE_FAILED_CLOSED",
                observed_at_utc=now,
                source_state=state,
                safety_trip=(
                    current_state is state
                    and state
                    in {
                        AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                        AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                        AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                        AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
                    }
                ),
                workflow="autonomous-paper-session",
                credentials_read=True,
                broker_clients_created=None,
                orders_submitted=None,
                execution_profile=INITIAL_CANARY_PROFILE_ID,
            )

    def _trusted_session_result(
        self,
        *,
        phase: str,
        state: AutonomyState,
        scheduled: datetime,
        now: datetime,
        session_result: object,
    ) -> TrustedPhaseResult:
        to_mapping = getattr(session_result, "to_mapping", None)
        if not callable(to_mapping):
            raise TrustedRuntimeError("session result has no sanitized mapping")
        value = to_mapping()
        if not isinstance(value, Mapping):
            raise TrustedRuntimeError("session result mapping is invalid")
        reasons = value.get("reason_codes")
        effective_risk_stage = value.get("active_risk_stage")
        risk_policy_sha256 = value.get("risk_policy_sha256")
        registered_policy_hash = (
            _REGISTERED_DAY_RISK_POLICIES.get(effective_risk_stage)
            if isinstance(effective_risk_stage, str)
            else None
        )
        registered_profile = (
            active_production_paper_risk_profile(
                active_risk_stage=str(effective_risk_stage),
                risk_policy_sha256=risk_policy_sha256,
            )
            if registered_policy_hash is not None
            and isinstance(risk_policy_sha256, str)
            and risk_policy_sha256 == registered_policy_hash
            else None
        )
        if (
            value.get("paper_host") != PAPER_HOST
            or value.get("live_money_authority") != LIVE_MONEY_AUTHORITY
            or value.get("strategy_id") != STRATEGY_ID
            or value.get("execution_profile") != INITIAL_CANARY_PROFILE_ID
            or registered_policy_hash is None
            or risk_policy_sha256 != registered_policy_hash
            or value.get("production_paper_risk_profile") != registered_profile
            or value.get("production_position_sizing_method")
            != "FIXED_FRACTIONAL_STOP_RISK"
            or value.get("github_runtime_authority") != GITHUB_RUNTIME_AUTHORITY
            or not isinstance(reasons, list)
            or not reasons
            or any(not isinstance(item, str) or not item for item in reasons)
        ):
            raise TrustedRuntimeError("session result lost a fixed production binding")
        status = str(value.get("status", ""))
        allowed = {
            "NEXT_SESSION_DUE",
            "WAITING_FOR_OPEN",
            "SCANNING",
            "NO_TRADE",
            "ENTRY_SUBMITTED",
            "POSITION_MANAGED",
            "COMPLETE",
            "RECOVERY_DUE",
            "SAFE_DISABLED",
            "BLOCKED_SAFE",
        }
        if status not in allowed:
            raise TrustedRuntimeError("session result status is not allowlisted")
        if value.get("durable_lifecycle_proven") is True and status != "COMPLETE":
            raise TrustedRuntimeError(
                "durable lifecycle proof requires a completed owner-scoped lifecycle"
            )
        broker_mutations = value.get("broker_mutations")
        if (
            isinstance(broker_mutations, bool)
            or not isinstance(broker_mutations, int)
            or broker_mutations < 0
        ):
            raise TrustedRuntimeError("session broker mutation count is invalid")
        risk_snapshot = value.get("risk_budget_snapshot_sha256")
        risk_decision = value.get("percentage_risk_decision_sha256")
        percentage_authority = value.get("percentage_risk_authority") is True
        common = {
            "phase": phase,
            "reason_code": str(reasons[0]),
            "observed_at_utc": _require_utc(
                getattr(session_result, "observed_at_utc", now),
                "session result observed_at_utc",
            ),
            "source_state": state,
            "workflow": "autonomous-paper-session",
            "credentials_read": True,
            "broker_clients_created": None,
            "orders_submitted": None,
            "execution_lease_active": bool(value.get("execution_lease_active", False)),
            "full_autonomy_proven": bool(value.get("full_autonomy_proven", False)),
            "durable_lifecycle_proven": bool(
                status == "COMPLETE"
                and percentage_authority
                and isinstance(value.get("receipt_sha256"), str)
                and re.fullmatch(r"[0-9a-f]{64}", str(value.get("receipt_sha256")))
                is not None
            ),
            "execution_profile": INITIAL_CANARY_PROFILE_ID,
            "effective_risk_stage": effective_risk_stage,
            "risk_policy_sha256": risk_policy_sha256,
            "risk_budget_snapshot_sha256": (
                risk_snapshot if isinstance(risk_snapshot, str) else None
            ),
            "percentage_risk_decision_sha256": (
                risk_decision if isinstance(risk_decision, str) else None
            ),
            "percentage_risk_authority": percentage_authority,
        }
        due_statuses = {
            "NEXT_SESSION_DUE",
            "WAITING_FOR_OPEN",
            "SCANNING",
            "ENTRY_SUBMITTED",
            "POSITION_MANAGED",
            "RECOVERY_DUE",
        }
        if status in due_statuses:
            next_value = getattr(session_result, "next_run_at_utc", None)
            next_run = (
                _require_utc(next_value, "session next run")
                if isinstance(next_value, datetime)
                else scheduled
            )
            job_id = self.work.persist_due(
                phase=phase,
                work_kind=(
                    "OWNER_SCOPED_SESSION_RECOVERY"
                    if status == "RECOVERY_DUE"
                    else "AUTONOMOUS_CANARY_SESSION"
                ),
                scheduled_for_utc=next_run,
                reason_code=str(reasons[0]),
                now_utc=now,
            )
            return TrustedPhaseResult(
                status="DUE_WORK_PERSISTED",
                due_job_id=job_id,
                **common,
            )
        if status in {"BLOCKED_SAFE", "SAFE_DISABLED"}:
            current_state = (
                self.controller.status().state if self.controller is not None else state
            )
            return TrustedPhaseResult(
                status=status,
                safety_trip=(
                    current_state is state
                    and state
                    in {
                        AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                        AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
                        AutonomyState.ADAPTIVE_CANARY_ACTIVE,
                        AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
                    }
                ),
                **common,
            )
        return TrustedPhaseResult(
            status=(
                "TRUSTED_SESSION_COMPLETE"
                if status == "COMPLETE"
                else "TRUSTED_SESSION_NO_TRADE"
            ),
            **common,
        )

    def _build_production_session_engine(self) -> object:
        """Lazily compose fixed-origin paper data, risk, stream, and stack paths."""

        if self.controller is None:
            raise TrustedRuntimeError("production session controller is unavailable")
        # Source authority is proved before importing broker-capable modules,
        # reading .env, opening CoreStore, or consulting mutable control state.
        runtime_manifest = load_production_runtime_v9_binding(
            repository_root=self.repository_root
        )
        from .autonomous_session import (
            AlpacaRestSessionDataSource,
            BoundedPaperTradeUpdatePoller,
            FROZEN_UNIVERSE,
            MODEL_ID,
        )
        from .broker import AlpacaPaperPreflightClient
        from .data import Feed
        from .market_data_adapter import (
            AlpacaMarketDataRest,
            AlpacaOfficialCalendarRest,
            AlpacaStockStream,
        )
        from .paper_streams import AlpacaPaperTradeUpdatesObserver
        from .production_session_market_data import (
            ProductionSessionMarketDataCoordinator,
        )
        from .production_risk import ProductionPaperRiskSnapshotSource
        from .production_session_engine import ProductionCausalSessionEngine
        from .session_stream_supervisor import BarCallback, BlockingSessionStream
        from .storage import CoreStore, SQLiteLease

        frozen_v1_manifest = load_frozen_strategy_manifest_binding(
            repository_root=self.repository_root
        )
        if (
            runtime_manifest.strategy_specification_sha256
            != frozen_v1_manifest.specification_sha256
        ):
            raise TrustedRuntimeError(
                "production runtime V9 differs from frozen Strategy V1"
            )
        manifest = load_registered_v1r2_manifest_binding(
            repository_root=self.repository_root
        )
        api_key, secret_key, risk_cap = _require_private_paper_credentials(
            self.repository_root / ".env"
        )
        read_client = AlpacaPaperPreflightClient(
            api_key=api_key,
            secret_key=secret_key,
        )
        risk_store = CoreStore(self.state_root / "core.sqlite3")
        risk_source = ProductionPaperRiskSnapshotSource(
            read_client=read_client,
            store=risk_store,
            state_root=self.state_root,
            clock=self._now,
            paper_risk_capital_ceiling=risk_cap,
        )
        try:
            governance_status = risk_source.governance_status()
        except FileNotFoundError:
            promotion_evidence = None
        else:
            promotion_generation = governance_status["promotion_evidence_generation"]
            promotion_cutoff = governance_status[
                "promotion_evidence_eligible_after_utc"
            ]
            governance_state_sha256 = governance_status["state_sha256"]
            if (
                isinstance(promotion_generation, bool)
                or not isinstance(promotion_generation, int)
                or promotion_generation < 0
                or (
                    promotion_cutoff is not None
                    and not isinstance(promotion_cutoff, datetime)
                )
                or not isinstance(governance_state_sha256, str)
            ):
                raise TrustedRuntimeError(
                    "risk governance promotion evidence binding is invalid"
                )
            promotion_evidence = _derive_canary_stage_evidence(
                state_root=self.state_root,
                specification_sha256=manifest.specification_sha256,
                controller=self.controller,
                promotion_evidence_generation=promotion_generation,
                promotion_evidence_eligible_after_utc=promotion_cutoff,
                promotion_governance_state_sha256=(
                    governance_state_sha256 if promotion_generation > 0 else None
                ),
            )
        session_risk_policy = risk_source.active_policy(promotion_evidence)
        market_data_rest = AlpacaMarketDataRest(
            api_key=api_key,
            secret_key=secret_key,
            clock=self._now,
        )
        rest_data_source = AlpacaRestSessionDataSource(
            calendar_rest=AlpacaOfficialCalendarRest(
                api_key=api_key,
                secret_key=secret_key,
                clock=self._now,
            ),
            market_data_rest=market_data_rest,
            specification_sha256=manifest.specification_sha256,
        )

        def bar_stream_factory(on_bar: BarCallback) -> BlockingSessionStream:
            return AlpacaStockStream(
                api_key=api_key,
                secret_key=secret_key,
                feed=Feed.IEX,
                symbols=FROZEN_UNIVERSE,
                on_bar=on_bar,
                on_quote=None,
                subscribe_bars=True,
                subscribe_quotes=False,
                clock=self._now,
            )

        def stream_lease_factory(run_id: str) -> SQLiteLease:
            return SQLiteLease(
                risk_store,
                owner_id=run_id,
                name="session_market_data_stream",
                ttl=timedelta(seconds=15),
                clock=self._now,
            )

        data_coordinator = ProductionSessionMarketDataCoordinator(
            rest_source=rest_data_source,
            risk_source=risk_source,
            market_data_rest=market_data_rest,
            bar_stream_factory=bar_stream_factory,
            state_root=self.state_root,
            specification_sha256=manifest.specification_sha256,
            manifest_byte_sha256=manifest.manifest_byte_sha256,
            strategy_id=STRATEGY_ID,
            model_id=MODEL_ID,
            symbols=FROZEN_UNIVERSE,
            clock=self._now,
            stream_lease_factory=stream_lease_factory,
        )
        trade_updates = BoundedPaperTradeUpdatePoller(
            AlpacaPaperTradeUpdatesObserver(
                api_key,
                secret_key,
                clock=self._now,
            ),
            ttl_seconds=1,
        )

        def dispatch_quote_refresher(symbol: str) -> object:
            """Re-read one decision-grade quote for the pre-submit price gate.

            This reuses the existing fixed-origin GET-only market-data adapter
            already composed for this session; it introduces no new network
            client, endpoint, or feed, and it has no broker authority.
            """

            return market_data_rest.latest_quote(
                symbol,
                feed=Feed.IEX,
                deadline_at_utc=self._now() + timedelta(seconds=2),
            )

        def stack_factory(
            *,
            run_id: str,
            symbol: str,
            candidate_authority: object,
            recovery_required: bool,
        ) -> ProductionCanaryStack:
            # A long-lived official-session worker can outlive the transient
            # host proof published when its phase began. Re-prove the exact
            # host/install/shutdown boundary just in time, before constructing
            # any entry-capable broker stack. Exact-owner cleanup deliberately
            # remains available without new-entry authority.
            if not recovery_required:
                self._require_fresh_runtime_entry_authority()
            return compose_production_canary_stack(
                repository_root=self.repository_root,
                state_root=self.state_root,
                controller=self.controller,  # type: ignore[arg-type]
                api_key=api_key,
                secret_key=secret_key,
                run_id=run_id,
                symbol=symbol,
                candidate_authority=candidate_authority,
                cleanup_only=recovery_required,
                clock=self._now,
                quote_refresher=dispatch_quote_refresher,
            )

        return _OwnedSessionEngine(
            delegate=ProductionCausalSessionEngine(
                state_root=self.state_root,
                controller=self.controller,
                data_source=data_coordinator,
                risk_snapshot_source=data_coordinator,
                stack_factory=stack_factory,
                trade_updates=trade_updates,
                specification_sha256=manifest.specification_sha256,
                manifest_byte_sha256=manifest.manifest_byte_sha256,
                recovery_specification_sha256=(frozen_v1_manifest.specification_sha256),
                recovery_manifest_byte_sha256=(frozen_v1_manifest.manifest_byte_sha256),
                risk_policy=session_risk_policy,
                now=self._now,
            ),
            # ``_OwnedSessionEngine`` closes in reverse order so the stream
            # writer is stopped and joined before the shared risk store.
            close_resources=(risk_store.close, data_coordinator.close),
        )

    def _persist_due(
        self,
        *,
        phase: str,
        state: AutonomyState,
        scheduled: datetime,
        work_kind: str,
        reason_code: str,
        now: datetime,
        credentials_read: bool = False,
        broker_clients_created: int | None = 0,
        orders_submitted: int | None = 0,
        research_input_sha256: str | None = None,
        research_evidence_sha256: str | None = None,
        research_dataset_sha256: str | None = None,
        research_fixture_count: int = 0,
    ) -> TrustedPhaseResult:
        job_id = self.work.persist_due(
            phase=phase,
            work_kind=work_kind,
            scheduled_for_utc=scheduled,
            reason_code=reason_code,
            now_utc=now,
        )
        return TrustedPhaseResult(
            phase=phase,
            status="DUE_WORK_PERSISTED",
            reason_code=reason_code,
            observed_at_utc=now,
            source_state=state,
            due_job_id=job_id,
            credentials_read=credentials_read,
            broker_clients_created=broker_clients_created,
            orders_submitted=orders_submitted,
            research_input_sha256=research_input_sha256,
            research_evidence_sha256=research_evidence_sha256,
            research_dataset_sha256=research_dataset_sha256,
            research_fixture_count=research_fixture_count,
        )

    def _run_preflight(
        self,
        phase: str,
        state: AutonomyState,
        now: datetime,
        scheduled: datetime,
    ) -> TrustedPhaseResult:
        env_path = self.repository_root / ".env"
        invocation = self.invoker.invoke(
            "paper-preflight",
            (
                "--profile",
                "canary",
                "--symbol",
                "SPY",
                "--stream-ttl-seconds",
                "5",
                "--env-file",
                str(env_path),
            ),
        )
        payload = invocation.payload
        gates = payload.get("gates")
        gate_map = (
            {
                str(item.get("gate")): item.get("passed")
                for item in gates
                if isinstance(item, Mapping)
            }
            if isinstance(gates, list)
            else {}
        )
        market_closed_only = (
            payload.get("status") == "BLOCKED_SAFELY"
            and gate_map.get("market_open") is False
            and gate_map.get("official_calendar_open") is False
        )
        if market_closed_only:
            return self._persist_due(
                phase=phase,
                state=state,
                scheduled=scheduled,
                work_kind="READ_ONLY_PREFLIGHT_NEXT_RTH",
                reason_code="OFFICIAL_SESSION_CLOSED",
                now=now,
                credentials_read=True,
                broker_clients_created=(
                    payload.get("broker_clients_created")
                    if isinstance(payload.get("broker_clients_created"), int)
                    else None
                ),
                orders_submitted=0,
            )
        risk_policy_sha256 = payload.get("risk_policy_sha256")
        risk_snapshot_sha256 = payload.get("risk_budget_snapshot_sha256")
        strategy_specification_sha256 = payload.get("strategy_specification_sha256")
        strategy_manifest_sha256 = payload.get("strategy_manifest_byte_sha256")
        hashes_valid = all(
            isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None
            for value in (
                risk_policy_sha256,
                risk_snapshot_sha256,
                strategy_specification_sha256,
                strategy_manifest_sha256,
            )
        )
        valid = (
            invocation.return_code == 0
            and payload.get("status") == "PASSED"
            and payload.get("profile") == "canary"
            and payload.get("paper_host") == PAPER_HOST
            and payload.get("orders_submitted") == 0
            and payload.get("secret_values_included") is False
            and payload.get("strategy_id") == STRATEGY_ID
            and payload.get("strategy_specification") == "FROZEN_V1"
            and risk_policy_sha256 == PAPER_CANARY_RISK_POLICY_HASH
            and payload.get("active_risk_stage") == "PAPER_CANARY"
            and payload.get("risk_capital_ceiling_status")
            in {"FULL_ACCOUNT_EQUITY", "FINITE_DECREASE_ONLY_BOUND"}
            and payload.get("live_endpoint_reachable") is False
            and payload.get("fresh_broker_reconciliation") is True
            and hashes_valid
            and _REQUIRED_PREFLIGHT_GATES.issubset(gate_map)
            and all(gate_map[name] is True for name in _REQUIRED_PREFLIGHT_GATES)
        )
        if not valid:
            return TrustedPhaseResult(
                phase=phase,
                status="BLOCKED_SAFE",
                reason_code="READ_ONLY_PREFLIGHT_NOT_VERIFIED",
                observed_at_utc=now,
                source_state=state,
                workflow="paper-preflight",
                credentials_read=True,
                broker_clients_created=(
                    payload.get("broker_clients_created")
                    if isinstance(payload.get("broker_clients_created"), int)
                    else None
                ),
                orders_submitted=0,
            )
        return TrustedPhaseResult(
            phase=phase,
            status="TRUSTED_TRANSITION_READY",
            reason_code="READ_ONLY_PREFLIGHT_PASSED",
            observed_at_utc=now,
            source_state=state,
            target_state=AutonomyState.PAPER_LIFECYCLE_VALIDATION,
            transition_facts={
                "read_only_preflight_passed": True,
                "account_binding_verified": True,
                "official_session_calendar_loaded": True,
                "data_streams_healthy": True,
                "reconciliation_clean": True,
                "broker_positions_flat": True,
                "open_orders_zero": True,
                "unresolved_intents_zero": True,
            },
            workflow="paper-preflight",
            credentials_read=True,
            broker_clients_created=(
                payload.get("broker_clients_created")
                if isinstance(payload.get("broker_clients_created"), int)
                else None
            ),
            orders_submitted=0,
            effective_risk_stage="PAPER_CANARY",
            risk_policy_sha256=str(risk_policy_sha256),
            risk_budget_snapshot_sha256=str(risk_snapshot_sha256),
        )

    def _run_paper_validation(
        self,
        state: AutonomyState,
        now: datetime,
        scheduled: datetime,
        *,
        phase: str,
    ) -> TrustedPhaseResult:
        # The provider lifecycle is already preserved as an immutable,
        # content-addressed baseline.  Refresh current GET-only broker truth,
        # then verify that exact local baseline.  Production autonomy must
        # never rerun the separate maximum-$25 mutation workflow.
        fresh_preflight = self._run_preflight(phase, state, now, scheduled)
        if fresh_preflight.status != "TRUSTED_TRANSITION_READY":
            if fresh_preflight.due_job_id is not None:
                return TrustedPhaseResult(
                    phase=phase,
                    status="DUE_WORK_PERSISTED",
                    reason_code="FRESH_PREFLIGHT_AWAITING_NEXT_RTH",
                    observed_at_utc=now,
                    source_state=state,
                    due_job_id=fresh_preflight.due_job_id,
                    credentials_read=fresh_preflight.credentials_read,
                    broker_clients_created=fresh_preflight.broker_clients_created,
                    orders_submitted=0,
                )
            return TrustedPhaseResult(
                phase=phase,
                status="BLOCKED_SAFE",
                reason_code="FRESH_PREFLIGHT_NOT_VERIFIED",
                observed_at_utc=now,
                source_state=state,
                workflow="paper-preflight",
                credentials_read=True,
                broker_clients_created=None,
                orders_submitted=0,
            )
        preserved = self.invoker.invoke(PRESERVED_PAPER_VALIDATION_WORKFLOW, ())
        payload = preserved.payload
        intent_states = payload.get("intent_states")
        expected = {
            "nonmarketable_probe": "canceled",
            "fillable_entry": "filled",
            "owned_exit": "filled",
        }
        digest_values = (
            payload.get("artifact_bundle_sha256"),
            payload.get("local_truth_sha256"),
        )
        preserved_valid = (
            preserved.return_code == 0
            and payload.get("status") == "PRESERVED_PAPER_EXECUTION_PATH_VERIFIED"
            and payload.get("run_id") == PRESERVED_PAPER_VALIDATION_RUN_ID
            and payload.get("paper_host") == PAPER_HOST
            and payload.get("flat") is True
            and payload.get("owned_open_orders") == 0
            and str(payload.get("owned_position_quantity")) in {"0", "0.0"}
            and payload.get("unresolved_intents") == 0
            and payload.get("unowned_objects_modified") == 0
            and payload.get("fresh_broker_reconciliation_required") is True
            and payload.get("broker_clients_created") == 0
            and payload.get("broker_mutations") == 0
            and payload.get("orders_submitted") == 0
            and payload.get("secret_values_included") is False
            and payload.get("verification_scope") in PRESERVED_PAPER_VALIDATION_SCOPES
            and intent_states == expected
            and all(
                isinstance(value, str)
                and re.fullmatch(r"[0-9a-f]{64}", value) is not None
                for value in digest_values
            )
        )
        if not preserved_valid:
            return TrustedPhaseResult(
                phase=phase,
                status="BLOCKED_SAFE",
                reason_code="PRESERVED_PAPER_LIFECYCLE_NOT_VERIFIED",
                observed_at_utc=now,
                source_state=state,
                workflow=PRESERVED_PAPER_VALIDATION_WORKFLOW,
                credentials_read=fresh_preflight.credentials_read,
                broker_clients_created=fresh_preflight.broker_clients_created,
                orders_submitted=0,
                execution_profile=PAPER_VALIDATION_PROFILE,
                effective_risk_stage=fresh_preflight.effective_risk_stage,
                risk_policy_sha256=fresh_preflight.risk_policy_sha256,
                risk_budget_snapshot_sha256=(
                    fresh_preflight.risk_budget_snapshot_sha256
                ),
            )
        return TrustedPhaseResult(
            phase=phase,
            status="TRUSTED_TRANSITION_READY",
            reason_code="PRESERVED_PAPER_LIFECYCLE_AND_FRESH_STATE_VERIFIED",
            observed_at_utc=now,
            source_state=state,
            target_state=AutonomyState.DETERMINISTIC_CANARY_READY,
            transition_facts={
                "paper_lifecycle_validated": True,
                "durable_intent_proved": True,
                "paper_host_verified": True,
                "broker_acknowledgement_proved": True,
                "owner_scoped_cancel_proved": True,
                "fill_and_partial_fill_handling_proved": True,
                "owned_entry_exit_proved": True,
                "flat_confirmed": True,
                "restart_reconciliation_passed": True,
                "zero_unowned_mutations": True,
            },
            workflow=("paper-preflight+" + PRESERVED_PAPER_VALIDATION_WORKFLOW),
            credentials_read=fresh_preflight.credentials_read,
            broker_clients_created=fresh_preflight.broker_clients_created,
            orders_submitted=0,
            execution_profile=PAPER_VALIDATION_PROFILE,
            effective_risk_stage=fresh_preflight.effective_risk_stage,
            risk_policy_sha256=fresh_preflight.risk_policy_sha256,
            risk_budget_snapshot_sha256=(fresh_preflight.risk_budget_snapshot_sha256),
        )

    def _run_learning(
        self,
        workflow: str,
        state: AutonomyState,
        now: datetime,
        scheduled: datetime,
    ) -> TrustedPhaseResult:
        # This is the production call site for the durable adaptive-governance
        # engine.  It verifies its hash-chained journal, consumes only strict
        # content-addressed proposals through the sealed evidence authority,
        # and automatically advances or demotes registered artifacts.  A
        # training command's own JSON still cannot self-attest any gate.
        governance = self._maintain_adaptive_governance()
        from .automated_research import (
            AutomatedResearchError,
            PreparedResearchWorkflow,
            ResearchInputsUnavailable,
        )

        prepare = getattr(self.automated_research, "prepare", None)
        verify_outcome = getattr(self.automated_research, "verify_outcome", None)
        if not callable(prepare) or not callable(verify_outcome):
            raise TrustedRuntimeError("automated research coordinator is unavailable")
        try:
            plan = prepare(workflow, scheduled_for_utc=scheduled)
        except ResearchInputsUnavailable as exc:
            if (
                workflow == "nightly"
                and exc.reason_code
                in {
                    "FOUR_SYMBOL_CAPTURE_INCOMPLETE",
                    "LATEST_OFFICIAL_SESSION_NOT_CAPTURED",
                }
                and isinstance(exc.evidence_sha256, str)
                and re.fullmatch(r"[0-9a-f]{64}", exc.evidence_sha256) is not None
                and exc.missing_symbols
            ):
                try:
                    from .research_worker import (
                        run_nightly_library_evolution_fallback,
                    )

                    run_nightly_library_evolution_fallback(
                        state_root=self.state_root,
                        as_of=scheduled,
                        missing_symbols=exc.missing_symbols,
                        capture_evidence_sha256=exc.evidence_sha256,
                    )
                except Exception:
                    # Evolution is an isolated research-lane sidecar.  Its
                    # failure cannot replace or delay this fail-closed due
                    # receipt, and the helper already attempts a durable skip.
                    pass
            return self._persist_due(
                phase=workflow,
                state=state,
                scheduled=scheduled,
                work_kind=f"{workflow.upper()}_EVIDENCE_INPUTS",
                reason_code=exc.reason_code,
                now=now,
                research_evidence_sha256=exc.evidence_sha256,
            )
        except AutomatedResearchError:
            return TrustedPhaseResult(
                phase=workflow,
                status="BLOCKED_SAFE",
                reason_code=f"{workflow.upper()}_EVIDENCE_INTEGRITY_FAILED",
                observed_at_utc=now,
                source_state=state,
                workflow="automated-research-evidence",
                broker_clients_created=0,
                orders_submitted=0,
            )
        if not isinstance(plan, PreparedResearchWorkflow) or plan.workflow != workflow:
            raise TrustedRuntimeError("automated research plan identity is invalid")

        invocation = self.invoker.invoke(workflow, plan.arguments)
        try:
            outcome = verify_outcome(
                plan,
                return_code=invocation.return_code,
                payload=invocation.payload,
                scheduled_for_utc=scheduled,
            )
        except ResearchInputsUnavailable as exc:
            return self._persist_due(
                phase=workflow,
                state=state,
                scheduled=scheduled,
                work_kind=f"{workflow.upper()}_EVIDENCE_INPUTS",
                reason_code=exc.reason_code,
                now=now,
                credentials_read=plan.capture_evidence_sha256 is not None,
                research_input_sha256=plan.input_sha256,
                research_evidence_sha256=(
                    exc.evidence_sha256 or plan.capture_evidence_sha256
                ),
                research_dataset_sha256=plan.dataset_sha256,
                research_fixture_count=plan.fixture_count,
            )
        except AutomatedResearchError:
            return TrustedPhaseResult(
                phase=workflow,
                status="BLOCKED_SAFE",
                reason_code=f"{workflow.upper()}_WORKFLOW_EVIDENCE_REJECTED",
                observed_at_utc=now,
                source_state=state,
                workflow=workflow,
                credentials_read=plan.capture_evidence_sha256 is not None,
                broker_clients_created=0,
                orders_submitted=0,
                research_input_sha256=plan.input_sha256,
                research_evidence_sha256=plan.capture_evidence_sha256,
                research_dataset_sha256=plan.dataset_sha256,
                research_fixture_count=plan.fixture_count,
                workflow_subprocess_diagnostic=invocation.subprocess_diagnostic,
            )
        if not outcome.did_work:
            return self._persist_due(
                phase=workflow,
                state=state,
                scheduled=scheduled,
                work_kind=f"{workflow.upper()}_EVIDENCE_INPUTS",
                reason_code=outcome.reason_code,
                now=now,
                credentials_read=plan.capture_evidence_sha256 is not None,
                research_input_sha256=plan.input_sha256,
                research_evidence_sha256=outcome.evidence_sha256,
                research_dataset_sha256=outcome.dataset_sha256,
                research_fixture_count=plan.fixture_count,
            )
        if governance.get("machine_evidence_authority") != "CONFIGURED_AND_VERIFIED":
            return self._persist_due(
                phase=workflow,
                state=state,
                scheduled=scheduled,
                work_kind="ADAPTIVE_GOVERNANCE_MACHINE_EVIDENCE",
                reason_code="MACHINE_EVIDENCE_AUTHORITY_NOT_CONFIGURED",
                now=now,
                credentials_read=plan.capture_evidence_sha256 is not None,
                research_input_sha256=plan.input_sha256,
                research_evidence_sha256=outcome.evidence_sha256,
                research_dataset_sha256=outcome.dataset_sha256,
                research_fixture_count=plan.fixture_count,
            )
        return TrustedPhaseResult(
            phase=workflow,
            status="TRUSTED_WORKFLOW_COMPLETED",
            reason_code=f"{workflow.upper()}_WORK_COMPLETED",
            observed_at_utc=now,
            source_state=state,
            workflow=workflow,
            orders_submitted=0,
            credentials_read=plan.capture_evidence_sha256 is not None,
            research_input_sha256=plan.input_sha256,
            research_evidence_sha256=outcome.evidence_sha256,
            research_dataset_sha256=outcome.dataset_sha256,
            research_fixture_count=plan.fixture_count,
        )


@dataclass(slots=True)
class ProductionCanaryStack:
    """Owned resources for one guarded, fixed-symbol paper canary process."""

    controller: AutonomyController
    store: object
    lease: object
    safety_guard: object
    arm_token: object
    broker: object
    executor: object
    reconciler: object
    canary: object
    cleanup_only: bool = False
    verified_flat_cleanup: bool = False
    cleanup_freeze_state: tuple[str | None, datetime] | None = None
    arm_renewals: int = 0

    def start_percentage_entry(
        self,
        original_candidate: object,
        context: object,
        proof: object,
        risk_snapshot: object,
        size_request: object,
        controller_revision: int,
    ) -> object:
        """Verify Strategy V1 proof, freeze V8 size, then use the old executor."""

        if self.cleanup_only:
            raise TrustedRuntimeError("cleanup-only stack cannot create an entry")
        # Lazy imports keep status/bootstrap unable to construct strategy or
        # risk execution objects merely by importing the runtime module.
        from .autonomous_canary import FrozenCandidateProof
        from .autonomous_session import PercentageEntryOutcome
        from .data import canonical_sha256
        from .domain import TradeCandidate, canonical_json
        from .percent_equity_risk import (
            PercentEquitySizeRequest,
            RiskBudgetSnapshot,
            paper_canary_policy,
            paper_standard_policy,
            size_percent_equity_entry,
        )
        from .safety import RiskContext

        if (
            not isinstance(original_candidate, TradeCandidate)
            or not isinstance(context, RiskContext)
            or not isinstance(proof, FrozenCandidateProof)
            or not isinstance(risk_snapshot, RiskBudgetSnapshot)
            or not isinstance(size_request, PercentEquitySizeRequest)
            or isinstance(controller_revision, bool)
            or controller_revision < 0
        ):
            raise TrustedRuntimeError("percentage entry inputs are not typed")
        registered_policies = {
            item.policy_sha256: item
            for item in (paper_canary_policy(), paper_standard_policy())
        }
        policy = registered_policies.get(risk_snapshot.policy.policy_sha256)
        if (
            policy is None
            or size_request.symbol != original_candidate.symbol
            or original_candidate.stop_price is None
            or size_request.protective_stop_price != original_candidate.stop_price
            or size_request.decision_at_utc > context.now_utc
            or context.now_utc - size_request.decision_at_utc
            >= self.executor.risk_engine.config.max_quote_age
            or original_candidate.run_id != context.run_id
            or original_candidate.base_quantity is not None
        ):
            raise TrustedRuntimeError(
                "percentage entry inputs lost their causal binding"
            )
        proof_reasons = self.canary.candidate_authority.verify_and_consume(
            proof,
            original_candidate,
            context,
        )
        if proof_reasons:
            self.store.append_audit(
                "percentage_candidate_proof_rejected",
                original_candidate.run_id,
                {
                    "candidate_id": original_candidate.stable_id,
                    "reason_codes": proof_reasons,
                    "broker_mutations": 0,
                },
                occurred_at_utc=context.now_utc,
            )
            raise TrustedRuntimeError("frozen Strategy V1 candidate proof was rejected")
        decision = size_percent_equity_entry(
            snapshot=risk_snapshot,
            request=size_request,
        )
        if not decision.approved or decision.policy_sha256 != policy.policy_sha256:
            raise TrustedRuntimeError(
                "current percentage risk decision did not approve"
            )
        execution_candidate = replace(
            original_candidate,
            base_notional=None,
            base_quantity=decision.approved_quantity,
        )
        source_sha256 = canonical_sha256(original_candidate)
        # The durable executor/store boundary uses the domain canonical form
        # for order candidates.  Strategy/proof lineage intentionally retains
        # the type-tagged data canonical form consumed by the session engine.
        sized_sha256 = hashlib.sha256(
            canonical_json(execution_candidate.to_dict()).encode("utf-8")
        ).hexdigest()
        proof_sha256 = canonical_sha256(proof)
        expires = min(
            proof.signal_expires_at_utc,
            risk_snapshot.observed_at_utc + timedelta(seconds=5),
            self.arm_token.expires_at_utc,
            context.run_deadline_at_utc,
        )
        if expires <= context.now_utc:
            raise TrustedRuntimeError(
                "percentage execution authority expired before persistence"
            )
        authority_material: dict[str, object] = {
            "schema_version": "percentage_execution_authority_v1",
            "authority_id": "pxauth_"
            + hashlib.sha256(
                canonical_json(
                    {
                        "source_candidate_sha256": source_sha256,
                        "candidate_proof_sha256": proof_sha256,
                        "decision_sha256": decision.decision_sha256,
                        "controller_revision": controller_revision,
                    }
                ).encode("utf-8")
            ).hexdigest()[:32],
            "run_id": original_candidate.run_id,
            "source_candidate_id": original_candidate.stable_id,
            "source_candidate_sha256": source_sha256,
            "sized_candidate_sha256": sized_sha256,
            "candidate_proof_id": proof.proof_id,
            "candidate_proof_sha256": proof_sha256,
            "policy_sha256": decision.policy_sha256,
            "snapshot_sha256": decision.snapshot_sha256,
            "request_sha256": decision.request_sha256,
            "decision_sha256": decision.decision_sha256,
            "approved_quantity": decision.approved_quantity,
            "approved_notional": decision.approved_notional,
            "approved_stop_risk": decision.approved_stop_risk,
            "risk_equity": decision.risk_equity,
            "risk_per_trade_pct": policy.risk_per_trade_pct,
            "drawdown_multiplier": decision.drawdown_multiplier,
            "max_position_notional_pct": policy.max_position_notional_pct,
            "buying_power_reserve_factor": policy.buying_power_reserve_factor,
            "leverage_cap": policy.leverage_cap,
            "worst_case_entry_price": size_request.worst_case_entry_price,
            "risk_per_share": size_request.risk_per_share,
            "controller_revision": controller_revision,
            "issued_at_utc": context.now_utc,
            "expires_at_utc": expires,
        }
        authority = {
            **authority_material,
            "authority_sha256": hashlib.sha256(
                canonical_json(authority_material).encode("utf-8")
            ).hexdigest(),
        }
        canary_result = self.canary._start_verified_percentage_entry(
            original_candidate,
            execution_candidate,
            context,
            self.arm_token,
            percentage_decision=decision,
            percentage_authority=authority,
            controller_revision=controller_revision,
            entry_execution_fence=lambda: self.controller.execution_authority_fence(
                expected_revision=controller_revision
            ),
        )
        return PercentageEntryOutcome(
            canary_result=canary_result,
            risk_snapshot=risk_snapshot,
            size_request=size_request,
            risk_decision=decision,
            execution_candidate=execution_candidate,
            source_candidate_sha256=source_sha256,
            candidate_proof_sha256=proof_sha256,
        )

    def renew_session_authority(
        self,
        *,
        official_session_open_utc: datetime,
        official_session_close_utc: datetime,
    ) -> bool:
        """Rotate a near-expiry <=30m canary arm without emergency cleanup."""

        if self.cleanup_only:
            raise TrustedRuntimeError("cleanup-only authority cannot be renewed")
        now = _require_utc(
            self.safety_guard.arm_tokens.clock(), "session renewal clock"
        )
        session_open = _require_utc(
            official_session_open_utc, "official_session_open_utc"
        )
        session_close = _require_utc(
            official_session_close_utc, "official_session_close_utc"
        )
        if not session_open <= now < session_close:
            raise TrustedRuntimeError(
                "session authority renewal is outside official RTH"
            )
        if self.arm_token.expires_at_utc - now > timedelta(minutes=5):
            return False
        status = self.controller.status()
        if not status.bootstrap_complete or status.state not in {
            AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
            AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
            AutonomyState.ADAPTIVE_CANARY_ACTIVE,
            AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
        }:
            raise TrustedRuntimeError(
                "active autonomous canary state is required for renewal"
            )
        self.lease.require_held()
        binding = self.store.get_account_binding()
        if binding is None or not binding.dedicated:
            raise TrustedRuntimeError(
                "dedicated account binding is required for renewal"
            )
        report = self.reconciler.startup_reconcile(
            run_id=self.arm_token.run_id,
            expected_account_id=binding.account_id,
            dedicated_account=True,
        )
        intents = tuple(self.store.list_intents(run_id=self.arm_token.run_id))
        owned_exposure_verified = bool(
            report.ok
            and intents
            and any(
                item.intent.purpose.value == "entry"
                and (
                    self.store.owned_quantity(item.intent.run_id, item.intent.symbol)
                    > 0
                    or item.state.value
                    in {
                        "submitting",
                        "submit_unknown",
                        "submitted",
                        "accepted",
                        "new",
                        "partially_filled",
                        "replaced",
                        "suspended",
                        "cancel_pending",
                    }
                )
                for item in intents
            )
        )
        current = self.arm_token
        renewed = self.safety_guard.arm_tokens.renew_autonomous_session(
            current,
            self.safety_guard.config,
            run_id=current.run_id,
            observed_account_id=binding.account_id,
            lease=self.lease,
            startup_reconciled=report.ok,
            no_unexplained_orders=report.ok,
            owned_exposure_verified=owned_exposure_verified,
            official_session_open=True,
            official_session_close_utc=session_close,
        )
        self.broker.rotate_autonomous_session_arm(current, renewed)
        self.arm_token = renewed
        self.arm_renewals += 1
        return True

    def finalize_verified_flat_cleanup(self) -> object | None:
        """Finish an already-flat restart recovery without mutation authority.

        The production composition root sets ``verified_flat_cleanup`` only
        after an exact-run startup reconciliation proves that Alpaca and the
        durable ledger are flat and every exact-run intent is terminal.  This
        method repeats those checks through the injected GET-only broker before
        changing controller state.  The captured store state may be unfrozen,
        the transient restart-cleanup freeze, or the dispatch-risk freeze left
        after an exact filled-entry/filled-exit lifecycle.  It never submits,
        cancels, or replaces an order.
        """

        if not self.cleanup_only or not self.verified_flat_cleanup:
            return None

        from .autonomous_canary import CanaryResult, CanaryStatus
        from .domain import (
            OrderPurpose,
            OrderSide,
            OrderState,
            TERMINAL_ORDER_STATES,
        )

        run_id = str(self.arm_token.run_id)
        binding = self.store.get_account_binding()
        freeze_state = self.cleanup_freeze_state
        if binding is None or not binding.dedicated or freeze_state is None:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("VERIFIED_FLAT_CLEANUP_BINDING_UNAVAILABLE",),
                run_id,
            )
        report = self.reconciler.startup_reconcile(
            run_id=run_id,
            expected_account_id=binding.account_id,
            dedicated_account=True,
        )
        intents = tuple(self.store.list_intents(run_id=run_id))
        dispatch_flat_proven = False
        if freeze_state[0] == _DISPATCH_RISK_REJECTED_FREEZE:
            filled_entries = tuple(
                item
                for item in intents
                if item.intent.purpose is OrderPurpose.ENTRY
                and item.state is OrderState.FILLED
            )
            filled_exits = tuple(
                item
                for item in intents
                if item.intent.purpose is OrderPurpose.EXIT
                and item.state is OrderState.FILLED
            )
            retired_zero_submit_exits = tuple(
                item
                for item in intents
                if item.intent.purpose is OrderPurpose.EXIT
                and item.state is OrderState.REJECTED
            )
            dispatch_flat_proven = bool(
                len(filled_entries) == 1
                and len(filled_exits) == 1
                and len(retired_zero_submit_exits) == 1
                and filled_entries[0].intent.quantity is not None
                and filled_entries[0].intent.side is OrderSide.BUY
                and filled_entries[0].submission_attempts > 0
                and bool(filled_entries[0].broker_order_id)
                and filled_exits[0].intent.side is OrderSide.SELL
                and filled_exits[0].submission_attempts > 0
                and bool(filled_exits[0].broker_order_id)
                and all(
                    item.intent.run_id == run_id
                    and item.intent.symbol == filled_entries[0].intent.symbol
                    and item.intent.quantity == filled_entries[0].intent.quantity
                    and item.intent.purpose in {OrderPurpose.ENTRY, OrderPurpose.EXIT}
                    for item in intents
                )
                and all(
                    item.submission_attempts == 0
                    and item.broker_order_id is None
                    and item.last_error_code == "approval_expired_before_submission"
                    for item in retired_zero_submit_exits
                )
                and len(intents)
                == (
                    len(filled_entries)
                    + len(filled_exits)
                    + len(retired_zero_submit_exits)
                )
            )
        verified_flat = bool(
            report.ok
            and report.account_matches
            and report.open_order_count == 0
            and report.position_count == 0
            and self.store.integrity_check()
            and self.store.freeze_state == freeze_state
            and intents
            and all(item.state in TERMINAL_ORDER_STATES for item in intents)
            and not self.store.owned_positions(run_id)
            and (
                freeze_state[0] is None
                or freeze_state[0] == _AUTONOMOUS_RESTART_CLEANUP_FREEZE
                or dispatch_flat_proven
            )
        )
        if not verified_flat:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("VERIFIED_FLAT_CLEANUP_PROOF_CHANGED",),
                run_id,
            )

        status = self.controller.status()
        owner_scoped_transition_required = bool(
            status.state is AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED
            and status.last_reason_code == "AUTONOMOUS_CANARY_OWNER_SCOPED_RECOVERY"
        )
        safe_disabled_crash_retry = bool(
            status.state is AutonomyState.SAFE_DISABLED_STATE
            and status.last_reason_code == _AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED
        )
        if not owner_scoped_transition_required and not safe_disabled_crash_retry:
            return CanaryResult(
                CanaryStatus.BLOCKED_SAFE,
                ("OWNER_SCOPED_RECOVERY_STATE_REQUIRED",),
                run_id,
            )
        self.lease.release()
        if owner_scoped_transition_required:
            try:
                self.controller.transition(
                    AutonomyState.SAFE_DISABLED_STATE,
                    facts={
                        "owned_orders_terminal_or_absent": True,
                        "owned_positions_flat_or_quarantined": True,
                        "zero_unowned_mutations": True,
                        "executor_lease_released": True,
                    },
                    reason_code=_AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED,
                )
            except Exception:
                return CanaryResult(
                    CanaryStatus.BLOCKED_SAFE,
                    ("SAFE_DISABLE_TRANSITION_FAILED",),
                    run_id,
                )

        if freeze_state[0] is not None:
            cleared = self.store.unfreeze_if_state(
                freeze_state[0],
                freeze_state[1],
                (
                    "verified_flat_dispatch_recovery_complete"
                    if freeze_state[0] == _DISPATCH_RISK_REJECTED_FREEZE
                    else "verified_flat_restart_cleanup_complete"
                ),
            )
            if not cleared and self.store.freeze_state[0] is not None:
                return CanaryResult(
                    CanaryStatus.BLOCKED_SAFE,
                    ("TRANSIENT_CLEANUP_FREEZE_NOT_CLEARED",),
                    run_id,
                )
        self.verified_flat_cleanup = False
        return CanaryResult(
            CanaryStatus.SAFE_DISABLED,
            ("VERIFIED_FLAT_SAFE_DISABLED",),
            run_id,
        )

    def close(self) -> None:
        try:
            self.safety_guard.arm_tokens.revoke(self.arm_token)
        finally:
            try:
                self.lease.release()
            finally:
                self.store.close()

    def __enter__(self) -> "ProductionCanaryStack":
        return self

    def __exit__(self, _type: object, _value: object, _traceback: object) -> None:
        self.close()


def compose_production_canary_stack(
    *,
    repository_root: Path,
    state_root: Path,
    controller: AutonomyController,
    api_key: str,
    secret_key: str,
    run_id: str,
    symbol: str,
    candidate_authority: object,
    cleanup_only: bool = False,
    clock: Callable[[], datetime] | None = None,
    quote_refresher: Callable[[str], object] | None = None,
) -> ProductionCanaryStack:
    """Create the sole production canary stack through the existing adapter.

    The underlying validated adapter remains unchanged.  Ordinary entries can
    reach it only through ``ProductionCanaryStack.start_percentage_entry``,
    which consumes a one-use immutable V8 sizing authority.  The legacy $25
    evaluator remains intact for the isolated broker-plumbing lifecycle and
    for bounded cleanup compatibility; it is not production strategy sizing.
    """

    # This pure repository proof must precede controller state, storage, .env,
    # or broker/client access.  The external r7 pin module is read as bytes and
    # deliberately never imported.
    load_production_runtime_v9_binding(repository_root=repository_root)

    # Lazy imports keep status, bootstrap, and research commands unable to
    # construct broker clients merely by importing the autonomy runtime.
    from .autonomous_canary import compose_autonomous_canary
    from .broker import (
        AlpacaPaperPreflightClient,
        EndpointGuardedBroker,
        create_armed_paper_broker,
    )
    from .config import PAPER_TRADING_HOST, RuntimeConfig
    from .domain import (
        OrderPurpose,
        OrderSide,
        OrderState,
        TERMINAL_ORDER_STATES,
        RiskProfileName,
        RuntimeMode,
        utc_now,
    )
    from .execution import OrderExecutor
    from .reconciliation import Reconciler
    from .safety import PaperArmToken, PaperSafetyGuard
    from .storage import CoreStore, SQLiteLease

    status = controller.status()
    normal_states = {
        AutonomyState.DETERMINISTIC_CANARY_READY,
        AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
        AutonomyState.ADAPTIVE_SHADOW_ACTIVE,
        AutonomyState.ADAPTIVE_CANARY_ACTIVE,
        AutonomyState.BOUNDED_ADAPTIVE_CHAMPION,
    }
    recovery_states = {
        AutonomyState.NO_NEW_ENTRIES,
        AutonomyState.RECONCILE,
        AutonomyState.OWNER_SCOPED_CANCEL_OR_EXIT_WHEN_REQUIRED,
        AutonomyState.SAFE_DISABLED_STATE,
    }
    allowed_states = (
        (recovery_states | normal_states) if cleanup_only else normal_states
    )
    if not status.bootstrap_complete or status.state not in allowed_states:
        raise TrustedRuntimeError(
            "deterministic paper canary preparation is not authorized"
        )
    if status.live_money_authority != LIVE_MONEY_AUTHORITY:
        raise TrustedRuntimeError("live-money prohibition is not intact")
    if symbol not in {"SPY", "QQQ", "IWM", "DIA"}:
        raise TrustedRuntimeError("symbol is outside the frozen ETF universe")
    selected_clock = clock or utc_now
    store = CoreStore(Path(state_root).resolve() / "core.sqlite3")
    lease = None
    guard = None
    token = None
    try:
        binding = store.get_account_binding()
        if binding is None or not binding.dedicated:
            raise TrustedRuntimeError("a dedicated enrolled paper account is required")
        read_client = AlpacaPaperPreflightClient(api_key=api_key, secret_key=secret_key)
        if read_client.trading_host != PAPER_HOST:
            raise TrustedRuntimeError("read client is not fixed to Alpaca paper")
        account = read_client.get_account()
        if (
            account.account_id != binding.account_id
            or account.status.upper() != "ACTIVE"
        ):
            raise TrustedRuntimeError("paper account binding is not current")
        startup = Reconciler(store=store, broker=read_client).startup_reconcile(
            run_id=run_id,
            expected_account_id=binding.account_id,
            dedicated_account=True,
        )
        integrity_ok = store.integrity_check()
        if not startup.ok or not integrity_ok:
            raise TrustedRuntimeError("startup reconciliation did not pass")
        run_intents = tuple(store.list_intents(run_id=run_id))
        cleanup_freeze_state = store.freeze_state
        flat_cleanup_base = bool(
            cleanup_only
            and startup.account_matches
            and startup.open_order_count == 0
            and startup.position_count == 0
            and integrity_ok
            and run_intents
            and all(item.state in TERMINAL_ORDER_STATES for item in run_intents)
            and not store.owned_positions(run_id)
        )
        dispatch_frozen_flat_lifecycle = False
        if (
            flat_cleanup_base
            and cleanup_freeze_state[0] == _DISPATCH_RISK_REJECTED_FREEZE
        ):
            filled_entries = tuple(
                item
                for item in run_intents
                if item.intent.purpose is OrderPurpose.ENTRY
                and item.state is OrderState.FILLED
            )
            filled_exits = tuple(
                item
                for item in run_intents
                if item.intent.purpose is OrderPurpose.EXIT
                and item.state is OrderState.FILLED
            )
            retired_zero_submit_exits = tuple(
                item
                for item in run_intents
                if item.intent.purpose is OrderPurpose.EXIT
                and item.state is OrderState.REJECTED
            )
            dispatch_frozen_flat_lifecycle = bool(
                len(filled_entries) == 1
                and len(filled_exits) == 1
                and len(retired_zero_submit_exits) == 1
                and filled_entries[0].intent.quantity is not None
                and filled_entries[0].intent.side is OrderSide.BUY
                and filled_entries[0].submission_attempts > 0
                and bool(filled_entries[0].broker_order_id)
                and filled_exits[0].intent.side is OrderSide.SELL
                and filled_exits[0].submission_attempts > 0
                and bool(filled_exits[0].broker_order_id)
                and all(
                    item.intent.run_id == run_id
                    and item.intent.symbol == symbol
                    and item.intent.quantity == filled_entries[0].intent.quantity
                    and item.intent.purpose in {OrderPurpose.ENTRY, OrderPurpose.EXIT}
                    for item in run_intents
                )
                and all(
                    item.submission_attempts == 0
                    and item.broker_order_id is None
                    and item.last_error_code == "approval_expired_before_submission"
                    for item in retired_zero_submit_exits
                )
                and len(run_intents)
                == (
                    len(filled_entries)
                    + len(filled_exits)
                    + len(retired_zero_submit_exits)
                )
            )
        verified_flat_cleanup = bool(
            flat_cleanup_base
            and (
                cleanup_freeze_state[0] is None
                or cleanup_freeze_state[0] == _AUTONOMOUS_RESTART_CLEANUP_FREEZE
                or dispatch_frozen_flat_lifecycle
            )
        )
        if status.state is AutonomyState.SAFE_DISABLED_STATE and (
            not verified_flat_cleanup
            or getattr(status, "last_reason_code", None)
            != _AUTONOMOUS_RESTART_CLEANUP_SAFE_DISABLED
        ):
            raise TrustedRuntimeError(
                "safe-disabled restart cleanup finalization is not authorized"
            )
        if cleanup_only:
            durable_owned_exposure = any(
                store.owned_quantity(item.intent.run_id, item.intent.symbol) > 0
                or item.state.value
                in {
                    "accepted",
                    "new",
                    "partially_filled",
                    "replaced",
                    "suspended",
                    "cancel_pending",
                }
                for item in run_intents
            )
            if not durable_owned_exposure and not verified_flat_cleanup:
                raise TrustedRuntimeError(
                    "cleanup-only composition requires durable owned exposure"
                )
            if not verified_flat_cleanup and not store.is_frozen:
                # Restart recovery deliberately enters the executor's existing
                # risk-reduction-only path before constructing a mutation
                # adapter.  This is owner/run scoped and cannot admit entries.
                store.freeze(
                    _AUTONOMOUS_RESTART_CLEANUP_FREEZE,
                    now_utc=_require_utc(selected_clock(), "cleanup composition clock"),
                )
        config = RuntimeConfig(
            mode=RuntimeMode.PAPER_ARMED,
            profile=RiskProfileName.CANARY,
            trading_host=PAPER_TRADING_HOST,
            feed="iex",
            allowlisted_symbols=(symbol,),
            expected_account_id=binding.account_id,
            dedicated_account=True,
            arm_ttl=timedelta(minutes=30),
        )
        profile = config.risk_profile
        if (
            profile.max_order_notional
            != AUTONOMOUS_CANARY_LIMITS["maximum_order_notional"]
            or profile.max_gross_notional
            != AUTONOMOUS_CANARY_LIMITS["maximum_gross_exposure"]
            or profile.max_positions
            != AUTONOMOUS_CANARY_LIMITS["maximum_concurrent_positions"]
            or profile.max_round_trips_per_day
            != AUTONOMOUS_CANARY_LIMITS["maximum_completed_round_trips_per_session"]
            or profile.max_daily_loss
            != AUTONOMOUS_CANARY_LIMITS["maximum_daily_paper_loss"]
        ):
            raise TrustedRuntimeError(
                "canary profile differs from the immutable autonomy caps"
            )
        guard = PaperSafetyGuard(
            config,
            store,
            process_nonce="autonomy_runtime_"
            + hashlib.sha256(f"{os.getpid()}:{run_id}".encode("utf-8")).hexdigest()[
                :24
            ],
            clock=selected_clock,
        )
        lease = SQLiteLease(
            store,
            owner_id="autonomy_writer_"
            + hashlib.sha256(
                f"{os.getpid()}:{run_id}:lease".encode("utf-8")
            ).hexdigest()[:20],
        )
        if not lease.acquire():
            raise TrustedRuntimeError("single autonomous executor lease is busy")
        if cleanup_only:
            # Deliberately invalid/expired and absent from the arm-token table.
            # The existing broker factory admits it only when its independent
            # durable-cleanup predicate observes a frozen store plus exact
            # owned exposure.  The adapter/executor then permit risk reduction
            # only; normal entries remain impossible.
            observed_now = _require_utc(selected_clock(), "cleanup composition clock")
            token = PaperArmToken(
                value=secrets.token_urlsafe(32),
                run_id=run_id,
                account_hash=binding.account_hash,
                profile=RiskProfileName.CANARY,
                issued_at_utc=observed_now - timedelta(minutes=2),
                expires_at_utc=observed_now - timedelta(minutes=1),
            )
        else:
            token = guard.arm_tokens.issue(
                config,
                run_id=run_id,
                observed_account_id=binding.account_id,
                lease=lease,
                startup_reconciled=startup.ok,
                startup_flat=startup.position_count == 0,
                no_unexplained_orders=startup.open_order_count == 0,
            )
        if verified_flat_cleanup:
            # This branch exists only to finalize a broker/ledger-flat cleanup
            # after restart.  The preflight client has no submit/cancel
            # implementation, so no mutation transport is constructed.
            broker = EndpointGuardedBroker(read_client)  # type: ignore[arg-type]
        else:
            broker = create_armed_paper_broker(
                api_key=api_key,
                secret_key=secret_key,
                safety_guard=guard,
                lease=lease,
                arm_token=token,
                credentials_rotated="true",
                timeout_seconds=10,
                render_recovery_only=cleanup_only,
            )
        executor = OrderExecutor(
            store=store,
            broker=broker,
            lease=lease,
            risk_engine=guard.risk,
            clock=selected_clock,
            quote_refresher=quote_refresher,
        )
        reconciler = Reconciler(
            store=store,
            broker=broker,
            state_machine=executor.state_machine,
        )
        executor.attach_reconciler(reconciler)
        canary = compose_autonomous_canary(
            controller=controller,
            store=store,
            executor=executor,
            reconciler=reconciler,
            candidate_authority=candidate_authority,
        )
        return ProductionCanaryStack(
            controller=controller,
            store=store,
            lease=lease,
            safety_guard=guard,
            arm_token=token,
            broker=broker,
            executor=executor,
            reconciler=reconciler,
            canary=canary,
            cleanup_only=cleanup_only,
            verified_flat_cleanup=verified_flat_cleanup,
            cleanup_freeze_state=(
                cleanup_freeze_state if verified_flat_cleanup else None
            ),
        )
    except Exception:
        if guard is not None and token is not None:
            guard.arm_tokens.revoke(token)
        if lease is not None:
            lease.release()
        store.close()
        raise


__all__ = [
    "AutonomyOwnedResearchWorkflowInvoker",
    "FixedCliWorkflowInvoker",
    "FrozenStrategyManifestBinding",
    "NO_ORDER_PROFILE",
    "PAPER_VALIDATION_PROFILE",
    "PINNED_R4_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R4_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R5_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R5_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R6_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R6_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R7_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R7_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R8_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R8_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R9_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R9_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R10_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R10_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R11_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R11_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R12_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R12_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R13_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R13_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R14_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R14_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R15_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R15_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R16_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R16_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R17_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R17_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R18_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R18_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R27_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R27_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R28_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R28_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R29_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R29_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R30_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R30_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R31_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R31_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R32_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R32_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R33_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R33_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R34_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R34_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R35_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R35_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R36_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R36_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R36_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R37_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R37_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R37_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R38_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R38_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R38_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R39_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R39_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R39_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R40_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R40_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R40_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R41_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R41_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R41_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R42_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R42_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R42_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R43_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R43_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R43_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R44_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R44_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R44_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R45_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R45_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R45_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R46_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R46_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R46_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R47_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R47_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R47_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R48_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R48_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R48_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R49_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R49_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R49_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R50_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R50_SOURCE_BINDING_AMENDMENT_LENGTH_BYTES",
    "PINNED_R50_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_R19_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R19_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "ADAPTIVE_MACHINE_GATE_POLICY_MANIFEST",
    "PINNED_REGISTERED_V1R2_MANIFEST_BYTE_SHA256",
    "PINNED_REGISTERED_V1R2_SPECIFICATION_SHA256",
    "PINNED_R3_SOURCE_BINDING_AMENDMENT_BYTE_SHA256",
    "PINNED_R3_SOURCE_BINDING_AMENDMENT_CONTENT_SHA256",
    "PINNED_RUNTIME_V9_MANIFEST_BYTE_SHA256",
    "PINNED_STRATEGY_V1_MANIFEST_BYTE_SHA256",
    "PRODUCTION_RUNTIME_V9_FILES",
    "PRODUCTION_RUNTIME_V9_MANIFEST",
    "PRESERVED_PAPER_VALIDATION_RUN_ID",
    "R3_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R4_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R5_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R6_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R7_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R8_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R9_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R10_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R11_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R12_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R13_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R14_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R15_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R16_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R17_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R18_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R19_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R20_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R27_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R28_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R29_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R30_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R31_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R32_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R33_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R34_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R35_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R36_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R37_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R38_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R39_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R40_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R41_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R42_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R43_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R44_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R45_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R46_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R47_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R48_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R49_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R50_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R51_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R52_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R53_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R54_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "R55_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "CURRENT_SOURCE_BINDING_AMENDMENT_MANIFEST",
    "REGISTERED_V1R2_MANIFEST",
    "SOURCE_BINDING_AMENDMENT_MANIFEST",
    "SOURCE_BINDING_AMENDMENT_CHAIN_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R5_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R6_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R7_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R8_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R9_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R10_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R11_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R12_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R13_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R14_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R15_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R16_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R17_REPLACEMENTS",
    "SOURCE_BINDING_AMENDMENT_R18_REPLACEMENTS",
    "PINNED_R19_COMPANION_BINDINGS",
    "PINNED_R19_REPLACEMENT_BINDING",
    "PINNED_R20_COMPANION_BINDINGS",
    "PINNED_R20_EXTERNAL_REPLACEMENT_EFFECTIVE_BINDINGS",
    "PINNED_R20_REPLACEMENT_PRIORS",
    "SOURCE_BINDING_AMENDMENT_REPLACEMENTS",
    "PhaseWorkStore",
    "ProductionCanaryStack",
    "ProductionPhaseRunner",
    "ProductionRuntimeV9Binding",
    "SourceBindingAmendment",
    "RUNTIME_PRODUCER_ID",
    "TrustedPhaseResult",
    "TrustedRuntimeError",
    "WorkflowInvocation",
    "WorkflowInvoker",
    "compose_production_canary_stack",
    "load_frozen_candidate_authority",
    "load_frozen_strategy_manifest_binding",
    "load_latest_current_bound_file",
    "load_r50_current_bound_file",
    "load_r49_current_bound_file",
    "load_r48_current_bound_file",
    "load_r47_current_bound_file",
    "load_r43_current_bound_file",
    "load_r42_current_bound_file",
    "load_r41_current_bound_file",
    "load_r40_current_bound_file",
    "load_r39_current_bound_file",
    "load_r38_current_bound_file",
    "load_r37_current_bound_file",
    "load_r36_current_bound_file",
    "load_r24_current_bound_file",
    "load_registered_v1r2_manifest_binding",
    "load_production_runtime_v9_binding",
]
