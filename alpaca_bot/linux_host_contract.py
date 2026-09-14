"""Fail-closed Linux execution-host checks for rendered AAB4 systemd units.

This module does not treat a rendered manifest as host proof.  It validates the
actual process and mount namespace immediately before a Linux autonomy phase.
"""

from __future__ import annotations

import os
import stat
import sys
import hashlib
import json
import re
from pathlib import Path, PurePath, PurePosixPath
from typing import Sequence


_INSTALLED_UNIT_DIRECTORY = Path("/etc/systemd/system")
_BOOTSTRAP_MARKER_PATH = Path("/etc/aab4/linux-bootstrap-approved")
_BOOTSTRAP_MARKER_CONTRACT = "AAB4_LINUX_BOOTSTRAP_APPROVED_V2_RUNTIME_SEAL_BOUND"
_RUNTIME_SEAL_BOUND_PATH = ".aab4-runtime-seal.receipt"
_RUNTIME_SEAL_FIELDS = (
    "schema",
    "installation_receipt_sha256",
    "runtime_sealer_sha256",
    "runtime_seal_program_sha256",
    "runtime_verify_program_sha256",
    "runtime_verify_source_sha256",
    "source_manifest_sha256",
    "runtime_manifest_sha256",
    "runtime_manifest_count",
    "source_manifest_count",
    "dependency_file_count",
    "dependency_directory_count",
    "stdlib_file_count",
    "stdlib_directory_count",
    "native_file_count",
    "native_graph_sha256",
    "native_graph_count",
    "loader_input_count",
    "loader_config_file_count",
    "loader_config_directory_count",
    "repository_python_count",
    "package_file_count",
    "package_directory_count",
    "linux_file_count",
    "linux_directory_count",
    "artifact_file_count",
    "artifact_directory_count",
    "source_root",
    "venv_interpreter_path",
    "interpreter_path",
    "pyvenv_config_path",
    "stdlib_root",
    "dependency_root",
    "loader_config_root",
)
_AAB4_UNIT_NAMES = frozenset(
    {
        "aab4-bootstrap.service",
        "aab4-watchdog.service",
        "aab4-premarket.service",
        "aab4-session.service",
        "aab4-session-end.service",
        "aab4-nightly.service",
        "aab4-weekly.service",
        "aab4-premarket.timer",
        "aab4-session.timer",
        "aab4-session-end.timer",
        "aab4-nightly.timer",
        "aab4-weekly.timer",
    }
)
R27_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r27.json"
)
R28_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r28.json"
)
R28_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v28"
R28_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260828-r28"
R29_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260828_r29.json"
)
R29_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v29"
R29_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260828-r29"
R30_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r30.json"
)
R30_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v30"
R30_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260831-r30"
R31_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r31.json"
)
R31_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v31"
R31_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260831-r31"
R32_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260831_r32.json"
)
R32_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v32"
R32_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260831-r32"
R33_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260901_r33.json"
)
R33_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v33"
R33_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260901-r33"
R34_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260901_r34.json"
)
R34_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v34"
R34_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260901-r34"
R34_MANIFEST_LENGTH_BYTES = 80_292
R34_MANIFEST_BYTE_SHA256 = (
    "06df198b8e3f42c76e72fd4910f802d733f84e206a66e9f08a29dec92fadda0e"
)
R34_MANIFEST_CONTENT_SHA256 = (
    "691ead8d7808d5b238df539524bcf960cb76531e15c8b4876f903514605b5e51"
)
R35_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260901_r35.json"
)
R35_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v35"
R35_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260901-r35"
R36_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r36.json"
)
R36_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v36"
R36_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260902-r36"
R37_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r37.json"
)
R37_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v37"
R37_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260902-r37"
R38_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r38.json"
)
R38_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v38"
R38_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260902-r38"
R39_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260902_r39.json"
)
R39_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v39"
R39_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260902-r39"
R40_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260903_r40.json"
)
R40_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v40"
R40_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260903-r40"
R41_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r41.json"
)
R41_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v41"
R41_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260904-r41"
R42_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r42.json"
)
R42_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v42"
R42_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260904-r42"
R43_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r43.json"
)
R43_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v43"
R43_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260904-r43"
R44_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r44.json"
)
R44_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v44"
R44_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260904-r44"
R45_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r45.json"
)
R45_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v45"
R45_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260904-r45"
R46_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r46.json"
)
R46_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v46"
R46_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260904-r46"
R47_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260904_r47.json"
)
R47_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v47"
R47_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260904-r47"
R48_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260905_r48.json"
)
R48_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v48"
R48_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260905-r48"
R49_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260905_r49.json"
)
R49_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v49"
R49_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260905-r49"
R50_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r50.json"
)
R50_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v50"
R50_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260908-r50"
R51_SOURCE_MANIFEST = (
    "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r51.json"
)
R51_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v51"
R51_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260908-r51"
R35_MANIFEST_LENGTH_BYTES = 80_986
R35_MANIFEST_BYTE_SHA256 = (
    "9998bb5f8f3c2e48955f603def4e4c3080bc25f840b7570a4368870a2baab214"
)
R35_MANIFEST_CONTENT_SHA256 = (
    "80ee3278b1b2b5bddae47547573dff4faf2d2b18037f6674088f30fed4d9b0e6"
)
R36_MANIFEST_LENGTH_BYTES = 84_547
R36_MANIFEST_BYTE_SHA256 = (
    "dd034c052d78d577089f0c4e4b3c176ad374a3c50766f4854870f7fa56276e61"
)
R36_MANIFEST_CONTENT_SHA256 = (
    "d067b817868b358926c65bd6c70aaa024139e7e3e1ea5a3138cf798790737dbd"
)
R37_MANIFEST_LENGTH_BYTES = 85_223
R37_MANIFEST_BYTE_SHA256 = (
    "e6e313417c16fbd63633968fbefe53a8261298126f70be81bc4fdc2e22a4a28d"
)
R37_MANIFEST_CONTENT_SHA256 = (
    "59360b8cb092f3eaa00c32debf505a12f01f3aee5bec47bc3bd1c82ddaba161d"
)
R38_MANIFEST_LENGTH_BYTES = 85_857
R38_MANIFEST_BYTE_SHA256 = (
    "132febfcb59ba253d9777d0c25f391456f98f1336d14d84ffa3c42293a56f793"
)
R38_MANIFEST_CONTENT_SHA256 = (
    "a8aabbca10d4818c4e565a6d23a47a7339bdec068dedba13b003bc533f25efb5"
)
R39_MANIFEST_LENGTH_BYTES = 86_353
R39_MANIFEST_BYTE_SHA256 = (
    "e2d2e4c04b41ca0ad7faf4e14ba400e42f66839fd3a15e4fafb829285fe90a4e"
)
R39_MANIFEST_CONTENT_SHA256 = (
    "d80cbe3c62a41f866db6502d9d2f92e5d573a0ac190aa7f4fed45390ef7c6e88"
)
R40_MANIFEST_LENGTH_BYTES = 87_788
R40_MANIFEST_BYTE_SHA256 = (
    "076d0d71dea2f8ef14061169040aac91a52998d827251c8da84a32c42f8c6fab"
)
R40_MANIFEST_CONTENT_SHA256 = (
    "7ef202d087183f4f6a944c6160aae52d208acdb15196e6d9b222c3ac2e2c05c9"
)
R41_MANIFEST_LENGTH_BYTES = 88_434
R41_MANIFEST_BYTE_SHA256 = (
    "68416916b18958002881ac537ddfbda0358e88fd807abb270a980013ae00cfb3"
)
R41_MANIFEST_CONTENT_SHA256 = (
    "13dfbd5323c4a14d43f2a8daf5ee2947d13238b307ed28df4d815ca7c256e41a"
)
R42_MANIFEST_LENGTH_BYTES = 89_018
R42_MANIFEST_BYTE_SHA256 = (
    "7678de20983a269a083ab7085ce7181201d44f0a2a8b43b9674a1a52d152a65f"
)
R42_MANIFEST_CONTENT_SHA256 = (
    "ee5e7e33a35584dae731afc630bc82cec40098f1f5e5ad12f85b1a957efaf85e"
)
R43_MANIFEST_LENGTH_BYTES = 89_874
R43_MANIFEST_BYTE_SHA256 = (
    "46ab09bc7531b1051e76866af249be05dafa4c61efd950ffc14cc384d067c05a"
)
R43_MANIFEST_CONTENT_SHA256 = (
    "3b616fc899c2ba29a91b219c93ca01302ccea1fb98731f7ae2a829c1aaff3443"
)
R44_MANIFEST_LENGTH_BYTES = 90_452
R44_MANIFEST_BYTE_SHA256 = (
    "55104fac0dd0e31671f65c8bc622aec77af1d24a9d78457f9496ce236c6d947b"
)
R44_MANIFEST_CONTENT_SHA256 = (
    "3071c5b2a8ea9a48f94d4594049a82c1dcbff914988f351b0310282a0b4558a1"
)
R45_MANIFEST_LENGTH_BYTES = 91_003
R45_MANIFEST_BYTE_SHA256 = (
    "2af63e30b06adcc0dde1396f48ae0294515a34ab3371270997a9c867d4b6b5e5"
)
R45_MANIFEST_CONTENT_SHA256 = (
    "2a13253dfbe773ffc2c84b8a1ea8a5f719266f3301c82ad6a0604fb8369505a5"
)
R46_MANIFEST_LENGTH_BYTES = 91_544
R46_MANIFEST_BYTE_SHA256 = (
    "3a7f6cc14a07e353c1db70ccbab586f2ee8e46472d24e746bb701471058da6df"
)
R46_MANIFEST_CONTENT_SHA256 = (
    "e19769d7e9b8eee164f418344dd0c66d5fb5b73430c83e7a2a9cbe0186898049"
)
R47_MANIFEST_LENGTH_BYTES = 92_135
R47_MANIFEST_BYTE_SHA256 = (
    "106ad4ca7f80f3604f4df2dc1fb1e785dc8b38d913329c90280d65a61eb6d2a2"
)
R47_MANIFEST_CONTENT_SHA256 = (
    "9525292e71b12ce8f4927b070400c1c57988845ab66d5bca6b95d381932b3887"
)
R48_MANIFEST_LENGTH_BYTES = 92_696
R48_MANIFEST_BYTE_SHA256 = (
    "1f32e60a85afc148b76c20543ca0b8c7579368cb0534168932e67ba20c7b534d"
)
R48_MANIFEST_CONTENT_SHA256 = (
    "ea02b4a9fbecc4596f39f019432bd428f970ea34c0ecd673c971586950faf4fe"
)
R49_MANIFEST_LENGTH_BYTES = 93_232
R49_MANIFEST_BYTE_SHA256 = (
    "f7b1db5c5d50ec121a3a40f4bcd483f40cc2427baf8345c5b59933b133f4d2f1"
)
R49_MANIFEST_CONTENT_SHA256 = (
    "87f09760a6e4c2223b5f3030ab3d6541e3fa2e4b8cf26819c67b3dbe10080949"
)
R50_MANIFEST_LENGTH_BYTES = 94_121
R50_MANIFEST_BYTE_SHA256 = (
    "2bb93945f3fb34693342a0dfa65bd3ed08312b78db50fc6d32dda5c06801f5d6"
)
R50_MANIFEST_CONTENT_SHA256 = (
    "f296484feef4953bae74be12dfb2bade47aface40498271b8937d55d1238d99a"
)
R52_SOURCE_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r52.json"
R52_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v52"
R52_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260908-r52"
R51_MANIFEST_LENGTH_BYTES = 94659
R51_MANIFEST_BYTE_SHA256 = "8e469afe0e88ef7a216bf1f50c56427ffaed13445bc22d05303ef33bb315c06c"
R51_MANIFEST_CONTENT_SHA256 = "edff6c285b899e8cc3ac32a8a3c05527a3f0da8a87214ebf90e904eecbe57bf4"
R53_SOURCE_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r53.json"
R53_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v53"
R53_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260908-r53"
R52_MANIFEST_LENGTH_BYTES = 99094
R52_MANIFEST_BYTE_SHA256 = "7864a6ae15c96ada17699a73bad3a6b9fa4515a3b00b0b0bd45a58777d77f7d6"
R52_MANIFEST_CONTENT_SHA256 = "7282c0075d0909d8131f355b0d6b964820518655ee1f8397196754e6a69a937c"
R54_SOURCE_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r54.json"
R54_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v54"
R54_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260908-r54"
R53_MANIFEST_LENGTH_BYTES = 100409
R53_MANIFEST_BYTE_SHA256 = "ec627974e4e4571510c733df89057ee28794f061c725e1b6a24b2180e905ffff"
R53_MANIFEST_CONTENT_SHA256 = "859981209fc093e5a7a034591e3abc63cae63c019112a950b6f43945f0192217"
R55_SOURCE_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260908_r55.json"
R55_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v55"
R55_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260908-r55"
R54_MANIFEST_LENGTH_BYTES = 101759
R54_MANIFEST_BYTE_SHA256 = "ce86d12fa60d03d7bd7036e7fe2fce108faa208d271d365fb1b18837f64533cd"
R54_MANIFEST_CONTENT_SHA256 = "2f0b28195da80924f739db0e1afdf3ddd2899626a190d54876334d9f8d68e41c"
R56_SOURCE_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260909_r56.json"
R56_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v56"
R56_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260909-r56"
R55_MANIFEST_LENGTH_BYTES = 103089
R55_MANIFEST_BYTE_SHA256 = "7da0d908c9205da29b5ba0b3fa03261da94b41daaf24194e5c008bd4ddcc94dc"
R55_MANIFEST_CONTENT_SHA256 = "c2a8c5625818007ee5f0dae8b2f12b3f0d7c007eac6482f083a9532c6a46f1f7"
R57_SOURCE_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260910_r57.json"
R57_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v57"
R57_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260910-r57"
R56_MANIFEST_LENGTH_BYTES = 104853
R56_MANIFEST_BYTE_SHA256 = "453294862cc454e981382d379cea318eed5c963974b22a835f831bf410eb0fce"
R56_MANIFEST_CONTENT_SHA256 = "9a7d92afd5cf756105767c435ad7bca029c873b009381ed0c37c3af30033cfc7"
R61_SOURCE_MANIFEST = "artifacts/baselines/strategy_v1_runtime_v9_source_amendment_20260914_r61.json"
R61_SCHEMA = "strategy-v1-runtime-v9-source-amendment-v61"
R61_MANIFEST_ID = "strategy-v1-runtime-v9-source-amendment-20260914-r61"
R57_MANIFEST_LENGTH_BYTES = 107491
R57_MANIFEST_BYTE_SHA256 = "845cebf9dbb3661a24bfab0394a668c8ce267e0c9f46096945571e8480ae08a5"
R57_MANIFEST_CONTENT_SHA256 = "0ee6f5086caa3497cff0f7d93c734904f194ea78c3edaa90270c4ace94bf4a1f"
# Keep the established R24 names as compatibility aliases for the current
# Linux source topology.  The startup-only current additive seal is R61 over
# immutable R57; the unrelated R58-R60 line is not part of this release.
R24_SOURCE_MANIFEST = R61_SOURCE_MANIFEST
R24_SCHEMA = R61_SCHEMA
R24_MANIFEST_ID = R61_MANIFEST_ID
R24_PREDECESSOR_SOURCE_MANIFEST = R57_SOURCE_MANIFEST
R24_PREDECESSOR_MANIFEST_LENGTH_BYTES = R57_MANIFEST_LENGTH_BYTES
R24_PREDECESSOR_MANIFEST_BYTE_SHA256 = R57_MANIFEST_BYTE_SHA256
R24_PREDECESSOR_MANIFEST_CONTENT_SHA256 = R57_MANIFEST_CONTENT_SHA256
WINDOWS_RELEASE_SOURCE_MANIFEST = "ops/autonomy/windows-release-source-manifest.json"

# The generated Windows manifest is deliberately outside the current source
# seal and excluded to avoid a hash cycle.  Its builder and test are in the
# authenticated topology and therefore remain part of the Linux inventory.
REQUIRED_R24_RELEASE_INPUTS = frozenset(
    {
        ".dockerignore",
        "Dockerfile.render",
        "render.yaml",
        "requirements-render.lock",
        "requirements-cloud-operator.lock",
        "test_connection.py",
        "docs/RENDER_BACKGROUND_WORKER_MIGRATION.md",
        "alpaca_bot/render_host_contract.py",
        "alpaca_bot/render_research_capacity.py",
        "alpaca_bot/render_shutdown.py",
        "alpaca_bot/render_worker.py",
        "ops/render_worker/isolated_launcher.py",
        "ops/cloud_operator/__init__.py",
        "ops/cloud_operator/run_once.py",
        "tests/test_render_deployment.py",
        "tests/test_render_research_capacity.py",
        "tools/build_render_dependency_manifest.py",
        "tests/test_build_dynamic_capture_source_successor_r8.py",
        "tests/test_build_dynamic_capture_source_successor_r9.py",
        "tests/test_build_runtime_source_successor_r24.py",
        "tests/test_build_runtime_source_successor_r25.py",
        "tests/test_build_runtime_source_successor_r26.py",
        "tests/test_build_runtime_source_successor_r27.py",
        "tests/test_build_runtime_source_successor_r28.py",
        "tests/test_build_runtime_source_successor_r29.py",
        "tests/test_build_runtime_source_successor_r30.py",
        "tests/test_build_runtime_source_successor_r31.py",
        "tests/test_build_runtime_source_successor_r32.py",
        "tests/test_build_runtime_source_successor_r33.py",
        "tests/test_build_runtime_source_successor_r34.py",
        "tests/test_build_runtime_source_successor_r35.py",
        "tests/test_build_runtime_source_successor_r36.py",
        "tests/test_build_runtime_source_successor_r37.py",
        "tests/test_build_runtime_source_successor_r38.py",
        "tests/test_build_runtime_source_successor_r39.py",
        "tests/test_build_runtime_source_successor_r40.py",
        "tests/test_build_runtime_source_successor_r41.py",
        "tests/test_build_runtime_source_successor_r42.py",
        "tests/test_build_runtime_source_successor_r43.py",
        "tests/test_build_runtime_source_successor_r44.py",
        "tests/test_build_runtime_source_successor_r45.py",
        "tests/test_build_runtime_source_successor_r46.py",
        "tests/test_build_runtime_source_successor_r47.py",
        "tests/test_build_runtime_source_successor_r48.py",
        "tests/test_build_runtime_source_successor_r49.py",
        "tests/test_build_runtime_source_successor_r50.py",
        "tests/test_build_runtime_source_successor_r51.py",
        "tests/test_build_runtime_source_successor_r52.py",
        "tests/test_build_runtime_source_successor_r53.py",
        "tests/test_build_runtime_source_successor_r54.py",
        "alpaca_bot/dynamic_capture_r14_pins.py",
        "tools/build_dynamic_capture_source_successor_r14.py",
        "tests/test_dynamic_capture_r14.py",
        "tests/test_build_runtime_source_successor_r55.py",
        "tests/test_build_runtime_source_successor_r56.py",
        "tests/test_build_runtime_source_successor_r57.py",
        "tests/test_build_runtime_source_successor_r61.py",
        "tests/test_startup_revision_health.py",
        "tests/test_startup_revision_polling.py",
        "alpaca_bot/dynamic_capture_r17_pins.py",
        "tools/build_dynamic_capture_source_successor_r17.py",
        "tests/test_dynamic_capture_r17.py",
        "alpaca_bot/dynamic_capture_r21_pins.py",
        "tools/build_dynamic_capture_source_successor_r21.py",
        "tests/test_build_dynamic_capture_source_successor_r21.py",
        "tests/test_dynamic_capture_r21.py",
        "alpaca_bot/dynamic_capture_r15_pins.py",
        "tools/build_dynamic_capture_source_successor_r15.py",
        "tests/test_dynamic_capture_r15.py",
        "alpaca_bot/dynamic_capture_r16_pins.py",
        "tools/build_dynamic_capture_source_successor_r16.py",
        "tests/test_dynamic_capture_r16.py",
        "tests/test_autonomy_runtime.py",
        "tests/test_autonomy_runtime_coverage_r36_a.py",
        "tests/test_autonomy_runtime_historical_r37_r43.py",
        "tests/test_autonomy_runtime_historical_r44_r49.py",
        "tests/test_r37_windows_checkout_portability.py",
        "tests/test_build_windows_release_source_manifest.py",
        "tools/build_dynamic_capture_source_successor_r8.py",
        "tools/build_dynamic_capture_source_successor_r9.py",
        "tools/build_runtime_source_successor_r24.py",
        "tools/build_runtime_source_successor_r25.py",
        "tools/build_runtime_source_successor_r26.py",
        "tools/build_runtime_source_successor_r27.py",
        "tools/build_runtime_source_successor_r28.py",
        "tools/build_runtime_source_successor_r29.py",
        "tools/build_runtime_source_successor_r30.py",
        "tools/build_runtime_source_successor_r31.py",
        "tools/build_runtime_source_successor_r32.py",
        "tools/build_runtime_source_successor_r33.py",
        "tools/build_runtime_source_successor_r34.py",
        "tools/build_runtime_source_successor_r35.py",
        "tools/build_runtime_source_successor_r36.py",
        "tools/build_runtime_source_successor_r37.py",
        "tools/build_runtime_source_successor_r38.py",
        "tools/build_runtime_source_successor_r39.py",
        "tools/build_runtime_source_successor_r40.py",
        "tools/build_runtime_source_successor_r41.py",
        "tools/build_runtime_source_successor_r42.py",
        "tools/build_runtime_source_successor_r43.py",
        "tools/build_runtime_source_successor_r44.py",
        "tools/build_runtime_source_successor_r45.py",
        "tools/build_runtime_source_successor_r46.py",
        "tools/build_runtime_source_successor_r47.py",
        "tools/build_runtime_source_successor_r48.py",
        "tools/build_runtime_source_successor_r49.py",
        "tools/build_runtime_source_successor_r50.py",
        "tools/build_runtime_source_successor_r51.py",
        "tools/build_runtime_source_successor_r52.py",
        "tools/build_runtime_source_successor_r53.py",
        "tools/build_runtime_source_successor_r54.py",
        "tools/build_runtime_source_successor_r55.py",
        "tools/build_runtime_source_successor_r56.py",
        "tools/build_runtime_source_successor_r57.py",
        "tools/build_runtime_source_successor_r61.py",
        "tools/build_windows_release_source_manifest.py",
        "alpaca_bot/dynamic_capture_r9_pins.py",
        "docs/codex/MARKET_RECOVERY_20260914.md",
        "docs/codex/reports/MARKET_RECOVERY_20260914_REPORT.md",
    }
)
R8_SOURCE_SUCCESSOR_ARTIFACT = (
    "artifacts/research/"
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r8-"
    "387abc775e3434365e59101f79e683fdd06843097cbb1556723498b8594ff69f.json"
)
R9_SOURCE_SUCCESSOR_ARTIFACT = (
    "artifacts/research/"
    "basic_iex_cohort_cutoff_capture_v1_source_amendment_20260824_r9-"
    "06e829fd0f3342628d469e0bd97249bf9fdbb91220696258bda1a803bd727d92.json"
)
R14_SOURCE_SUCCESSOR_ARTIFACT = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r14-bb6b9329aa77f93e8d96db50c59810fb8974323a8adaf81d3abe25e53f287ad3.json'
R15_SOURCE_SUCCESSOR_ARTIFACT = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260908_r15-fe0977b5c671f269f4974ae4cad77b985021eb42741a79cb261ebe6146c4fadf.json'
R16_SOURCE_SUCCESSOR_ARTIFACT = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260909_r16-0943089e0a84fa2c22c1b7be90c77f7405b94ae501ebce7b8cc195a93940fa87.json'
R17_SOURCE_SUCCESSOR_ARTIFACT = 'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260910_r17-74979497747e70083de82ce8f123f2ff9239f3fb385c2296c879e13eeb9ea587.json'
R21_SOURCE_SUCCESSOR_ARTIFACT = (
    'artifacts/research/basic_iex_cohort_cutoff_capture_v1_source_amendment_20260914_r21-1f39a08fa48627c93e9dabf4609b83e654b1effce35ad747c2f2124647cd8a2b.json'
)
REQUIRED_R24_CONTENT_PINS = REQUIRED_R24_RELEASE_INPUTS.union(
    {
        R8_SOURCE_SUCCESSOR_ARTIFACT,
        R9_SOURCE_SUCCESSOR_ARTIFACT,
        R14_SOURCE_SUCCESSOR_ARTIFACT,
        R15_SOURCE_SUCCESSOR_ARTIFACT,
        R16_SOURCE_SUCCESSOR_ARTIFACT,
        R17_SOURCE_SUCCESSOR_ARTIFACT,
        R21_SOURCE_SUCCESSOR_ARTIFACT,
    }
)

_LEGACY_SUPPLEMENTAL_FILES = frozenset(
    {
        "agent.py",
        "alpaca_client.py",
        "config.py",
        "docs/BRAIN_OPERATOR_RUNBOOK.md",
        "docs/BRAIN_WIKI.md",
        "execution.py",
        "logger.py",
        "main.py",
        "pyproject.toml",
        "requirements-ci.lock",
        "requirements.lock",
        "sentiment.py",
        "test_connection.py",
        "test_x_sentiment.py",
    }
)
_ROOT_PYTHON_FILES = frozenset(
    path
    for path in _LEGACY_SUPPLEMENTAL_FILES
    if "/" not in path and path.endswith(".py")
)
_POST_R24_SUPPLEMENTAL_FILES: frozenset[str] = frozenset()
_R24_DISCOVERY_ROOTS: tuple[tuple[str, frozenset[str]], ...] = (
    ("alpaca_bot", frozenset({".py"})),
    ("artifacts/baselines", frozenset({".json"})),
    ("artifacts/research", frozenset({".json"})),
    ("ops/autonomy", frozenset({".json", ".ps1"})),
    ("ops/linux_systemd", frozenset({".in", ".md", ".py"})),
    ("ops/render_worker", frozenset({".py"})),
    ("ops/cloud_operator", frozenset({".py"})),
    ("tests", frozenset({".json", ".py"})),
    ("tools", frozenset({".py"})),
)
_R24_INTENTIONALLY_EXCLUDED = frozenset(
    {R24_SOURCE_MANIFEST, WINDOWS_RELEASE_SOURCE_MANIFEST}
)
_ALLOWED_R24_ROLES = frozenset(
    {
        "BUILDER",
        "CI",
        "DOCUMENTATION",
        "IMMUTABLE_ARTIFACT",
        "OPERATIONS",
        "PRODUCTION_SOURCE",
        "RELEASE_CONFIGURATION",
        "TEST",
    }
)
_FORBIDDEN_INVENTORY_NAMES = frozenset(
    {".env", "credentials", "runtime", "logs", "databases", "__pycache__"}
)
_SAFE_RELATIVE_RE = re.compile(r"[A-Za-z0-9_.\-/]+")
_SHA256_RE = re.compile(r"[0-9a-f]{64}")
_MAX_MANIFEST_BYTES = 8 * 1024 * 1024
_MAX_BOUND_FILE_BYTES = 64 * 1024 * 1024


class LinuxHostContractError(RuntimeError):
    """The current Linux process cannot prove the required systemd boundary."""


class LinuxSourceClosureError(RuntimeError):
    """The reviewed Linux source closure is absent, ambiguous, or unsafe."""


def forbidden_source_parts(parts: Sequence[str]) -> bool:
    """Return whether a path names mutable or private runtime material."""

    for part in parts:
        lowered = part.lower()
        if lowered in _FORBIDDEN_INVENTORY_NAMES:
            return True
        if lowered in {"credentials.json", "credential.json"} or "database" in lowered:
            return True
    return False


def _canonical_content(value: object) -> bytes:
    try:
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise LinuxSourceClosureError(
            "r24 source manifest content is not canonicalizable"
        ) from exc


def _safe_relative(value: object) -> str:
    if not isinstance(value, str) or _SAFE_RELATIVE_RE.fullmatch(value) is None:
        raise LinuxSourceClosureError("r24 source manifest contains an unsafe path")
    relative = PurePosixPath(value)
    if (
        relative.is_absolute()
        or relative.as_posix() != value
        or any(part in {"", ".", ".."} for part in relative.parts)
    ):
        raise LinuxSourceClosureError("r24 source manifest contains an unsafe path")
    return value


def r24_bound_paths_from_document(document: object) -> tuple[str, ...]:
    """Validate an r24 document and return its exact authenticated topology."""

    if not isinstance(document, dict):
        raise LinuxSourceClosureError("r24 source manifest root differs")
    integrity = document.get("integrity")
    material = {key: value for key, value in document.items() if key != "integrity"}
    if not isinstance(integrity, dict):
        raise LinuxSourceClosureError("r24 source manifest integrity differs")
    claimed_digest = integrity.get("content_sha256")
    if (
        integrity.get("algorithm") != "sha256"
        or integrity.get("scope") != "canonical_json_excluding_top_level_integrity"
        or not isinstance(claimed_digest, str)
        or _SHA256_RE.fullmatch(claimed_digest) is None
        or hashlib.sha256(_canonical_content(material)).hexdigest() != claimed_digest
    ):
        raise LinuxSourceClosureError("r24 source manifest integrity differs")
    authority = document.get("authority")
    if (
        document.get("schema_version") != R24_SCHEMA
        or document.get("manifest_id") != R24_MANIFEST_ID
        or document.get("status") != "SEALED_ADDITIVE_PAPER_ONLY"
        or not isinstance(authority, dict)
        or authority.get("paper_only") is not True
        or authority.get("live_money_execution") != "STRUCTURALLY_FORBIDDEN"
        or authority.get("runtime_source_authority") != "NONE"
    ):
        raise LinuxSourceClosureError("r24 source manifest authority differs")
    if document.get("immutable_predecessor") != {
        "path": R24_PREDECESSOR_SOURCE_MANIFEST,
        "manifest_byte_sha256": R24_PREDECESSOR_MANIFEST_BYTE_SHA256,
        "content_sha256": R24_PREDECESSOR_MANIFEST_CONTENT_SHA256,
    }:
        raise LinuxSourceClosureError("r24 source manifest predecessor differs")
    rows = document.get("bound_files")
    if not isinstance(rows, list) or not rows:
        raise LinuxSourceClosureError("r24 source manifest bound files differ")
    paths: list[str] = []
    folded_paths: set[str] = set()
    for row in rows:
        if not isinstance(row, dict) or set(row) != {
            "length_bytes",
            "path",
            "role",
            "sha256",
        }:
            raise LinuxSourceClosureError("r24 source manifest bound-file row differs")
        path = _safe_relative(row.get("path"))
        length = row.get("length_bytes")
        digest = row.get("sha256")
        if (
            row.get("role") not in _ALLOWED_R24_ROLES
            or not isinstance(length, int)
            or isinstance(length, bool)
            or not 1 <= length <= _MAX_BOUND_FILE_BYTES
            or not isinstance(digest, str)
            or _SHA256_RE.fullmatch(digest) is None
        ):
            raise LinuxSourceClosureError("r24 source manifest bound-file row differs")
        folded = path.casefold()
        if folded in folded_paths:
            raise LinuxSourceClosureError("r24 source manifest paths are ambiguous")
        folded_paths.add(folded)
        paths.append(path)
    if paths != sorted(paths):
        raise LinuxSourceClosureError("r24 source manifest bound-file ordering differs")
    path_set = set(paths)
    if not REQUIRED_R24_RELEASE_INPUTS.issubset(path_set) or path_set.intersection(
        _R24_INTENTIONALLY_EXCLUDED
    ):
        raise LinuxSourceClosureError("r24 release input closure differs")
    return tuple(paths)


def _regular_repository_file(repository: Path, relative: str) -> Path:
    path = repository.joinpath(*PurePosixPath(relative).parts)
    try:
        metadata = path.lstat()
        resolved = path.resolve(strict=True)
        resolved.relative_to(repository)
    except (OSError, ValueError) as exc:
        raise LinuxSourceClosureError(
            f"required Linux source file is unavailable: {relative}"
        ) from exc
    if (
        stat.S_ISLNK(metadata.st_mode)
        or not stat.S_ISREG(metadata.st_mode)
        or resolved != path.absolute()
    ):
        raise LinuxSourceClosureError(
            f"required Linux source file is unsafe: {relative}"
        )
    return path


def r24_bound_paths(repository: Path) -> tuple[str, ...]:
    """Read and authenticate the fixed r24 topology from a repository."""

    manifest = _regular_repository_file(repository, R24_SOURCE_MANIFEST)
    try:
        raw = manifest.read_bytes()
        if not 1 <= len(raw) <= _MAX_MANIFEST_BYTES:
            raise LinuxSourceClosureError("r24 source manifest size differs")
        document = json.loads(raw.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise LinuxSourceClosureError("r24 source manifest is unreadable") from exc
    return r24_bound_paths_from_document(document)


def _verify_required_r24_content_pins(
    repository: Path, document: dict[str, object]
) -> None:
    """Enforce every r24 row and the stable successor/release-input subset."""

    raw_rows = document.get("bound_files")
    if not isinstance(raw_rows, list):
        raise LinuxSourceClosureError("r24 source manifest bound files differ")
    rows = {
        row["path"]: row
        for row in raw_rows
        if isinstance(row, dict) and isinstance(row.get("path"), str)
    }
    if not REQUIRED_R24_CONTENT_PINS.issubset(rows):
        raise LinuxSourceClosureError("r24 stable content-pin closure differs")
    for relative in sorted(rows):
        row = rows[relative]
        path = _regular_repository_file(repository, relative)
        try:
            before = path.stat()
            content = path.read_bytes()
            after = path.stat()
        except OSError as exc:
            raise LinuxSourceClosureError(
                "r24 stable content pin is unreadable"
            ) from exc
        if (
            before.st_size != len(content)
            or after.st_size != len(content)
            or before.st_mtime_ns != after.st_mtime_ns
            or row.get("length_bytes") != len(content)
            or row.get("sha256") != hashlib.sha256(content).hexdigest()
        ):
            raise LinuxSourceClosureError(f"r24 stable content pin differs: {relative}")


def _policy_topology(repository: Path, bound_paths: set[str]) -> None:
    """Reject additions or omissions under every r24 discovery root."""

    for relative_root, suffixes in _R24_DISCOVERY_ROOTS:
        directory = repository.joinpath(*PurePosixPath(relative_root).parts)
        try:
            metadata = directory.lstat()
            resolved = directory.resolve(strict=True)
            resolved.relative_to(repository)
        except (OSError, ValueError) as exc:
            raise LinuxSourceClosureError("r24 discovery root is unavailable") from exc
        if (
            stat.S_ISLNK(metadata.st_mode)
            or not stat.S_ISDIR(metadata.st_mode)
            or resolved != directory.absolute()
        ):
            raise LinuxSourceClosureError("r24 discovery root is unsafe")
        observed: set[str] = set()
        try:
            candidates = sorted(directory.rglob("*"))
        except OSError as exc:
            raise LinuxSourceClosureError("r24 discovery root is unreadable") from exc
        for candidate in candidates:
            try:
                candidate_metadata = candidate.lstat()
                candidate_resolved = candidate.resolve(strict=True)
                candidate_resolved.relative_to(repository)
            except (OSError, ValueError) as exc:
                raise LinuxSourceClosureError(
                    "r24 discovery member is unreadable"
                ) from exc
            if (
                stat.S_ISLNK(candidate_metadata.st_mode)
                or candidate_resolved != candidate.absolute()
            ):
                raise LinuxSourceClosureError("r24 discovery root contains a link")
            if (
                stat.S_ISREG(candidate_metadata.st_mode)
                and candidate.suffix in suffixes
            ):
                observed.add(candidate.relative_to(repository).as_posix())
        prefix = f"{relative_root}/"
        expected = {path for path in bound_paths if path.startswith(prefix)}
        expected.update(
            path for path in _POST_R24_SUPPLEMENTAL_FILES if path.startswith(prefix)
        )
        expected.difference_update(_R24_INTENTIONALLY_EXCLUDED)
        observed.difference_update(_R24_INTENTIONALLY_EXCLUDED)
        if observed != expected:
            raise LinuxSourceClosureError(
                f"r24 discovery topology differs: {relative_root}"
            )


def _root_python_topology(repository: Path) -> None:
    """Reject root-level import-shadow files outside the fixed legacy set."""

    observed: set[str] = set()
    try:
        candidates = sorted(repository.glob("*.py"))
    except OSError as exc:
        raise LinuxSourceClosureError("root Python topology is unreadable") from exc
    for candidate in candidates:
        try:
            metadata = candidate.lstat()
            resolved = candidate.resolve(strict=True)
            resolved.relative_to(repository)
        except (OSError, ValueError) as exc:
            raise LinuxSourceClosureError("root Python topology is unreadable") from exc
        if (
            stat.S_ISLNK(metadata.st_mode)
            or not stat.S_ISREG(metadata.st_mode)
            or resolved != candidate.absolute()
        ):
            raise LinuxSourceClosureError("root Python topology contains a link")
        observed.add(candidate.name)
    if observed != _ROOT_PYTHON_FILES:
        raise LinuxSourceClosureError("root Python topology differs")


def linux_source_paths(repository: Path) -> tuple[Path, ...]:
    """Return one exact, deduplicated source inventory for both Linux callers."""

    if not repository.is_absolute():
        raise LinuxSourceClosureError("Linux source repository must be absolute")
    try:
        root_metadata = repository.lstat()
        root = repository.resolve(strict=True)
    except OSError as exc:
        raise LinuxSourceClosureError("Linux source repository is unavailable") from exc
    if stat.S_ISLNK(root_metadata.st_mode) or not stat.S_ISDIR(root_metadata.st_mode):
        raise LinuxSourceClosureError("Linux source repository is unsafe")
    _root_python_topology(root)
    manifest = _regular_repository_file(root, R24_SOURCE_MANIFEST)
    try:
        raw_manifest = manifest.read_bytes()
        if not 1 <= len(raw_manifest) <= _MAX_MANIFEST_BYTES:
            raise LinuxSourceClosureError("r24 source manifest size differs")
        r24_document = json.loads(raw_manifest.decode("utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise LinuxSourceClosureError("r24 source manifest is unreadable") from exc
    if not isinstance(r24_document, dict):
        raise LinuxSourceClosureError("r24 source manifest root differs")
    bound = set(r24_bound_paths_from_document(r24_document))
    _verify_required_r24_content_pins(root, r24_document)
    _policy_topology(root, bound)
    selected = bound.union(
        _LEGACY_SUPPLEMENTAL_FILES,
        _POST_R24_SUPPLEMENTAL_FILES,
        {R24_SOURCE_MANIFEST, WINDOWS_RELEASE_SOURCE_MANIFEST},
    )

    # Preserve the earlier broad immutable-artifact coverage outside the two
    # r24 artifact roots while keeping mutable/private runtime state excluded.
    artifact_root = root / "artifacts"
    try:
        artifact_metadata = artifact_root.lstat()
    except OSError as exc:
        raise LinuxSourceClosureError(
            "Linux artifact inventory is unavailable"
        ) from exc
    if stat.S_ISLNK(artifact_metadata.st_mode) or not stat.S_ISDIR(
        artifact_metadata.st_mode
    ):
        raise LinuxSourceClosureError("Linux artifact inventory is unsafe")
    for path in sorted(artifact_root.rglob("*")):
        relative = path.relative_to(root)
        if forbidden_source_parts(relative.parts):
            continue
        try:
            metadata = path.lstat()
            resolved = path.resolve(strict=True)
            resolved.relative_to(root)
        except (OSError, ValueError) as exc:
            raise LinuxSourceClosureError(
                "Linux artifact inventory is unreadable"
            ) from exc
        if stat.S_ISLNK(metadata.st_mode) or resolved != path.absolute():
            raise LinuxSourceClosureError("Linux artifact inventory contains a link")
        if stat.S_ISREG(metadata.st_mode):
            selected.add(relative.as_posix())

    folded: dict[str, str] = {}
    for relative in selected:
        canonical = _safe_relative(relative)
        if forbidden_source_parts(PurePosixPath(canonical).parts):
            raise LinuxSourceClosureError(
                "Linux source inventory selected private material"
            )
        prior = folded.setdefault(canonical.casefold(), canonical)
        if prior != canonical:
            raise LinuxSourceClosureError("Linux source inventory paths are ambiguous")
    return tuple(
        _regular_repository_file(root, relative) for relative in sorted(folded.values())
    )


def _regular_nonsymlink(path: Path, name: str) -> os.stat_result:
    try:
        metadata = path.lstat()
    except OSError as exc:
        raise LinuxHostContractError(f"linux host contract missing {name}") from exc
    if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISREG(metadata.st_mode):
        raise LinuxHostContractError(f"linux host contract unsafe {name}")
    return metadata


def _directory_nonsymlink(path: Path, name: str) -> os.stat_result:
    try:
        metadata = path.lstat()
    except OSError as exc:
        raise LinuxHostContractError(f"linux host contract missing {name}") from exc
    if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISDIR(metadata.st_mode):
        raise LinuxHostContractError(f"linux host contract unsafe {name}")
    return metadata


def _reject_group_or_world_write(metadata: os.stat_result, name: str) -> None:
    if stat.S_IMODE(metadata.st_mode) & 0o022:
        raise LinuxHostContractError(f"linux host contract writable {name}")


def _status_value(status_text: str, key: str) -> str:
    prefix = f"{key}:"
    for line in status_text.splitlines():
        if line.startswith(prefix):
            return line.removeprefix(prefix).strip()
    return ""


def _mount_is_readonly_bind(mountinfo_text: str, target: PurePath) -> bool:
    target_text = str(target)
    for line in mountinfo_text.splitlines():
        before_separator, separator, after_separator = line.partition(" - ")
        if not separator:
            continue
        fields = before_separator.split()
        if len(fields) < 6 or fields[4] != target_text:
            continue
        mount_options = set(fields[5].split(","))
        super_options = set(after_separator.split()[-1].split(","))
        if "ro" in mount_options or "ro" in super_options:
            return True
    return False


def _cgroup_has_exact_unit(cgroup_text: str, unit: str) -> bool:
    return any(
        line.rsplit(":", maxsplit=1)[-1].endswith(f"/{unit}")
        for line in cgroup_text.splitlines()
    )


def _require_unprivileged_uid(effective_uid: int) -> None:
    if effective_uid == 0:
        raise LinuxHostContractError("linux host contract refuses root execution")


def _require_only_primary_group(groups: list[int], primary_gid: int) -> None:
    """Accept Linux variants that include the primary gid in getgroups()."""
    if any(group != primary_gid for group in groups):
        raise LinuxHostContractError("linux host contract retains supplementary groups")


def _canonical_json(document: object) -> str:
    return json.dumps(
        document, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )


def _receipt_content_sha256(document: dict[str, object]) -> str:
    payload = dict(document)
    claimed = payload.pop("content_sha256", None)
    if not isinstance(claimed, str):
        raise LinuxHostContractError(
            "linux host contract installation receipt hash missing"
        )
    actual = hashlib.sha256(_canonical_json(payload).encode("ascii")).hexdigest()
    if claimed != actual:
        raise LinuxHostContractError(
            "linux host contract installation receipt hash differs"
        )
    return claimed


def _require_linux_installation_receipt(
    *,
    repository: Path,
    state: Path,
    effective_uid: int,
    mountinfo_text: str,
) -> None:
    receipt = repository / ".aab4-linux-installation.json"
    metadata = _regular_nonsymlink(receipt, "bound linux installation receipt")
    if metadata.st_uid != 0 or stat.S_IMODE(metadata.st_mode) != 0o644:
        raise LinuxHostContractError(
            "linux host contract installation receipt ownership or mode differs"
        )
    if not os.access(receipt, os.R_OK) or not _mount_is_readonly_bind(
        mountinfo_text, receipt
    ):
        raise LinuxHostContractError(
            "linux host contract installation receipt bind mount differs"
        )
    try:
        document = json.loads(receipt.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise LinuxHostContractError(
            "linux host contract installation receipt unreadable"
        ) from exc
    if not isinstance(document, dict):
        raise LinuxHostContractError(
            "linux host contract installation receipt malformed"
        )
    _receipt_content_sha256(document)
    try:
        service_user = __import__("pwd").getpwuid(effective_uid).pw_name
    except (ImportError, KeyError) as exc:
        raise LinuxHostContractError(
            "linux host contract cannot resolve service identity"
        ) from exc
    expected = {
        "schema_version": 1,
        "receipt_type": "AAB4_LINUX_SYSTEMD_INSTALLATION_V1",
        "repository_root": str(repository),
        "state_root": str(state),
        "service_user": service_user,
        "service_group": getattr(__import__("grp"), "getgrgid")(
            int(getattr(os, "getegid")())
        ).gr_name,
        "installed_unit_directory": str(_INSTALLED_UNIT_DIRECTORY),
        "effective_unit_contract": "SYSTEMD_EXACT_FRAGMENT_NO_OVERRIDE_V2",
        "bootstrap_marker_path": str(_BOOTSTRAP_MARKER_PATH),
        "bootstrap_marker_group": "root",
        "bootstrap_marker_mode": "0400",
        "bootstrap_marker_contract": _BOOTSTRAP_MARKER_CONTRACT,
    }
    if any(document.get(key) != value for key, value in expected.items()):
        raise LinuxHostContractError(
            "linux host contract installation receipt identity differs"
        )
    manifest = document.get("unit_manifest")
    if not isinstance(manifest, dict):
        raise LinuxHostContractError(
            "linux host contract installation receipt manifest is absent"
        )
    actual_manifest_sha = hashlib.sha256(
        _canonical_json(manifest).encode("ascii")
    ).hexdigest()
    if document.get("unit_manifest_sha256") != actual_manifest_sha:
        raise LinuxHostContractError(
            "linux host contract installation receipt unit manifest differs"
        )
    manifest_expected = {
        "repository_root": str(repository),
        "state_root": str(state),
        "service_user": service_user,
        "credential_file_reference": document.get("credential_file_reference"),
        "installation_file_reference": document.get("installation_file_reference"),
    }
    if any(manifest.get(key) != value for key, value in manifest_expected.items()):
        raise LinuxHostContractError(
            "linux host contract installation manifest identity differs"
        )
    if document.get("credential_file_reference") in {None, ""} or document.get(
        "installation_file_reference"
    ) in {None, ""}:
        raise LinuxHostContractError(
            "linux host contract installation receipt references differ"
        )
    _verify_receipt_source_inventory(document, repository)
    _verify_runtime_seal_receipt(
        repository=repository,
        installation_receipt=receipt,
        installation=document,
        mountinfo_text=mountinfo_text,
    )
    _verify_installed_effective_units(
        receipt=document,
        service_uid=effective_uid,
        repository=repository,
    )


def _runtime_seal_values(payload: bytes) -> dict[str, str]:
    try:
        lines = payload.decode("ascii").splitlines(keepends=True)
    except UnicodeDecodeError as exc:
        raise LinuxHostContractError(
            "linux host contract runtime seal receipt encoding differs"
        ) from exc
    if len(lines) != len(_RUNTIME_SEAL_FIELDS) + 1 or any(
        not line.endswith("\n") for line in lines
    ):
        raise LinuxHostContractError(
            "linux host contract runtime seal receipt shape differs"
        )
    values: dict[str, str] = {}
    for expected, line in zip(_RUNTIME_SEAL_FIELDS, lines[:-1], strict=True):
        key, separator, value = line.removesuffix("\n").partition("=")
        if (
            separator != "="
            or key != expected
            or not value
            or any(char in value for char in " =\r\n")
        ):
            raise LinuxHostContractError(
                "linux host contract runtime seal receipt field differs"
            )
        values[key] = value
    key, separator, claimed = lines[-1].removesuffix("\n").partition("=")
    if key != "content_sha256" or separator != "=" or len(claimed) != 64:
        raise LinuxHostContractError(
            "linux host contract runtime seal receipt digest differs"
        )
    if hashlib.sha256("".join(lines[:-1]).encode("ascii")).hexdigest() != claimed:
        raise LinuxHostContractError(
            "linux host contract runtime seal receipt digest differs"
        )
    return values


def _verify_runtime_seal_receipt(
    *,
    repository: Path,
    installation_receipt: Path,
    installation: dict[str, object],
    mountinfo_text: str,
) -> None:
    bound = repository / _RUNTIME_SEAL_BOUND_PATH
    metadata = _regular_nonsymlink(bound, "bound runtime seal receipt")
    if (
        metadata.st_uid != 0
        or metadata.st_gid != 0
        or metadata.st_nlink != 1
        or stat.S_IMODE(metadata.st_mode) != 0o444
    ):
        raise LinuxHostContractError(
            "linux host contract runtime seal receipt metadata differs"
        )
    if not _mount_is_readonly_bind(mountinfo_text, bound):
        raise LinuxHostContractError(
            "linux host contract runtime seal receipt bind differs"
        )
    try:
        payload = bound.read_bytes()
        installation_payload = installation_receipt.read_bytes()
    except OSError as exc:
        raise LinuxHostContractError(
            "linux host contract runtime seal receipt unreadable"
        ) from exc
    values = _runtime_seal_values(payload)
    expected = {
        "schema": "AAB4_RUNTIME_SEAL_V1",
        "installation_receipt_sha256": hashlib.sha256(installation_payload).hexdigest(),
        "runtime_sealer_sha256": installation.get("runtime_sealer_sha256"),
        "runtime_seal_program_sha256": installation.get("runtime_seal_program_sha256"),
        "runtime_verify_source_sha256": installation.get(
            "runtime_verify_source_sha256"
        ),
        "source_manifest_sha256": installation.get("runtime_checksum_manifest_sha256"),
        "source_root": str(repository),
        "stdlib_root": installation.get("stdlib_root"),
        "dependency_root": installation.get("dependency_site_packages"),
    }
    if any(values.get(key) != value for key, value in expected.items()):
        raise LinuxHostContractError("linux host contract runtime seal binding differs")
    executable = Path(sys.executable).resolve(strict=True)
    if (
        values.get("interpreter_path") != str(executable)
        or values.get("venv_interpreter_path")
        != str(repository / ".venv" / "bin" / "python")
        or values.get("pyvenv_config_path") != str(repository / ".venv" / "pyvenv.cfg")
    ):
        raise LinuxHostContractError("linux host contract sealed interpreter differs")
    for name in (
        "runtime_manifest_count",
        "source_manifest_count",
        "dependency_file_count",
        "dependency_directory_count",
        "stdlib_file_count",
        "stdlib_directory_count",
        "native_file_count",
        "native_graph_count",
        "loader_input_count",
        "loader_config_file_count",
        "loader_config_directory_count",
        "repository_python_count",
        "package_file_count",
        "package_directory_count",
        "linux_file_count",
        "linux_directory_count",
        "artifact_file_count",
        "artifact_directory_count",
    ):
        raw = values.get(name, "")
        if not raw.isdecimal() or not 0 < int(raw) <= 100_000:
            raise LinuxHostContractError(
                "linux host contract runtime seal count differs"
            )
    manifest_sha = values.get("runtime_manifest_sha256", "")
    if len(manifest_sha) != 64 or any(
        char not in "0123456789abcdef" for char in manifest_sha
    ):
        raise LinuxHostContractError(
            "linux host contract runtime seal manifest digest differs"
        )
    verifier_sha = values.get("runtime_verify_program_sha256", "")
    if len(verifier_sha) != 64 or any(
        char not in "0123456789abcdef" for char in verifier_sha
    ):
        raise LinuxHostContractError(
            "linux host contract native verifier digest differs"
        )
    native_graph_sha = values.get("native_graph_sha256", "")
    if len(native_graph_sha) != 64 or any(
        char not in "0123456789abcdef" for char in native_graph_sha
    ):
        raise LinuxHostContractError("linux host contract native graph digest differs")
    if values.get("loader_config_root") != "/etc/ld.so.conf.d":
        raise LinuxHostContractError(
            "linux host contract loader configuration root differs"
        )


def _verify_receipt_source_inventory(
    document: dict[str, object], repository: Path
) -> None:
    inventory = document.get("source_inventory")
    claimed_digest = document.get("source_inventory_manifest_sha256")
    if document.get("source_inventory_root") != str(repository) or not isinstance(
        inventory, dict
    ):
        raise LinuxHostContractError(
            "linux host contract receipt source inventory identity differs"
        )
    if (
        not isinstance(claimed_digest, str)
        or inventory.get("manifest_sha256") != claimed_digest
    ):
        raise LinuxHostContractError(
            "linux host contract receipt source inventory digest differs"
        )
    actual = _build_runtime_inventory(repository)
    if inventory != actual:
        raise LinuxHostContractError("linux host contract runtime source bytes differ")


def _forbidden_inventory_parts(parts: tuple[str, ...]) -> bool:
    return forbidden_source_parts(parts)


def _inventory_paths(repository: Path) -> list[Path]:
    try:
        return list(linux_source_paths(repository))
    except LinuxSourceClosureError as exc:
        raise LinuxHostContractError(
            "linux host contract source closure differs"
        ) from exc


def _build_runtime_inventory(repository: Path) -> dict[str, object]:
    files = []
    for path in _inventory_paths(repository):
        data = path.read_bytes()
        files.append(
            {
                "path": path.relative_to(repository).as_posix(),
                "bytes": len(data),
                "sha256": hashlib.sha256(data).hexdigest(),
            }
        )
    inventory: dict[str, object] = {
        "schema_version": 1,
        "mode": "DRY_RUN_INVENTORY_ONLY",
        "copy_performed": False,
        "service_enablement_performed": False,
        "credential_file_read": False,
        "runtime_state_read": False,
        "excluded": [".env", "credentials", "runtime", "logs", "databases"],
        "files": files,
    }
    inventory["manifest_sha256"] = hashlib.sha256(
        _canonical_json(inventory).encode("ascii")
    ).hexdigest()
    return inventory


def _verify_installed_effective_units(
    *, receipt: dict[str, object], service_uid: int, repository: Path
) -> None:
    """Compare root-installed, effective units to the bound receipt manifest.

    The receipt is only an identity record until these independently located
    `/etc/systemd/system` bytes and the absence of AAB4 drop-ins prove that the
    running process was launched by precisely the reviewed contract.
    """
    unit_root = _INSTALLED_UNIT_DIRECTORY
    _verify_ancestor_chain(
        unit_root, service_uid=service_uid, name="installed unit directory"
    )
    root_metadata = _directory_nonsymlink(unit_root, "installed unit directory")
    if root_metadata.st_uid != 0 or stat.S_IMODE(root_metadata.st_mode) & 0o022:
        raise LinuxHostContractError(
            "linux host contract installed unit directory ownership differs"
        )
    manifest = receipt["unit_manifest"]
    assert isinstance(manifest, dict)
    entries = manifest.get("units")
    if not isinstance(entries, list):
        raise LinuxHostContractError("linux host contract unit manifest entries differ")
    expected_hashes: dict[str, str] = {}
    for entry in entries:
        if not isinstance(entry, dict):
            raise LinuxHostContractError(
                "linux host contract unit manifest entry differs"
            )
        name, digest = entry.get("name"), entry.get("sha256")
        if (
            not isinstance(name, str)
            or not isinstance(digest, str)
            or len(digest) != 64
        ):
            raise LinuxHostContractError(
                "linux host contract unit manifest entry differs"
            )
        expected_hashes[name] = digest
    if set(expected_hashes) != _AAB4_UNIT_NAMES:
        raise LinuxHostContractError(
            "linux host contract exact installed unit set differs"
        )
    for name, digest in expected_hashes.items():
        unit = unit_root / name
        metadata = _regular_nonsymlink(unit, f"installed unit {name}")
        if metadata.st_uid != 0 or stat.S_IMODE(metadata.st_mode) not in {0o444, 0o644}:
            raise LinuxHostContractError(
                "linux host contract installed unit ownership or mode differs"
            )
        try:
            unit_bytes = unit.read_bytes()
        except OSError as exc:
            raise LinuxHostContractError(
                "linux host contract installed unit unreadable"
            ) from exc
        if hashlib.sha256(unit_bytes).hexdigest() != digest:
            raise LinuxHostContractError(
                "linux host contract installed unit bytes differ"
            )
        if name.endswith(".service"):
            unit_text = unit_bytes.decode("utf-8", errors="strict")
            if (
                f"User={receipt['service_user']}" not in unit_text
                or f"Group={receipt['service_group']}" not in unit_text
            ):
                raise LinuxHostContractError(
                    "linux host contract installed unit identity differs"
                )
            if (
                f"BindReadOnlyPaths={receipt['credential_file_reference']}:{repository}/.env"
                not in unit_text
            ):
                raise LinuxHostContractError(
                    "linux host contract installed credential reference differs"
                )
            if (
                f"BindReadOnlyPaths={receipt['installation_file_reference']}:{repository}/.aab4-linux-installation.json"
                not in unit_text
            ):
                raise LinuxHostContractError(
                    "linux host contract installed receipt reference differs"
                )
            if (
                f"BindReadOnlyPaths=/etc/aab4/runtime-seal.receipt:{repository}/.aab4-runtime-seal.receipt"
                not in unit_text
            ):
                raise LinuxHostContractError(
                    "linux host contract installed runtime seal reference differs"
                )
    expected_fragments = [f"{unit_root}/{name}" for name in sorted(_AAB4_UNIT_NAMES)]
    if receipt.get("effective_unit_fragment_paths") != expected_fragments:
        raise LinuxHostContractError(
            "linux host contract effective unit fragment paths differ"
        )
    for name in _AAB4_UNIT_NAMES:
        for override in _effective_override_paths(name):
            if override == unit_root / name:
                continue
            if override.exists() or override.is_symlink():
                raise LinuxHostContractError(
                    "linux host contract effective unit override differs"
                )


def _effective_override_paths(name: str) -> tuple[Path, ...]:
    """All systemd fragment/drop-in locations that can override an AAB4 unit."""
    roots = (
        Path("/etc/systemd/system"),
        Path("/run/systemd/system"),
        Path("/usr/lib/systemd/system"),
        Path("/usr/local/lib/systemd/system"),
        Path("/lib/systemd/system"),
        Path("/etc/systemd/system.control"),
        Path("/run/systemd/system.control"),
        Path("/etc/systemd/system.attached"),
        Path("/run/systemd/system.attached"),
        Path("/run/systemd/transient"),
        Path("/run/systemd/generator"),
        Path("/run/systemd/generator.early"),
        Path("/run/systemd/generator.late"),
    )
    stem, suffix = name.rsplit(".", maxsplit=1)
    dropin_names = {f"{name}.d", f"{suffix}.d"}
    segments = stem.split("-")
    for count in range(1, len(segments)):
        dropin_names.add(f"{'-'.join(segments[:count])}-.{suffix}.d")
    paths: list[Path] = []
    for root in roots:
        paths.append(root / name)
        paths.extend(root / dropin for dropin in sorted(dropin_names))
    return tuple(paths)


def _require_bootstrap_marker() -> None:
    metadata = _regular_nonsymlink(_BOOTSTRAP_MARKER_PATH, "linux bootstrap marker")
    # The service account must not read this root-only owner approval marker.
    # Root's protected creation of the exact marker path is the authority; its
    # receipt-bound content digest is recorded before service activation.
    _validate_bootstrap_marker(metadata)


def _validate_bootstrap_marker(metadata: os.stat_result) -> None:
    if (
        metadata.st_uid != 0
        or metadata.st_gid != 0
        or stat.S_IMODE(metadata.st_mode) != 0o400
    ):
        raise LinuxHostContractError(
            "linux host contract bootstrap marker ownership or mode differs"
        )


def _verify_ancestor_chain(path: Path, *, service_uid: int, name: str) -> None:
    """Reject symlinked or writable paths before the protected target."""
    chain = (Path(path.anchor),) + tuple(reversed(path.parents)) + (path,)
    for ancestor in chain:
        try:
            metadata = ancestor.lstat()
        except OSError as exc:
            raise LinuxHostContractError(
                f"linux host contract missing {name} ancestor"
            ) from exc
        if stat.S_ISLNK(metadata.st_mode) or not stat.S_ISDIR(metadata.st_mode):
            raise LinuxHostContractError(f"linux host contract unsafe {name} ancestor")
        if stat.S_IMODE(metadata.st_mode) & 0o022 or metadata.st_uid == service_uid:
            raise LinuxHostContractError(
                f"linux host contract writable {name} ancestor"
            )


def _verify_nested_source_tree(repository: Path, *, service_uid: int) -> None:
    """Make the runtime source closure immutable to the service account."""
    for item in _inventory_paths(repository):
        metadata = _regular_nonsymlink(item, "runtime source")
        if metadata.st_uid == service_uid or stat.S_IMODE(metadata.st_mode) & 0o022:
            raise LinuxHostContractError(
                "linux host contract runtime source ownership or mode differs"
            )
        _verify_ancestor_chain(
            item.parent, service_uid=service_uid, name="runtime source"
        )


def require_linux_runtime_contract(
    state_root: Path,
    *,
    repository_root: Path | None = None,
    proc_root: Path = Path("/proc"),
    platform_name: str | None = None,
    expected_unit: str | None = None,
) -> None:
    """Prove process and filesystem properties required by Linux units.

    The bind-mounted credential must appear exactly at ``repository_root/.env``
    and be read-only in this process's mount namespace.  Its source path and
    contents are never read here.
    """
    if (platform_name or os.name) != "posix" or not (
        proc_root / "self" / "status"
    ).is_file():
        raise LinuxHostContractError("linux host contract requires procfs")
    repository = repository_root or Path(__file__).resolve().parents[1]
    state = state_root
    if state == repository or repository in state.parents:
        raise LinuxHostContractError("linux host contract state root overlaps source")
    effective_uid = int(getattr(os, "geteuid")())
    _require_unprivileged_uid(effective_uid)
    try:
        status_text = (proc_root / "self" / "status").read_text(encoding="utf-8")
        mountinfo_text = (proc_root / "self" / "mountinfo").read_text(encoding="utf-8")
        cgroup_text = (proc_root / "self" / "cgroup").read_text(encoding="utf-8")
    except OSError as exc:
        raise LinuxHostContractError(
            "linux host contract cannot inspect procfs"
        ) from exc
    if _status_value(status_text, "Umask") != "0077":
        raise LinuxHostContractError("linux host contract requires umask 0077")
    if _status_value(status_text, "NoNewPrivs") != "1":
        raise LinuxHostContractError("linux host contract missing NoNewPrivileges")
    if (
        _status_value(status_text, "CapEff") != "0000000000000000"
        or _status_value(status_text, "CapBnd") != "0000000000000000"
    ):
        raise LinuxHostContractError("linux host contract retains capabilities")
    _require_only_primary_group(
        list(getattr(os, "getgroups")()),
        int(getattr(os, "getegid")()),
    )
    _verify_ancestor_chain(
        repository, service_uid=effective_uid, name="repository root"
    )
    _verify_ancestor_chain(state.parent, service_uid=effective_uid, name="state root")

    repository_metadata = _directory_nonsymlink(repository, "repository root")
    state_metadata = _directory_nonsymlink(state, "state root")
    _reject_group_or_world_write(repository_metadata, "repository root")
    _reject_group_or_world_write(state_metadata, "state root")
    if repository_metadata.st_uid == effective_uid:
        raise LinuxHostContractError(
            "linux host contract source checkout is service-owned"
        )
    if (
        state_metadata.st_uid != effective_uid
        or stat.S_IMODE(state_metadata.st_mode) != 0o700
    ):
        raise LinuxHostContractError(
            "linux host contract state root ownership or mode differs"
        )
    _verify_nested_source_tree(repository, service_uid=effective_uid)
    if not _mount_is_readonly_bind(mountinfo_text, repository):
        raise LinuxHostContractError(
            "linux host contract repository root is not read-only"
        )

    credential = repository / ".env"
    credential_metadata = _regular_nonsymlink(credential, "bound credential")
    credential_mode = stat.S_IMODE(credential_metadata.st_mode)
    if credential_metadata.st_uid != 0 or credential_mode not in {0o600, 0o640}:
        raise LinuxHostContractError(
            "linux host contract credential ownership or mode differs"
        )
    if not os.access(credential, os.R_OK):
        raise LinuxHostContractError(
            "linux host contract service account cannot read credential"
        )
    executable = Path(sys.executable)
    if not executable.is_absolute() or not _is_under(executable, repository / ".venv"):
        raise LinuxHostContractError(
            "linux host contract interpreter is outside repository virtualenv"
        )
    _verify_ancestor_chain(
        executable.parent, service_uid=effective_uid, name="virtualenv interpreter"
    )
    try:
        executable_target = executable.resolve(strict=True)
    except OSError as exc:
        raise LinuxHostContractError(
            "linux host contract interpreter target is missing"
        ) from exc
    target_metadata = _regular_nonsymlink(
        executable_target, "virtualenv interpreter target"
    )
    _verify_ancestor_chain(
        executable_target.parent, service_uid=effective_uid, name="interpreter target"
    )
    if target_metadata.st_uid != 0 or stat.S_IMODE(target_metadata.st_mode) & 0o022:
        raise LinuxHostContractError(
            "linux host contract interpreter target ownership differs"
        )

    if not _mount_is_readonly_bind(mountinfo_text, credential):
        raise LinuxHostContractError(
            "linux host contract credential bind mount is not read-only"
        )
    _require_linux_installation_receipt(
        repository=repository,
        state=state,
        effective_uid=effective_uid,
        mountinfo_text=mountinfo_text,
    )
    valid_units = {
        "aab4-bootstrap.service",
        "aab4-watchdog.service",
        "aab4-premarket.service",
        "aab4-session.service",
        "aab4-session-end.service",
        "aab4-nightly.service",
        "aab4-weekly.service",
    }
    if expected_unit is not None and expected_unit not in valid_units:
        raise LinuxHostContractError("linux host contract expected unit is invalid")
    expected_units = {expected_unit} if expected_unit is not None else valid_units
    if not any(_cgroup_has_exact_unit(cgroup_text, unit) for unit in expected_units):
        raise LinuxHostContractError(
            "linux host contract process is outside an aab4 systemd service"
        )
    if expected_unit == "aab4-bootstrap.service" or (
        expected_unit is None
        and _cgroup_has_exact_unit(cgroup_text, "aab4-bootstrap.service")
    ):
        _require_bootstrap_marker()


def _is_under(child: Path, parent: Path) -> bool:
    try:
        child.relative_to(parent)
        return True
    except ValueError:
        return False
