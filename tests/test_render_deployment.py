"""Offline contract tests for the fixed Render paper-only worker."""

from __future__ import annotations

import gc
import io
import json
import os
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import closing, redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call, patch

import alpaca_bot.autonomy_service as autonomy_service_module
import alpaca_bot.broker as broker_module
import alpaca_bot.cli as cli_module
import alpaca_bot.render_host_contract as render_host_contract_module
import alpaca_bot.render_worker as render_worker_module
import ops.render_worker.isolated_launcher as render_launcher_module
from alpaca_bot.autonomy import BOOTSTRAP_ACKNOWLEDGEMENT, POLICY_HASH, AutonomyState
from alpaca_bot.autonomous_session import ImmutableSessionEvidence
from alpaca_bot.autonomy_runtime import (
    PhaseWorkStore,
    ProductionPhaseRunner,
    TrustedPhaseResult,
)
from alpaca_bot.autonomy_service import AutonomyService, AutonomyServiceError
from alpaca_bot.config import ConfigurationError
from alpaca_bot.render_host_contract import (
    RENDER_CAPABILITY_BOUNDING_SET,
    RENDER_DISK_GROUP_ID,
    RENDER_DISK_ROOT,
    RENDER_SECRET_GROUP_ID,
    RENDER_SERVICE_NAME,
    RENDER_STATE_ROOT,
    RenderHostContractError,
    _require_dependency_image,
    prepare_render_state_root,
    validate_render_environment,
    validate_render_process_status,
    validate_render_state_mount,
)
from alpaca_bot.render_shutdown import (
    RenderShutdownError,
    nested_render_child,
    render_shutdown_requested,
    request_render_shutdown,
    require_render_shutdown_fence,
    require_render_shutdown_no_exposure_recovery,
    reset_render_shutdown_for_test,
    resolve_render_shutdown_fence,
    resolve_render_shutdown_no_exposure_fence,
)
from tools import build_render_dependency_manifest
from alpaca_bot.render_worker import (
    CHICAGO,
    PhaseArbiter,
    PhaseProcess,
    RENDER_ENROLLMENT_CONFIRMATION,
    ScheduleLedger,
    ScheduledPhase,
    RenderWorkerError,
    enroll_paper_account,
    scheduled_phases_due,
)


ROOT = Path(__file__).resolve().parents[1]


def render_environment() -> dict[str, str]:
    """Return only fixed, non-secret Render identity evidence."""

    return {
        "RENDER": "true",
        "RENDER_SERVICE_TYPE": "worker",
        "RENDER_SERVICE_NAME": RENDER_SERVICE_NAME,
        "RENDER_GIT_REPO_SLUG": "tinatsntx/alpaca-ai-bot",
        "RENDER_GIT_BRANCH": "main",
        "IS_PULL_REQUEST": "false",
        "RENDER_GIT_COMMIT": "a" * 40,
        "RENDER_SERVICE_ID": "srv-render-worker-123456",
        "RENDER_INSTANCE_ID": "instance-render-worker-123456",
        "AAB4_RENDER_CUTOVER_EPOCH": "0123456789abcdef0123456789abcdef",
    }


def proc_status(*, uid: int = 10001, gid: int = 10001) -> str:
    return "\n".join(
        (
            "Name:\tpython",
            "Umask:\t0077",
            f"Uid:\t{uid}\t{uid}\t{uid}\t{uid}",
            f"Gid:\t{gid}\t{gid}\t{gid}\t{gid}",
            "CapInh:\t0000000000000000",
            "CapPrm:\t0000000000000000",
            "CapEff:\t0000000000000000",
            f"CapBnd:\t{RENDER_CAPABILITY_BOUNDING_SET}",
            "CapAmb:\t0000000000000000",
            "NoNewPrivs:\t1",
        )
    )


class RenderHostEnvironmentTests(unittest.TestCase):
    def test_exact_render_identity_is_accepted(self) -> None:
        environment = render_environment()
        environment["RENDER_EXTERNAL_URL"] = ""
        environment["RENDER_EXTERNAL_HOSTNAME"] = ""
        validate_render_environment(environment)

    def test_identity_and_exposure_deviations_are_rejected(self) -> None:
        cases = (
            ("RENDER_SERVICE_NAME", "other-worker"),
            ("RENDER_SERVICE_TYPE", "web"),
            ("RENDER_GIT_BRANCH", "feature"),
            ("RENDER_GIT_REPO_SLUG", "other/repository"),
            ("RENDER_EXTERNAL_URL", "https://public.example"),
            ("AAB4_RENDER_CUTOVER_EPOCH", "not-a-generation-fence"),
            ("ALPACA_API_BASE_URL", "https://api.alpaca.markets"),
            ("HTTPS_PROXY", "http://proxy.invalid"),
            ("ALPACA_API_KEY", "never-a-real-value"),
        )
        for key, value in cases:
            with self.subTest(key=key):
                environment = render_environment()
                environment[key] = value
                with self.assertRaises(RenderHostContractError):
                    validate_render_environment(environment)

    def test_process_requires_zero_capabilities_and_exact_groups(self) -> None:
        validate_render_process_status(
            proc_status(),
            effective_uid=10001,
            effective_gid=10001,
            supplementary_groups=(RENDER_SECRET_GROUP_ID,),
        )
        for status, groups in (
            (proc_status().replace("NoNewPrivs:\t1", "NoNewPrivs:\t0"), (10001, 1000)),
            (
                proc_status().replace(
                    "CapInh:\t0000000000000000", "CapInh:\t0000000000000001"
                ),
                (10001, 1000),
            ),
            (
                proc_status().replace(
                    "CapPrm:\t0000000000000000", "CapPrm:\t0000000000000001"
                ),
                (10001, 1000),
            ),
            (
                proc_status().replace(
                    "CapEff:\t0000000000000000", "CapEff:\t0000000000000001"
                ),
                (10001, 1000),
            ),
            (
                proc_status().replace(
                    "CapAmb:\t0000000000000000", "CapAmb:\t0000000000000001"
                ),
                (10001, 1000),
            ),
            (
                proc_status().replace(
                    RENDER_CAPABILITY_BOUNDING_SET, "0000000000000000"
                ),
                (10001, 1000),
            ),
            (
                proc_status().replace(
                    RENDER_CAPABILITY_BOUNDING_SET, "00000000000401cb"
                ),
                (10001, 1000),
            ),
            (proc_status(), (10001,)),
            (proc_status(), (0, 10001, 1000)),
        ):
            with self.subTest(groups=groups, status=status):
                with self.assertRaises(RenderHostContractError):
                    validate_render_process_status(
                        status,
                        effective_uid=10001,
                        effective_gid=10001,
                        supplementary_groups=groups,
                    )
        for gid, groups in ((0, (1000,)), (1000, ())):
            with self.subTest(primary_gid=gid):
                with self.assertRaises(RenderHostContractError):
                    validate_render_process_status(
                        proc_status(gid=gid),
                        effective_uid=10001,
                        effective_gid=gid,
                        supplementary_groups=groups,
                    )

    def test_state_mount_requires_one_exact_read_write_mount(self) -> None:
        mount = "36 25 0:32 / /var/lib/aab4 rw,nosuid,nodev - ext4 /dev/vdb rw"
        disk_root = PurePosixPath(RENDER_DISK_ROOT.as_posix())
        validate_render_state_mount(mount, disk_root)
        for invalid in (
            mount.replace(" rw,nosuid", " ro,nosuid"),
            mount.replace("/var/lib/aab4", "/var/lib/not-aab4"),
            f"{mount}\n{mount}",
        ):
            with self.subTest(mountinfo=invalid):
                with self.assertRaises(RenderHostContractError):
                    validate_render_state_mount(invalid, disk_root)

    def test_new_private_state_child_is_normalized_after_setgid_inheritance(
        self,
    ) -> None:
        state_root = Mock()
        state_root.name = "private"
        state_root.parent = Mock()
        disk = Mock(
            st_mode=stat.S_IFDIR | 0o2775,
            st_uid=0,
            st_gid=RENDER_DISK_GROUP_ID,
            st_dev=7,
            st_ino=11,
        )
        inherited = Mock(
            st_mode=stat.S_IFDIR | 0o2700,
            st_uid=10001,
            st_gid=RENDER_DISK_GROUP_ID,
        )
        secured = Mock(
            st_mode=stat.S_IFDIR | 0o700,
            st_uid=10001,
            st_gid=10001,
        )
        with (
            patch.object(render_host_contract_module, "RENDER_STATE_ROOT", state_root),
            patch.object(
                render_host_contract_module,
                "_require_render_disk_root",
                return_value=disk,
            ),
            patch.object(
                render_host_contract_module.os,
                "geteuid",
                return_value=10001,
                create=True,
            ),
            patch.object(
                render_host_contract_module.os,
                "getegid",
                return_value=10001,
                create=True,
            ),
            patch.object(render_host_contract_module.os, "open", side_effect=(31, 32)),
            patch.object(
                render_host_contract_module.os,
                "fstat",
                side_effect=(disk, inherited, secured),
            ),
            patch.object(render_host_contract_module.os, "mkdir") as mkdir,
            patch.object(
                render_host_contract_module.os, "fchown", create=True
            ) as fchown,
            patch.object(
                render_host_contract_module.os, "fchmod", create=True
            ) as fchmod,
            patch.object(render_host_contract_module.os, "close") as close,
        ):
            prepare_render_state_root(state_root)
        mkdir.assert_called_once_with("private", mode=0o700, dir_fd=31)
        fchown.assert_called_once_with(32, 10001, 10001)
        fchmod.assert_called_once_with(32, 0o700)
        self.assertEqual([call(32), call(31)], close.call_args_list)

    def test_existing_unsafe_private_state_child_fails_without_repair(self) -> None:
        state_root = Mock()
        state_root.name = "private"
        state_root.parent = Mock()
        disk = Mock(
            st_mode=stat.S_IFDIR | 0o2775,
            st_uid=0,
            st_gid=RENDER_DISK_GROUP_ID,
            st_dev=7,
            st_ino=11,
        )
        unsafe = Mock(
            st_mode=stat.S_IFDIR | 0o750,
            st_uid=10001,
            st_gid=10001,
        )
        with (
            patch.object(render_host_contract_module, "RENDER_STATE_ROOT", state_root),
            patch.object(
                render_host_contract_module,
                "_require_render_disk_root",
                return_value=disk,
            ),
            patch.object(
                render_host_contract_module.os,
                "geteuid",
                return_value=10001,
                create=True,
            ),
            patch.object(
                render_host_contract_module.os,
                "getegid",
                return_value=10001,
                create=True,
            ),
            patch.object(render_host_contract_module.os, "open", side_effect=(31, 32)),
            patch.object(
                render_host_contract_module.os, "fstat", side_effect=(disk, unsafe)
            ),
            patch.object(
                render_host_contract_module.os, "mkdir", side_effect=FileExistsError
            ),
            patch.object(
                render_host_contract_module.os, "fchown", create=True
            ) as fchown,
            patch.object(
                render_host_contract_module.os, "fchmod", create=True
            ) as fchmod,
            patch.object(render_host_contract_module.os, "close"),
        ):
            with self.assertRaisesRegex(
                RenderHostContractError, "state root is unsafe"
            ):
                prepare_render_state_root(state_root)
        fchown.assert_not_called()
        fchmod.assert_not_called()

    def test_existing_exact_private_state_child_is_left_unchanged(self) -> None:
        state_root = Mock()
        state_root.name = "private"
        state_root.parent = Mock()
        disk = Mock(
            st_mode=stat.S_IFDIR | 0o2775,
            st_uid=0,
            st_gid=RENDER_DISK_GROUP_ID,
            st_dev=7,
            st_ino=11,
        )
        exact = Mock(
            st_mode=stat.S_IFDIR | 0o700,
            st_uid=10001,
            st_gid=10001,
        )
        with (
            patch.object(render_host_contract_module, "RENDER_STATE_ROOT", state_root),
            patch.object(
                render_host_contract_module,
                "_require_render_disk_root",
                return_value=disk,
            ),
            patch.object(
                render_host_contract_module.os,
                "geteuid",
                return_value=10001,
                create=True,
            ),
            patch.object(
                render_host_contract_module.os,
                "getegid",
                return_value=10001,
                create=True,
            ),
            patch.object(render_host_contract_module.os, "open", side_effect=(31, 32)),
            patch.object(
                render_host_contract_module.os,
                "fstat",
                side_effect=(disk, exact, exact),
            ),
            patch.object(
                render_host_contract_module.os, "mkdir", side_effect=FileExistsError
            ),
            patch.object(
                render_host_contract_module.os, "fchown", create=True
            ) as fchown,
            patch.object(
                render_host_contract_module.os, "fchmod", create=True
            ) as fchmod,
            patch.object(render_host_contract_module.os, "close"),
        ):
            prepare_render_state_root(state_root)
        fchown.assert_not_called()
        fchmod.assert_not_called()

    def test_private_state_final_fd_proof_rejects_type_swap(self) -> None:
        state_root = Mock()
        state_root.name = "private"
        state_root.parent = Mock()
        disk = Mock(
            st_mode=stat.S_IFDIR | 0o2775,
            st_uid=0,
            st_gid=RENDER_DISK_GROUP_ID,
            st_dev=7,
            st_ino=11,
        )
        inherited = Mock(
            st_mode=stat.S_IFDIR | 0o2700,
            st_uid=10001,
            st_gid=RENDER_DISK_GROUP_ID,
        )
        swapped = Mock(st_mode=stat.S_IFLNK | 0o700, st_uid=10001, st_gid=10001)
        with (
            patch.object(render_host_contract_module, "RENDER_STATE_ROOT", state_root),
            patch.object(
                render_host_contract_module,
                "_require_render_disk_root",
                return_value=disk,
            ),
            patch.object(
                render_host_contract_module.os,
                "geteuid",
                return_value=10001,
                create=True,
            ),
            patch.object(
                render_host_contract_module.os,
                "getegid",
                return_value=10001,
                create=True,
            ),
            patch.object(render_host_contract_module.os, "open", side_effect=(31, 32)),
            patch.object(
                render_host_contract_module.os,
                "fstat",
                side_effect=(disk, inherited, swapped),
            ),
            patch.object(render_host_contract_module.os, "mkdir"),
            patch.object(render_host_contract_module.os, "fchown", create=True),
            patch.object(render_host_contract_module.os, "fchmod", create=True),
            patch.object(render_host_contract_module.os, "close"),
        ):
            with self.assertRaisesRegex(
                RenderHostContractError, "ownership or mode differs"
            ):
                prepare_render_state_root(state_root)

    def test_disk_root_requires_exact_platform_metadata(self) -> None:
        disk_root = Mock()
        exact = Mock(
            st_mode=stat.S_IFDIR | 0o2775,
            st_uid=0,
            st_gid=RENDER_DISK_GROUP_ID,
            st_nlink=3,
        )
        with patch.object(render_host_contract_module, "RENDER_DISK_ROOT", disk_root):
            disk_root.lstat.return_value = exact
            self.assertIs(
                exact,
                render_host_contract_module._require_render_disk_root(disk_root),
            )
            for changed in (
                Mock(
                    st_mode=stat.S_IFLNK | 0o777, st_uid=0, st_gid=RENDER_DISK_GROUP_ID
                ),
                Mock(
                    st_mode=stat.S_IFDIR | 0o2775,
                    st_uid=10001,
                    st_gid=RENDER_DISK_GROUP_ID,
                ),
                Mock(st_mode=stat.S_IFDIR | 0o2775, st_uid=0, st_gid=10001),
                Mock(
                    st_mode=stat.S_IFDIR | 0o775, st_uid=0, st_gid=RENDER_DISK_GROUP_ID
                ),
            ):
                with self.subTest(metadata=changed):
                    disk_root.lstat.return_value = changed
                    with self.assertRaises(RenderHostContractError):
                        render_host_contract_module._require_render_disk_root(disk_root)

    def test_atomic_secret_projection_requires_exact_root_owned_chain(self) -> None:
        def metadata(mode: int, uid: int, gid: int, *, nlink: int = 1) -> Mock:
            return Mock(st_mode=mode, st_uid=uid, st_gid=gid, st_nlink=nlink)

        exact: dict[str, object] = {
            "repository_link_metadata": metadata(stat.S_IFLNK | 0o777, 0, 0),
            "repository_link_target": str(
                render_host_contract_module.RENDER_SECRET_PATH
            ),
            "secret_root_metadata": metadata(
                stat.S_IFDIR | 0o3777, 0, RENDER_SECRET_GROUP_ID
            ),
            "secret_link_metadata": metadata(
                stat.S_IFLNK | 0o777, 0, RENDER_SECRET_GROUP_ID
            ),
            "secret_link_target": "..data/paper.env",
            "data_link_metadata": metadata(
                stat.S_IFLNK | 0o777, 0, RENDER_SECRET_GROUP_ID
            ),
            "data_link_target": "..2026_08_26_15_45_55.2975010408",
            "data_directory_metadata": metadata(
                stat.S_IFDIR | 0o2755, 0, RENDER_SECRET_GROUP_ID
            ),
            "target_metadata": metadata(
                stat.S_IFREG | 0o640, 0, RENDER_SECRET_GROUP_ID
            ),
            "resolved_layout_exact": True,
            "readable": True,
        }
        render_host_contract_module._validate_render_secret_projection(**exact)
        deviations = (
            ("repository_link_metadata", metadata(stat.S_IFLNK | 0o777, 10001, 0)),
            ("repository_link_target", "/other/secret.env"),
            ("secret_root_metadata", metadata(stat.S_IFDIR | 0o2777, 0, 1000)),
            ("secret_link_metadata", metadata(stat.S_IFLNK | 0o777, 10001, 1000)),
            ("secret_link_metadata", metadata(stat.S_IFLNK | 0o700, 0, 1000)),
            ("secret_link_metadata", metadata(stat.S_IFREG | 0o777, 0, 1000)),
            ("secret_link_target", "other/paper.env"),
            ("data_link_metadata", metadata(stat.S_IFLNK | 0o777, 10001, 1000)),
            ("data_link_target", "/tmp/escaped"),
            ("data_link_target", "../escaped"),
            ("data_link_target", "nested/generation"),
            ("data_link_target", "nested/.."),
            ("data_directory_metadata", metadata(stat.S_IFDIR | 0o2775, 0, 1000)),
            ("data_directory_metadata", metadata(stat.S_IFLNK | 0o777, 0, 1000)),
            ("data_directory_metadata", metadata(stat.S_IFDIR | 0o2755, 10001, 1000)),
            ("target_metadata", metadata(stat.S_IFREG | 0o660, 0, 1000)),
            ("target_metadata", metadata(stat.S_IFREG | 0o640, 0, 1000, nlink=2)),
            ("resolved_layout_exact", False),
            ("readable", False),
        )
        for field, value in deviations:
            with self.subTest(field=field, value=value):
                changed = dict(exact)
                changed[field] = value
                with self.assertRaises(RenderHostContractError):
                    render_host_contract_module._validate_render_secret_projection(
                        **changed
                    )

    def test_atomic_secret_resolver_requires_direct_generation_file(self) -> None:
        secret_root = PurePosixPath("/etc/secrets")
        data_directory = secret_root / "..2026_08_26_15_45_55.2975010408"
        direct_secret = data_directory / "paper.env"
        self.assertTrue(
            render_host_contract_module._render_secret_layout_exact(
                secret_root, data_directory, direct_secret
            )
        )
        for invalid in (
            secret_root / "other" / "paper.env",
            data_directory / "decoy.env",
        ):
            with self.subTest(resolved_secret=invalid):
                self.assertFalse(
                    render_host_contract_module._render_secret_layout_exact(
                        secret_root, data_directory, invalid
                    )
                )

    def test_root_owned_image_marker_detects_render_when_environment_is_removed(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            marker = Path(temporary) / ".aab4-render-image"
            marker.write_bytes(b"AAB4_RENDER_BACKGROUND_WORKER_IMAGE_V1\n")
            marker.chmod(0o444)
            with (
                patch.object(
                    render_host_contract_module, "RENDER_IMAGE_MARKER", marker
                ),
                patch.dict(os.environ, {}, clear=True),
            ):
                self.assertTrue(
                    render_host_contract_module.is_render_background_worker()
                )

    def test_checkout_marker_cannot_misclassify_systemd_as_render(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            repository_marker = Path(temporary) / ".aab4-render-image"
            repository_marker.write_bytes(b"AAB4_RENDER_BACKGROUND_WORKER_IMAGE_V1\n")
            repository_marker.chmod(0o444)
            external_marker = Path(temporary) / "etc" / "aab4-render-image"
            with (
                patch.object(
                    render_host_contract_module,
                    "RENDER_IMAGE_MARKER",
                    external_marker,
                ),
                patch.dict(os.environ, {}, clear=True),
            ):
                self.assertFalse(
                    render_host_contract_module.is_render_background_worker()
                )


class RenderScheduleTests(unittest.TestCase):
    def test_watchdog_allows_recovered_continuous_session_duration(self) -> None:
        self.assertEqual(
            render_worker_module._PHASE_TIMEOUT_SECONDS["session"],
            render_worker_module._PHASE_TIMEOUT_SECONDS["watchdog"],
        )
        self.assertEqual(
            27_000,
            render_worker_module._PHASE_TIMEOUT_SECONDS["watchdog"],
        )

    def test_chicago_schedule_handles_weekday_sunday_and_dst(self) -> None:
        # Friday 07:50 CDT: premarket only (and watchdog), with the fixed 07:45 slot.
        friday = datetime(2026, 7, 24, 12, 50, tzinfo=UTC)
        due = scheduled_phases_due(friday)
        self.assertEqual("premarket", due[0].phase)
        self.assertEqual(
            datetime(2026, 7, 24, 12, 45, tzinfo=UTC), due[0].scheduled_for_utc
        )
        self.assertEqual("watchdog", due[-1].phase)

        # Sunday 18:35 CST after the November DST change retains the Chicago wall time.
        sunday = datetime(2026, 11, 9, 0, 35, tzinfo=UTC)
        weekly = [
            item for item in scheduled_phases_due(sunday) if item.phase == "weekly"
        ]
        self.assertEqual(
            [datetime(2026, 11, 9, 0, 30, tzinfo=UTC)],
            [item.scheduled_for_utc for item in weekly],
        )
        self.assertEqual("America/Chicago", str(CHICAGO))

    def test_old_session_is_never_replayed(self) -> None:
        # A new Monday must not make Friday's expired session eligible.
        monday = datetime(2026, 7, 27, 23, 0, tzinfo=UTC)
        self.assertNotIn(
            "session", [item.phase for item in scheduled_phases_due(monday)]
        )

    def test_render_nightly_runs_at_seven_pm_chicago(self) -> None:
        before = datetime(2026, 9, 1, 0, 0, tzinfo=UTC) - timedelta(seconds=1)
        at_slot = datetime(2026, 9, 1, 0, 0, tzinfo=UTC)
        self.assertNotIn(
            "nightly",
            [item.phase for item in scheduled_phases_due(before)],
        )
        nightly = [
            item for item in scheduled_phases_due(at_slot) if item.phase == "nightly"
        ]
        self.assertEqual(
            [datetime(2026, 9, 1, 0, 0, tzinfo=UTC)],
            [item.scheduled_for_utc for item in nightly],
        )

    def test_nightly_recovery_window_survives_local_midnight(self) -> None:
        observed = datetime(2026, 8, 28, 5, 1, tzinfo=UTC)
        nightly = [
            item for item in scheduled_phases_due(observed) if item.phase == "nightly"
        ]
        self.assertEqual(
            [datetime(2026, 8, 28, 0, 0, tzinfo=UTC)],
            [item.scheduled_for_utc for item in nightly],
        )

    def test_backfill_has_small_weekday_and_larger_weekend_off_market_slots(
        self,
    ) -> None:
        weekday = datetime(2026, 9, 2, 2, 30, tzinfo=UTC)  # Tue 21:30 CDT
        weekday_items = [
            item for item in scheduled_phases_due(weekday) if item.phase == "backfill"
        ]
        self.assertEqual([weekday], [item.scheduled_for_utc for item in weekday_items])
        self.assertEqual(
            (4, 1_500, "2025-09-01", "2026-09-01"),
            render_worker_module._backfill_bounds(weekday_items[0]),
        )

        weekend = datetime(2026, 9, 5, 15, 0, tzinfo=UTC)  # Sat 10:00 CDT
        weekend_items = [
            item for item in scheduled_phases_due(weekend) if item.phase == "backfill"
        ]
        self.assertEqual([weekend], [item.scheduled_for_utc for item in weekend_items])
        self.assertEqual(
            (16, 5_400, "2025-09-05", "2026-09-05"),
            render_worker_module._backfill_bounds(weekend_items[0]),
        )

    def test_backfill_is_not_due_during_market_hours(self) -> None:
        market_hours = datetime(2026, 9, 1, 16, 0, tzinfo=UTC)  # Tue 11:00 CDT
        self.assertNotIn(
            "backfill",
            [item.phase for item in scheduled_phases_due(market_hours)],
        )

    def test_backfill_command_is_fixed_get_only_and_bounded(self) -> None:
        item = ScheduledPhase("backfill", datetime(2026, 9, 2, 2, 30, tzinfo=UTC))
        command = render_worker_module._phase_arguments(item)
        self.assertEqual(str(render_worker_module._BACKFILL_TOOL), command[3])
        self.assertEqual(
            [
                "--state-root",
                str(RENDER_STATE_ROOT),
                "--start-date",
                "2025-09-01",
                "--end-date",
                "2026-09-01",
                "--symbols",
                "SPY,QQQ,IWM,DIA",
                "--deadline-seconds",
                "300",
                "--pause-seconds",
                "20",
                "--max-runs",
                "4",
                "--wall-deadline-seconds",
                "1500",
                "--env-file",
                str(render_worker_module.RENDER_REPOSITORY_ROOT / ".env"),
            ],
            command[4:],
        )
        rendered = " ".join(command).casefold()
        self.assertNotIn("order", rendered)
        self.assertNotIn("broker", rendered)
        self.assertNotIn("paper-api", rendered)

    def test_backfill_rejects_an_unapproved_schedule_identity(self) -> None:
        with self.assertRaisesRegex(RenderWorkerError, "schedule identity differs"):
            render_worker_module._phase_arguments(
                ScheduledPhase("backfill", datetime(2026, 9, 1, 16, 0, tzinfo=UTC))
            )
        with self.assertRaisesRegex(RenderWorkerError, "schedule identity differs"):
            render_worker_module._backfill_bounds(
                ScheduledPhase("backfill", datetime(2026, 9, 6, 16, 0, tzinfo=UTC))
            )

    def test_backfill_phase_launch_constructs_no_broker(self) -> None:
        item = ScheduledPhase("backfill", datetime(2026, 9, 2, 2, 30, tzinfo=UTC))
        child = Mock(returncode=0)
        child.poll.return_value = 0
        with (
            patch.object(
                render_worker_module.subprocess, "Popen", return_value=child
            ) as popen,
            patch.object(
                broker_module,
                "EndpointGuardedBroker",
                side_effect=AssertionError("broker construction is forbidden"),
            ) as broker,
        ):
            result = PhaseProcess().run(item, threading.Event())
        self.assertEqual(0, result)
        broker.assert_not_called()
        command = popen.call_args.args[0]
        self.assertEqual(str(render_worker_module._BACKFILL_TOOL), command[3])
        self.assertEqual(subprocess.DEVNULL, popen.call_args.kwargs["stdin"])

    def test_backfill_phase_stops_or_times_out_without_leaking_a_child(self) -> None:
        item = ScheduledPhase("backfill", datetime(2026, 9, 2, 2, 30, tzinfo=UTC))
        child = Mock(pid=432, returncode=None)
        child.poll.return_value = None
        stopped = threading.Event()
        stopped.set()
        phase = PhaseProcess()
        with (
            patch.object(render_worker_module.subprocess, "Popen", return_value=child),
            patch.object(phase, "terminate") as terminate,
        ):
            self.assertEqual(143, phase.run(item, stopped))
        terminate.assert_called_once()
        self.assertIsNone(phase.active_phase)

        child = Mock(pid=433, returncode=None)
        child.poll.return_value = None
        phase = PhaseProcess()
        with (
            patch.object(render_worker_module.subprocess, "Popen", return_value=child),
            patch.object(phase, "terminate") as terminate,
            patch.object(
                render_worker_module.time, "monotonic", side_effect=(0, 10_000)
            ),
        ):
            self.assertEqual(124, phase.run(item, threading.Event()))
        terminate.assert_called_once()

    def test_phase_termination_handles_absent_and_forced_process_groups(self) -> None:
        PhaseProcess().terminate()

        phase = PhaseProcess()
        child = Mock(pid=434)
        phase._process = child
        zero_checks = 0

        def kill_group(_pid: int, requested_signal: int) -> None:
            nonlocal zero_checks
            if requested_signal == 0:
                zero_checks += 1
                if zero_checks >= 4:
                    raise ProcessLookupError

        with (
            patch.object(
                render_worker_module.os, "killpg", side_effect=kill_group, create=True
            ),
            patch.object(render_worker_module.signal, "SIGKILL", 9, create=True),
            patch.object(
                render_worker_module.time, "monotonic", side_effect=(0, 21, 22, 38)
            ),
            patch.object(render_worker_module.time, "sleep"),
        ):
            phase.terminate()
        child.wait.assert_called_once_with(timeout=1)

    def test_worker_process_and_ledger_fail_closed_without_external_authority(
        self,
    ) -> None:
        phase = PhaseProcess()
        phase._process = Mock(pid=435)
        with patch.object(
            render_worker_module.os,
            "killpg",
            side_effect=ProcessLookupError,
            create=True,
        ):
            phase.terminate()

        item = ScheduledPhase("backfill", datetime(2026, 9, 2, 2, 30, tzinfo=UTC))
        with tempfile.TemporaryDirectory() as temporary:
            ledger = ScheduleLedger(Path(temporary) / "schedule.sqlite3")
            with self.assertRaisesRegex(ValueError, "allowlisted"):
                ledger.finish(item, status="unknown", now=item.scheduled_for_utc)
            with self.assertRaisesRegex(RenderWorkerError, "claim was lost"):
                ledger.finish(item, status="completed", now=item.scheduled_for_utc)
            del ledger
            gc.collect()

        arbiter = PhaseArbiter()
        ledger = Mock()
        ledger.claim.return_value = False
        process = Mock()
        self.assertFalse(
            render_worker_module._run_serialized_phase(
                item,
                process,
                ledger=ledger,
                stop=threading.Event(),
                arbiter=arbiter,
            )
        )
        process.run.assert_not_called()
        with redirect_stdout(io.StringIO()) as output:
            render_worker_module._emit("AAB4_OFFLINE_TEST", orders_submitted=0)
        self.assertIn("child_output", output.getvalue())

    def test_ledger_is_idempotent_and_has_bounded_retries(self) -> None:
        item = ScheduledPhase("watchdog", datetime(2026, 7, 24, 12, 45, tzinfo=UTC))
        now = item.scheduled_for_utc + timedelta(seconds=1)
        with tempfile.TemporaryDirectory() as temporary:
            ledger = ScheduleLedger(Path(temporary) / "schedule.sqlite3")
            self.assertTrue(ledger.claim(item, now=now))
            ledger.finish(item, status="completed", now=now)
            self.assertFalse(ledger.claim(item, now=now))

            retry = ScheduledPhase("premarket", item.scheduled_for_utc)
            for attempt in range(3):
                self.assertTrue(
                    ledger.claim(retry, now=now + timedelta(seconds=attempt))
                )
                ledger.finish(retry, status="failed", now=now)
            self.assertFalse(ledger.claim(retry, now=now))
            # sqlite's connection finalization can otherwise lag on Windows.
            del ledger
            gc.collect()

    def test_ledger_releases_only_interrupted_runtime_claims(self) -> None:
        item = ScheduledPhase("nightly", datetime(2026, 8, 27, 23, 0, tzinfo=UTC))
        now = item.scheduled_for_utc + timedelta(hours=1)
        with tempfile.TemporaryDirectory() as temporary:
            ledger = ScheduleLedger(Path(temporary) / "schedule.sqlite3")
            self.assertTrue(ledger.claim(item, now=now))
            with self.assertRaisesRegex(ValueError, "exclusive runtime ownership"):
                ledger.recover_interrupted_claims(
                    exclusive_runtime_claimed=False,
                    now=now,
                )

            recovered = ledger.recover_interrupted_claims(
                exclusive_runtime_claimed=True,
                now=now,
            )
            self.assertEqual(1, recovered["phase_claims_recovered"])
            self.assertEqual(
                0,
                ledger.recover_interrupted_claims(
                    exclusive_runtime_claimed=True,
                    now=now,
                )["phase_claims_recovered"],
            )
            self.assertTrue(ledger.claim(item, now=now))
            ledger.finish(item, status="interrupted", now=now)
            self.assertEqual(
                0,
                ledger.recover_interrupted_claims(
                    exclusive_runtime_claimed=True,
                    now=now,
                )["phase_claims_recovered"],
            )
            self.assertTrue(ledger.claim(item, now=now))
            ledger.finish(item, status="completed", now=now)
            self.assertFalse(ledger.claim(item, now=now))
            del ledger
            gc.collect()

    def test_ledger_migrates_a_legacy_graceful_interruption_once(self) -> None:
        item = ScheduledPhase("nightly", datetime(2026, 8, 27, 23, 0, tzinfo=UTC))
        now = item.scheduled_for_utc + timedelta(hours=1)
        with tempfile.TemporaryDirectory() as temporary:
            database = Path(temporary) / "schedule.sqlite3"
            ledger = ScheduleLedger(database)
            self.assertTrue(ledger.claim(item, now=now))
            connection = sqlite3.connect(database)
            try:
                connection.execute(
                    "UPDATE render_schedule_v1 SET status='interrupted', attempts=3"
                )
                connection.commit()
            finally:
                connection.close()

            recovered = ledger.recover_interrupted_claims(
                exclusive_runtime_claimed=True,
                now=now,
            )
            self.assertEqual(1, recovered["phase_claims_recovered"])
            self.assertEqual(
                0,
                ledger.recover_interrupted_claims(
                    exclusive_runtime_claimed=True,
                    now=now,
                )["phase_claims_recovered"],
            )
            self.assertTrue(ledger.claim(item, now=now))
            ledger.finish(item, status="completed", now=now)
            self.assertFalse(ledger.claim(item, now=now))
            del ledger
            gc.collect()

    def test_ledger_releases_only_the_owner_authorized_failed_nightly_slot(
        self,
    ) -> None:
        repaired = ScheduledPhase("nightly", datetime(2026, 8, 27, 23, 0, tzinfo=UTC))
        untouched = ScheduledPhase("nightly", datetime(2026, 8, 26, 23, 0, tzinfo=UTC))
        now = repaired.scheduled_for_utc + timedelta(hours=5)
        with tempfile.TemporaryDirectory() as temporary:
            ledger = ScheduleLedger(Path(temporary) / "schedule.sqlite3")
            for item in (repaired, untouched):
                for attempt in range(3):
                    self.assertTrue(
                        ledger.claim(item, now=now + timedelta(seconds=attempt))
                    )
                    ledger.finish(item, status="failed", now=now)
                self.assertFalse(ledger.claim(item, now=now))

            recovery = ledger.recover_interrupted_claims(
                exclusive_runtime_claimed=True,
                now=now,
            )
            self.assertEqual(0, recovery["phase_claims_recovered"])
            self.assertEqual(1, recovery["repair_retries_released"])
            self.assertEqual(
                0,
                ledger.recover_interrupted_claims(
                    exclusive_runtime_claimed=True,
                    now=now,
                )["repair_retries_released"],
            )
            self.assertTrue(ledger.claim(repaired, now=now))
            ledger.finish(repaired, status="completed", now=now)
            self.assertFalse(ledger.claim(repaired, now=now))
            self.assertFalse(ledger.claim(untouched, now=now))
            del ledger
            gc.collect()

    def test_phase_termination_waits_for_the_entire_process_group(self) -> None:
        phase = PhaseProcess()
        process = Mock(pid=321, returncode=143)
        process.poll.return_value = None
        phase._process = process
        zero_checks = 0

        def kill_group(_pid: int, requested_signal: int) -> None:
            nonlocal zero_checks
            if requested_signal == 0:
                zero_checks += 1
                if zero_checks > 1:
                    raise ProcessLookupError

        with (
            patch.object(
                render_worker_module.os,
                "killpg",
                side_effect=kill_group,
                create=True,
            ) as killpg,
            patch.object(render_worker_module.time, "sleep"),
        ):
            phase.terminate()
        process.wait.assert_called_once_with(timeout=1)
        self.assertGreaterEqual(zero_checks, 2)
        self.assertIn(
            signal.SIGTERM,
            [call.args[1] for call in killpg.call_args_list],
        )

    def test_phase_arbiter_serializes_session_and_watchdog_launches(self) -> None:
        arbiter = PhaseArbiter()

        self.assertTrue(arbiter.try_acquire())
        self.assertFalse(arbiter.try_acquire())
        arbiter.release()

        self.assertTrue(arbiter.try_acquire())
        arbiter.release()

    def test_busy_phase_arbiter_stands_down_before_claim_or_launch(self) -> None:
        arbiter = PhaseArbiter()
        ledger = Mock()
        process = Mock()
        stop = threading.Event()
        item = ScheduledPhase("watchdog", datetime(2026, 8, 26, 17, 40, tzinfo=UTC))

        self.assertTrue(arbiter.try_acquire())
        self.assertFalse(
            render_worker_module._run_serialized_phase(
                item,
                process,
                ledger=ledger,
                stop=stop,
                arbiter=arbiter,
            )
        )
        ledger.claim.assert_not_called()
        process.run.assert_not_called()
        arbiter.release()

    def test_backfill_uses_same_arbiter_and_failure_cannot_stop_worker(self) -> None:
        arbiter = PhaseArbiter()
        ledger = Mock()
        ledger.claim.return_value = True
        process = Mock()
        process.run.return_value = 1
        stop = threading.Event()
        item = ScheduledPhase("backfill", datetime(2026, 9, 2, 2, 30, tzinfo=UTC))

        with patch.object(render_worker_module, "_emit") as emit:
            self.assertTrue(
                render_worker_module._run_serialized_phase(
                    item,
                    process,
                    ledger=ledger,
                    stop=stop,
                    arbiter=arbiter,
                )
            )
        ledger.finish.assert_called_once()
        self.assertEqual("failed", ledger.finish.call_args.kwargs["status"])
        self.assertEqual(
            "HISTORICAL_RECONSTRUCTION_ONLY",
            emit.call_args_list[0].kwargs["classification"],
        )
        self.assertEqual("GET_ONLY", emit.call_args_list[1].kwargs["provider_access"])
        self.assertEqual(0, emit.call_args_list[1].kwargs["orders_submitted"])
        self.assertTrue(arbiter.try_acquire())
        arbiter.release()

    def test_launched_phase_exit_three_remains_fatal(self) -> None:
        arbiter = PhaseArbiter()
        ledger = Mock()
        ledger.claim.return_value = True
        process = Mock()
        process.run.return_value = 3
        stop = threading.Event()
        item = ScheduledPhase("session", datetime(2026, 8, 26, 13, 31, tzinfo=UTC))

        with (
            patch.object(render_worker_module, "_emit") as emit,
            self.assertRaisesRegex(RenderWorkerError, "session phase failed safely"),
        ):
            render_worker_module._run_serialized_phase(
                item,
                process,
                ledger=ledger,
                stop=stop,
                arbiter=arbiter,
            )
        ledger.finish.assert_called_once()
        self.assertEqual("failed", ledger.finish.call_args.kwargs["status"])
        self.assertEqual(
            ["AAB4_RENDER_PHASE_STARTED", "AAB4_RENDER_PHASE_COMPLETED"],
            [event.args[0] for event in emit.call_args_list],
        )
        self.assertEqual("session", emit.call_args_list[0].kwargs["phase"])
        self.assertEqual("RUNNING", emit.call_args_list[0].kwargs["status"])
        self.assertEqual(
            {
                "phase": "session",
                "exit_code": 3,
                "status": "FAILED",
            },
            emit.call_args_list[1].kwargs,
        )
        self.assertTrue(arbiter.try_acquire())
        arbiter.release()

    def test_due_phase_runner_prioritizes_nightly_before_watchdog(self) -> None:
        scheduled_process = Mock()
        watchdog_process = Mock()
        ledger = Mock()
        stop = threading.Event()
        arbiter = PhaseArbiter()

        with patch.object(render_worker_module, "_run_serialized_phase") as run:
            render_worker_module._run_due_phases(
                now=datetime(2026, 8, 28, 0, 42, tzinfo=UTC),
                scheduled_process=scheduled_process,
                watchdog_process=watchdog_process,
                ledger=ledger,
                stop=stop,
                arbiter=arbiter,
            )

        self.assertEqual(
            ["nightly", "watchdog"],
            [invocation.args[0].phase for invocation in run.call_args_list],
        )
        self.assertIs(scheduled_process, run.call_args_list[0].args[1])
        self.assertIs(watchdog_process, run.call_args_list[1].args[1])

    def test_due_phase_runner_serializes_nightly_backfill_and_watchdog(self) -> None:
        scheduled_process = Mock()
        watchdog_process = Mock()
        ledger = Mock()
        stop = threading.Event()
        arbiter = PhaseArbiter()

        with patch.object(render_worker_module, "_run_serialized_phase") as run:
            render_worker_module._run_due_phases(
                now=datetime(2026, 9, 2, 2, 30, tzinfo=UTC),
                scheduled_process=scheduled_process,
                watchdog_process=watchdog_process,
                ledger=ledger,
                stop=stop,
                arbiter=arbiter,
            )

        phases = [invocation.args[0].phase for invocation in run.call_args_list]
        self.assertEqual(["nightly", "backfill", "watchdog"], phases)
        self.assertIs(scheduled_process, run.call_args_list[0].args[1])
        self.assertIs(scheduled_process, run.call_args_list[1].args[1])
        self.assertIs(watchdog_process, run.call_args_list[2].args[1])


class RenderPackageTests(unittest.TestCase):
    @staticmethod
    def _no_exposure_artifacts(
        root: Path,
        *,
        interrupted_receipt_sha256: str,
    ) -> tuple[str, str]:
        evidence = ImmutableSessionEvidence(root / "autonomy" / "session_evidence")
        proof_sha256 = evidence.append(
            "render_shutdown_no_exposure",
            {
                "interrupted_receipt_sha256": interrupted_receipt_sha256,
                "controller_state": "NO_NEW_ENTRIES",
                "controller_revision": 7,
                "controller_reason_code": "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
                "run_id": "autocanary_test",
                "session_date": "2026-08-28",
                "session_revision": 4,
                "session_receipt_sha256": "d" * 64,
                "session_state": "BLOCKED_SAFE",
                "session_terminal_reason": "SESSION_CONTROLLER_AUTHORITY_REVOKED",
                "all_candidate_and_risk_fields_absent": True,
                "exact_run_intents": 0,
                "exact_run_owned_positions": 0,
                "core_freeze_reason": None,
                "writer_lease_present": False,
                "account_identity_fingerprint": "e" * 64,
                "flat_observation_state_sha256": "f" * 64,
                "flat_observed_at_utc": datetime(2026, 8, 28, 20, 0, tzinfo=UTC),
                "broker_positions": 0,
                "open_orders": 0,
                "unresolved_intents": 0,
                "order_intents_created": 0,
                "client_order_ids_created": 0,
                "orders_submitted": 0,
                "orders_canceled": 0,
                "orders_replaced": 0,
                "position_mutations": 0,
                "paper_host": "https://paper-api.alpaca.markets",
                "broker_write_authority": "NONE",
                "live_money_authority": "STRUCTURALLY_FORBIDDEN",
            },
        )
        trusted = TrustedPhaseResult(
            phase="watchdog",
            status="NO_EXECUTION_RECONCILIATION_PROVEN",
            reason_code="RENDER_SHUTDOWN_NO_EXPOSURE_PROVEN",
            observed_at_utc=datetime(2026, 8, 28, 20, 0, tzinfo=UTC),
            source_state=AutonomyState.NO_NEW_ENTRIES,
            workflow="get-only-render-shutdown-no-exposure-recovery",
            credentials_read=True,
            broker_clients_created=1,
            orders_submitted=0,
            shutdown_no_exposure_proven=True,
            shutdown_no_exposure_proof_sha256=proof_sha256,
            interrupted_shutdown_receipt_sha256=interrupted_receipt_sha256,
        ).receipt
        PhaseWorkStore(root / "autonomy" / "phase_work.sqlite3").append_receipt(trusted)
        with closing(
            sqlite3.connect(root / "autonomy" / "autonomy.sqlite3")
        ) as connection:
            connection.execute(
                "CREATE TABLE autonomy_state_v1 (singleton INTEGER PRIMARY KEY,"
                "state TEXT,revision INTEGER,last_reason_code TEXT)"
            )
            connection.execute(
                "INSERT INTO autonomy_state_v1 VALUES(1,?,?,?)",
                (
                    "NO_NEW_ENTRIES",
                    7,
                    "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED",
                ),
            )
            connection.commit()
        with closing(
            sqlite3.connect(root / "autonomy" / "session_engine.sqlite3")
        ) as connection:
            connection.execute(
                "CREATE TABLE autonomous_sessions_v1 ("
                "run_id TEXT,session_date TEXT,revision INTEGER,state TEXT,"
                "terminal_reason TEXT,receipt_sha256 TEXT,selected_symbol TEXT,"
                "selected_signal_event_id TEXT,selected_signal_created_at_utc TEXT,"
                "locked_symbols_json TEXT,last_candidate_lock_sha256 TEXT,"
                "last_candidate_release_sha256 TEXT,risk_snapshot_sha256 TEXT,"
                "risk_request_sha256 TEXT,risk_decision_sha256 TEXT,"
                "source_candidate_sha256 TEXT,candidate_proof_sha256 TEXT,"
                "approved_quantity TEXT)"
            )
            connection.execute(
                "INSERT INTO autonomous_sessions_v1 VALUES(?,?,?,?,?,?,NULL,NULL,"
                "NULL,'[]',NULL,NULL,NULL,NULL,NULL,NULL,NULL,NULL)",
                (
                    "autocanary_test",
                    "2026-08-28",
                    4,
                    "BLOCKED_SAFE",
                    "SESSION_CONTROLLER_AUTHORITY_REVOKED",
                    "d" * 64,
                ),
            )
            connection.commit()
        return str(trusted["receipt_sha256"]), proof_sha256

    def test_blueprint_is_a_single_private_fixed_worker(self) -> None:
        blueprint = (ROOT / "render.yaml").read_text(encoding="utf-8")
        self.assertIn("type: worker", blueprint)
        self.assertNotIn("type: web", blueprint)
        self.assertIn("name: alpaca-paper-worker", blueprint)
        self.assertIn("plan: 1c-2g", blueprint)
        self.assertIn("autoDeployTrigger: off", blueprint)
        self.assertIn("numInstances: 1", blueprint)
        self.assertIn("key: AAB4_RENDER_CUTOVER_EPOCH", blueprint)
        self.assertIn("key: AAB4_SITES_SIGNING_KEY", blueprint)
        self.assertIn("sync: false", blueprint)
        self.assertIn("mountPath: /var/lib/aab4", blueprint)
        self.assertIn("sizeGB: 1", blueprint)
        self.assertIn(
            "dockerCommand: python -I -B /opt/aab4/ops/render_worker/isolated_launcher.py",
            blueprint,
        )
        self.assertNotIn("ALPACA_API_KEY", blueprint)
        self.assertNotIn("api.alpaca.markets", blueprint)

    def test_blueprint_operator_cron_is_diskless_and_credential_isolated(self) -> None:
        blueprint = (ROOT / "render.yaml").read_text(encoding="utf-8")
        marker = "  - type: cron\n    name: alpaca-cloud-operator\n"
        self.assertIn(marker, blueprint)
        operator = marker + blueprint.split(marker, 1)[1]
        self.assertIn('schedule: "*/10 0-7 * * *"', operator)
        self.assertIn(
            "buildCommand: python -m pip install --require-hashes "
            "--only-binary=:all: -r requirements-cloud-operator.lock",
            operator,
        )
        self.assertIn(
            "startCommand: python -I -B ops/cloud_operator/run_once.py",
            operator,
        )
        self.assertIn("key: OPENAI_API_KEY", operator)
        self.assertIn("key: AAB4_OPERATOR_RELAY_TOKEN", operator)
        self.assertIn("key: AAB4_OPERATOR_SIGNING_KEY", operator)
        self.assertIn("key: AAB4_SITES_BYPASS_TOKEN", operator)
        self.assertIn("value: 3.12.11", operator)
        self.assertNotIn("disk:", operator)
        self.assertNotIn("AAB4_SITES_RELAY_TOKEN", operator)
        self.assertNotIn("AAB4_RENDER_CUTOVER_EPOCH", operator)
        self.assertNotIn("APCA_API", operator)
        self.assertNotIn("GITHUB_TOKEN", operator)
        self.assertNotIn("RENDER_API", operator)

    def test_worker_never_synthesizes_owner_bootstrap(self) -> None:
        worker = (ROOT / "alpaca_bot/render_worker.py").read_text(encoding="utf-8")
        launcher = (ROOT / "ops/render_worker/isolated_launcher.py").read_text(
            encoding="utf-8"
        )
        self.assertNotIn("_bootstrap(processes", worker)
        self.assertIn("AAB4_RENDER_OWNER_BOOTSTRAP_REQUIRED", worker)
        self.assertIn("--authorize-bootstrap", launcher)
        self.assertIn("--acknowledgement", launcher)
        self.assertIn("--enroll-paper-account", launcher)
        self.assertIn("--confirmation", launcher)
        self.assertIn("bootstrap requires an explicit owner command", launcher)
        self.assertIn("nested_render_child_active", launcher)
        self.assertIn("write_render_shutdown_receipt", launcher)
        self.assertEqual("/var/lib/aab4/private", RENDER_STATE_ROOT.as_posix())
        self.assertIn('_STATE = Path("/var/lib/aab4/private")', launcher)
        self.assertIn("prepare_render_state_root(_STATE)", launcher)
        run_worker_source = worker[worker.index("def run_worker()") :]
        self.assertLess(
            run_worker_source.index("require_bootstrap_approval()"),
            run_worker_source.index("recover_interrupted_jobs"),
        )
        self.assertLess(
            run_worker_source.index("recover_interrupted_jobs"),
            run_worker_source.index('"AAB4_RENDER_WORKER_READY"'),
        )

    def test_launcher_preparation_failure_precedes_probe_contract_and_secret(
        self,
    ) -> None:
        with (
            patch.object(render_launcher_module, "_preimport_boundary"),
            patch.object(
                render_host_contract_module,
                "prepare_render_state_root",
                side_effect=RenderHostContractError("simulated unsafe disk"),
            ) as prepare,
            patch.object(
                render_host_contract_module, "require_render_runtime_contract"
            ) as contract,
            patch.object(
                render_host_contract_module, "require_render_paper_secret_contents"
            ) as secret,
            patch.object(
                render_launcher_module.sys,
                "argv",
                ["isolated_launcher.py", "--probe"],
            ),
        ):
            with self.assertRaisesRegex(RenderHostContractError, "unsafe disk"):
                render_launcher_module.main()
        prepare.assert_called_once_with(render_launcher_module._STATE)
        contract.assert_not_called()
        secret.assert_not_called()

    def test_launcher_phase_child_verifies_without_preparing_state(self) -> None:
        with (
            patch.object(render_launcher_module, "_preimport_boundary"),
            patch.object(
                render_host_contract_module, "prepare_render_state_root"
            ) as prepare,
            patch.object(
                render_host_contract_module, "require_render_runtime_contract"
            ) as contract,
            patch.object(
                render_host_contract_module, "require_render_paper_secret_contents"
            ) as secret,
            patch.object(
                render_worker_module, "require_bootstrap_approval"
            ) as approval,
            patch.object(
                autonomy_service_module, "main", return_value=0
            ) as autonomy_main,
            patch(
                "alpaca_bot.render_shutdown.render_shutdown_requested",
                return_value=False,
            ),
            patch.object(render_launcher_module.signal, "signal"),
            patch.object(
                render_launcher_module.sys,
                "argv",
                [
                    "isolated_launcher.py",
                    "--phase",
                    "watchdog",
                    "--scheduled-for-utc",
                    "2026-08-26T14:00:00+00:00",
                ],
            ),
        ):
            self.assertEqual(0, render_launcher_module.main())
        prepare.assert_not_called()
        contract.assert_called_once_with(render_launcher_module._STATE)
        secret.assert_called_once_with()
        approval.assert_called_once_with()
        autonomy_main.assert_called_once()

    def test_state_preparation_failure_precedes_contract_or_secret_access(self) -> None:
        with (
            patch.object(
                render_worker_module,
                "prepare_render_state_root",
                side_effect=RenderHostContractError("simulated disk mismatch"),
            ) as prepare,
            patch.object(
                render_worker_module, "require_render_runtime_contract"
            ) as contract,
            patch.object(
                render_worker_module, "require_render_paper_secret_contents"
            ) as secret,
        ):
            with self.assertRaisesRegex(RenderHostContractError, "disk mismatch"):
                render_worker_module.run_worker()
        prepare.assert_called_once_with()
        contract.assert_not_called()
        secret.assert_not_called()

    def test_worker_starts_only_local_paper_components_and_closes_them_after_one_cycle(
        self,
    ) -> None:
        proof = {"platform": "Render"}
        ledger = Mock()
        ledger.recover_interrupted_claims.return_value = {
            "phase_claims_recovered": 0,
            "repair_retries_released": 0,
            "repair_reason_code": "OWNER_AUTHORIZED_STALE_STATE_REPAIR_RETRY",
        }
        scheduler = Mock()
        scheduler.recover_interrupted_jobs.return_value = {
            "jobs_recovered": 0,
            "leases_cleared": 0,
            "status": "NO_RECOVERY_REQUIRED",
            "reason_code": "NO_INTERRUPTED_JOBS",
        }
        scheduled_process = Mock()
        watchdog_process = Mock()
        dashboard = Mock()
        relay = Mock()
        dashboard.stop.side_effect = RuntimeError("dashboard stop only")
        relay.stop.side_effect = RuntimeError("relay stop only")
        stop = threading.Event()
        fcntl = SimpleNamespace(LOCK_EX=1, LOCK_NB=2, flock=Mock())

        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            with (
                patch.dict(
                    os.environ,
                    {
                        "AAB4_SITES_RELAY_TOKEN": "A" * 64,
                        "AAB4_SITES_BYPASS_TOKEN": "B" * 64,
                        "AAB4_SITES_SIGNING_KEY": "C" * 64,
                    },
                    clear=True,
                ),
                patch.dict(sys.modules, {"fcntl": fcntl}),
                patch.object(render_worker_module, "RENDER_STATE_ROOT", state_root),
                patch.object(render_worker_module, "prepare_render_state_root"),
                patch.object(
                    render_worker_module,
                    "require_render_runtime_contract",
                    return_value=proof,
                ),
                patch.object(
                    render_worker_module, "require_render_paper_secret_contents"
                ),
                patch.object(render_worker_module, "require_bootstrap_approval"),
                patch.object(
                    render_worker_module, "ScheduleLedger", return_value=ledger
                ),
                patch.object(
                    render_worker_module,
                    "PhaseProcess",
                    side_effect=(scheduled_process, watchdog_process),
                ),
                patch.object(
                    render_worker_module.threading, "Event", return_value=stop
                ),
                patch.object(render_worker_module.signal, "signal"),
                patch.object(render_worker_module, "_emit") as emit,
                patch.object(
                    render_worker_module,
                    "_run_due_phases",
                    side_effect=lambda **_kwargs: stop.set(),
                ) as due_phases,
                patch("alpaca_bot.scheduler.LocalScheduler", return_value=scheduler),
                patch(
                    "alpaca_bot.render_dashboard.RenderDashboardSupervisor",
                    return_value=dashboard,
                ),
                patch(
                    "alpaca_bot.sites_relay.SitesRelaySupervisor",
                    return_value=relay,
                ) as relay_factory,
            ):
                self.assertEqual(0, render_worker_module.run_worker())

        fcntl.flock.assert_called_once()
        due_phases.assert_called_once()
        scheduled_process.terminate.assert_called_once()
        watchdog_process.terminate.assert_called_once()
        dashboard.start.assert_called_once()
        dashboard.stop.assert_called_once()
        relay.start.assert_called_once()
        relay.stop.assert_called_once()
        self.assertEqual("C" * 64, relay_factory.call_args.kwargs["signing_key"])
        self.assertEqual("AAB4_RENDER_WORKER_READY", emit.call_args_list[0].args[0])
        self.assertEqual("AAB4_RENDER_WORKER_STOPPED", emit.call_args_list[-1].args[0])
        degraded = [call.args[0] for call in emit.call_args_list]
        self.assertIn("AAB4_RENDER_DASHBOARD_DEGRADED", degraded)
        self.assertIn("AAB4_SITES_RELAY_DEGRADED", degraded)
        self.assertNotIn("AAB4_SITES_RELAY_TOKEN", os.environ)
        self.assertNotIn("AAB4_SITES_BYPASS_TOKEN", os.environ)
        self.assertNotIn("AAB4_SITES_SIGNING_KEY", os.environ)

    def test_worker_isolates_optional_view_failures_from_paper_worker_shutdown(
        self,
    ) -> None:
        proof = {"platform": "Render"}
        ledger = Mock()
        ledger.recover_interrupted_claims.return_value = {
            "phase_claims_recovered": 1,
            "repair_retries_released": 0,
            "repair_reason_code": "OWNER_AUTHORIZED_STALE_STATE_REPAIR_RETRY",
        }
        scheduler = Mock()
        scheduler.recover_interrupted_jobs.return_value = {
            "jobs_recovered": 1,
            "leases_cleared": 1,
            "status": "INTERRUPTED_JOBS_RECOVERED",
            "reason_code": "RUNTIME_RESTART",
        }
        scheduled_process = Mock()
        watchdog_process = Mock()
        stop = threading.Event()
        fcntl = SimpleNamespace(LOCK_EX=1, LOCK_NB=2, flock=Mock())

        with tempfile.TemporaryDirectory() as temporary:
            with (
                patch.dict(sys.modules, {"fcntl": fcntl}),
                patch.object(
                    render_worker_module, "RENDER_STATE_ROOT", Path(temporary)
                ),
                patch.object(render_worker_module, "prepare_render_state_root"),
                patch.object(
                    render_worker_module,
                    "require_render_runtime_contract",
                    return_value=proof,
                ),
                patch.object(
                    render_worker_module, "require_render_paper_secret_contents"
                ),
                patch.object(render_worker_module, "require_bootstrap_approval"),
                patch.object(
                    render_worker_module, "ScheduleLedger", return_value=ledger
                ),
                patch.object(
                    render_worker_module,
                    "PhaseProcess",
                    side_effect=(scheduled_process, watchdog_process),
                ),
                patch.object(
                    render_worker_module.threading, "Event", return_value=stop
                ),
                patch.object(render_worker_module.signal, "signal"),
                patch.object(render_worker_module, "_emit") as emit,
                patch.object(
                    render_worker_module,
                    "_run_due_phases",
                    side_effect=lambda **_kwargs: stop.set(),
                ),
                patch("alpaca_bot.scheduler.LocalScheduler", return_value=scheduler),
                patch(
                    "alpaca_bot.render_dashboard.RenderDashboardSupervisor",
                    side_effect=RuntimeError("dashboard only"),
                ),
                patch(
                    "alpaca_bot.sites_relay.SitesRelaySupervisor",
                    side_effect=RuntimeError("relay only"),
                ),
            ):
                self.assertEqual(0, render_worker_module.run_worker())

        degraded = [call.args[0] for call in emit.call_args_list]
        self.assertIn("AAB4_RENDER_INTERRUPTED_JOBS_RECOVERED", degraded)
        self.assertIn("AAB4_RENDER_DASHBOARD_DEGRADED", degraded)
        self.assertIn("AAB4_SITES_RELAY_DEGRADED", degraded)
        scheduled_process.terminate.assert_called_once()
        watchdog_process.terminate.assert_called_once()

    def test_worker_waits_safely_for_owner_bootstrap_then_stops_on_signal(self) -> None:
        stop = threading.Event()
        fcntl = SimpleNamespace(LOCK_EX=1, LOCK_NB=2, flock=Mock())

        def missing_approval() -> None:
            stop.set()
            raise RenderWorkerError("approval absent")

        with tempfile.TemporaryDirectory() as temporary:
            with (
                patch.dict(sys.modules, {"fcntl": fcntl}),
                patch.object(
                    render_worker_module, "RENDER_STATE_ROOT", Path(temporary)
                ),
                patch.object(render_worker_module, "prepare_render_state_root"),
                patch.object(
                    render_worker_module,
                    "require_render_runtime_contract",
                    return_value={},
                ),
                patch.object(
                    render_worker_module, "require_render_paper_secret_contents"
                ),
                patch.object(
                    render_worker_module,
                    "require_bootstrap_approval",
                    side_effect=missing_approval,
                ),
                patch.object(
                    render_worker_module, "ScheduleLedger", return_value=Mock()
                ),
                patch.object(
                    render_worker_module.threading, "Event", return_value=stop
                ),
                patch.object(render_worker_module.signal, "signal"),
                patch.object(render_worker_module, "_emit") as emit,
            ):
                self.assertEqual(0, render_worker_module.run_worker())

        self.assertEqual(
            ["AAB4_RENDER_OWNER_BOOTSTRAP_REQUIRED", "AAB4_RENDER_WORKER_STOPPED"],
            [call.args[0] for call in emit.call_args_list],
        )

    def test_worker_rejects_competing_persistent_disk_owner_before_loading_secrets(
        self,
    ) -> None:
        fcntl = SimpleNamespace(
            LOCK_EX=1, LOCK_NB=2, flock=Mock(side_effect=OSError("busy"))
        )
        with tempfile.TemporaryDirectory() as temporary:
            with (
                patch.dict(sys.modules, {"fcntl": fcntl}),
                patch.object(
                    render_worker_module, "RENDER_STATE_ROOT", Path(temporary)
                ),
                patch.object(render_worker_module, "prepare_render_state_root"),
                patch.object(
                    render_worker_module, "require_render_runtime_contract"
                ) as contract,
                patch.object(
                    render_worker_module, "require_render_paper_secret_contents"
                ) as secret,
            ):
                with self.assertRaisesRegex(RenderWorkerError, "persistent disk"):
                    render_worker_module.run_worker()
        contract.assert_not_called()
        secret.assert_not_called()

    def test_worker_main_reports_a_blocked_safe_result(self) -> None:
        with (
            patch.object(
                render_worker_module, "run_worker", side_effect=RuntimeError("offline")
            ),
            patch.object(render_worker_module, "_emit") as emit,
        ):
            self.assertEqual(2, render_worker_module.main())
        self.assertEqual("AAB4_RENDER_WORKER_BLOCKED", emit.call_args.args[0])
        self.assertEqual("RuntimeError", emit.call_args.kwargs["error_type"])

    def test_read_only_enrollment_is_explicit_and_precedes_bootstrap(self) -> None:
        binding = Mock(account_hash="a" * 64, safe_suffix="1234")
        with (
            patch.object(render_worker_module, "require_render_runtime_contract"),
            patch.object(render_worker_module, "require_render_paper_secret_contents"),
            patch.object(render_worker_module, "_DISK_IDENTITY") as disk,
            patch.object(render_worker_module, "_BOOTSTRAP_APPROVAL") as approval,
            patch("alpaca_bot.cli._command_enroll", return_value=0) as command,
            patch.object(
                render_worker_module,
                "_require_dedicated_account_binding",
                return_value=binding,
            ),
        ):
            disk.exists.return_value = False
            approval.exists.return_value = False
            payload = enroll_paper_account(RENDER_ENROLLMENT_CONFIRMATION)
        command.assert_called_once()
        self.assertEqual("RENDER_PAPER_ACCOUNT_ENROLLED_READ_ONLY", payload["status"])
        self.assertEqual(0, payload["orders_submitted"])

    def test_read_only_enrollment_rejects_implicit_or_post_bootstrap_use(self) -> None:
        with self.assertRaises(RenderWorkerError):
            enroll_paper_account("not-the-exact-owner-confirmation")
        with (
            patch.object(render_worker_module, "require_render_runtime_contract"),
            patch.object(render_worker_module, "require_render_paper_secret_contents"),
            patch.object(render_worker_module, "_DISK_IDENTITY") as disk,
            patch.object(render_worker_module, "_BOOTSTRAP_APPROVAL") as approval,
        ):
            disk.exists.return_value = True
            approval.exists.return_value = False
            with self.assertRaises(RenderWorkerError):
                enroll_paper_account(RENDER_ENROLLMENT_CONFIRMATION)

    def test_owner_bootstrap_receipt_is_durable_and_reverified_before_worker_use(
        self,
    ) -> None:
        proof = {
            "render_service_id_sha256": "1" * 64,
            "render_cutover_epoch_sha256": "2" * 64,
        }
        binding = Mock(account_hash="3" * 64)
        acknowledgement = {
            "receipt_id": "bootstrap-receipt",
            "policy_hash": POLICY_HASH,
        }
        service = Mock()
        service.acknowledge_bootstrap.return_value = acknowledgement
        controller = Mock()
        controller.status.return_value = Mock(bootstrap_complete=True)

        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            disk_identity = state_root / "render_disk_identity"
            approval = state_root / "render_bootstrap_approval.json"
            metadata = SimpleNamespace(
                st_uid=0,
                st_gid=0,
                st_nlink=1,
                st_mode=stat.S_IFREG | 0o600,
            )
            database_connection = MagicMock()
            database_connection.__enter__.return_value.execute.return_value.fetchone.return_value = (
                acknowledgement["receipt_id"],
            )
            original_umask = os.umask(0o077)
            try:
                with (
                    patch.object(render_worker_module, "RENDER_STATE_ROOT", state_root),
                    patch.object(render_worker_module, "_DISK_IDENTITY", disk_identity),
                    patch.object(render_worker_module, "_BOOTSTRAP_APPROVAL", approval),
                    patch.object(Path, "lstat", return_value=metadata),
                    patch.object(
                        render_worker_module,
                        "require_render_runtime_contract",
                        return_value=proof,
                    ),
                    patch.object(
                        render_worker_module, "require_render_paper_secret_contents"
                    ),
                    patch.object(
                        render_worker_module,
                        "_require_dedicated_account_binding",
                        return_value=binding,
                    ),
                    patch.object(
                        autonomy_service_module, "AutonomyService", return_value=service
                    ),
                    patch.object(
                        render_worker_module,
                        "_effective_uid",
                        return_value=0,
                    ),
                    patch.object(
                        render_worker_module,
                        "_effective_gid",
                        return_value=0,
                    ),
                ):
                    with self.assertRaisesRegex(RenderWorkerError, "acknowledgement"):
                        render_worker_module.authorize_bootstrap("not-owner-authorized")
                    document = render_worker_module.authorize_bootstrap(
                        BOOTSTRAP_ACKNOWLEDGEMENT
                    )
                    os.chmod(disk_identity, 0o600)
                    os.chmod(approval, 0o600)
                    with (
                        patch(
                            "alpaca_bot.autonomy.AutonomyController",
                            return_value=controller,
                        ),
                        patch.object(
                            render_worker_module.sqlite3,
                            "connect",
                            return_value=database_connection,
                        ),
                    ):
                        verified = render_worker_module.require_bootstrap_approval()
            finally:
                os.umask(original_umask)
                gc.collect()

        self.assertEqual(document, verified)
        self.assertTrue(verified["paper_only"])
        self.assertEqual("STRUCTURALLY_FORBIDDEN", verified["live_money_authority"])
        service.acknowledge_bootstrap.assert_called_once_with(
            exact_acknowledgement=BOOTSTRAP_ACKNOWLEDGEMENT,
            credential_rotation_confirmed=True,
            private_credentials_present=True,
        )
        controller.verify_event_chain.assert_called_once()

    def test_interrupted_session_receipt_never_infers_flatness(self) -> None:
        with (
            tempfile.TemporaryDirectory() as temporary,
            patch.object(
                render_host_contract_module.os, "geteuid", return_value=0, create=True
            ),
            patch.object(
                render_host_contract_module.os, "getegid", return_value=0, create=True
            ),
        ):
            root = Path(temporary)
            receipt = cli_module._write_render_shutdown_receipt(
                root, payload={"orders_submitted": 1}
            )
            document = json.loads(receipt.read_text(encoding="utf-8"))
            with (
                patch(
                    "alpaca_bot.render_shutdown.os.geteuid",
                    return_value=receipt.stat().st_uid,
                    create=True,
                ),
                patch(
                    "alpaca_bot.render_shutdown.os.getegid",
                    return_value=receipt.stat().st_gid,
                    create=True,
                ),
                patch("alpaca_bot.render_shutdown.stat.S_IMODE", return_value=0o600),
            ):
                fenced = require_render_shutdown_fence(root)
                recovered = resolve_render_shutdown_fence(
                    root,
                    trusted_recovery_receipt_sha256="b" * 64,
                )
                self.assertFalse((root / "render-shutdown" / "latest.json").exists())
        self.assertEqual("RECONCILIATION_REQUIRED", document["status"])
        self.assertIs(document["flatness_inferred"], False)
        self.assertIs(document["owner_scoped_reconciliation_required"], True)
        self.assertEqual(1, document["orders_submitted"])
        self.assertEqual(document, fenced)
        self.assertEqual("RECOVERY_PROVEN", recovered["status"])

    def test_no_exposure_resolution_is_bound_and_durable_before_fence_removal(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            receipt = cli_module._write_render_shutdown_receipt(
                root, payload={"orders_submitted": None}
            )
            fence = json.loads(receipt.read_text(encoding="utf-8"))
            with (
                patch(
                    "alpaca_bot.render_shutdown.os.geteuid",
                    return_value=receipt.stat().st_uid,
                    create=True,
                ),
                patch(
                    "alpaca_bot.render_shutdown.os.getegid",
                    return_value=receipt.stat().st_gid,
                    create=True,
                ),
                patch("alpaca_bot.render_shutdown.stat.S_IMODE", return_value=0o600),
            ):
                phase_receipt, proof = self._no_exposure_artifacts(
                    root,
                    interrupted_receipt_sha256=str(fence["receipt_sha256"]),
                )
                resolved = resolve_render_shutdown_no_exposure_fence(
                    root,
                    interrupted_receipt_sha256=str(fence["receipt_sha256"]),
                    trusted_phase_receipt_sha256=phase_receipt,
                    no_exposure_proof_sha256=proof,
                )
                verified = require_render_shutdown_no_exposure_recovery(root)
                with closing(
                    sqlite3.connect(root / "autonomy" / "autonomy.sqlite3")
                ) as connection:
                    connection.execute(
                        "UPDATE autonomy_state_v1 SET state=?,revision=?,"
                        "last_reason_code=? WHERE singleton=1",
                        (
                            "RECONCILE",
                            8,
                            "RENDER_SHUTDOWN_NO_EXPOSURE_RECONCILIATION_STARTED",
                        ),
                    )
                    connection.commit()
                verified_after_progress = require_render_shutdown_no_exposure_recovery(
                    root
                )
                latest_exists = (root / "render-shutdown" / "latest.json").exists()
        self.assertEqual("NO_EXECUTION_RECONCILIATION_PROVEN", resolved["status"])
        self.assertTrue(resolved["flatness_observed"])
        self.assertFalse(resolved["flatness_inferred"])
        self.assertFalse(resolved["owner_scoped_reconciliation_proven"])
        self.assertEqual(resolved, verified)
        self.assertEqual(resolved, verified_after_progress)
        self.assertFalse(latest_exists)

    def test_no_exposure_resolution_uses_nested_render_controller_not_flat_decoy(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            receipt = cli_module._write_render_shutdown_receipt(
                root, payload={"orders_submitted": None}
            )
            fence = json.loads(receipt.read_text(encoding="utf-8"))
            phase_receipt, proof = self._no_exposure_artifacts(
                root,
                interrupted_receipt_sha256=str(fence["receipt_sha256"]),
            )
            with closing(sqlite3.connect(root / "autonomy.sqlite3")) as connection:
                connection.execute(
                    "CREATE TABLE autonomy_state_v1 (singleton INTEGER PRIMARY KEY,"
                    "state TEXT,revision INTEGER,last_reason_code TEXT)"
                )
                connection.execute(
                    "INSERT INTO autonomy_state_v1 VALUES(1,?,?,?)",
                    ("DETERMINISTIC_CANARY_ACTIVE", 999, "FLAT_ROOT_DECOY"),
                )
                connection.commit()
            with (
                patch(
                    "alpaca_bot.render_shutdown.os.geteuid",
                    return_value=receipt.stat().st_uid,
                    create=True,
                ),
                patch(
                    "alpaca_bot.render_shutdown.os.getegid",
                    return_value=receipt.stat().st_gid,
                    create=True,
                ),
                patch("alpaca_bot.render_shutdown.stat.S_IMODE", return_value=0o600),
            ):
                resolved = resolve_render_shutdown_no_exposure_fence(
                    root,
                    interrupted_receipt_sha256=str(fence["receipt_sha256"]),
                    trusted_phase_receipt_sha256=phase_receipt,
                    no_exposure_proof_sha256=proof,
                )
            latest_exists = (root / "render-shutdown" / "latest.json").exists()
        self.assertEqual("NO_EXECUTION_RECONCILIATION_PROVEN", resolved["status"])
        self.assertFalse(latest_exists)

    def test_no_exposure_resolution_rejects_flat_root_controller_substitute(
        self,
    ) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            receipt = cli_module._write_render_shutdown_receipt(
                root, payload={"orders_submitted": None}
            )
            fence = json.loads(receipt.read_text(encoding="utf-8"))
            phase_receipt, proof = self._no_exposure_artifacts(
                root,
                interrupted_receipt_sha256=str(fence["receipt_sha256"]),
            )
            (root / "autonomy" / "autonomy.sqlite3").replace(root / "autonomy.sqlite3")
            with (
                patch(
                    "alpaca_bot.render_shutdown.os.geteuid",
                    return_value=receipt.stat().st_uid,
                    create=True,
                ),
                patch(
                    "alpaca_bot.render_shutdown.os.getegid",
                    return_value=receipt.stat().st_gid,
                    create=True,
                ),
                patch("alpaca_bot.render_shutdown.stat.S_IMODE", return_value=0o600),
            ):
                with self.assertRaisesRegex(
                    RenderShutdownError, "durable state is unavailable"
                ):
                    resolve_render_shutdown_no_exposure_fence(
                        root,
                        interrupted_receipt_sha256=str(fence["receipt_sha256"]),
                        trusted_phase_receipt_sha256=phase_receipt,
                        no_exposure_proof_sha256=proof,
                    )
            latest_exists = (root / "render-shutdown" / "latest.json").exists()
        self.assertTrue(latest_exists)

    def test_no_exposure_resolution_rejects_unbound_fence(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            receipt = cli_module._write_render_shutdown_receipt(
                root, payload={"orders_submitted": None}
            )
            with (
                patch(
                    "alpaca_bot.render_shutdown.os.geteuid",
                    return_value=receipt.stat().st_uid,
                    create=True,
                ),
                patch(
                    "alpaca_bot.render_shutdown.os.getegid",
                    return_value=receipt.stat().st_gid,
                    create=True,
                ),
                patch("alpaca_bot.render_shutdown.stat.S_IMODE", return_value=0o600),
            ):
                with self.assertRaisesRegex(RenderShutdownError, "fence differs"):
                    resolve_render_shutdown_no_exposure_fence(
                        root,
                        interrupted_receipt_sha256="a" * 64,
                        trusted_phase_receipt_sha256="b" * 64,
                        no_exposure_proof_sha256="c" * 64,
                    )
            self.assertTrue((root / "render-shutdown" / "latest.json").exists())

    def test_no_exposure_resolution_rejects_missing_proof_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            receipt = cli_module._write_render_shutdown_receipt(
                root, payload={"orders_submitted": None}
            )
            fence = json.loads(receipt.read_text(encoding="utf-8"))
            with (
                patch(
                    "alpaca_bot.render_shutdown.os.geteuid",
                    return_value=receipt.stat().st_uid,
                    create=True,
                ),
                patch(
                    "alpaca_bot.render_shutdown.os.getegid",
                    return_value=receipt.stat().st_gid,
                    create=True,
                ),
                patch("alpaca_bot.render_shutdown.stat.S_IMODE", return_value=0o600),
            ):
                with self.assertRaisesRegex(RenderShutdownError, "phase receipt"):
                    resolve_render_shutdown_no_exposure_fence(
                        root,
                        interrupted_receipt_sha256=str(fence["receipt_sha256"]),
                        trusted_phase_receipt_sha256="b" * 64,
                        no_exposure_proof_sha256="c" * 64,
                    )
            self.assertTrue((root / "render-shutdown" / "latest.json").exists())

    def test_no_exposure_resolution_rejects_controller_drift(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            receipt = cli_module._write_render_shutdown_receipt(
                root, payload={"orders_submitted": None}
            )
            fence = json.loads(receipt.read_text(encoding="utf-8"))
            phase_receipt, proof = self._no_exposure_artifacts(
                root,
                interrupted_receipt_sha256=str(fence["receipt_sha256"]),
            )
            with closing(
                sqlite3.connect(root / "autonomy" / "autonomy.sqlite3")
            ) as connection:
                connection.execute(
                    "UPDATE autonomy_state_v1 SET revision=revision+1 WHERE singleton=1"
                )
                connection.commit()
            with (
                patch(
                    "alpaca_bot.render_shutdown.os.geteuid",
                    return_value=receipt.stat().st_uid,
                    create=True,
                ),
                patch(
                    "alpaca_bot.render_shutdown.os.getegid",
                    return_value=receipt.stat().st_gid,
                    create=True,
                ),
                patch("alpaca_bot.render_shutdown.stat.S_IMODE", return_value=0o600),
            ):
                with self.assertRaisesRegex(RenderShutdownError, "durable state"):
                    resolve_render_shutdown_no_exposure_fence(
                        root,
                        interrupted_receipt_sha256=str(fence["receipt_sha256"]),
                        trusted_phase_receipt_sha256=phase_receipt,
                        no_exposure_proof_sha256=proof,
                    )
            self.assertTrue((root / "render-shutdown" / "latest.json").exists())

    def test_termination_after_swing_prevents_day_engine_construction(self) -> None:
        runner = object.__new__(ProductionPhaseRunner)
        runner.state_root = Path(tempfile.mkdtemp())
        runner.controller = Mock()
        runner._session_engine_factory = Mock()
        runner.invoker = Mock()
        runner.invoker.invoke.side_effect = lambda *_args: request_render_shutdown()
        reset_render_shutdown_for_test()
        try:
            with patch.dict(os.environ, {"RENDER": "true"}, clear=True):
                result = runner._run_autonomous_session(
                    phase="session",
                    state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                    scheduled=datetime(2026, 7, 24, 13, 31, tzinfo=UTC),
                    now=datetime(2026, 7, 24, 13, 31, tzinfo=UTC),
                    max_iterations=None,
                )
            self.assertTrue(render_shutdown_requested())
            self.assertEqual(
                "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED", result.reason_code
            )
            runner._session_engine_factory.assert_not_called()
        finally:
            reset_render_shutdown_for_test()

    def test_termination_inside_day_engine_closes_and_fences(self) -> None:
        runner = object.__new__(ProductionPhaseRunner)
        runner.state_root = Path(tempfile.mkdtemp())
        runner.controller = Mock()
        engine = Mock()

        def stop_engine(*, max_iterations: int | None = None) -> None:
            del max_iterations
            request_render_shutdown()
            raise RuntimeError("simulated Render SIGTERM")

        engine.run.side_effect = stop_engine
        runner._session_engine_factory = Mock(return_value=engine)
        runner.invoker = Mock()
        reset_render_shutdown_for_test()
        try:
            with patch.dict(os.environ, {"RENDER": "true"}, clear=True):
                result = runner._run_autonomous_session(
                    phase="watchdog",
                    state=AutonomyState.DETERMINISTIC_CANARY_ACTIVE,
                    scheduled=datetime(2026, 7, 24, 13, 35, tzinfo=UTC),
                    now=datetime(2026, 7, 24, 13, 35, tzinfo=UTC),
                    max_iterations=None,
                )
            engine.close.assert_called_once_with()
            self.assertEqual(
                "RENDER_SHUTDOWN_RECONCILIATION_REQUIRED", result.reason_code
            )
        finally:
            reset_render_shutdown_for_test()

    def test_render_dependency_lock_is_hash_complete(self) -> None:
        lines = [
            line
            for line in (ROOT / "requirements-render.lock")
            .read_text(encoding="utf-8")
            .splitlines()
            if line and not line.startswith("#")
        ]
        self.assertEqual(31, len(lines))
        self.assertTrue(
            all("==" in line and " --hash=sha256:" in line for line in lines)
        )

    def test_dependency_manifest_detects_installed_byte_mutation(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            packages = root / "site-packages"
            packages.mkdir()
            package_file = packages / "fixed_dependency.py"
            package_file.write_text("VALUE = 1\n", encoding="utf-8")
            package_file.chmod(0o444)
            executable = root / "python3.12"
            executable.write_bytes(b"fixed-test-interpreter")
            executable.chmod(0o444)
            with (
                patch.object(
                    build_render_dependency_manifest.site,
                    "getsitepackages",
                    return_value=[str(packages)],
                ),
                patch.object(
                    build_render_dependency_manifest.sys,
                    "executable",
                    str(executable),
                ),
            ):
                document = build_render_dependency_manifest.build_manifest()
            manifest = root / "manifest.json"
            manifest.write_text(
                json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n",
                encoding="ascii",
            )
            manifest.chmod(0o444)
            version = str(document["python_version"])
            _require_dependency_image(
                manifest_path=manifest,
                site_packages_root=packages,
                executable_path=executable,
                expected_python_version=version,
            )
            package_file.chmod(0o644)
            package_file.write_text("VALUE = 2\n", encoding="utf-8")
            package_file.chmod(0o444)
            with self.assertRaises(RenderHostContractError):
                _require_dependency_image(
                    manifest_path=manifest,
                    site_packages_root=packages,
                    executable_path=executable,
                    expected_python_version=version,
                )

    def test_dependency_manifest_uses_verifier_relative_path_order(self) -> None:
        """Dist-info and package directories expose Path-vs-string ordering."""

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            packages = root / "site-packages"
            (packages / "package").mkdir(parents=True)
            dist_info = packages / "package-1.0.dist-info"
            dist_info.mkdir()
            (packages / "package" / "module.py").write_text(
                "VALUE = 1\n", encoding="utf-8"
            )
            (dist_info / "METADATA").write_text("Name: package\n", encoding="utf-8")
            executable = root / "python3.12"
            executable.write_bytes(b"fixed-test-interpreter")
            with (
                patch.object(
                    build_render_dependency_manifest.site,
                    "getsitepackages",
                    return_value=[str(packages)],
                ),
                patch.object(
                    build_render_dependency_manifest.sys,
                    "executable",
                    str(executable),
                ),
            ):
                document = build_render_dependency_manifest.build_manifest()

        self.assertEqual(
            ["package-1.0.dist-info/METADATA", "package/module.py"],
            [row["path"] for row in document["files"]],
        )

    def test_dockerfile_keeps_source_root_owned_and_worker_nonroot(self) -> None:
        dockerfile = (ROOT / "Dockerfile.render").read_text(encoding="utf-8")
        dockerignore = (ROOT / ".dockerignore").read_text(encoding="utf-8")
        self.assertIn("useradd --uid 10001", dockerfile)
        self.assertIn("USER aab4", dockerfile)
        self.assertIn("COPY --chown=root:root . /opt/aab4", dockerfile)
        self.assertIn(
            "install --directory --owner=root --group=root --mode=0755 /var/lib/aab4",
            dockerfile,
        )
        workflow = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
        self.assertIn('sudo install -d -o 0 -g 1000 -m 2775 "$disk"', workflow)
        self.assertIn('"$disk/private")" = "10001:10001:700"', workflow)
        self.assertIn("chmod 0444 /etc/aab4-render-image", dockerfile)
        self.assertIn("--require-hashes", dockerfile)
        self.assertIn(
            "@sha256:519591d6871b7bc437060736b9f7456b8731f1499a57e22e6c285135ae657bf7",
            dockerfile,
        )
        self.assertIn("ln --symbolic /etc/secrets/paper.env /opt/aab4/.env", dockerfile)
        self.assertNotIn("ENV ALPACA_", dockerfile)
        self.assertNotIn("\n.gitattributes\n", f"\n{dockerignore}")


class RenderAutonomySelectionTests(unittest.TestCase):
    def test_render_host_proof_precedes_controller_or_storage(self) -> None:
        from alpaca_bot.render_host_contract import RenderHostContractError

        state_root = Path(tempfile.gettempdir()) / "aab4-render-test-state"
        environment = render_environment()
        with (
            patch.object(autonomy_service_module.sys, "platform", "linux"),
            patch.dict(os.environ, environment, clear=True),
            patch(
                "alpaca_bot.render_host_contract.require_render_runtime_contract",
                side_effect=RenderHostContractError("simulated tamper"),
            ) as render_proof,
            patch(
                "alpaca_bot.linux_host_contract.require_linux_runtime_contract"
            ) as linux_proof,
            patch.object(autonomy_service_module, "AutonomyController") as controller,
            patch.object(autonomy_service_module, "LocalScheduler") as scheduler,
        ):
            with self.assertRaisesRegex(
                AutonomyServiceError, "Render runtime host contract"
            ):
                AutonomyService(state_root)

        render_proof.assert_called_once_with(state_root)
        linux_proof.assert_not_called()
        controller.assert_not_called()
        scheduler.assert_not_called()

    def test_direct_render_phase_requires_owner_approval(self) -> None:
        service = object.__new__(AutonomyService)
        with (
            patch.dict(os.environ, {"RENDER": "true"}, clear=True),
            patch(
                "alpaca_bot.render_worker.require_bootstrap_approval",
                side_effect=RenderWorkerError("missing"),
            ) as approval,
        ):
            with self.assertRaisesRegex(
                AutonomyServiceError, "Render owner bootstrap approval"
            ):
                service.run_phase("session")
        approval.assert_called_once_with()

    def test_direct_render_bootstrap_and_enrollment_cli_are_rejected(self) -> None:
        service = Mock()
        with (
            patch.dict(os.environ, {"RENDER": "true"}, clear=True),
            patch.object(
                autonomy_service_module, "AutonomyService", return_value=service
            ),
            redirect_stdout(io.StringIO()),
        ):
            result = autonomy_service_module.main(
                [
                    "--state-root",
                    "/var/lib/aab4/private",
                    "acknowledge-bootstrap",
                    "--acknowledgement",
                    "ignored",
                ]
            )
        self.assertNotEqual(0, result)
        service.acknowledge_bootstrap.assert_not_called()
        with (
            patch.dict(os.environ, {"RENDER": "true"}, clear=True),
            redirect_stdout(io.StringIO()),
        ):
            result = cli_module.main(
                [
                    "--state-root",
                    "/var/lib/aab4/private",
                    "enroll-paper-account",
                    "--read-only",
                ]
            )
        self.assertEqual(cli_module.EXIT_BLOCKED, result)

    def test_render_broker_factory_requires_approval_before_other_inputs(self) -> None:
        with (
            patch.dict(os.environ, {"RENDER": "true"}, clear=True),
            patch(
                "alpaca_bot.render_worker.require_bootstrap_approval",
                side_effect=RenderWorkerError("missing"),
            ) as approval,
        ):
            with self.assertRaisesRegex(ConfigurationError, "Render owner bootstrap"):
                broker_module._require_render_broker_boundary(
                    safety_guard=None,  # type: ignore[arg-type]
                    render_recovery_only=False,
                )
        approval.assert_called_once_with()

    def test_render_broker_factory_rejects_persistent_shutdown_fence(self) -> None:
        with (
            patch.dict(os.environ, {"RENDER": "true"}, clear=True),
            patch(
                "alpaca_bot.render_worker.require_bootstrap_approval",
                return_value={"status": "approved"},
            ),
            patch(
                "alpaca_bot.render_shutdown.require_render_shutdown_fence",
                return_value={"status": "RECONCILIATION_REQUIRED"},
            ),
        ):
            with self.assertRaisesRegex(ConfigurationError, "owner-scoped recovery"):
                broker_module._require_render_broker_boundary(
                    safety_guard=None,  # type: ignore[arg-type]
                    render_recovery_only=False,
                )

    def test_nested_child_spawn_race_delivers_pending_sigterm(self) -> None:
        reset_render_shutdown_for_test()
        try:
            with patch("alpaca_bot.render_shutdown.os.kill") as kill:
                with nested_render_child() as child:
                    request_render_shutdown()
                    child.started(4321)
                    child.finished(4321)
            kill.assert_called_once_with(4321, signal.SIGTERM)
        finally:
            reset_render_shutdown_for_test()

    def test_unsetting_render_cannot_bypass_direct_swing_approval(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            marker = Path(temporary) / ".aab4-render-image"
            marker.write_bytes(b"AAB4_RENDER_BACKGROUND_WORKER_IMAGE_V1\n")
            marker.chmod(0o444)
            with (
                patch.object(
                    render_host_contract_module, "RENDER_IMAGE_MARKER", marker
                ),
                patch.object(
                    render_host_contract_module, "RENDER_STATE_ROOT", Path(temporary)
                ),
                patch.dict(os.environ, {}, clear=True),
                patch(
                    "alpaca_bot.render_worker.require_bootstrap_approval",
                    side_effect=RenderWorkerError("missing"),
                ) as approval,
                patch.object(cli_module, "_require_rotated_credentials") as secret_read,
                redirect_stdout(io.StringIO()),
            ):
                result = cli_module.main(["--state-root", temporary, "swing-run"])
        self.assertEqual(cli_module.EXIT_BLOCKED, result)
        approval.assert_called_once_with()
        secret_read.assert_not_called()

    def test_direct_swing_is_blocked_by_persistent_shutdown_fence(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            marker = state_root / ".aab4-render-image"
            marker.write_bytes(b"AAB4_RENDER_BACKGROUND_WORKER_IMAGE_V1\n")
            marker.chmod(0o444)
            with (
                patch.object(
                    render_host_contract_module, "RENDER_IMAGE_MARKER", marker
                ),
                patch.object(
                    render_host_contract_module, "RENDER_STATE_ROOT", state_root
                ),
                patch.dict(os.environ, {}, clear=True),
                patch(
                    "alpaca_bot.render_worker.require_bootstrap_approval",
                    return_value={"status": "approved"},
                ),
                patch(
                    "alpaca_bot.render_shutdown.require_render_shutdown_fence",
                    return_value={"status": "RECONCILIATION_REQUIRED"},
                ),
                patch.object(cli_module, "_require_rotated_credentials") as secret_read,
                redirect_stdout(io.StringIO()),
            ):
                result = cli_module.main(["--state-root", temporary, "swing-run"])
        self.assertEqual(cli_module.EXIT_BLOCKED, result)
        secret_read.assert_not_called()


if __name__ == "__main__":
    unittest.main()
