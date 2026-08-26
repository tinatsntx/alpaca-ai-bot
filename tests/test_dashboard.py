from __future__ import annotations

import json
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from tempfile import TemporaryDirectory

from alpaca_bot.autonomous_session import ImmutableSessionEvidence
from alpaca_bot.dashboard import (
    DashboardState,
    build_server,
    load_session_resilience_status,
    redact,
    render_dashboard,
    validate_bind,
)


class DashboardTests(unittest.TestCase):
    def _serve(self, **kwargs):
        server, auth, csrf = build_server(port=0, **kwargs)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return server, auth, csrf

    def test_non_loopback_bind_is_rejected(self) -> None:
        for host in ("0.0.0.0", "::", "192.168.1.10"):
            with self.subTest(host=host), self.assertRaises(ValueError):
                validate_bind(host)

    def test_session_resilience_states_are_truthful_and_read_only(self) -> None:
        cases = (
            (
                (
                    "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES",
                    "EXPIRED_SYMBOL_IWM",
                ),
                3,
                "SCANNING — IWM opportunity expired, 3 symbols remaining",
            ),
            (
                ("INFRASTRUCTURE_RETRY_IN_PROGRESS", "STACK_FACTORY"),
                3,
                "BLOCKED — infrastructure retry in progress",
            ),
            (
                ("ALL_SYMBOLS_EXHAUSTED_NO_TRADE",),
                0,
                "SESSION COMPLETE — all symbols exhausted",
            ),
            (
                ("NO_QUALIFYING_BREAKOUT_BEFORE_CUTOFF",),
                4,
                "SESSION COMPLETE — entry cutoff reached",
            ),
        )
        for reasons, remaining, expected in cases:
            with self.subTest(expected=expected):
                payload = DashboardState(
                    {
                        "session_resilience": {
                            "reason_codes": reasons,
                            "symbols_remaining": remaining,
                        }
                    }
                ).sanitized()
                autonomy = payload["operator_view"]["autonomy"]
                self.assertEqual(expected, autonomy["session_display"])
                self.assertEqual(remaining, autonomy["session_symbols_remaining"])
                rendered = render_dashboard(payload).decode("utf-8")
                self.assertIn(expected, rendered)
                self.assertNotIn("Submit order", rendered)

    def test_session_resilience_loader_verifies_content_addressed_receipt(self) -> None:
        with TemporaryDirectory() as temporary:
            state_root = Path(temporary)
            evidence = ImmutableSessionEvidence(
                state_root / "autonomy" / "session_evidence"
            )
            receipt_sha256 = evidence.append_receipt(
                {
                    "status": "SCANNING",
                    "reason_codes": (
                        "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES",
                        "EXPIRED_SYMBOL_IWM",
                        "SYMBOLS_REMAINING_3",
                    ),
                    "recorded_at_utc": "2026-08-06T14:01:07+00:00",
                    "selected_symbol": None,
                    "symbols_remaining": 3,
                }
            )
            retry_receipt_sha256 = evidence.append_receipt(
                {
                    "status": "SCANNING",
                    "reason_codes": (
                        "INFRASTRUCTURE_RETRY_IN_PROGRESS",
                        "STACK_FACTORY",
                        "ConnectionError",
                    ),
                    "recorded_at_utc": "2026-08-06T14:01:07+00:00",
                    "selected_symbol": "IWM",
                    "symbols_remaining": 3,
                }
            )

            loaded = load_session_resilience_status(state_root)

            self.assertEqual(
                (
                    "SYMBOL_OPPORTUNITY_EXPIRED_SCAN_CONTINUES",
                    "EXPIRED_SYMBOL_IWM",
                    "SYMBOLS_REMAINING_3",
                ),
                loaded["reason_codes"],
            )
            self.assertEqual(3, loaded["symbols_remaining"])
            receipt_path = (
                state_root
                / "autonomy"
                / "session_evidence"
                / "session_receipt"
                / receipt_sha256[:2]
                / f"{receipt_sha256}.json"
            )
            receipt_path.write_bytes(receipt_path.read_bytes() + b" ")
            fallback = load_session_resilience_status(state_root)
            self.assertIn(
                "INFRASTRUCTURE_RETRY_IN_PROGRESS", fallback["reason_codes"]
            )
            retry_receipt_path = (
                state_root
                / "autonomy"
                / "session_evidence"
                / "session_receipt"
                / retry_receipt_sha256[:2]
                / f"{retry_receipt_sha256}.json"
            )
            retry_receipt_path.write_bytes(retry_receipt_path.read_bytes() + b" ")
            self.assertEqual({}, load_session_resilience_status(state_root))

    def test_brain_page_is_read_only_and_escapes_generated_wiki(self) -> None:
        state = DashboardState(
            {
                "brain": {
                    "status": "VERIFIED",
                    "failure_count": 15,
                    "performance_count": 2,
                    "lesson_count": 8,
                    "wiki_markdown": "# Brain\n<script>alert(1)</script>",
                }
            }
        )
        server, _, _ = self._serve(state=state)
        with urllib.request.urlopen(
            f"http://127.0.0.1:{server.server_port}/brain", timeout=2
        ) as response:
            body = response.read().decode("utf-8")
        self.assertIn("Verified machine memory", body)
        self.assertIn("&lt;script&gt;alert(1)&lt;/script&gt;", body)
        self.assertNotIn("<script>alert(1)</script>", body)

    def test_status_is_sanitized_and_has_no_cors(self) -> None:
        state = DashboardState(
            {
                "account_id": "paper-account-value",
                "sentiment": {"raw_text": "<script>alert(1)</script>"},
            }
        )
        server, _, _ = self._serve(state=state)
        url = f"http://127.0.0.1:{server.server_port}/api/status"
        with urllib.request.urlopen(url, timeout=2) as response:
            payload = json.loads(response.read())
            self.assertIsNone(response.headers.get("Access-Control-Allow-Origin"))
        self.assertTrue(payload["account_id"].startswith("[REDACTED:"))
        self.assertEqual("owner_only", payload["cleanup"]["scope"])

    def test_dangerous_controller_reason_is_distinct_from_phase_reason(self) -> None:
        payload = DashboardState(
            {
                "autonomy": {
                    "state": "NO_NEW_ENTRIES",
                    "last_reason_code": "WINDOWS_RUNTIME_CONTRACT_FAILED",
                    "phase_work": {
                        "latest_receipt": {
                            "phase": "watchdog",
                            "reason_code": "SESSION_ENGINE_FAILED_CLOSED",
                        }
                    },
                }
            }
        ).sanitized()

        autonomy = payload["operator_view"]["autonomy"]
        self.assertEqual("WINDOWS_RUNTIME_CONTRACT_FAILED", autonomy["controller_reason"])
        self.assertEqual("SESSION_ENGINE_FAILED_CLOSED", autonomy["latest_reason"])
        rendered = render_dashboard(payload).decode("utf-8")
        self.assertIn("Controller safety reason", rendered)
        self.assertIn("WINDOWS_RUNTIME_CONTRACT_FAILED", rendered)
        self.assertIn("Latest trusted reason", rendered)
        self.assertIn("SESSION_ENGINE_FAILED_CLOSED", rendered)

    def test_terminal_session_receipt_and_later_watchdog_recovery_are_separate(
        self,
    ) -> None:
        session_at = "2026-08-24T16:04:21+00:00"
        watchdog_at = "2026-08-24T16:10:44+00:00"
        payload = DashboardState(
            {
                "autonomy": {
                    "state": "NO_NEW_ENTRIES",
                    "last_reason_code": "WINDOWS_RUNTIME_FAULT_CLEARED",
                    "scheduler_executor_worker": {"active": False},
                    "paper_order_authority": "DISABLED",
                    "phase_work": {
                        "latest_receipt": {
                            "phase": "watchdog",
                            "reason_code": "WINDOWS_RUNTIME_FAULT_CLEARED",
                        },
                        "latest_receipts_by_phase": {
                            "session": {
                                "phase": "session",
                                "status": "BLOCKED_SAFE",
                                "reason_code": "SESSION_CONTROLLER_AUTHORITY_REVOKED",
                                "observed_at_utc": session_at,
                            },
                            "watchdog": {
                                "phase": "watchdog",
                                "status": "DUE_WORK_PENDING",
                                "reason_code": "WINDOWS_RUNTIME_FAULT_CLEARED",
                                "observed_at_utc": watchdog_at,
                            },
                        },
                    },
                }
            }
        ).sanitized()

        autonomy = payload["operator_view"]["autonomy"]
        self.assertEqual(
            "SESSION_CONTROLLER_AUTHORITY_REVOKED",
            autonomy["terminal_session_failure_reason"],
        )
        self.assertEqual(session_at, autonomy["terminal_session_failure_at_utc"])
        self.assertEqual(
            "WINDOWS_RUNTIME_FAULT_CLEARED", autonomy["later_watchdog_reason"]
        )
        self.assertEqual(watchdog_at, autonomy["later_watchdog_at_utc"])
        self.assertEqual(
            "NO_AUTHORITY_INFERENCE", autonomy["later_watchdog_authority"]
        )

        rendered = render_dashboard(payload).decode("utf-8")
        self.assertIn("Terminal session receipt reason", rendered)
        self.assertIn("SESSION_CONTROLLER_AUTHORITY_REVOKED", rendered)
        self.assertIn("Later Watchdog recovery reason", rendered)
        self.assertIn("WINDOWS_RUNTIME_FAULT_CLEARED", rendered)
        self.assertIn("NO_AUTHORITY_INFERENCE", rendered)

    def test_watchdog_receipt_is_not_projected_as_recovery_before_failure(self) -> None:
        payload = DashboardState(
            {
                "autonomy": {
                    "phase_work": {
                        "latest_receipts_by_phase": {
                            "session": {
                                "phase": "session",
                                "status": "BLOCKED_SAFE",
                                "reason_code": "SESSION_CONTROLLER_AUTHORITY_REVOKED",
                                "observed_at_utc": "2026-08-24T16:04:21+00:00",
                            },
                            "watchdog": {
                                "phase": "watchdog",
                                "status": "DUE_WORK_PENDING",
                                "reason_code": "WINDOWS_RUNTIME_FAULT_CLEARED",
                                "observed_at_utc": "2026-08-24T16:04:20+00:00",
                            },
                        }
                    }
                }
            }
        ).sanitized()

        autonomy = payload["operator_view"]["autonomy"]
        self.assertEqual("NOT_RUN", autonomy["later_watchdog_status"])
        self.assertEqual("NOT_RUN", autonomy["later_watchdog_reason"])

    def test_linux_systemd_installation_evidence_is_rendered_without_windows_claims(
        self,
    ) -> None:
        payload = DashboardState(
            {
                "autonomy": {
                    "task_installation": {
                        "status": "INSTALLED",
                        "receipt_valid": True,
                        "task_contract_valid": True,
                        "private_acl_contract_valid": True,
                        "private_acl_reason_code": "LINUX_HOST_CONTRACT_VALID",
                        "platform": "LINUX_SYSTEMD",
                    }
                }
            }
        ).sanitized()

        autonomy = payload["operator_view"]["autonomy"]
        self.assertEqual("LINUX_SYSTEMD", autonomy["runtime_platform"])
        self.assertEqual("INSTALLED", autonomy["runtime_installation"])
        self.assertEqual("LINUX_HOST_CONTRACT_VALID", autonomy["runtime_host_contract"])
        self.assertIs(autonomy["runtime_installation_receipt_valid"], True)
        rendered = render_dashboard(payload).decode("utf-8")
        self.assertIn("Runtime platform", rendered)
        self.assertIn("LINUX_SYSTEMD", rendered)
        self.assertIn("LINUX_HOST_CONTRACT_VALID", rendered)
        self.assertNotIn("WINDOWS_TASK_CONTRACT_NOT_PROVEN", rendered)

    def test_unverified_linux_systemd_host_contract_stays_explicit(self) -> None:
        payload = DashboardState(
            {
                "autonomy": {
                    "task_installation": {
                        "status": "INSTALLATION_NOT_REPROVED",
                        "receipt_valid": False,
                        "task_contract_valid": False,
                        "private_acl_contract_valid": False,
                        "private_acl_reason_code": "LINUX_HOST_CONTRACT_UNVERIFIED",
                        "platform": "LINUX_SYSTEMD",
                    }
                }
            }
        ).sanitized()

        autonomy = payload["operator_view"]["autonomy"]
        self.assertEqual("LINUX_SYSTEMD", autonomy["runtime_platform"])
        self.assertEqual(
            "INSTALLATION_NOT_REPROVED", autonomy["runtime_installation"]
        )
        self.assertEqual(
            "LINUX_HOST_CONTRACT_UNVERIFIED", autonomy["runtime_host_contract"]
        )
        self.assertIs(autonomy["runtime_installation_receipt_valid"], False)

    def test_controller_reason_rejects_exception_text_and_provider_payloads(self) -> None:
        payload = DashboardState(
            {
                "autonomy": {
                    "state": "NO_NEW_ENTRIES",
                    "last_reason_code": "ConnectionError: provider payload api_secret=never-display",
                }
            }
        ).sanitized()

        autonomy = payload["operator_view"]["autonomy"]
        self.assertEqual("UNKNOWN", autonomy["controller_reason"])
        rendered = render_dashboard(payload).decode("utf-8")
        self.assertNotIn("provider payload", rendered)
        self.assertNotIn("never-display", rendered)

    def test_live_snapshot_loader_refreshes_each_request(self) -> None:
        calls: list[int] = []

        def load() -> dict[str, object]:
            calls.append(len(calls) + 1)
            return {"sequence": calls[-1], "paper_only": True}

        state = DashboardState(
            {"sequence": 0, "paper_only": True}, snapshot_loader=load
        )
        first = state.sanitized()
        second = state.sanitized()

        self.assertEqual(1, first["sequence"])
        self.assertEqual(2, second["sequence"])
        self.assertEqual("LIVE_LOCAL_SNAPSHOT", second["dashboard_refresh"]["status"])
        self.assertIsNone(second["dashboard_refresh"]["error_type"])

    def test_live_snapshot_loader_retains_last_complete_view_on_failure(self) -> None:
        def fail() -> dict[str, object]:
            raise RuntimeError("private path must not appear in status")

        state = DashboardState(
            {"sequence": 7, "paper_only": True}, snapshot_loader=fail
        )
        payload = state.sanitized()

        self.assertEqual(7, payload["sequence"])
        self.assertEqual(
            "DEGRADED_LAST_COMPLETE_SNAPSHOT",
            payload["dashboard_refresh"]["status"],
        )
        self.assertEqual("RuntimeError", payload["dashboard_refresh"]["error_type"])
        self.assertNotIn("private path", json.dumps(payload))

    def test_html_escapes_untrusted_content(self) -> None:
        state = DashboardState(
            {
                "champion": {
                    "artifact_id": "<script>alert(1)</script>",
                    "lifecycle_state": "SHADOW_ONLY",
                },
                "research": {"unreviewed_html": "<img src=x onerror=alert(2)>"},
            }
        )
        server, _, _ = self._serve(state=state)
        with urllib.request.urlopen(f"http://127.0.0.1:{server.server_port}/", timeout=2) as response:
            body = response.read().decode("utf-8")
        self.assertNotIn("<script>alert(1)</script>", body)
        self.assertIn("&lt;script&gt;", body)
        self.assertNotIn("onerror", body)
        self.assertIn("http-equiv='refresh' content='5'", body)

    def test_artifact_shaped_status_builds_trading_operator_view(self) -> None:
        state = DashboardState(
            {
                "completion_label": "BLOCKED_SAFELY",
                "paper_only": True,
                "live_order_routing": False,
                "champion": {
                    "artifact_id": "orb-price-v7",
                    "artifact_sha256": "a" * 64,
                    "lifecycle_state": "SHADOW_ONLY",
                    "reason_code": "AWAITING_OOS_EVIDENCE",
                    "updated_at_utc": "2026-07-20T18:00:00Z",
                },
                "champion_source": "runtime_registry",
                "challengers": [
                    {
                        "artifact_id": "orb-sentiment-v8",
                        "lifecycle_state": "REPLAY_VALIDATED",
                        "oos_utility": 1.14,
                        "reason_code": "PAPER_GATE_PENDING",
                    }
                ],
                "gates": [
                    {"gate": "drawdown", "passed": True},
                    {
                        "gate": "minimum_oos_sessions",
                        "passed": False,
                        "reason_code": "MINIMUM_OOS_SESSIONS_NOT_MET",
                    },
                ],
                "experiments": {
                    "trial_count": 18,
                    "failed_trial_count": 3,
                    "result": "COMPLETED",
                    "trials": [],
                },
                "price_vs_sentiment": {
                    "status": "IMPLEMENTED_AWAITING_HISTORICAL_DATASET",
                    "report_sha256": "f" * 64,
                    "session_count": 0,
                    "edge_claim": "NO_EDGE_CLAIM",
                    "reason_codes": ["STATIC_PLACEHOLDER"],
                },
                "research": {
                    "status": "COMPLETED",
                    "report_sha256": "b" * 64,
                    "session_count": 72,
                    "desk_note": "kept in JSON but not promoted to an HTML field",
                    "price_only": {
                        "status": "COMPLETED",
                        "metrics": {
                            "closed_trade_count": 31,
                            "unclosed_trade_count": 1,
                            "net_pnl": 428.2,
                            "return_proxy": 0.071,
                            "win_rate": 0.58,
                            "max_drawdown": -0.034,
                            "fill_rate": 0.94,
                            "unreviewed_metric": 999,
                        },
                        "scenarios": {
                            "stressed": {
                                "status": "COMPLETED",
                                "net_pnl": 180.5,
                                "return_proxy": 0.03,
                                "max_drawdown": -0.052,
                                "fill_rate": 0.81,
                            }
                        },
                    },
                    "sentiment_incremental": {
                        "status": "COMPLETED",
                        "metrics": {
                            "closed_trades": 29,
                            "unclosed_trades": 0,
                            "net_pnl": 467.9,
                            "return_proxy": 0.078,
                            "win_rate": 0.62,
                            "max_drawdown": -0.031,
                            "fill_rate": 0.92,
                            "incremental_return_delta": 0.007,
                            "coverage_rate": 0.76,
                        },
                        "scenarios": {
                            "stressed": {
                                "status": "COMPLETED",
                                "net_pnl": 211.4,
                                "return_proxy": 0.035,
                                "max_drawdown": -0.049,
                                "fill_rate": 0.79,
                            }
                        },
                    },
                    "edge_claim": "RESEARCH_ONLY",
                    "paper_fills_used_as_alpha_labels": False,
                },
                "replay": {
                    "status": "PASSED",
                    "scenario": "base",
                    "candidate_count": 12,
                    "risk_decision_count": 12,
                    "intent_count": 4,
                    "execution_count": 3,
                    "determinism_verified": True,
                },
                "meta_training": {
                    "status": "EVIDENCE_ELIGIBLE",
                    "artifact_id": "meta-orb-v1",
                    "artifact_sha256": "c" * 64,
                    "authority": "RESEARCH_OVERLAY_ONLY",
                    "evidence": {"eligible": True, "reason_codes": []},
                    "test_metrics": {
                        "overall": {"count": 18, "log_loss": 0.41, "utility": 0.017}
                    },
                    "baseline_test_metrics": {
                        "overall": {"count": 18, "log_loss": 0.68, "utility": 0.009}
                    },
                    "automatic_promotion": False,
                },
                "meta_dataset": {
                    "status": "MATURE_MARKET_LABELS_FINALIZED",
                    "observation_count": 90,
                    "no_candidate_session_count": 12,
                    "dataset_sha256": "d" * 64,
                    "label_source": "immutable_market_data_mature_outcome",
                    "paper_fills_used_as_labels": False,
                },
                "historical_capture": {
                    "status": "CAPTURED",
                    "classification": "HISTORICAL_RECONSTRUCTION_ONLY",
                    "symbol": "SPY",
                    "feed": "iex",
                    "session": {
                        "date": "2026-07-17",
                        "is_early_close": False,
                    },
                    "source_counts": {
                        "bars": 390,
                        "quotes": 12000,
                        "selected_quotes": 4680,
                    },
                    "fixture": {
                        "event_count": 5853,
                        "sha256": "e" * 64,
                    },
                },
                "feed": {"name": "sip", "status": "HEALTHY"},
                "market_clock": {
                    "is_open": True,
                    "next_close_utc": "2026-07-20T20:00:00Z",
                },
                "data_freshness": {
                    "status": "FRESH",
                    "age_seconds": 1.7,
                    "observed_at_utc": "2026-07-20T19:00:00Z",
                },
                "scheduler": {
                    "jobs": [
                        {
                            "job_name": "weekly",
                            "status": "SUCCEEDED",
                            "scheduled_for_utc": "2026-07-19T23:00:00Z",
                            "finished_at_utc": "2026-07-19T23:03:00Z",
                            "result": {"trial_count": 18, "failed_trial_count": 3},
                        }
                    ]
                },
                "autonomy": {
                    "state": "DETERMINISTIC_CANARY_READY",
                    "strategy_specification": "FROZEN_V1",
                    "paper_execution_path": "VALIDATED",
                    "deterministic_canary": "READY",
                    "adaptive_shadow": "NOT_ACTIVE",
                    "adaptive_champion": "NO_TRADE",
                    "autonomous_scheduler": "NOT_INSTALLED",
                    "paper_order_authority": "DISABLED",
                    "live_money_authority": "STRUCTURALLY_FORBIDDEN",
                    "edge_claim": "NO_EDGE_CLAIM",
                    "control_plane": {"status": "NOT_ACTIVE"},
                    "full_autonomy": {
                        "status": "NOT_PROVEN",
                        "reason_code": "BOOTSTRAP_REQUIRED",
                    },
                    "phase_work": {
                        "due_job_count": 1,
                        "latest_receipt": {
                            "phase": "session",
                            "reason_code": "BOOTSTRAP_REQUIRED",
                        },
                    },
                },
                "paper_validation": {
                    "status": "BLOCKED_SAFELY",
                    "orders_submitted": 0,
                    "paper_fills_observed": 0,
                    "blocked_preconditions": ["PAPER_INTEGRATION_MARKER_DISABLED"],
                },
                "reconciliation": {
                    "status": "CLEAR",
                    "runtime_ledger_created": True,
                    "broker_truth_queried": True,
                    "local_owned_open_orders": 0,
                    "local_owned_positions": 1,
                    "owned_quantity": 0.42,
                    "owned_gross_exposure": 101.25,
                    "cleanup_attempted": False,
                },
            }
        )
        server, _, _ = self._serve(state=state)
        url = f"http://127.0.0.1:{server.server_port}/api/status"
        with urllib.request.urlopen(url, timeout=2) as response:
            payload = json.loads(response.read())

        view = payload["operator_view"]
        self.assertEqual("orb-price-v7", view["models"]["champion"]["artifact_id"])
        self.assertEqual(
            ["MINIMUM_OOS_SESSIONS_NOT_MET"], view["models"]["failed_gates"]
        )
        self.assertEqual(18, view["research"]["trial_count"])
        self.assertEqual("COMPLETED", view["research"]["status"])
        self.assertEqual(72, view["research"]["sessions"])
        self.assertEqual("b" * 64, view["research"]["report_sha256"])
        self.assertEqual(
            31, view["research"]["price_only"]["metrics"]["closed_trades"]
        )
        self.assertEqual(
            0.007,
            view["research"]["sentiment_incremental"]["metrics"]["sentiment_delta"],
        )
        self.assertEqual("stressed", view["research"]["scenarios"][0]["scenario"])
        self.assertEqual(12, view["pipeline"]["candidates"])
        self.assertEqual("OPEN", view["market"]["session"])
        self.assertEqual("SUCCEEDED", view["scheduler"]["status"])
        self.assertEqual(
            "DETERMINISTIC_CANARY_READY", view["autonomy"]["state"]
        )
        self.assertEqual(
            "STRUCTURALLY_FORBIDDEN", view["autonomy"]["live_money_authority"]
        )
        self.assertEqual("meta-orb-v1", view["meta_training"]["artifact_id"])
        self.assertEqual(0.41, view["meta_training"]["test_log_loss"])
        self.assertEqual(90, view["meta_training"]["dataset_observations"])
        self.assertEqual(12, view["meta_training"]["dataset_no_candidate_sessions"])
        self.assertFalse(view["meta_training"]["paper_fills_used_as_labels"])
        self.assertEqual("CAPTURED", view["historical_capture"]["status"])
        self.assertEqual(390, view["historical_capture"]["bars"])
        self.assertEqual(4680, view["historical_capture"]["selected_quotes"])
        self.assertEqual(101.25, view["reconciliation"]["owned_gross_exposure"])
        self.assertEqual(
            "kept in JSON but not promoted to an HTML field",
            payload["research"]["desk_note"],
        )

        with urllib.request.urlopen(
            f"http://127.0.0.1:{server.server_port}/", timeout=2
        ) as response:
            body = response.read().decode("utf-8")
        for expected in (
            "Research: price-only vs sentiment",
            "orb-sentiment-v8",
            "MINIMUM_OOS_SESSIONS_NOT_MET",
            "Decision funnel",
            "Reconciliation &amp; owned exposure",
            "Cost &amp; execution scenarios",
            "428.2",
            "0.007",
            "stressed",
            "Adaptive meta-labeler",
            "meta-orb-v1",
            "Mature observations",
            "Historical research capture",
            "HISTORICAL_RECONSTRUCTION_ONLY",
            "Autonomous paper operation",
            "STRUCTURALLY_FORBIDDEN",
        ):
            self.assertIn(expected, body)
        self.assertNotIn("unreviewed_metric", body)
        self.assertNotIn("desk_note", body)

    def test_unknown_and_not_run_are_explicit(self) -> None:
        view = DashboardState().sanitized()["operator_view"]
        self.assertEqual("UNKNOWN", view["safety"]["status"])
        self.assertEqual("NOT_RUN", view["research"]["status"])
        self.assertEqual("NOT_RUN", view["research"]["price_only"]["status"])
        self.assertEqual("NOT_RUN", view["evaluation"]["status"])
        self.assertEqual("NOT_RUN", view["evaluation"]["gate_result"])
        self.assertEqual("NO_EDGE_CLAIM", view["evaluation"]["edge_claim"])
        self.assertEqual(
            "SHADOW_ONLY", view["evaluation"]["adaptive_model_authority"]
        )
        self.assertFalse(view["evaluation"]["automatic_promotion"])
        self.assertIsNone(
            view["evaluation"]["evaluator_implementation_sha256"]
        )
        self.assertEqual("NOT_RUN", view["meta_training"]["status"])
        self.assertEqual("NOT_RUN", view["meta_training"]["dataset_status"])
        self.assertEqual("NOT_RUN", view["historical_capture"]["status"])
        self.assertIsNone(view["pipeline"]["candidates"])
        self.assertEqual("UNKNOWN", view["market"]["freshness_status"])
        self.assertEqual("NOT_RUN", view["scheduler"]["status"])
        self.assertEqual("NOT_RUN", view["reconciliation"]["status"])
        self.assertEqual("NOT_ACTIVE", view["risk_budget"]["status"])
        self.assertEqual("NOT_ACTIVE", view["risk_budget"]["active_risk_stage"])
        self.assertEqual("UNKNOWN", view["risk_budget"]["current_equity"])
        self.assertEqual("UNKNOWN", view["risk_budget"]["buying_power"])
        self.assertEqual("NOT_ACTIVE", view["risk_budget"]["decision_action"])
        self.assertEqual("NOT_ACTIVE", view["risk_budget"]["rejection_reasons"])
        self.assertEqual("NOT_RUN", view["premarket_watchlist"]["status"])
        self.assertEqual(
            "SHADOW_ONLY", view["premarket_watchlist"]["authority"]
        )
        self.assertEqual([], view["premarket_watchlist"]["candidates"])

    def test_premarket_watchlist_has_a_separate_read_only_panel(self) -> None:
        state = DashboardState(
            {
                "research": {
                    "price_only": {"metrics": {"net_pnl": "ETF_ONLY_PNL"}}
                },
                "premarket_watchlist": {
                    "status": "FROZEN",
                    "authority": "SHADOW_ONLY",
                    "edge_claim": "NO_EDGE_CLAIM",
                    "feed": "IEX",
                    "artifact_sha256": "a" * 64,
                    "provider_scan_artifact_sha256": "b" * 64,
                    "provider_scan_reason_codes": [
                        "PROVIDER_SCAN_FROZEN_SHADOW_ONLY"
                    ],
                    "evidence_classification": "CONTRACT_ONLY_INJECTED",
                    "capture_architecture": "INJECTED_DETERMINISTIC_COMPOSITION",
                    "cutoff_capture_complete": False,
                    "denominator_source": (
                        "PROVIDER_SCAN_FULL_ACTIVE_ASSET_DENOMINATOR"
                    ),
                    "session_date": "2026-07-22",
                    "premarket_observation_start_utc": "2026-07-22T08:00:00Z",
                    "watchlist_cutoff_utc": "2026-07-22T13:25:00Z",
                    "watchlist_valid_from_utc": "2026-07-22T13:25:00Z",
                    "watchlist_expires_at_utc": "2026-07-22T20:00:00Z",
                    "base_universe_count": 200,
                    "observation_count": 80,
                    "eligible_count": 6,
                    "final_watchlist_count": 5,
                    "retained_eligible_count": 1,
                    "final_top_five_symbols": ["AAPL"],
                    "rejection_counts_by_reason": {
                        "PRICE_BELOW_MINIMUM": 12
                    },
                    "entitlement": {
                        "market_data_plan": "BASIC",
                        "real_time_equity_feed": "IEX",
                        "scanner_data_status": "IEX_ONLY",
                        "promotion_eligibility": "INELIGIBLE_DATA_COVERAGE",
                    },
                    "execution_authority": {
                        "individual_stock_paper_orders": "DISABLED",
                        "live_money": "STRUCTURALLY_FORBIDDEN",
                    },
                    "candidates": [
                        {
                            "rank": 1,
                            "symbol": "AAPL",
                            "feed": "IEX",
                            "price": "105",
                            "prior_official_close": "100",
                            "premarket_reference_price": "105",
                            "premarket_gap_pct": "5",
                            "premarket_share_volume": "200000",
                            "premarket_dollar_volume": "21000000",
                            "same_time_premarket_rvol_20": "2",
                            "atr_pct_20": "2.4",
                            "spread_bps_at_cutoff": "9.5",
                            "catalyst": {
                                "event_type": "<script>bad()</script>",
                                "materiality": "3",
                                "source_tier": 1,
                                "first_available_at_utc": (
                                    "2026-07-22T13:20:00Z"
                                ),
                                "contradiction_status": "CLEAR",
                                "manipulation_risk": "LOW",
                            },
                            "sector": "TECHNOLOGY",
                            "concentration_cluster": "TECHNOLOGY",
                            "shadow_outcome": "NOT_YET_SCORED",
                            "no_trade_reason": "SHADOW_ONLY_NO_ORDER",
                            "rejection_reasons": [],
                        }
                    ],
                },
            }
        )

        payload = state.sanitized()
        watchlist = payload["operator_view"]["premarket_watchlist"]
        self.assertEqual("FROZEN", watchlist["status"])
        self.assertEqual("INELIGIBLE_DATA_COVERAGE", watchlist["promotion_eligibility"])
        self.assertEqual(1, watchlist["retained_eligible_count"])
        self.assertEqual(80, watchlist["observation_count"])
        self.assertEqual(
            "PROVIDER_SCAN_FULL_ACTIVE_ASSET_DENOMINATOR",
            watchlist["denominator_source"],
        )
        self.assertEqual("SHADOW_ONLY_NO_ORDER", watchlist["candidates"][0]["no_trade_or_risk_reason"])
        self.assertNotIn("net_pnl", watchlist)
        self.assertEqual(
            "ETF_ONLY_PNL",
            payload["operator_view"]["research"]["price_only"]["metrics"]["net_pnl"],
        )

        server, _, _ = self._serve(state=state)
        with urllib.request.urlopen(
            f"http://127.0.0.1:{server.server_port}/", timeout=2
        ) as response:
            body = response.read().decode("utf-8")
        for expected in (
            "Premarket Watchlist",
            "Separate dynamic-stock shadow lane",
            "INELIGIBLE_DATA_COVERAGE",
            "PRICE_BELOW_MINIMUM",
            "PROVIDER_SCAN_FROZEN_SHADOW_ONLY",
            "Provider audit hash",
            "CONTRACT_ONLY_INJECTED",
            "Eligible retained beyond top five",
            "Exact no-trade / risk reason",
            "SHADOW_ONLY_NO_ORDER",
        ):
            self.assertIn(expected, body)
        self.assertNotIn("<script>bad()</script>", body)
        self.assertIn("&lt;script&gt;bad()&lt;/script&gt;", body)

    def test_evaluation_bundle_is_normalized_into_operator_view(self) -> None:
        evaluation = DashboardState(
            {
                "evaluation": {
                    "status": "available",
                    "gate_result": "fail to advance",
                    "edge_claim": "NO_EDGE_CLAIM",
                    "adaptive_model_authority": "SHADOW_ONLY",
                    "automatic_promotion": False,
                    "artifact_sha256": "a" * 64,
                    "bundle_sha256": "b" * 64,
                    "input_manifest_sha256": "c" * 64,
                    "evaluator_implementation_sha256": "d" * 64,
                }
            }
        ).sanitized()["operator_view"]["evaluation"]

        self.assertEqual("AVAILABLE", evaluation["status"])
        self.assertEqual("FAIL_TO_ADVANCE", evaluation["gate_result"])
        self.assertEqual("NO_EDGE_CLAIM", evaluation["edge_claim"])
        self.assertEqual("SHADOW_ONLY", evaluation["adaptive_model_authority"])
        self.assertFalse(evaluation["automatic_promotion"])
        self.assertEqual("a" * 64, evaluation["artifact_sha256"])
        self.assertEqual("b" * 64, evaluation["bundle_sha256"])
        self.assertEqual("c" * 64, evaluation["input_manifest_sha256"])
        self.assertEqual(
            "d" * 64, evaluation["evaluator_implementation_sha256"]
        )

    def test_hybrid_market_authority_is_visible_in_operator_view(self) -> None:
        view = DashboardState(
            {
                "market": {
                    "mode": "HYBRID_BAR_STREAM_REST_REPAIR",
                    "feed": "IEX",
                    "feed_status": "REST_AUTHORITATIVE_FALLBACK",
                    "session": "2026-07-21",
                    "stream_status": "CONNECTING",
                    "decision_authority": "FIXED_ORIGIN_IEX_REST",
                    "quote_authority": "FIXED_ORIGIN_IEX_REST",
                    "connection_evidence_level": "SDK_ATTEMPT_ONLY",
                    "startup_bound": True,
                    "degraded_reason": "STREAM_NOT_READY_REST_FALLBACK",
                    "data_freshness": {
                        "status": "REST_AUTHORITATIVE_FALLBACK",
                        "age_seconds": None,
                        "observed_at_utc": "2026-07-21T14:01:00+00:00",
                    },
                }
            }
        ).sanitized()["operator_view"]["market"]

        self.assertEqual("HYBRID_BAR_STREAM_REST_REPAIR", view["mode"])
        self.assertEqual("FIXED_ORIGIN_IEX_REST", view["decision_authority"])
        self.assertEqual("FIXED_ORIGIN_IEX_REST", view["quote_authority"])
        self.assertEqual("CONNECTING", view["stream_status"])
        self.assertEqual("SDK_ATTEMPT_ONLY", view["connection_evidence_level"])
        self.assertTrue(view["startup_bound"])
        self.assertEqual(
            "STREAM_NOT_READY_REST_FALLBACK", view["degraded_reason"]
        )

    def test_v8_risk_budget_is_normalized_without_account_identity(self) -> None:
        state = DashboardState(
            {
                "risk": {
                    "risk_budget_snapshot": {
                        "account_identity_fingerprint": "a" * 32,
                        "status": "active",
                        "observed_at_utc": "2026-07-21T14:01:00Z",
                        "current_equity": "98000.00",
                        "start_of_day_equity": "99000.00",
                        "risk_equity": "98000.00",
                        "paper_risk_capital_ceiling": None,
                        "buying_power": "175000.00",
                        "active_risk_stage": "PAPER_CANARY",
                        "symbol_gross_exposure": "900.00",
                        "cluster_gross_exposure": "1200.00",
                        "total_account_gross_exposure": "1300.00",
                        "symbol_open_risk": "18.00",
                        "cluster_open_risk": "28.00",
                        "total_account_open_risk": "31.00",
                        "pending_order_risk": "7.00",
                        "realized_session_pnl": "-12.50",
                        "unrealized_session_pnl": "4.25",
                        "high_water_equity": "100000.00",
                        "current_drawdown": "0.02",
                        "risk_policy": {
                            "stage": "PAPER_CANARY",
                            "risk_per_trade_pct": "0.0010",
                            "max_position_notional_pct": "0.02",
                            "soft_daily_loss_pct": None,
                            "hard_daily_loss_pct": "0.0025",
                        },
                    },
                    "percentage_risk_decision": {
                        "action": "REJECTED",
                        "trade_risk_budget": "98.00",
                        "reason_codes": [
                            "CLUSTER_OPEN_RISK_CAP_EXHAUSTED",
                            "LIQUIDITY_CAP_BELOW_MINIMUM",
                        ],
                        "binding_caps": ["cluster_open_risk", "liquidity"],
                    },
                }
            }
        )

        first = state.sanitized()["operator_view"]["risk_budget"]
        second = state.sanitized()["operator_view"]["risk_budget"]
        self.assertEqual(first, second)
        self.assertEqual("ACTIVE", first["status"])
        self.assertEqual("98000.00", first["current_equity"])
        self.assertEqual("99000.00", first["start_of_day_equity"])
        self.assertEqual("98000.00", first["effective_risk_equity"])
        self.assertEqual("NOT_ACTIVE", first["paper_risk_capital_ceiling"])
        self.assertEqual("PAPER_CANARY", first["active_risk_stage"])
        self.assertEqual("0.0010", first["risk_per_trade_pct"])
        self.assertEqual("98.00", first["risk_per_trade_amount"])
        self.assertEqual("0.02", first["max_position_notional_pct"])
        self.assertEqual("1960.0000", first["max_position_notional_amount"])
        self.assertEqual("1300.00", first["total_gross_exposure"])
        self.assertEqual("31.00", first["total_open_risk"])
        self.assertEqual("7.00", first["pending_order_risk"])
        self.assertEqual("NOT_ACTIVE", first["soft_daily_loss_pct"])
        self.assertEqual("245.000000", first["hard_daily_loss_amount"])
        self.assertEqual("cluster_open_risk, liquidity", first["binding_cap"])
        self.assertNotIn("account_identity_fingerprint", first)
        self.assertEqual(
            "FINAL_BROKER_AVAILABILITY_CONSTRAINT_ONLY_NOT_INTENDED_DEPLOYMENT",
            first["buying_power_role"],
        )

    def test_v8_risk_budget_html_uses_explicit_units_and_inactive_values(self) -> None:
        state = DashboardState(
            {
                "risk_budget_snapshot": {
                    "current_equity": "100000",
                    "start_of_day_equity": "100000",
                    "risk_equity": "100000",
                    "paper_risk_capital_ceiling": None,
                    "buying_power": "180000",
                    "active_risk_stage": "PAPER_CANARY",
                    "risk_policy": {
                        "risk_per_trade_pct": "0.0010",
                        "max_position_notional_pct": "0.02",
                        "soft_daily_loss_pct": None,
                        "hard_daily_loss_pct": "0.0025",
                    },
                },
                "risk_decision": {
                    "action": "REJECTED",
                    "trade_risk_budget": "100",
                    "reason_codes": ["BUYING_POWER_CAP_BELOW_MINIMUM"],
                    "binding_caps": ["buying_power"],
                },
            }
        )
        server, _, _ = self._serve(state=state)
        with urllib.request.urlopen(
            f"http://127.0.0.1:{server.server_port}/", timeout=2
        ) as response:
            body = response.read().decode("utf-8")

        for expected in (
            "V8 percentage-equity risk budget",
            "0.1000%",
            "$100",
            "2.00%",
            "$2000.00",
            "Buying power (final constraint only)",
            "not intended deployment",
            "NOT_ACTIVE",
            "BUYING_POWER_CAP_BELOW_MINIMUM",
            "buying_power",
        ):
            self.assertIn(expected, body)

    def test_runtime_research_report_overrides_static_placeholder(self) -> None:
        view = DashboardState(
            {
                "price_vs_sentiment": {
                    "status": "IMPLEMENTED_AWAITING_HISTORICAL_DATASET",
                    "session_count": 0,
                    "report_sha256": "a" * 64,
                    "reason_codes": ["STATIC_PLACEHOLDER"],
                },
                "research": {
                    "status": "completed",
                    "trial_id": "runtime-trial",
                    "report_sha256": "b" * 64,
                    "paper_fills_used_as_alpha_labels": False,
                    "evidence": {
                        "observed_sessions": 3,
                        "edge_claim": "NO_EDGE_CLAIM",
                        "reason_codes": ["MINIMUM_SESSION_EVIDENCE_NOT_MET"],
                    },
                    "scenarios": [
                        {
                            "scenario": "base",
                            "aggregate": {
                                "closed_trade_count": 2,
                                "net_pnl_proxy": "1.25",
                            },
                        }
                    ],
                },
            }
        ).sanitized()["operator_view"]
        research = view["research"]
        self.assertEqual("COMPLETED", research["status"])
        self.assertEqual(3, research["sessions"])
        self.assertEqual(1, research["trial_count"])
        self.assertEqual("b" * 64, research["report_sha256"])
        self.assertEqual(2, research["price_only"]["metrics"]["closed_trades"])
        self.assertEqual("base", research["scenarios"][0]["scenario"])
        self.assertEqual(
            2,
            research["scenarios"][0]["price_only"]["metrics"]["closed_trades"],
        )
        self.assertEqual(
            ["MINIMUM_SESSION_EVIDENCE_NOT_MET"], research["reason_codes"]
        )

    def test_kill_switch_is_read_only_by_default(self) -> None:
        state = DashboardState()
        server, auth, csrf = self._serve(state=state)
        request = urllib.request.Request(
            f"http://127.0.0.1:{server.server_port}/api/kill-switch",
            method="POST",
            headers={"Authorization": f"Bearer {auth}", "X-CSRF-Token": csrf},
        )
        with self.assertRaises(urllib.error.HTTPError) as raised:
            urllib.request.urlopen(request, timeout=2)
        try:
            self.assertEqual(403, raised.exception.code)
        finally:
            raised.exception.close()
        self.assertFalse(state.killed)

    def test_control_requires_both_tokens(self) -> None:
        state = DashboardState()
        server, auth, csrf = self._serve(state=state, allow_controls=True)
        url = f"http://127.0.0.1:{server.server_port}/api/kill-switch"
        missing = urllib.request.Request(url, method="POST")
        with self.assertRaises(urllib.error.HTTPError) as raised:
            urllib.request.urlopen(missing, timeout=2)
        try:
            self.assertEqual(403, raised.exception.code)
        finally:
            raised.exception.close()

        authorized = urllib.request.Request(
            url,
            method="POST",
            headers={"Authorization": f"Bearer {auth}", "X-CSRF-Token": csrf},
        )
        with urllib.request.urlopen(authorized, timeout=2) as response:
            self.assertEqual(200, response.status)
        self.assertTrue(state.killed)

    def test_recursive_redaction(self) -> None:
        value = redact({"api_key": "sensitive", "safe": [{"access_token": "sensitive"}]})
        rendered = json.dumps(value)
        self.assertNotIn("sensitive", rendered)
        self.assertIn("[REDACTED:", rendered)

    def test_boolean_secret_disclosure_flag_remains_machine_readable(self) -> None:
        value = redact({"secret_values_included": False})
        self.assertEqual({"secret_values_included": False}, value)

    def test_credential_state_flags_are_visible_but_values_remain_redacted(self) -> None:
        value = redact(
            {
                "credentials_read": True,
                "private_credentials_present": True,
                "credential": "never-display-me",
            }
        )
        self.assertTrue(value["credentials_read"])
        self.assertTrue(value["private_credentials_present"])
        self.assertNotIn("never-display-me", str(value["credential"]))


if __name__ == "__main__":
    unittest.main()
