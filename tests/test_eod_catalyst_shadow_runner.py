from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
import hashlib
from pathlib import Path
import tempfile
import unittest

from alpaca_bot.domain import canonical_json
from alpaca_bot.eod_catalyst_shadow_runner import (
    EodShadowRunnerError,
    run_shadow_bundle,
    verify_stability_proof,
)
from alpaca_bot.evidence_advancement import (
    EtfPlannedSessionProof,
    RestartDrillProof,
    publish_etf_stability_proof,
)
from alpaca_bot.autonomous_session import FROZEN_UNIVERSE
from alpaca_bot.market_calendar import session_from_eastern


def _write(path: Path, value: object) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(canonical_json(value) + "\n", encoding="utf-8", newline="\n")
    return path


def _write_content_addressed(root: Path, value: object) -> tuple[Path, str]:
    raw = (canonical_json(value) + "\n").encode("utf-8")
    digest = hashlib.sha256(raw).hexdigest()
    return _write(root / f"{digest}.json", value), digest


class EodCatalystShadowRunnerTests(unittest.TestCase):
    def test_stability_gate_blocks_before_input_access(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            proof = root / "runtime" / "research" / "etf-stability" / "latest-passed.json"
            with self.assertRaisesRegex(EodShadowRunnerError, "unavailable or unsafe"):
                run_shadow_bundle(
                    input_bundle_path=root / "missing.json",
                    stability_proof_path=proof,
                    state_root=root / "runtime",
                )

    def test_valid_bundle_publishes_shadow_only_result(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            session = session_from_eastern(
                date(2026, 8, 13), calendar_version="runner-test", source="TEST"
            )
            sessions = tuple(
                session_from_eastern(
                    date(2026, 8, 3) + timedelta(days=index),
                    calendar_version="stability",
                    source="TEST",
                )
                for index in range(5)
            )
            proofs = tuple(
                EtfPlannedSessionProof(
                    item.session_date,
                    item.checksum,
                    0,
                    0,
                    FROZEN_UNIVERSE,
                    FROZEN_UNIVERSE,
                    True,
                    True,
                    True,
                    0,
                    tuple(f"{index + 1:064x}" for index in range(4)),
                )
                for item in sessions
            )
            drill = RestartDrillProof(
                sessions[-1].session_date, 4, 4, 0, 0, True, ("a" * 64,)
            )
            published = publish_etf_stability_proof(
                state_root=root / "runtime",
                official_sessions=sessions,
                proofs=proofs,
                restart_drills=(drill,),
            )
            proof = Path(str(published["artifact_path"])).parent / "latest-passed.json"
            history = []
            start = session.session_date - timedelta(days=200)
            for index in range(201):
                price = Decimal(60) + Decimal(index) / Decimal(100)
                history.append(
                    {
                        "session_date": (start + timedelta(days=index)).isoformat(),
                        "open": str(price),
                        "high": str(price * Decimal("1.02")),
                        "low": str(price * Decimal("0.98")),
                        "close": str(price),
                        "volume": "2000000",
                        "feed": "sip",
                        "official_session": True,
                        "available_at_utc": (session.close_utc + timedelta(minutes=16))
                        .isoformat()
                        .replace("+00:00", "Z"),
                        "source_sha256": f"{index + 20:064x}",
                    }
                )
            history[-1].update(
                {
                    "session_date": session.session_date.isoformat(),
                    "open": "62",
                    "high": "66",
                    "low": "61",
                    "close": "65",
                    "volume": "5000000",
                }
            )
            evaluated = session.close_utc + timedelta(minutes=20)
            next_decision = evaluated + timedelta(hours=17)
            bundle, bundle_sha256 = _write_content_addressed(
                root / "input",
                {
                    "schema_version": "eod-liquid-catalyst-swing-input-v1",
                    "source_authority": "GET_ONLY",
                    "feed": "sip",
                    "raw_provider_payloads_included": False,
                    "secret_values_included": False,
                    "hypothesis_frozen_at_utc": (session.close_utc - timedelta(days=1))
                    .isoformat()
                    .replace("+00:00", "Z"),
                    "evaluated_at_utc": evaluated.isoformat().replace("+00:00", "Z"),
                    "earliest_next_session_decision_at_utc": next_decision.isoformat().replace(
                        "+00:00", "Z"
                    ),
                    "official_session": {
                        "session_date": session.session_date.isoformat(),
                        "open_utc": session.open_utc.isoformat().replace("+00:00", "Z"),
                        "close_utc": session.close_utc.isoformat().replace(
                            "+00:00", "Z"
                        ),
                        "calendar_name": session.calendar_name,
                        "calendar_version": session.calendar_version,
                        "source": session.source,
                        "is_early_close": False,
                    },
                    "observations": [
                        {
                            "symbol": "TEST",
                            "asset_status": "ACTIVE",
                            "asset_classification": "US_COMMON_STOCK",
                            "exchange": "NASDAQ",
                            "tradable": True,
                            "symbol_change_status": "CLEAR",
                            "corporate_action_status": "CLEAR",
                            "sector": "TECHNOLOGY",
                            "source_sha256s": ["b" * 64],
                            "history": history,
                            "catalysts": [
                                {
                                    "article_id": "article_1",
                                    "source_tier": "PROFESSIONAL_ALPACA_NEWS",
                                    "catalyst_tier": 1,
                                    "materiality_score": 90,
                                    "created_at_utc": (
                                        session.close_utc - timedelta(hours=1)
                                    )
                                    .isoformat()
                                    .replace("+00:00", "Z"),
                                    "updated_at_utc": (
                                        session.close_utc - timedelta(hours=1)
                                    )
                                    .isoformat()
                                    .replace("+00:00", "Z"),
                                    "available_at_utc": (
                                        session.close_utc - timedelta(minutes=59)
                                    )
                                    .isoformat()
                                    .replace("+00:00", "Z"),
                                    "classification": "EARNINGS",
                                    "correction_status": "ORIGINAL",
                                    "filing_based_claim": False,
                                    "sec_corroborated": False,
                                    "sec_available_at_utc": None,
                                    "adverse_classification": None,
                                    "source_sha256s": ["c" * 64],
                                }
                            ],
                        }
                    ],
                },
            )
            result = run_shadow_bundle(
                input_bundle_path=bundle,
                stability_proof_path=proof,
                state_root=root / "runtime",
                expected_input_sha256=bundle_sha256,
            )
            self.assertEqual("COMPLETED_SHADOW", result["status"])
            self.assertEqual("SHADOW_ONLY", result["authority"])
            self.assertEqual(0, result["execution_authority"]["orders_submitted"])
            self.assertTrue(Path(str(result["artifact_path"])).is_file())

            validation = verify_stability_proof(
                stability_proof_path=proof,
                state_root=root / "runtime",
            )
            self.assertEqual(
                "ETF_FIVE_SESSION_STABILITY_PROVEN", validation["status"]
            )
            self.assertEqual(0, validation["broker_clients_created"])
            with self.assertRaisesRegex(EodShadowRunnerError, "hash differs"):
                run_shadow_bundle(
                    input_bundle_path=bundle,
                    stability_proof_path=proof,
                    state_root=root / "runtime",
                    expected_input_sha256="0" * 64,
                )


if __name__ == "__main__":
    unittest.main()
