"""Offline dependency-boundary contract for the isolated cloud operator."""

from __future__ import annotations

import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
LOCK = ROOT / "requirements-cloud-operator.lock"

EXPECTED_LINES = (
    "annotated-types==0.7.0 --hash=sha256:1f02e8b43a8fbbc3f3e0d4f0f4bfc8131bcb4eebe8849b8e5c773f3a1c582a53",
    "anyio==4.14.2 --hash=sha256:9f505dda5ac9f0c8309b5e8bd445a8c2bf7246f3ce950121e45ea15bc41d1494",
    "certifi==2026.6.17 --hash=sha256:2227dcbaafe0d2f59279d1762ddddc37783ed4354594f194ffc31d20f41fc3db",
    "colorama==0.4.6 --hash=sha256:4f1d9991f5acc0ca119f9d443620b77f9d6b33703e51011c16baf57afb285fc6",
    "distro==1.9.0 --hash=sha256:7bffd925d65168f85027d8da9af6bddab658135b840670a223589bc0c8ef02b2",
    "h11==0.16.0 --hash=sha256:63cf8bbe7522de3bf65932fda1d9c2772064ffb3dae62d55932da54b31cb6c86",
    "httpcore==1.0.9 --hash=sha256:2d400746a40668fc9dec9810239072b40b4484b640a8c38fd654a024c7a1bf55",
    "httpx==0.28.1 --hash=sha256:d909fcccc110f8c7faf814ca82a9a4d816bc5a6dbfea25d6591d6985b8ba59ad",
    "idna==3.18 --hash=sha256:7f952cbe720b688055e3f87de14f5c3e5fdaa8bc3928985c4077ca689de849a2",
    "jiter==0.16.0 --hash=sha256:46add52f4ad47a08bfb1219f3e673da972191489a33016edefdb5ea55bfa8c48",
    "openai==2.46.0 --hash=sha256:672381db55efb3a1e2610f29304c130cccdd0b319bace4d492b2443cb64c1e7c",
    "pydantic==2.13.4 --hash=sha256:45a282cde31d808236fd7ea9d919b128653c8b38b393d1c4ab335c62924d9aba",
    "pydantic_core==2.46.4 --hash=sha256:926c9541b14b12b1681dca8a0b75feb510b06c6341b70a8e500c2fdcff837cce",
    "sniffio==1.3.1 --hash=sha256:2f6da418d1f1e0fddd844478f41680e794e6051915791a034ff65e5f100525a2",
    "tqdm==4.69.0 --hash=sha256:9979978912be667a6ef21fd5d8abf54e324e63d82f7f43c360792ebc2bc4e622",
    "typing-inspection==0.4.2 --hash=sha256:4ed1cacbdc298c220f1bd249ed5287caa16f34d44ef4e9c3d0cbad5b521545e7",
    "typing_extensions==4.16.0 --hash=sha256:481caa481374e813c1b176ada14e97f1f67a4539ce9cfeb3f350d78d6370c2e8",
)
LINE = re.compile(r"^([A-Za-z0-9_.-]+)==([^ ]+) --hash=sha256:([0-9a-f]{64})$")
FORBIDDEN = (
    "alpaca",
    "broker",
    "trading",
    "market",
    "pandas",
    "numpy",
    "websocket",
    "sseclient",
)


class CloudOperatorRequirementsTests(unittest.TestCase):
    def test_lock_is_exactly_the_openai_runtime_closure_with_hashes(self) -> None:
        lines = [
            line
            for line in LOCK.read_text(encoding="utf-8").splitlines()
            if line and not line.startswith("#")
        ]
        parsed = [LINE.fullmatch(line) for line in lines]
        self.assertTrue(all(parsed))
        self.assertEqual(EXPECTED_LINES, tuple(lines))

    def test_lock_has_no_broker_or_trading_dependency(self) -> None:
        names = [
            match.group(1).lower()
            for line in LOCK.read_text(encoding="utf-8").splitlines()
            if (match := LINE.fullmatch(line))
        ]
        for forbidden in FORBIDDEN:
            self.assertFalse(any(forbidden in name for name in names), forbidden)


if __name__ == "__main__":  # pragma: no cover
    unittest.main()
