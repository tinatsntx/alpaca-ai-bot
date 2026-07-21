# Recovered Grok-era baseline

The pre-rebuild source was recovered on July 20, 2026 from the local Grok/Codex task records after the top-level files had been replaced by V4 compatibility shims. This directory is intentionally non-executable: readable source is stored as `*.py.txt`, so importing the archive cannot start a client or submit an order.

Seven readable files are byte-for-byte matches for the sealed pre-change SHA-256 values: `agent.py`, `alpaca_client.py`, `execution.py`, `logger.py`, `main.py`, `sentiment.py`, and `test_x_sentiment.py`. `config.py` and `test_connection.py` originally used CRLF line endings without a final newline; their exact bytes and hashes are stored in `exact_crlf_sources.json`, while the readable copies use normalized LF endings.

No credential value is stored here. The existing private credential files were not deleted, copied, displayed, or modified during recovery.

The original `config.py` digest in `artifacts/baseline/source_inventory.json` was missing one hexadecimal `d`. The recovered bytes match the 64-character digest recorded by the sealed pre-change work ledger: `97f263dbb0fee862d2bb758c3b5e2958b1c7e6d7c336712acffdd88963f5c4d8`.
