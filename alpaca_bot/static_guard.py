"""Fail-closed static checks for the production authority boundary.

The guard deliberately uses the Python AST instead of a substring-only scan so
comments and documentation cannot accidentally disable a release.  It is a
second line of defence; runtime paper guards remain authoritative.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable


@dataclass(frozen=True, slots=True)
class StaticViolation:
    path: str
    line: int
    code: str
    message: str


_FORBIDDEN_IMPORTS = {
    "alpaca_trade_api": ("SG001", "legacy Alpaca SDK is forbidden"),
    "pickle": ("SG002", "executable object deserialization is forbidden"),
    "joblib": ("SG003", "executable object deserialization is forbidden"),
}

_FORBIDDEN_CALLS = {
    "eval": ("SG004", "dynamic evaluation is forbidden"),
    "exec": ("SG005", "dynamic execution is forbidden"),
    "cancel_orders": ("SG006", "account-wide cancellation is forbidden"),
    "close_all_positions": ("SG007", "account-wide liquidation is forbidden"),
}

_DEPRECATED_IDENTIFIERS = {
    "daytrade_count",
    "last_daytrade_count",
    "pattern_day_trader",
    "daytrading_buying_power",
    "last_daytrading_buying_power",
    "pdt_check",
    "dtbp_check",
    "dtbp",
}

_GENERIC_ENDPOINT_KEYS = {
    "base_url",
    "base_endpoint",
    "broker_url",
    "trading_url",
    "url_override",
}

_LEGACY_SWITCHES = {"paper_trading", "enable_execution", "live_trading"}

# These layers may describe decisions or render state, but they must never gain
# transport or order-state authority. ``replay`` may import the pure risk
# evaluator for path parity; it still cannot import broker/execution adapters.
_FORBIDDEN_LAYER_IMPORTS = {
    "strategy.py": frozenset({"broker", "execution", "safety", "storage"}),
    "sentiment.py": frozenset({"broker", "execution", "safety", "storage"}),
    "learning.py": frozenset({"broker", "execution", "safety", "storage"}),
    "data.py": frozenset({"broker", "execution", "safety", "storage"}),
    "dataset.py": frozenset({"broker", "execution", "safety", "storage"}),
    "dashboard.py": frozenset({"broker", "execution"}),
    "dynamic_market_data_adapter.py": frozenset(
        {
            "autonomous_session",
            "autonomy_runtime",
            "broker",
            "execution",
            "percent_equity_risk",
            "production_risk",
            "safety",
            "storage",
            "subprocess",
        }
    ),
    "dynamic_provider_scanner.py": frozenset(
        {
            "autonomous_session",
            "autonomy_runtime",
            "broker",
            "execution",
            "percent_equity_risk",
            "production_risk",
            "safety",
            "storage",
            "subprocess",
        }
    ),
    "dynamic_cohort_capture.py": frozenset(
        {
            "autonomous_session",
            "autonomy_runtime",
            "broker",
            "execution",
            "percent_equity_risk",
            "production_risk",
            "safety",
            "storage",
            "subprocess",
        }
    ),
    "dynamic_watchlist.py": frozenset(
        {
            "autonomous_session",
            "autonomy_runtime",
            "broker",
            "execution",
            "percent_equity_risk",
            "production_risk",
            "safety",
            "storage",
            "subprocess",
        }
    ),
    "dynamic_watchlist_runtime.py": frozenset(
        {
            "autonomous_session",
            "autonomy_runtime",
            "broker",
            "execution",
            "percent_equity_risk",
            "production_risk",
            "safety",
            "storage",
            "subprocess",
        }
    ),
    "dynamic_watchlist_shadow.py": frozenset(
        {
            "autonomous_session",
            "autonomy_runtime",
            "broker",
            "execution",
            "percent_equity_risk",
            "production_risk",
            "safety",
            "storage",
            "subprocess",
        }
    ),
    "model_registry.py": frozenset({"broker", "execution"}),
    "scheduler.py": frozenset({"broker", "execution"}),
    "replay.py": frozenset({"broker", "execution"}),
}

_NETWORK_IMPORT_ROOTS = frozenset(
    {
        "requests",
        "httpx",
        "aiohttp",
        "urllib3",
        "socket",
        "websocket",
        "websockets",
    }
)
_APPROVED_NETWORK_MODULES = frozenset(
    {
        "broker.py",
        "market_data_adapter.py",
        "dynamic_market_data_adapter.py",
        "dynamic_cohort_capture.py",
    }
)

_PROTECTED_TRANSPORT_CALLS = frozenset(
    {"_request_json", "_read_json", "_mutate_json"}
)
_PROTECTED_ORDER_CALLS = frozenset({"submit_order", "cancel_order"})
_PROTECTED_DISPATCH_CALLS = {
    "_begin_submission": frozenset({"execution.py"}),
    "_issue_dispatch_proof": frozenset({"execution.py"}),
    "_consume_dispatch_proof": frozenset({"broker.py"}),
    "_transition_to_submitting": frozenset({"execution.py"}),
    "_transition_intent": frozenset({"storage.py"}),
    "transition_intent": frozenset({"execution.py", "storage.py"}),
}
_PRIVATE_MUTATION_CLASS_PREFIX = "_alpacapapermutation"
_RESEARCH_CANDIDATE_AUTHORITY = "RESEARCH_ONLY_NO_ORDER_AUTHORITY"
_CANDIDATE_FORBIDDEN_IMPORTS = frozenset(
    {
        "autonomous_canary",
        "autonomous_session",
        "autonomy_runtime",
        "broker",
        "execution",
        "production_session_engine",
        "production_session_market_data",
        "production_risk",
        "safety",
        "storage",
    }
)
_CANDIDATE_FORBIDDEN_CONSUMERS = frozenset(
    {
        "autonomous_canary.py",
        "autonomous_session.py",
        "autonomy_runtime.py",
        "broker.py",
        "execution.py",
        "production_session_engine.py",
        "production_session_market_data.py",
    }
)


def _name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        return node.attr
    return ""


def _violation(path: Path, node: ast.AST, code: str, message: str) -> StaticViolation:
    return StaticViolation(str(path), int(getattr(node, "lineno", 1)), code, message)


def scan_file(path: Path) -> tuple[StaticViolation, ...]:
    try:
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
    except (OSError, UnicodeError, SyntaxError) as exc:
        return (StaticViolation(str(path), 1, "SG000", f"unscannable Python source: {exc}"),)

    findings: list[StaticViolation] = []
    forbidden_layer_imports = _FORBIDDEN_LAYER_IMPORTS.get(path.name, frozenset())
    if path.name.endswith("_candidate.py"):
        forbidden_layer_imports = forbidden_layer_imports | _CANDIDATE_FORBIDDEN_IMPORTS
    nodes = tuple(ast.walk(tree))

    if path.name.endswith("_candidate.py"):
        declared_authority: object | None = None
        declaration_node: ast.AST = tree
        for statement in tree.body:
            if (
                isinstance(statement, ast.Assign)
                and any(
                    isinstance(target, ast.Name)
                    and target.id == "EXECUTION_AUTHORITY"
                    for target in statement.targets
                )
            ):
                declaration_node = statement
                if isinstance(statement.value, ast.Constant):
                    declared_authority = statement.value.value
            elif (
                isinstance(statement, ast.AnnAssign)
                and isinstance(statement.target, ast.Name)
                and statement.target.id == "EXECUTION_AUTHORITY"
            ):
                declaration_node = statement
                if isinstance(statement.value, ast.Constant):
                    declared_authority = statement.value.value
        if declared_authority != _RESEARCH_CANDIDATE_AUTHORITY:
            findings.append(
                _violation(
                    path,
                    declaration_node,
                    "SG030",
                    "research candidate must declare fixed no-order authority",
                )
            )

    # Resolve simple import/assignment aliases before checking calls.  The
    # release guard must not be bypassable by binding a protected operation to
    # an innocuous local name and invoking that name later.
    protected_alias_targets = frozenset(
        {
            *_FORBIDDEN_CALLS,
            *_PROTECTED_TRANSPORT_CALLS,
            *_PROTECTED_ORDER_CALLS,
            *_PROTECTED_DISPATCH_CALLS,
            "create_armed_paper_broker",
            "AlpacaPaperExecutionAdapter",
            "TradingClient",
            "_AlpacaPaperMutationBroker",
        }
    )
    call_aliases: dict[str, str] = {}
    for node in nodes:
        if isinstance(node, ast.ImportFrom):
            for alias in node.names:
                if alias.name in protected_alias_targets:
                    call_aliases[alias.asname or alias.name] = alias.name

    def assignment_names(node: ast.AST) -> tuple[str, ...]:
        if isinstance(node, ast.Name):
            return (node.id,)
        if isinstance(node, (ast.Tuple, ast.List)):
            return tuple(
                name
                for item in node.elts
                for name in assignment_names(item)
            )
        return ()

    changed = True
    while changed:
        changed = False
        for node in nodes:
            targets: tuple[str, ...] = ()
            value: ast.AST | None = None
            if isinstance(node, ast.Assign):
                targets = tuple(
                    name
                    for target in node.targets
                    for name in assignment_names(target)
                )
                value = node.value
            elif isinstance(node, ast.AnnAssign):
                targets = assignment_names(node.target)
                value = node.value
            elif isinstance(node, ast.NamedExpr):
                targets = assignment_names(node.target)
                value = node.value
            if not targets or value is None:
                continue
            source = _name(value)
            resolved = call_aliases.get(source, source)
            if resolved not in protected_alias_targets:
                continue
            for target in targets:
                if call_aliases.get(target) != resolved:
                    call_aliases[target] = resolved
                    changed = True

    def inspect_import(node: ast.AST, module: str) -> None:
        normalized = module.lstrip(".")
        root = normalized.split(".", 1)[0]
        tail = normalized.rsplit(".", 1)[-1]
        if root in _FORBIDDEN_IMPORTS:
            code, message = _FORBIDDEN_IMPORTS[root]
            findings.append(_violation(path, node, code, message))
        if tail in forbidden_layer_imports:
            findings.append(
                _violation(
                    path,
                    node,
                    "SG020",
                    f"{path.stem} cannot import {tail} authority",
                )
            )
        if (
            path.name in _CANDIDATE_FORBIDDEN_CONSUMERS
            and tail.endswith("_candidate")
        ):
            findings.append(
                _violation(
                    path,
                    node,
                    "SG031",
                    "executor and session modules cannot import research candidates",
                )
            )
        if "alpaca_bot" in path.parts and root in {"git", "github"}:
            findings.append(
                _violation(
                    path,
                    node,
                    "SG029",
                    "runtime GitHub write authority is forbidden",
                )
            )
        if root in _NETWORK_IMPORT_ROOTS and path.name not in _APPROVED_NETWORK_MODULES:
            findings.append(
                _violation(
                    path,
                    node,
                    "SG021",
                    "network clients are restricted to approved fixed-origin adapters",
                )
            )
        if (
            normalized == "http.client"
            or normalized.startswith("http.client.")
        ) and path.name not in _APPROVED_NETWORK_MODULES:
            findings.append(
                _violation(
                    path,
                    node,
                    "SG021",
                    "network clients are restricted to approved fixed-origin adapters",
                )
            )
        if (
            normalized == "urllib.request"
            or normalized.startswith("urllib.request.")
        ) and path.name not in _APPROVED_NETWORK_MODULES:
            findings.append(
                _violation(
                    path,
                    node,
                    "SG021",
                    "network clients are restricted to approved fixed-origin adapters",
                )
            )

    for node in nodes:
        if isinstance(node, ast.Import):
            for alias in node.names:
                inspect_import(node, alias.name)
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            inspect_import(node, module)
            for alias in node.names:
                inspect_import(node, f"{module}.{alias.name}")
                if (
                    alias.name.lower().startswith(_PRIVATE_MUTATION_CLASS_PREFIX)
                    and path.name != "broker.py"
                ):
                    findings.append(
                        _violation(
                            path,
                            node,
                            "SG023",
                            "private paper mutation transports cannot be imported",
                        )
                    )
        elif isinstance(node, ast.Call):
            raw_called = _name(node.func)
            called = call_aliases.get(raw_called, raw_called)
            if "alpaca_bot" in path.parts and node.args:
                command = node.args[0]
                first_command: str | None = None
                if isinstance(command, ast.Constant) and isinstance(
                    command.value, str
                ):
                    parts = command.value.strip().split()
                    first_command = parts[0].lower() if parts else None
                elif isinstance(command, (ast.List, ast.Tuple)) and command.elts:
                    first = command.elts[0]
                    if isinstance(first, ast.Constant) and isinstance(
                        first.value, str
                    ):
                        first_command = first.value.strip().lower()
                if first_command in {"git", "gh"}:
                    findings.append(
                        _violation(
                            path,
                            node,
                            "SG029",
                            "runtime GitHub write authority is forbidden",
                        )
                    )
            if called in _FORBIDDEN_CALLS:
                code, message = _FORBIDDEN_CALLS[called]
                findings.append(_violation(path, node, code, message))
            if called in {"load", "unsafe_load"} and isinstance(node.func, ast.Attribute):
                owner = _name(node.func.value)
                if owner in {"yaml", "pickle"}:
                    findings.append(_violation(path, node, "SG008", "unsafe deserialization is forbidden"))
            if called in {"getenv", "get"} and node.args:
                first = node.args[0]
                if isinstance(first, ast.Constant) and isinstance(first.value, str):
                    if first.value.strip().lower() in {
                        "apca_api_base_url",
                        "alpaca_trading_url",
                        "broker_base_url",
                    }:
                        findings.append(
                            _violation(
                                path,
                                node,
                                "SG012",
                                "generic trading endpoint environment variable is forbidden",
                            )
                        )
            if called == "create_armed_paper_broker" and path.name not in {
                "broker.py",
                "cli.py",
                "autonomy_runtime.py",
            }:
                findings.append(
                    _violation(
                        path,
                        node,
                        "SG022",
                        "paper mutation factory calls are restricted to approved composition roots",
                    )
                )
            if called == "AlpacaPaperExecutionAdapter" and path.name != "broker.py":
                findings.append(
                    _violation(
                        path,
                        node,
                        "SG023",
                        "paper execution adapters cannot be constructed directly",
                    )
                )
            if called == "TradingClient":
                if path.name != "broker.py":
                    findings.append(
                        _violation(
                            path,
                            node,
                            "SG027",
                            "order-capable Alpaca SDK clients are restricted to the broker adapter",
                        )
                    )
                else:
                    keywords = {item.arg: item.value for item in node.keywords if item.arg}
                    paper = keywords.get("paper")
                    override = keywords.get("url_override")
                    if not (
                        isinstance(paper, ast.Constant)
                        and paper.value is True
                        and isinstance(override, ast.Constant)
                        and override.value is None
                    ):
                        findings.append(
                            _violation(
                                path,
                                node,
                                "SG028",
                                "broker TradingClient must use literal paper=True with override disabled",
                            )
                        )
            if called in _PROTECTED_TRANSPORT_CALLS and path.name != "broker.py":
                findings.append(
                    _violation(
                        path,
                        node,
                        "SG024",
                        "protected fixed-origin transport methods cannot be called externally",
                    )
                )
            if called in _PROTECTED_ORDER_CALLS and path.name not in {
                "broker.py",
                "execution.py",
            }:
                findings.append(
                    _violation(
                        path,
                        node,
                        "SG025",
                        "order mutation calls are restricted to the executor boundary",
                    )
                )
            if (
                called in _PROTECTED_DISPATCH_CALLS
                and path.name not in _PROTECTED_DISPATCH_CALLS[called]
            ):
                findings.append(
                    _violation(
                        path,
                        node,
                        "SG026",
                        "durable dispatch internals cannot be called outside their authority layer",
                    )
                )
            if (
                called.lower().startswith(_PRIVATE_MUTATION_CLASS_PREFIX)
                and path.name != "broker.py"
            ):
                findings.append(
                    _violation(
                        path,
                        node,
                        "SG023",
                        "private paper mutation transports cannot be constructed directly",
                    )
                )
        elif isinstance(node, (ast.Name, ast.Attribute)):
            identifier = _name(node).lower()
            if identifier in _DEPRECATED_IDENTIFIERS:
                findings.append(_violation(path, node, "SG009", "removed PDT/DTBP field is forbidden"))
            if identifier in _LEGACY_SWITCHES:
                findings.append(_violation(path, node, "SG010", "mutable live/paper execution switches are forbidden"))
            if identifier in _GENERIC_ENDPOINT_KEYS:
                findings.append(_violation(path, node, "SG012", "generic trading endpoint configuration is forbidden"))
            if (
                identifier.startswith(_PRIVATE_MUTATION_CLASS_PREFIX)
                and path.name != "broker.py"
            ):
                findings.append(
                    _violation(
                        path,
                        node,
                        "SG023",
                        "private paper mutation transports cannot be referenced directly",
                    )
                )
        elif isinstance(node, ast.arg):
            if node.arg.lower() in _GENERIC_ENDPOINT_KEYS:
                findings.append(_violation(path, node, "SG012", "generic trading endpoint configuration is forbidden"))
        elif isinstance(node, ast.keyword) and node.arg:
            fixed_sdk_override_disabled = (
                path.name == "broker.py"
                and node.arg.lower() == "url_override"
                and isinstance(node.value, ast.Constant)
                and node.value.value is None
            )
            if node.arg.lower() in _GENERIC_ENDPOINT_KEYS and not fixed_sdk_override_disabled:
                findings.append(_violation(path, node, "SG012", "generic trading endpoint configuration is forbidden"))
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            literal_value = node.value.strip().lower()
            # Build the live hostname so this guard does not self-match when it
            # scans source files outside the normal exclusion set.
            live_hostname = "api" + ".alpaca.markets"
            if live_hostname in literal_value and "paper-api.alpaca.markets" not in literal_value:
                findings.append(_violation(path, node, "SG011", "live Alpaca trading hostname is forbidden"))
            if literal_value == "npx" or literal_value.startswith("npx "):
                findings.append(_violation(path, node, "SG013", "runtime dependency acquisition is forbidden"))

    # Deduplicate AST nodes such as Attribute + nested Name reports.
    unique = {(f.path, f.line, f.code, f.message): f for f in findings}
    return tuple(sorted(unique.values(), key=lambda f: (f.path, f.line, f.code)))


def production_python_files(root: Path) -> Iterable[Path]:
    for path in sorted(root.glob("*.py")):
        if not path.name.startswith("test_"):
            yield path
    package = root / "alpaca_bot"
    if package.is_dir():
        for path in sorted(package.rglob("*.py")):
            if path.name != Path(__file__).name:
                yield path


def scan_tree(root: Path) -> tuple[StaticViolation, ...]:
    findings: list[StaticViolation] = []
    for path in production_python_files(root.resolve()):
        findings.extend(scan_file(path))
    return tuple(sorted(findings, key=lambda f: (f.path, f.line, f.code)))


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    findings = scan_tree(root)
    for finding in findings:
        print(f"{finding.path}:{finding.line}: {finding.code} {finding.message}")
    if findings:
        print(f"STATIC_GUARD_FAILED count={len(findings)}")
        return 1
    print("STATIC_GUARD_PASSED")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
