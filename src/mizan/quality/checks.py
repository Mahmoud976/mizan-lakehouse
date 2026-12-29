"""A small, declarative data-quality engine.

Each check compiles to one SQL statement, so it runs unchanged on DuckDB and on
Spark and a failure names the exact table, column and observed value. The contract
lives in ``expectations.yml`` next to this file, not in code.
"""
from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import yaml

from ..config import ROOT, RunContext, Settings
from ..engine import Engine
from ..layers import gold as gold_layer
from ..layers import silver as silver_layer
from ..logging_utils import get_logger

log = get_logger("mizan.quality")

EXPECTATIONS = Path(__file__).with_name("expectations.yml")


@dataclass
class CheckResult:
    name: str
    table: str
    check_type: str
    severity: str
    passed: bool
    observed: float | str | None
    expected: str
    detail: str = ""


@dataclass
class QualityReport:
    run_id: str
    engine: str
    ts: str
    checks: list[CheckResult] = field(default_factory=list)

    @property
    def failed(self) -> list[CheckResult]:
        return [c for c in self.checks if not c.passed]

    @property
    def critical_failures(self) -> list[CheckResult]:
        return [c for c in self.failed if c.severity == "critical"]

    @property
    def pass_rate(self) -> float:
        return round(100.0 * (len(self.checks) - len(self.failed)) / max(len(self.checks), 1), 2)

    def as_dict(self) -> dict:
        return {
            "run_id": self.run_id,
            "engine": self.engine,
            "ts": self.ts,
            "summary": {
                "total": len(self.checks),
                "passed": len(self.checks) - len(self.failed),
                "failed": len(self.failed),
                "critical_failed": len(self.critical_failures),
                "pass_rate": self.pass_rate,
                "status": "failed" if self.critical_failures else "passed",
            },
            "checks": [asdict(c) for c in self.checks],
        }


def write_report(settings: Settings, report: QualityReport) -> None:
    """Persist a report where the dashboard reads it, and append it to the run history.

    Shared with the arrival gate: a drop that fails at the bronze load has to leave
    the same evidence behind as a failure at the gate.
    """
    payload = report.as_dict()
    settings.reports.mkdir(parents=True, exist_ok=True)
    (settings.reports / "quality.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    history_path = settings.lake / "_quality" / "history.jsonl"
    history_path.parent.mkdir(parents=True, exist_ok=True)
    with history_path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps({"run_id": report.run_id, "ts": report.ts, **payload["summary"]}) + "\n")


class QualityRunner:
    def __init__(self, engine: Engine, settings: Settings, ctx: RunContext, spec_path: Path = EXPECTATIONS):
        self.engine = engine
        self.settings = settings
        self.ctx = ctx
        self.spec = yaml.safe_load(spec_path.read_text(encoding="utf-8"))
        self.baseline_path = settings.lake / "_quality" / "baseline.json"

    # -- SQL per check type ----------------------------------------------
    def _sql(self, check: dict) -> tuple[str, float, str]:
        kind = check["type"]
        table = check["table"]
        if kind == "unique":
            columns = check.get("columns") or [check["column"]]
            key = ", ".join(columns)
            return (
                f"SELECT COUNT(*) FROM (SELECT {key} FROM {table} GROUP BY {key} HAVING COUNT(*) > 1) dup",
                0,
                f"{key} unique",
            )
        if kind == "not_null":
            return (
                f"SELECT COUNT(*) FROM {table} WHERE {check['column']} IS NULL",
                0,
                f"{check['column']} not null",
            )
        if kind == "accepted_values":
            values = ", ".join(f"'{v}'" for v in check["values"])
            return (
                f"SELECT COUNT(*) FROM {table} WHERE {check['column']} NOT IN ({values})",
                0,
                f"{check['column']} in {check['values']}",
            )
        if kind == "referential_integrity":
            return (
                f"SELECT COUNT(*) FROM {table} t LEFT JOIN {check['ref_table']} r "
                f"ON t.{check['column']} = r.{check['ref_column']} "
                f"WHERE t.{check['column']} IS NOT NULL AND r.{check['ref_column']} IS NULL",
                0,
                f"{check['column']} -> {check['ref_table']}.{check['ref_column']}",
            )
        if kind == "row_count_min":
            return (f"SELECT COUNT(*) FROM {table}", float(check["min"]), f">= {check['min']} rows")
        if kind == "row_count_equals":
            if "expected" in check:
                target = float(check["expected"])
            else:
                target = float(self.engine.query(f"SELECT COUNT(*) AS n FROM {check['ref_table']}").iloc[0]["n"])
            return (f"SELECT COUNT(*) FROM {table}", target, f"= {int(target)} rows")
        if kind == "expression":
            return (check["sql"], 0, "0 failing rows")
        if kind == "freshness":
            as_of = self.engine.query("SELECT MAX(date_key) AS d FROM fact_sales").iloc[0]["d"]
            return (
                f"SELECT COUNT(*) FROM {table} WHERE {check['column']} >= CAST('{as_of}' AS TIMESTAMP) "
                f"- {int(check['max_days'])} * INTERVAL '1 day'",
                1,
                f"{check['column']} within {check['max_days']} days of {as_of}",
            )
        if kind == "distribution_drift":
            return (
                f"SELECT AVG(CAST({check['column']} AS DOUBLE)) FROM {table}",
                -1,  # compared against the stored baseline below
                f"mean {check['column']} within {check['z_threshold']} sigma of baseline",
            )
        raise ValueError(f"unknown check type: {kind}")

    # -- run --------------------------------------------------------------
    def run(self) -> QualityReport:
        from .arrival import evaluate as evaluate_arrival  # arrival reads the contract too

        silver_layer.register(self.engine, self.settings)
        gold_layer.register(self.engine, self.settings)
        baseline = self._load_baseline()
        report = QualityReport(run_id=self.ctx.run_id, engine=self.ctx.engine,
                               ts=datetime.now(timezone.utc).isoformat(timespec="seconds"))
        # The drops are checked first: a partial file makes every silver and gold
        # number below it meaningless, so it is reported before them and in the
        # same list, with the same severity and the same observed/expected shape.
        for result in evaluate_arrival(self.settings):
            report.checks.append(result)
            if not result.passed:
                log.warning("quality: FAIL %s (%s) observed=%s expected=%s", result.name,
                            result.severity, result.observed, result.expected)
        for check in self.spec["checks"]:
            try:
                sql, target, expected = self._sql(check)
                observed = self.engine.query(sql).iloc[0, 0]
                observed = float(observed) if observed is not None else 0.0
                if check["type"] == "freshness":
                    passed = observed >= target
                elif check["type"] == "distribution_drift":
                    passed = self._drift_ok(check, observed, baseline)
                elif check["type"] in ("row_count_min",):
                    passed = observed >= target
                elif check["type"] == "row_count_equals":
                    passed = int(observed) == int(target)
                else:
                    passed = observed <= target
                detail = ""
            except Exception as error:  # noqa: BLE001 - a broken check is a failed check
                observed, passed, detail = None, False, f"check error: {error}"
                expected = check["type"]
            result = CheckResult(
                name=check["name"], table=check["table"], check_type=check["type"],
                severity=check.get("severity", "critical"), passed=bool(passed),
                observed=observed, expected=expected, detail=detail,
            )
            report.checks.append(result)
            if not passed:
                log.warning("quality: FAIL %s (%s) observed=%s expected=%s", result.name,
                            result.severity, observed, expected)
        self._save(report, baseline)
        log.info("quality: %d/%d passed (critical failures: %d)",
                 len(report.checks) - len(report.failed), len(report.checks), len(report.critical_failures))
        return report

    # -- drift baseline ---------------------------------------------------
    def _load_baseline(self) -> dict:
        if self.baseline_path.exists():
            return json.loads(self.baseline_path.read_text(encoding="utf-8"))
        return {}

    def _drift_ok(self, check: dict, observed: float, baseline: dict) -> bool:
        entry = baseline.get(check["name"])
        if not entry:
            return True
        sigma = entry.get("std") or 0.0
        if sigma == 0:
            return True
        z = abs(observed - entry["mean"]) / (sigma / max(entry.get("n_sqrt", 1.0), 1.0))
        return z <= float(check["z_threshold"])

    def _save(self, report: QualityReport, baseline: dict) -> None:
        write_report(self.settings, report)

        # Refresh the drift baseline from this run so the next run is compared to it.
        stats = self.engine.query(
            "SELECT AVG(CAST(revenue_usd AS DOUBLE)) AS mean, STDDEV_POP(CAST(revenue_usd AS DOUBLE)) AS std, "
            "COUNT(*) AS n FROM fact_sales"
        )
        if len(stats):
            row = stats.iloc[0]
            baseline["revenue_no_drift"] = {
                "mean": float(row["mean"] or 0.0),
                "std": float(row["std"] or 0.0),
                "n_sqrt": max(float(row["n"] or 1) ** 0.5, 1.0),
            }
            self.baseline_path.parent.mkdir(parents=True, exist_ok=True)
            self.baseline_path.write_text(json.dumps(baseline, indent=2), encoding="utf-8")
