"""Arrival and completeness checks for the scheduled file drops.

The gate in ``checks.py`` runs after silver and gold have been built, which is too
late to notice that the file a batch came from never fully arrived: by then the
short rows are already conformed, modelled and counted, and the cleanup is manual.
These checks run in the ingest step instead - before the batch is written to bronze
- and again inside the quality gate, so the report carries them next to every other
check.

What "complete" means for a drop, declared per source in ``expectations.yml``:

  * arrival   - there is a drop for every scheduled period, and the monthly series
                has no gap: a missing month is a missing batch, not a quiet month.
  * shape     - the header is the contracted one and every line carries the same
                number of fields, so a file cut off mid-write fails here instead of
                loading its half-written last record.
  * volume    - the drop holds at least ``min_rows`` rows, and exactly the count in
                ``<drop>.control.json`` when the source ships one.

A critical failure raises ``ArrivalError`` before anything is written: the run exits
non-zero, silver is never rebuilt from a partial drop, and the file stays out of the
manifest, so the same drop is retried once it is complete.
"""
from __future__ import annotations

import csv
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import yaml

from ..config import RunContext, Settings
from ..logging_utils import get_logger
from .checks import EXPECTATIONS, CheckResult, QualityReport, write_report

log = get_logger("mizan.quality.arrival")


class ArrivalError(RuntimeError):
    """A scheduled drop is missing, empty, truncated or short of its expected rows."""


@dataclass(frozen=True)
class DropContract:
    """One scheduled drop: where it lands, what it must look like, how big it must be."""

    name: str
    source: str
    kind: str
    pattern: str
    columns: list[str]
    min_rows: int
    severity: str = "critical"

    def period_of(self, path: Path) -> str | None:
        """The ``YYYY-MM`` period in a file name, or None when it is not this drop."""
        regex = "^" + re.escape(self.pattern).replace(r"\{period\}", r"(\d{4}-\d{2})") + "$"
        match = re.match(regex, path.name)
        return match.group(1) if match else None


@dataclass(frozen=True)
class DropProblem:
    """One reason a drop is not complete, with the two counts that show it."""

    message: str
    observed: float
    expected: str


def contracts(spec_path: Path = EXPECTATIONS) -> list[DropContract]:
    """Read the ``arrival`` section of the quality contract."""
    spec = yaml.safe_load(spec_path.read_text(encoding="utf-8")) or {}
    return [
        DropContract(
            name=entry["name"],
            source=entry.get("source", "files"),
            kind=entry["kind"],
            pattern=entry["pattern"],
            columns=list(entry["columns"]),
            min_rows=int(entry.get("min_rows", 1)),
            severity=entry.get("severity", "critical"),
        )
        for entry in spec.get("arrival", [])
    ]


def _period_index(period: str) -> int:
    year, month = period.split("-")
    return int(year) * 12 + int(month) - 1


def _gaps(periods: list[str]) -> list[str]:
    """The months with no drop, between the first drop and the last one."""
    present = {_period_index(period) for period in periods}
    first, last = min(present), max(present)
    return [
        f"{index // 12:04d}-{index % 12 + 1:02d}"
        for index in range(first, last + 1)
        if index not in present
    ]


def _read_drop(path: Path, contract: DropContract) -> tuple[int, list[DropProblem]]:
    """Parse one drop line by line and report everything that makes it incomplete."""
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as error:
        return 0, [DropProblem(f"{contract.source} {path.name}: unreadable ({error})", 0, "a readable file")]

    lines = text.splitlines()
    if not lines:
        return 0, [DropProblem(f"{contract.source} {path.name}: empty file", 0, "a header and its rows")]

    problems: list[DropProblem] = []
    header = next(csv.reader([lines[0]]), [])
    data = lines[1:]
    rows = len(data)

    if header != contract.columns:
        problems.append(
            DropProblem(
                f"{contract.source} {path.name}: header is {header}, expected {contract.columns}",
                rows,
                "the contracted header",
            )
        )

    ragged: list[tuple[int, int]] = []
    for number, line in enumerate(data, start=2):
        width = len(next(csv.reader([line]), []))
        if width != len(header):
            ragged.append((number, width))
    if ragged:
        line, width = ragged[0]
        problems.append(
            DropProblem(
                f"{contract.source} {path.name}: {len(ragged)} incomplete line(s), first at line {line} "
                f"(expected {len(header)} fields, saw {width})",
                rows,
                f"{len(header)} fields on every line",
            )
        )

    if not text.endswith("\n"):
        problems.append(
            DropProblem(
                f"{contract.source} {path.name}: no trailing newline, the write stopped at line {len(lines)}",
                rows,
                "a file that ends on a record boundary",
            )
        )

    control = path.parent / f"{path.stem}.control.json"
    if control.exists():
        try:
            declared = json.loads(control.read_text(encoding="utf-8"))
            expected_rows = int(declared["rows"])
        except (OSError, ValueError, KeyError, TypeError) as error:
            problems.append(
                DropProblem(f"{contract.source} {control.name}: unreadable control file ({error})", rows, "a readable control file")
            )
        else:
            if rows != expected_rows:
                problems.append(
                    DropProblem(
                        f"{contract.source} {path.name}: control total {expected_rows} rows, observed {rows}",
                        rows,
                        f"{expected_rows} rows (control file {control.name})",
                    )
                )

    if rows < contract.min_rows:
        problems.append(
            DropProblem(
                f"{contract.source} {path.name}: {rows} rows, expected at least {contract.min_rows}",
                rows,
                f">= {contract.min_rows} rows",
            )
        )
    return rows, problems


def _check_drop(settings: Settings, contract: DropContract) -> CheckResult:
    """One result per declared drop, the way one result is one check everywhere else."""
    table = f"bronze.{contract.kind}"
    drops = [
        (period, path)
        for path in sorted(settings.landing.glob(f"{contract.kind}_*.csv"))
        if (period := contract.period_of(path)) is not None
    ]
    if not drops:
        return CheckResult(
            name=contract.name,
            table=table,
            check_type="arrival",
            severity=contract.severity,
            passed=False,
            observed=0,
            expected=f"one {contract.kind} drop per period in {settings.landing.name}/",
            detail=f"{contract.source}: no {contract.pattern} in {settings.landing}",
        )

    periods = [period for period, _ in drops]
    missing = _gaps(periods)
    failures: list[DropProblem] = []
    rows_total = 0
    if missing:
        shown = ", ".join(missing[:4]) + (f" and {len(missing) - 4} more" if len(missing) > 4 else "")
        failures.append(
            DropProblem(
                f"{contract.source}: {len(missing)} drop(s) missing between {periods[0]} and {periods[-1]}: {shown}",
                len(drops),
                f"{len(drops) + len(missing)} drops, one per period",
            )
        )
    for _, path in drops:
        rows, problems = _read_drop(path, contract)
        rows_total += rows
        failures.extend(problems)

    if not failures:
        return CheckResult(
            name=contract.name,
            table=table,
            check_type="arrival",
            severity=contract.severity,
            passed=True,
            observed=rows_total,
            expected=f">= {contract.min_rows} rows in each of {len(drops)} drops",
            detail=f"{contract.source}: {len(drops)} drops, {rows_total} rows, {periods[0]} to {periods[-1]}",
        )

    first = failures[0]
    detail = "; ".join(problem.message for problem in failures[:3])
    if len(failures) > 3:
        detail += f"; and {len(failures) - 3} more"
    return CheckResult(
        name=contract.name,
        table=table,
        check_type="arrival",
        severity=contract.severity,
        passed=False,
        observed=first.observed,
        expected=first.expected,
        detail=detail,
    )


def evaluate(settings: Settings, spec_path: Path = EXPECTATIONS) -> list[CheckResult]:
    """Check every declared drop against the landing directory."""
    return [_check_drop(settings, contract) for contract in contracts(spec_path)]


def gate(results: list[CheckResult], settings: Settings, ctx: RunContext) -> None:
    """Stop the run on a critical arrival failure, after recording it on the scorecard."""
    critical = [result for result in results if not result.passed and result.severity == "critical"]
    if not critical:
        return
    report = QualityReport(
        run_id=ctx.run_id,
        engine=ctx.engine,
        ts=datetime.now(timezone.utc).isoformat(timespec="seconds"),
        checks=list(results),
    )
    write_report(settings, report)
    summary = "; ".join(f"{result.name}: {result.detail}" for result in critical)
    raise ArrivalError(f"scheduled drop failed its arrival check, nothing downstream ran: {summary}")
