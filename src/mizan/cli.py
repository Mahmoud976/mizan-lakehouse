"""Command line entry point: ``python -m mizan <command>``."""
from __future__ import annotations

import argparse
import json
import sys
import time

from .config import RunContext, settings as make_settings
from .engine import get_engine
from .layers import bronze, gold, silver
from .logging_utils import get_logger
from .orchestration.runner import execute
from .quality.checks import QualityRunner

log = get_logger("mizan.cli")


def _engine(args):
    settings = make_settings(engine=getattr(args, "engine", None) or "duckdb")
    return settings, get_engine(settings)


def cmd_seed(args) -> int:
    from .generator import build, write_dataset

    settings = make_settings()
    started = time.perf_counter()
    counts = write_dataset(build(settings), settings)
    log.info("seed: %d artifacts written in %.1fs", len(counts), time.perf_counter() - started)
    return 0


def cmd_ingest(args) -> int:
    settings, engine = _engine(args)
    ctx = RunContext.new(settings.engine, args.batch or "manual")
    written = bronze.ingest_oltp(engine, settings, ctx, mode=args.mode)
    written.update(bronze.ingest_files(engine, settings, ctx))
    written.update(bronze.ingest_api(engine, settings, ctx))
    print(json.dumps(written, indent=2))
    return 0


def cmd_silver(args) -> int:
    settings, engine = _engine(args)
    ctx = RunContext.new(settings.engine, "silver")
    print(json.dumps(silver.build(engine, settings, ctx), indent=2))
    return 0


def cmd_gold(args) -> int:
    settings, engine = _engine(args)
    ctx = RunContext.new(settings.engine, "gold")
    print(json.dumps(gold.build(engine, settings, ctx), indent=2))
    return 0


def cmd_quality(args) -> int:
    settings, engine = _engine(args)
    ctx = RunContext.new(settings.engine, "quality")
    report = QualityRunner(engine, settings, ctx).run()
    print(json.dumps(report.as_dict()["summary"], indent=2))
    return 1 if report.critical_failures else 0


def cmd_demo(args) -> int:
    from .marts.demo import build_demo

    settings = make_settings(engine=args.engine or "duckdb")
    ctx = RunContext.new(settings.engine, "demo")
    result = build_demo(settings, ctx)
    print(json.dumps(result, indent=2))
    return 0


def cmd_run(args) -> int:
    settings, engine = _engine(args)
    ctx = RunContext.new(settings.engine, args.mode)
    results = execute(engine, settings, ctx, mode=args.mode)
    print(json.dumps(results, indent=2))
    return 0


def cmd_reset(args) -> int:
    import shutil

    settings = make_settings()
    for path in (settings.lake, settings.reports):
        if path.exists():
            shutil.rmtree(path)
    log.info("reset: removed %s and %s", settings.lake, settings.reports)
    return 0


def cmd_lineage(args) -> int:
    from .lineage import read_events, runs

    settings = make_settings()
    events = read_events(settings)
    print(f"{len(events)} events, {len(runs(settings))} runs")
    for run in runs(settings)[:10]:
        print(f"  {run['started_at']}  {run['run_id']:<40} {run['tasks']:>3} tasks  {run['rows']:>9} rows  {run['status']}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="mizan", description="Mizan medallion lakehouse")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("seed", help="generate the synthetic sources")
    p.set_defaults(func=cmd_seed)

    for name, func, help_text in [
        ("ingest", cmd_ingest, "land sources into bronze"),
        ("silver", cmd_silver, "build the silver layer"),
        ("gold", cmd_gold, "build the dimensional model and marts"),
        ("quality", cmd_quality, "run the data-quality contract"),
        ("demo", cmd_demo, "rebuild the published dashboard from the marts"),
        ("run", cmd_run, "run the whole graph"),
    ]:
        p = sub.add_parser(name, help=help_text)
        p.add_argument("--engine", choices=["duckdb", "spark"], default=None)
        if name == "ingest":
            p.add_argument("--mode", choices=["all", "next"], default="all")
            p.add_argument("--batch", default=None)
        if name == "run":
            p.add_argument("--mode", choices=["all", "next"], default="all")
        p.set_defaults(func=func)

    p = sub.add_parser("lineage", help="print the run history")
    p.set_defaults(func=cmd_lineage)

    p = sub.add_parser("reset", help="delete the lake and reports")
    p.set_defaults(func=cmd_reset)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
