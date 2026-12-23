"""The pipeline as a graph of named tasks.

The graph is the single definition of the pipeline: Airflow builds its DAGs from it
(``dags/``), and the local runner executes the same nodes in the same order, so
``make demo`` and ``docker compose up`` run identical work.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable

from ..config import RunContext, Settings
from ..engine import Engine
from ..layers import bronze, gold, silver
from ..logging_utils import get_logger
from ..quality.checks import QualityRunner

log = get_logger("mizan.graph")


TASK_DEPS: dict[str, list[str]] = {
    "ingest.oltp": [],
    "ingest.files": [],
    "ingest.api": [],
    "silver.build": ["ingest.oltp", "ingest.files", "ingest.api"],
    "gold.dimensions": ["silver.build"],
    "gold.facts": ["gold.dimensions"],
    "gold.marts": ["gold.facts"],
    "quality.gate": ["gold.marts"],
    "publish.demo": ["quality.gate"],
}


@dataclass
class TaskNode:
    name: str
    run: Callable[[], object]
    deps: list[str] = field(default_factory=list)


def build_graph(engine: Engine, settings: Settings, ctx: RunContext, mode: str = "all") -> dict[str, TaskNode]:
    def ingest_oltp():
        return bronze.ingest_oltp(engine, settings, ctx, mode=mode)

    def ingest_files():
        return bronze.ingest_files(engine, settings, ctx)

    def ingest_api():
        return bronze.ingest_api(engine, settings, ctx)

    def build_silver():
        return silver.build(engine, settings, ctx)

    def build_dims():
        silver.register(engine, settings)
        gold.build_dim_date(engine, settings, ctx)
        return gold.build(engine, settings, ctx, tables=gold.DIMENSIONS)

    def build_facts():
        return gold.build(engine, settings, ctx, tables=gold.FACTS)

    def build_marts():
        return gold.build(engine, settings, ctx, tables=gold.MARTS)

    def quality_gate():
        report = QualityRunner(engine, settings, ctx).run()
        if report.critical_failures:
            names = ", ".join(c.name for c in report.critical_failures)
            raise RuntimeError(f"data-quality gate failed: {names}")
        return report.as_dict()["summary"]

    def publish_demo():
        from ..marts.demo import build_demo

        return build_demo(settings, ctx)

    callables = {
        "ingest.oltp": ingest_oltp,
        "ingest.files": ingest_files,
        "ingest.api": ingest_api,
        "silver.build": build_silver,
        "gold.dimensions": build_dims,
        "gold.facts": build_facts,
        "gold.marts": build_marts,
        "quality.gate": quality_gate,
        "publish.demo": publish_demo,
    }
    nodes = [TaskNode(name, callables[name], deps) for name, deps in TASK_DEPS.items()]
    return {node.name: node for node in nodes}


def topological_order(graph: dict[str, TaskNode]) -> list[str]:
    order: list[str] = []
    seen: set[str] = set()

    def visit(name: str) -> None:
        if name in seen:
            return
        for dep in graph[name].deps:
            visit(dep)
        seen.add(name)
        order.append(name)

    for name in graph:
        visit(name)
    return order
