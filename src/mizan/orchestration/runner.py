"""Local execution of the pipeline graph - the same nodes Airflow runs."""
from __future__ import annotations

import time

from ..config import Settings
from ..engine import Engine
from ..lineage import LineageEvent, emit
from ..logging_utils import get_logger
from .graph import build_graph, topological_order

log = get_logger("mizan.runner")


def execute(engine: Engine, settings: Settings, ctx, mode: str = "all",
            retries: int = 1) -> dict[str, str]:
    graph = build_graph(engine, settings, ctx, mode=mode)
    order = topological_order(graph)
    results: dict[str, str] = {}
    started_all = time.perf_counter()
    for name in order:
        started = time.perf_counter()
        attempt = 0
        while True:
            attempt += 1
            try:
                log.info("> %s", name)
                graph[name].run()
                results[name] = "success"
                log.info("ok %s (%.1fs)", name, time.perf_counter() - started)
                break
            except Exception as error:  # noqa: BLE001 - the run has to record the failure
                log.error("fail %s attempt %d: %s", name, attempt, error)
                if attempt > retries:
                    emit(
                        settings,
                        LineageEvent(
                            run_id=ctx.run_id, task=name, layer=name.split(".")[0],
                            inputs=graph[name].deps, outputs=[], rows=0, engine=ctx.engine,
                            duration_s=round(time.perf_counter() - started, 2),
                            status=f"failed: {error}",
                        ),
                    )
                    results[name] = f"failed: {error}"
                    raise
                time.sleep(1)
    log.info("pipeline finished in %.1fs", time.perf_counter() - started_all)
    return results
