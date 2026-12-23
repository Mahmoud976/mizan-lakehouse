from __future__ import annotations

import json


def test_graph_order_respects_dependencies(lake):
    from mizan.orchestration.graph import TASK_DEPS, topological_order

    class Node:
        def __init__(self, name, deps):
            self.name, self.deps, self.run = name, deps, lambda: None

    graph = {name: Node(name, deps) for name, deps in TASK_DEPS.items()}
    order = topological_order(graph)
    assert order.index("ingest.oltp") < order.index("silver.build") < order.index("gold.dimensions")
    assert order.index("gold.marts") < order.index("quality.gate") < order.index("publish.demo")
    assert order[-1] == "publish.demo"


def test_demo_is_self_contained(lake):
    from mizan.marts.demo import build_demo

    result = build_demo(lake)
    html = (lake.docs_demo / "index.html").read_text()
    assert result["checks_total"] > 0
    assert "cdn" not in html.lower()
    assert "http://" not in html.replace("http://localhost", "")
    assert result["run_id"] in html
    data = json.loads((lake.docs_demo / "data.json").read_text())
    for key in ("kpi", "monthly", "grain", "cohorts", "rfm", "quality", "lineage"):
        assert data[key], key
    assert data["quality"]["summary"]["status"] == "passed"


def test_lineage_records_every_task(lake):
    from mizan.lineage import read_events, runs

    events = read_events(lake)
    tasks = {event["task"] for event in events}
    assert "silver.build" not in tasks  # tasks are recorded per table
    assert any(task.startswith("bronze.oltp.") for task in tasks)
    assert any(task.startswith("gold.fact_sales") for task in tasks)
    assert runs(lake)[0]["status"] == "success"
