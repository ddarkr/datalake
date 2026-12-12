"""Execute dashboard coverage SQL: missing input must not look healthy."""
import json
from functools import cache
import re
from pathlib import Path
import sqlite3
from types import MappingProxyType

import yaml

ROOT = Path(__file__).resolve().parent.parent


@cache
def _grafana_configs():
    """Parse the immutable fragment once; each test decodes its own dashboard JSON."""
    configs = yaml.safe_load((ROOT / "compose/grafana.yaml").read_text())["configs"]
    return MappingProxyType({name: MappingProxyType(config) for name, config in configs.items()})


def test_agent_and_infrastructure_dashboards_are_the_only_provisioned_files():
    fragment = yaml.safe_load((ROOT / "compose/grafana.yaml").read_text())
    configs = _grafana_configs()
    expected = {"overview", "ai-usage", "ai-tools", "ai-sessions", "ai-runtime",
                "health", "greptime-engine", "collector", "object-storage"}
    dashboard_configs = {"grafana-dash-" + name for name in expected}
    assert {name for name in configs if name.startswith("grafana-dash-")} == dashboard_configs
    mounts = {mount["source"]: mount["target"] for mount in fragment["services"]["grafana"]["configs"]}
    assert {name for name in mounts if name.startswith("grafana-dash-")} == dashboard_configs
    assert fragment["services"]["grafana"]["environment"][
        "GF_DASHBOARDS_DEFAULT_HOME_DASHBOARD_PATH"] == mounts["grafana-dash-overview"]
    dashboards = {name: json.loads(configs[name]["content"]) for name in dashboard_configs}
    uids = {dashboard["uid"] for dashboard in dashboards.values()}
    for name, dashboard in dashboards.items():
        assert dashboard["refresh"] == "", name
        assert set(re.findall(r"/d/([a-z0-9-]+)", configs[name]["content"])) <= uids, name
        assert not re.search(r"\b(?:vehicle_signal|vehicle_agg|vehicle_analysis|home_agg|"
                             r"mqtt_consumer|datalake_receiver_\w+|raw_uploader_\w+)\b",
                             configs[name]["content"]), name


def test_retired_file_providers_use_an_empty_folder_source():
    from scripts.database.grafana_folders import RETIRED_FOLDERS

    fragment = yaml.safe_load((ROOT / "compose/grafana.yaml").read_text())
    providers = yaml.safe_load(_grafana_configs()["grafana-dashboards"]["content"])["providers"]
    retired_names = {uid for uid, _, _ in RETIRED_FOLDERS}
    retired = {provider["name"]: provider for provider in providers if "folder" not in provider}
    assert retired.keys() == retired_names
    mounts = fragment["services"]["grafana"]["configs"]
    marker = next(mount["target"] for mount in mounts if mount["source"] == "grafana-retired-dashboards")
    empty_path = str(Path(marker).parent)
    assert not any(mount["target"].startswith(empty_path + "/") and mount["target"].endswith(".json")
                   for mount in mounts)
    for provider in retired.values():
        assert provider["options"]["path"] == empty_path
        assert "folderUid" not in provider
        assert provider["disableDeletion"] is False
    operations = next(provider for provider in providers if provider["name"] == "datalake-operations")
    assert operations.get("disableDeletion", False) is False


def test_dashboard_and_folder_uids_are_disjoint():
    from scripts.database.grafana_folders import FOLDERS

    configs = _grafana_configs()
    providers = yaml.safe_load(configs["grafana-dashboards"]["content"])["providers"]
    folder_uids = {uid for uid, _, _ in FOLDERS}
    folder_uids.update(p["folderUid"] for p in providers if p.get("folderUid"))
    dashboards = [json.loads(config["content"]) for name, config in configs.items()
                  if name.startswith("grafana-dash-")]
    dashboard_uids = [dashboard["uid"] for dashboard in dashboards]
    assert len(dashboard_uids) == len(set(dashboard_uids)), "Duplicate dashboard UID"
    # Grafana's browse tree indexes both resource types by UID.
    assert not folder_uids.intersection(dashboard_uids), "Folder/dashboard UID collision"


def test_overview_and_health_coverage_use_otel_and_ai_session_tables():
    queries = []
    for name, panel_id in (("overview", 13), ("health", 20)):
        dashboard = json.loads(_grafana_configs()[f"grafana-dash-{name}"]["content"])
        panel = next(panel for panel in dashboard["panels"] if panel["id"] == panel_id)
        sql = panel["targets"][0]["rawSql"]
        sql = re.sub(r"\$\$__timeFilter\((\w+)\)", r"\1 BETWEEN 1 AND 200000", sql)
        queries.append(sql.replace("$$__unixEpochTo()", "200000").replace(" AS TIMESTAMP(6)", " AS INTEGER"))
    with sqlite3.connect(":memory:") as db:
        db.create_function("FROM_UNIXTIME", 1, lambda value: value)
        db.execute("CREATE TABLE opentelemetry_traces (timestamp INTEGER)")
        db.execute("CREATE TABLE opentelemetry_logs (timestamp INTEGER)")
        db.execute("CREATE TABLE ai_session_summary (session_start INTEGER)")
        for sql in queries:
            assert [row[1:] for row in db.execute(sql)] == [(None, None, "No observations in range")] * 3
        db.executemany("INSERT INTO opentelemetry_traces VALUES (?)", [(27000,), (30000,), (210000,)])
        db.execute("INSERT INTO ai_session_summary VALUES (31000)")
        for sql in queries:
            assert [row[1:] for row in db.execute(sql)] == [
                (1, 30000, "Observed"), (None, None, "No observations in range"), (1, 31000, "Observed")]


def test_overview_minute_aggregation_dedupe_status_and_window():
    dashboard = json.loads(_grafana_configs()["grafana-dash-overview"]["content"])
    panel = next(p for p in dashboard["panels"] if p["id"] == 7)
    query = panel["targets"][0]["rawSql"].replace(
        "$$__timeFilter(timestamp)", "timestamp BETWEEN 1 AND 200000")
    query = (query.replace("$$__unixEpochTo()", "200000")
             .replace("$${service:sqlstring}", "''")
             .replace("$${operation:sqlstring}", "''")
             .replace("$${kind:sqlstring}", "'All'")
             .replace(" AS TIMESTAMP(6)", " AS INTEGER"))
    with sqlite3.connect(":memory:") as db:
        db.create_function("FROM_UNIXTIME", 1, lambda value: value)
        db.create_function("date_trunc", 2, lambda unit, ts: ts // 60 * 60)
        db.execute("CREATE TABLE opentelemetry_traces (trace_id TEXT, span_id TEXT, "
                   "timestamp INTEGER, service_name TEXT, span_name TEXT, span_kind TEXT, "
                   "span_status_code TEXT, duration_nano INTEGER)")
        assert db.execute(query).fetchall() == []
        row = ("t", "s", 30001, "svc", "op", "kind", "STATUS_CODE_OK", 5)
        db.executemany("INSERT INTO opentelemetry_traces VALUES (?, ?, ?, ?, ?, ?, ?, ?)", [
            row, row,  # exact retransmission
            ("t", "s", 30001, "svc", "op", "kind", "STATUS_CODE_ERROR", 5),
            ("t", "null", 30002, "svc", "op", "kind", None, 5),
            ("t", "unset", 30060, "svc", "op", "kind", "STATUS_CODE_UNSET", 5),
            ("t", "old", 27199, "svc", "op", "kind", "STATUS_CODE_ERROR", 5),
            ("t", "future", 200001, "svc", "op", "kind", "STATUS_CODE_ERROR", 5),
        ])
        rows = db.execute(query).fetchall()
        assert rows == [(30000, 3, 3 / 60, 50.0), (30060, 1, 1 / 60, None)]
        assert sum(row[1] for row in rows) == 4


def test_coverage_distinguishes_absence_from_observed_zero():
    configs = _grafana_configs()
    queries = []
    for name in ("grafana-dash-ai-usage", "grafana-dash-ai-sessions"):
        dashboard = json.loads(configs[name]["content"])
        panel = next(p for p in _panels(dashboard["panels"]) if p["id"] == 3)
        query = panel["targets"][0]["rawSql"].replace("$$", "$")
        queries.append(query.replace("$__timeFilter(timestamp)", "timestamp BETWEEN 1000 AND 2000")
                       .replace("$__unixEpochTo()", "2000")
                       .replace("${client:sqlstring}", "''"))
    with sqlite3.connect(":memory:") as db:
        db.create_function("FROM_UNIXTIME", 1, lambda value: value)
        db.execute('''CREATE TABLE opentelemetry_traces (
            timestamp INTEGER, trace_id TEXT, span_id TEXT,
            "span_attributes.gen_ai.usage.input_tokens" INTEGER,
            "span_attributes.gen_ai.usage.output_tokens" INTEGER,
            "span_attributes.coding_agent.session.id" TEXT,
            "span_attributes.session.id" TEXT,
            "span_attributes.conversation.id" TEXT,
            "span_attributes.gen_ai.conversation.id" TEXT,
            "span_attributes.coding_agent.client" TEXT,
            "span_attributes.client" TEXT,
            "span_attributes.event.name" TEXT,
            span_name TEXT, service_name TEXT)''')
        assert [db.execute(q).fetchone()[0] for q in queries] == [None, None]
        # A measured zero token count is present data, not a missing attribute.
        db.execute("INSERT INTO opentelemetry_traces VALUES (1500, 'trace', 'good', 0, 0, 'session', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)")
        assert [db.execute(q).fetchone()[0] for q in queries] == [0, 0]
        # Retransmission must not multiply missing spans; out-of-range rows do not count.
        db.executemany("INSERT INTO opentelemetry_traces VALUES (?, 'trace', 'missing', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
                       [(1500,), (1500,), (3000,)])
        assert [db.execute(q).fetchone()[0] for q in queries] == [1, 1]


def test_tool_summary_keeps_unknown_zero_and_filter_scope():
    dashboard = json.loads(_grafana_configs()["grafana-dash-ai-tools"]["content"])
    panel = next(p for p in dashboard["panels"] if p["id"] == 10)
    query = (panel["targets"][0]["rawSql"]
             .replace("$$__timeFilter(day_start)", "day_start BETWEEN 1000 AND 2000")
             .replace("$${client:sqlstring}", "'client-a'")
             .replace("$${tool:sqlstring}", "'read'"))
    with sqlite3.connect(":memory:") as db:
        db.execute("CREATE TABLE ai_tool_daily (day_start INTEGER, client TEXT, tool_name TEXT, calls INTEGER, errors INTEGER)")
        assert db.execute(query).fetchone() == (None, None, None, None)
        db.executemany("INSERT INTO ai_tool_daily VALUES (?, ?, ?, ?, ?)", [
            (1500, "client-a", "read", 0, None),
            (1500, "client-b", "read", 100, 50),
            (1500, "client-a", "write", 100, 50),
            (2001, "client-a", "read", 100, 50),
        ])
        assert db.execute(query).fetchone() == (0, 1, None, None)
        db.execute("INSERT INTO ai_tool_daily VALUES (1500, 'client-a', 'read', 4, 1)")
        assert db.execute(query).fetchone() == (4, 1, 1, 25.0)


def test_known_cost_total_adds_supplemental_without_zero_filling_unknown():
    configs = _grafana_configs()
    dashboard = json.loads(configs["grafana-dash-ai-usage"]["content"])
    panel = next(p for p in dashboard["panels"] if p["id"] == 12)
    query = panel["targets"][0]["rawSql"].replace("$$", "$")
    query = query.replace("$__timeFilter(day_start)", "day_start BETWEEN 1000 AND 2000")
    query = (query.replace("${client:sqlstring}", "''")
             .replace("${provider:sqlstring}", "''")
             .replace("${model:sqlstring}", "''"))
    with sqlite3.connect(":memory:") as db:
        db.execute("""CREATE TABLE ai_daily_summary (
            day_start INTEGER, cost_usd REAL,
            cost_estimated_usd REAL, cost_unpriced_calls INTEGER,
            client TEXT, provider TEXT, model TEXT,
            input_tokens INTEGER, output_tokens INTEGER)""")
        # Legacy/unprocessed row stays fully unknown.
        db.execute("INSERT INTO ai_daily_summary VALUES (1500, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)")
        assert db.execute(query).fetchone()[:4] == (None, None, None, None)
        # Mixed reported + supplemental, explicit zero kept, unresolved counted.
        db.execute("INSERT INTO ai_daily_summary VALUES (1500, 0.0, NULL, 0, NULL, NULL, NULL, 0, NULL)")
        db.execute("INSERT INTO ai_daily_summary VALUES (1500, 0.02, 0.015, 2, NULL, NULL, NULL, 5, 7)")
        total, reported, supplemental, unpriced = db.execute(query).fetchone()[:4]
        assert reported == 0.02 and supplemental == 0.015 and unpriced is None
        assert abs(total - 0.035) < 1e-9
        assert db.execute(query).fetchone()[-2:] == (5, 7)
        # Unknown legacy coverage must not disappear beside evaluated rows.
        db.execute("DELETE FROM ai_daily_summary WHERE cost_unpriced_calls IS NULL")
        assert db.execute(query).fetchone()[3] == 2
        # Supplemental-only row: total equals the estimate, reported stays NULL.
        with sqlite3.connect(":memory:") as only:
            only.execute("""CREATE TABLE ai_daily_summary (
                day_start INTEGER, cost_usd REAL,
                cost_estimated_usd REAL, cost_unpriced_calls INTEGER,
                client TEXT, provider TEXT, model TEXT,
                input_tokens INTEGER, output_tokens INTEGER)""")
            only.execute("INSERT INTO ai_daily_summary VALUES (1500, NULL, 0.015, 0, NULL, NULL, NULL, NULL, NULL)")
            assert only.execute(query).fetchone()[:4] == (0.015, None, 0.015, 0)


def _panels(panels):
    for panel in panels:
        yield panel
        yield from _panels(panel.get("panels") or [])


def test_ai_runtime_dedup_ttft_and_subagent_samples():
    """Execute dashboard SQL: exact request dedup, missing identity, zero and eligibility."""
    configs = _grafana_configs()
    runtime = json.loads(configs["grafana-dash-ai-runtime"]["content"])
    panels = {p["id"]: p for p in runtime["panels"]}

    def query(panel_id):
        panel = panels[panel_id]
        if panel.get("datasource", {}).get("uid") == "-- Dashboard --":
            panel = panels[panel["targets"][0]["panelId"]]
        sql = panel["targets"][0]["rawSql"].replace("$$", "$")
        sql = sql.replace("$__timeFilter(timestamp)", "timestamp BETWEEN 1000 AND 2000")
        sql = sql.replace("FROM_UNIXTIME($__unixEpochTo() - 172800)", "0")
        for variable in runtime["templating"]["list"]:
            sql = sql.replace("${" + variable["name"] + ":sqlstring}", "''")
        sql = re.sub(r"approx_percentile_cont\((CASE WHEN .*? END|[a-z_]+), 0\.(?:5|95)\)", r"AVG(\1)", sql)
        return sql.replace(" AS STRING)", " AS TEXT)")

    with sqlite3.connect(":memory:") as db:
        db.row_factory = sqlite3.Row
        db.create_function("CONCAT", -1, lambda *args: "".join(str(a or "") for a in args))

        def json_value(raw, path):
            return json.loads(raw or "{}").get(path[3:-1])

        db.create_function("json_get_string", 2, json_value)
        db.create_function("json_get_float", 2, json_value)
        db.create_function("json_to_string", 1, lambda raw: raw)
        columns = set(re.findall(r"`([^`]+)`", query(20) + query(13)))
        columns.update(("timestamp", "trace_id", "span_id", "service_name", "span_name", "duration_nano"))
        db.execute("CREATE TABLE opentelemetry_traces (" + ",".join('"' + c + '"' for c in sorted(columns)) + ")")
        db.execute("CREATE TABLE opentelemetry_logs (timestamp, trace_id, span_id, log_attributes, resource_attributes)")
        assert db.execute(query(10)).fetchone()["ttft_samples"] is None

        def span(trace, span_id, **attrs):
            values = {"timestamp": 1500, "trace_id": trace, "span_id": span_id,
                      "service_name": "claude_code", "span_name": "claude_code.llm_request"}
            values.update({"span_attributes." + k: v for k, v in attrs.items()})
            db.execute("INSERT INTO opentelemetry_traces (" + ",".join('"' + k + '"' for k in values) + ") VALUES (" + ",".join("?" for _ in values) + ")", list(values.values()))

        attrs = {"coding_agent.client": "claude-code", "coding_agent.signal_source": "native",
                 "coding_agent.session.id": "session", "request_id": "r1",
                 "coding_agent.ttft.kind": "provider_reported", "ttft_ms": 0,
                 "coding_agent.usage.source": "reported", "output_tokens": 20,
                 "coding_agent.request.duration_ms": 1000, "coding_agent.duration.kind": "logical_call",
                 "coding_agent.request.service_tier": "fast", "model": "native-model"}
        # Only the log knows the request ID; exact trace/span equivalence links it.
        span("t1", "s1", **dict(attrs, request_id=None))
        span("t1", "s1", **dict(attrs, request_id=None))
        log = dict(attrs, **{"event.name": "claude_code.llm_request"})
        db.execute("INSERT INTO opentelemetry_logs VALUES (1501, 't1', 's1', ?, ?)",
                   (json.dumps(log), json.dumps({"service.name": "claude_code"})))
        # The same exact request may also arrive with different trace/span IDs.
        db.execute("INSERT INTO opentelemetry_logs VALUES (1502, 'copy', 'copy', ?, ?)",
                   (json.dumps(log), json.dumps({"service.name": "claude_code"})))
        for request, usage, duration, tier in (("r2", "reported", None, "normal"),
                                               ("r3", "estimated", 1000, None),
                                               ("r4", None, 1000, None)):
            other = dict(attrs, request_id=request, **{"coding_agent.usage.source": usage,
                         "coding_agent.request.duration_ms": duration,
                         "coding_agent.request.service_tier": tier, "ttft_ms": None})
            span(request, request, **other)
        # No-span records are distinct observations, exact retransmission is not.
        for timestamp in (1600, 1601, 1601):
            db.execute("INSERT INTO opentelemetry_logs VALUES (?, NULL, NULL, ?, '{}')",
                       (timestamp, json.dumps({"ttft_ms": 5, "coding_agent.client": "hermes"})))
        db.execute("""INSERT INTO opentelemetry_traces
            (timestamp, trace_id, span_id, service_name, span_name,
             "span_attributes.coding_agent.client")
            VALUES (1700, 'metadata', 'metadata', 'hermes',
                    'coding_agent.llm.turn', 'hermes')""")
        codex_attrs = {"coding_agent.signal_source": "native",
                       "event.name": "codex.sse_event", "event.kind": "response.completed",
                       "coding_agent.usage.source": "reported", "model": "codex-model",
                       "ttft_ms": 0, "coding_agent.ttft.kind": "provider_reported",
                       "input_token_count": 30, "output_token_count": 20, "cached_token_count": 10}
        db.execute("INSERT INTO opentelemetry_logs VALUES (1800, NULL, NULL, ?, ?)",
                   (json.dumps(codex_attrs), json.dumps({"service.name": "codex_exec", "originator": "codex_exec"})))
        # Native emits a generic completion before its informative usage completion.
        db.execute("INSERT INTO opentelemetry_logs VALUES (1799, NULL, NULL, ?, ?)",
                   (json.dumps({"coding_agent.signal_source": "native", "event.name": "codex.sse_event",
                                "event.kind": "response.completed"}),
                    json.dumps({"service.name": "codex_exec", "originator": "codex_exec"})))
        detail = [dict(row) for row in db.execute(query(20))]
        assert len(detail) == 8, detail
        first = next(row for row in detail if row["request_id"] == "r1")
        assert first["signal"] == "span" and first["ttft_ms"] == 0
        assert first["request_output_tokens_per_s"] == 20
        assert first["model"] == "native-model"
        codex = next(row for row in detail if row["client"] == "codex")
        assert (codex["input_tokens"], codex["output_tokens"], codex["cache_read_tokens"]) == (30, 20, 10)
        assert codex["request_ms"] is None and codex["request_output_tokens_per_s"] is None
        assert codex["model"] == "codex-model" and codex["ttft_ms"] == 0
        assert all(row["request_output_tokens_per_s"] is None for row in detail if row["request_id"] != "r1")
        assert db.execute(query(10)).fetchone()["ttft_samples"] == 4
        rows = [dict(row) for row in db.execute(query(19))]
        assert sum(row["eligible_samples"] for row in rows) == 1
        assert {row["requested_tier"] for row in rows} == {"fast", "normal", "unknown"}
        coverage = db.execute(query(15)).fetchone()
        assert coverage["samples"] == 8 and coverage["throughput_unknown"] == 7
        assert coverage["output_known"] == 5
        latency = list(db.execute(query(11)))
        assert sum(row["total_samples"] for row in latency) == 8
        assert sum(row["unknown_samples"] for row in latency) == 4
        # The other verified native service spelling has identical client identity.
        db.execute("UPDATE opentelemetry_logs SET resource_attributes = ? WHERE timestamp = 1800",
                   (json.dumps({"service.name": "codex_cli_rs"}),))
        assert [dict(row) for row in db.execute(query(20)) if row["client"] == "codex"][0]["model"] == "codex-model"
        # Existing subagent observations still deduplicate and retain unknown duration.
        for _ in range(2):
            span("sub", "sub", **{"coding_agent.subagent.type": "task",
                                  "coding_agent.subagent.status": "completed"})
        rows = list(db.execute(query(13)))
        assert len(rows) == 1 and rows[0]["spans"] == 1
        assert rows[0]["duration_samples"] == 0


if __name__ == "__main__":
    test_agent_and_infrastructure_dashboards_are_the_only_provisioned_files()
    test_retired_file_providers_use_an_empty_folder_source()
    test_dashboard_and_folder_uids_are_disjoint()
    test_overview_and_health_coverage_use_otel_and_ai_session_tables()
    test_overview_minute_aggregation_dedupe_status_and_window()
    test_coverage_distinguishes_absence_from_observed_zero()
    test_tool_summary_keeps_unknown_zero_and_filter_scope()
    test_known_cost_total_adds_supplemental_without_zero_filling_unknown()
    test_ai_runtime_dedup_ttft_and_subagent_samples()
