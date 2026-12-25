"""Scoped regression tests for scripts.database.db_init and scripts.analytics.aggregate.

Framework-free: plain asserts + stdlib fake HTTP server. Run with:
  python3 -m tests.test_database
Includes:
  SQL error -> SqlError; malformed response shapes -> SqlError;
  non-destructive schema initialization for AI, OTel and CAN;
  per-call billing excludes rollup ops and cumulative parents;
  conversation->session / service_name->client fallbacks; mixed cost sources
  labeled "mixed"; retention boundaries; atomic aggregate status updates.
"""

import http.server
import json
import os
import sys
import threading
import urllib.parse
from unittest.mock import patch

from scripts.analytics import aggregate as agg
from scripts.database import db_init


class Handler(http.server.BaseHTTPRequestHandler):
    seen = []
    mode = "ok"
    rows = []
    cols = []
    types = []
    # HTTP-only full-rebuild fixtures. Sequence-fence recovery is covered by
    # tests/test_ai_incremental.py with its separate Flight-aware store.
    span_cols = None
    span_rows = None
    span_types = None
    log_cols = None
    log_rows = None
    retention_rows = [[None]]
    def log_message(self, *a):
        pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length).decode()
        stmt = urllib.parse.parse_qs(body).get("sql", [""])[0]
        Handler.seen.append(stmt)
        if Handler.mode == "bad-shape":
            payload = {"output": ["not-a-dict"]}
        elif Handler.mode == "no-output":
            payload = {"code": 0}
        elif Handler.mode == "error":
            payload = {"error": "boom"}
        elif stmt.startswith("SELECT"):
            cols, rows, types = Handler.cols, Handler.rows, Handler.types
            if "information_schema.tables" in stmt:
                cols, rows, types = ["table_name", "create_options"], [], None
            elif "FROM raw_retention_watermark" in stmt:
                cols, rows, types = ["deleted_before"], Handler.retention_rows, None
            elif "FROM ai_" in stmt and "FROM ai_aggregate_state" not in stmt:
                cols = [c.strip().split(" AS ")[-1] for c in stmt.split(" FROM ", 1)[0][7:].split(",")]
                rows, types = [], None
            elif "opentelemetry_traces" in stmt and Handler.span_cols is not None:
                cols, rows = Handler.span_cols, Handler.span_rows
                types = Handler.span_types
            elif "opentelemetry_logs" in stmt and Handler.log_cols is not None:
                cols, rows = Handler.log_cols, Handler.log_rows
                types = None
            types = types or [None] * len(cols)
            payload = {"output": [{"records": {
                "schema": {"column_schemas": [
                    {"name": c, **({"data_type": dt} if dt else {})}
                    for c, dt in zip(cols, types)]},
                "rows": rows}}], "execution_time_ms": 1}
        else:
            payload = {"output": [{"affectedrows": 1}], "execution_time_ms": 1}
        data = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def serve():
    srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv


def test_sql_error_raises():
    srv = serve()
    try:
        Handler.mode = "error"
        base = "http://127.0.0.1:%d" % srv.server_port
        for bad in ("error", "bad-shape", "no-output"):
            Handler.mode = bad
            try:
                agg.request_sql(base, "YXV0aA==", "db", "SELECT 1")
            except agg.SqlError:
                pass
            else:
                raise AssertionError("expected SqlError for " + bad)
    finally:
        Handler.mode = "ok"
        srv.shutdown()


def test_schema_init_only_manages_retained_tables():
    retained_tables = {
        "opentelemetry_traces", "opentelemetry_logs",
        "ai_session_summary", "ai_activity_daily", "ai_daily_summary",
        "ai_tool_daily", "ai_log_daily", "ai_aggregate_state",
        "vehicle_signal", "vehicle_signal_dirty", "raw_retention_watermark",
    }
    env = {
        "GREPTIME_DB": "db", "GREPTIME_USER": "user",
        "GREPTIME_PASSWORD": "fixture", "OTEL_TTL": "7d", "DB_INIT_WAIT_S": "2",
    }
    with serve() as srv:
        try:
            Handler.seen.clear()
            env["GREPTIME_HTTP_URL"] = "http://127.0.0.1:%d" % srv.server_port
            with patch.dict(os.environ, env, clear=True):
                db_init.main()
            created, described = set(), set()
            for stmt in Handler.seen:
                if stmt.startswith(('CREATE TABLE IF NOT EXISTS "', 'ALTER TABLE "', 'DESCRIBE "')):
                    table = stmt.split('"', 2)[1]
                    assert table in retained_tables, stmt
                    if stmt.startswith("CREATE"):
                        created.add(table)
                    elif stmt.startswith("DESCRIBE"):
                        described.add(table)
                else:
                    assert stmt in ("SELECT 1", 'CREATE DATABASE IF NOT EXISTS "db"'), stmt
                assert not any(operation in stmt for operation in (
                    "DROP ", "TRUNCATE ", "DELETE ", "RENAME ",
                )), stmt
            assert created == described == retained_tables
            for table in retained_tables:
                ttl = "7d" if table.startswith("opentelemetry_") else "0s"
                assert 'ALTER TABLE "%s" SET \'ttl\'=\'%s\'' % (table, ttl) in Handler.seen
        finally:
            Handler.seen.clear()
            srv.shutdown()


def span_row(ts, trace, span, parent, op, session, conv, client, service,
             inp, outp, cost, cost_src, tool=None, create=None, native=None):
    return {"timestamp": ts, "trace_id": trace, "span_id": span,
            "parent_span_id": parent, agg.OP_NAME: op, agg.SESSION: session,
            agg.CONV_ID: conv, agg.CLIENT: client, "service_name": service,
            agg.TOKEN_IN: inp, agg.TOKEN_OUT: outp, agg.COST_EST: cost,
            agg.COST_SRC: cost_src, agg.COST_NATIVE: native,
            agg.TOOL_NAME: tool,
            agg.TOKEN_CACHE_CREATE: create, "span_status_code": "OK"}


def test_per_call_billing_excludes_rollups_and_cumulative_parents():
    parent = span_row("2026-09-21 10:00:00", "t1", "p", None, "chat",
                      "s1", None, "omp", "svc", 30, 20, 0.01, "estimated")
    kid1 = span_row("2026-09-21 10:00:01", "t1", "k1", "p", "chat",
                    "s1", None, "omp", "svc", 10, 5, 0.004, "estimated")
    kid2 = span_row("2026-09-21 10:00:02", "t1", "k2", "p", "chat",
                    "s1", None, "omp", "svc", 20, 15, 0.006, "estimated")
    rollup = span_row("2026-09-21 10:00:03", "t1", "r", None, "invoke_agent",
                      "s1", None, "omp", "svc", 100, 100, 0.05, "estimated")
    cols = list(parent)
    rows = [[d[c] for c in cols] for d in (parent, kid1, kid2, rollup,
                                           kid1)]  # redelivered kid1
    spans = agg.dedupe_spans(cols, rows)
    assert len(spans) == 4, spans
    billed = agg.billable(spans)
    assert sorted((s["span"], s["input"], s["output"]) for s in billed) == [
        ("k1", 10, 5), ("k2", 20, 15)], billed  # parent + rollup excluded
    daily = agg.summarize_daily(spans)
    assert len(daily) == 1
    assert (daily[0]["input"], daily[0]["output"]) == (30, 20), daily[0]


def test_session_client_fallbacks_and_mixed_cost():
    # Explicit coding_agent.client is authoritative; bare service.name is
    # provenance, never identity (Codex service.name is
    # originator/override-dependent). Session still falls back to
    # conversation id; mixed estimate/native costs never merge silently.
    a = span_row("2026-09-21 10:00:00", "t9", "a", None, "chat",
                 None, "conv-1", "codex", "custom-originator", 5, 5, 0.001, "estimated")
    b = span_row("2026-09-21 10:05:00", "t9", "b", None, "generate_content",
                 None, "conv-1", "codex", "custom-originator", 7, 3, 0.002, "native")
    spans = [agg.norm_span(a), agg.norm_span(b)]
    assert spans[0]["session"] == "conv-1"  # conversation fallback
    assert spans[0]["client"] == "codex"  # explicit client, not service
    sess = agg.summarize_sessions(spans)
    assert len(sess) == 1
    assert (sess[0]["input"], sess[0]["output"]) == (12, 8)
    assert sess[0]["cost_source"] == "mixed", sess[0]  # never merged silently


def log_row(ts, session, client, call_id, inp, outp, cost, native="codex",
            tool=None, turn=None):
    attrs = {"event.name": ("codex.sse_event" if native == "codex"
                            else "api_request"),
             "session.id": session, "conversation.id": None,
             "coding_agent.client": client,
             "input_token_count" if native == "codex" else "input_tokens": inp,
             "output_token_count" if native == "codex" else "output_tokens": outp,
             "usage.estimated_usd" if native == "codex" else "cost_usd": cost}
    if native == "codex":
        attrs["event.kind"] = "response.completed"
    if call_id:
        attrs["request_id" if native == "codex" else "message.uuid"] = call_id
    if tool:
        attrs["tool_name" if native == "codex" else "gen_ai.tool.name"] = tool
    if turn:
        attrs["turn.id"] = turn
    import json as _json
    return {"timestamp": ts, "severity_text": "INFO", "severity_number": 9,
            "scope_name": "s", "trace_id": None, "span_id": None, "body": "",
            "log_attributes": _json.dumps(attrs),
            "resource_attributes": _json.dumps({"service.name": client})}


def billed_span(ts, session, client, call_id, inp, outp, cost, tool=None,
                dur=None):
    s = agg.norm_span(span_row(ts, "t", "s-" + str(call_id or ts), None,
                               "chat", session, None, client, client, inp,
                               outp, cost, "estimated", tool=tool))
    s["call_id"] = call_id
    s["duration_ms"] = dur
    return s


def test_native_overrides_same_call_never_sums():
    billed = [billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                          5, 5, 0.001, dur=120.0)]
    cols = ["timestamp", "severity_text", "severity_number", "scope_name",
            "trace_id", "span_id", "body", "log_attributes",
            "resource_attributes"]
    native = log_row("2026-09-21 10:00:01", "s1", "codex", "r1", 10, 3, 0.002)
    logs = agg.dedupe_logs(
        cols, [[native["timestamp"], native["severity_text"],
                native["severity_number"], native["scope_name"],
                native["trace_id"], native["span_id"], native["body"],
                native["log_attributes"], native["resource_attributes"]]])
    merged, n = agg.merge_native(billed, logs)
    assert len(merged) == 1 and n == 1, merged  # one row, not estimate+native
    assert (merged[0]["input"], merged[0]["output"]) == (10, 3), merged[0]
    got, _ = agg.resolve_cost(merged[0])
    assert got == 0.002, merged[0]  # native wins, never 0.001 + 0.002
    assert merged[0]["duration_ms"] == 120.0, merged[0]  # span enrich survives


def test_same_usage_distinct_ids_clients_sessions_stay_separate():
    billed = [billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                          10, 5, 0.001),
              billed_span("2026-09-21 10:01:00", "s1", "codex", "r2",
                          10, 5, 0.001)]  # identical counts, distinct id
    other = log_row("2026-09-21 10:02:00", "s1", "claude", "r1",
                    10, 5, 0.001)  # identical counts, other client
    sess = log_row("2026-09-21 10:03:00", "s2", "codex", "r1",
                   10, 5, 0.001)  # identical counts, other session
    cols = ["timestamp", "severity_text", "severity_number", "scope_name",
            "trace_id", "span_id", "body", "log_attributes",
            "resource_attributes"]
    logs = agg.dedupe_logs(
        cols, [[r["timestamp"], r["severity_text"], r["severity_number"],
                r["scope_name"], r["trace_id"], r["span_id"], r["body"],
                r["log_attributes"], r["resource_attributes"]]
               for r in (other, sess)])
    merged, n = agg.merge_native(billed, logs)
    assert len(merged) == 4 and n == 2, merged  # nothing merged, none lost
    inputs = sorted(m["input"] for m in merged)
    assert inputs == [10, 10, 10, 10], merged  # no usage dropped either


def test_two_estimates_on_one_call_bill_once():
    # OTel hook estimate plus sse_event estimate on one stable call id:
    # still one row, not two estimate charges.
    billed = [billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                          10, 5, 0.001)]
    cols = ["timestamp", "severity_text", "severity_number", "scope_name",
            "trace_id", "span_id", "body", "log_attributes",
            "resource_attributes"]
    dup = log_row("2026-09-21 10:00:01", "s1", "codex", "r1", 10, 5, 0.0012)
    logs = agg.dedupe_logs(
        cols, [[dup["timestamp"], dup["severity_text"], dup["severity_number"],
                dup["scope_name"], dup["trace_id"], dup["span_id"], dup["body"],
                dup["log_attributes"], dup["resource_attributes"]]])
    merged, n = agg.merge_native(billed, logs)
    assert len(merged) == 1 and n == 1, merged
    daily = agg.summarize_daily(merged)
    assert daily[0]["llm_spans"] == 1, daily  # second estimate folded in


def test_cost_only_turn_cost_kept_without_double_count():
    span = billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                       99, 11, 0.001)
    span.update(provider="openai", model="known-model")
    usage = agg.norm_log(log_row("2026-09-21 10:00:01", "s1", "codex",
                                 "r1", 13, 6, 0.001, turn="t9"))
    total = agg.norm_log({
        "timestamp": "2026-09-21 10:00:05",
        "log_attributes": {"event.name": "codex.turn_cost",
                           "session.id": "s1", "turn.id": "t9",
                           "usage.estimated_usd": 0.004}})
    merged, _ = agg.merge_native([span], [usage, total])
    session = agg.summarize_sessions(merged)[0]
    assert (session["input"], session["output"], session["llm_spans"]) == (13, 6, 1)
    assert session["cost"] == 0.004, session
    daily = {row["model"]: row for row in agg.summarize_daily(merged)}
    assert daily["known-model"]["cost"] is None, daily
    assert daily["known-model"]["llm_spans"] == 1, daily
    assert daily["unknown"]["cost"] == 0.004, daily
    assert daily["unknown"]["llm_spans"] is None, daily


def test_turn_cost_without_shared_turn_never_links():
    # Without turn identity no linkage is fabricated: both money rows bill.
    billed = [billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                          10, 5, 0.001)]
    import json as _json
    cost_only = {"timestamp": "2026-09-21 10:00:05", "severity_text": "INFO",
                 "severity_number": 9, "scope_name": "s", "trace_id": None,
                 "span_id": None, "body": "",
                 "log_attributes": _json.dumps(
                     {"event.name": "codex.turn_cost", "session.id": "s1",
                      "coding_agent.client": "codex",
                      "usage.estimated_usd": 0.004}),
                 "resource_attributes": _json.dumps({"service.name": "codex"})}
    cols = ["timestamp", "severity_text", "severity_number", "scope_name",
            "trace_id", "span_id", "body", "log_attributes",
            "resource_attributes"]
    logs = agg.dedupe_logs(
        cols, [[cost_only["timestamp"], cost_only["severity_text"],
                cost_only["severity_number"], cost_only["scope_name"],
                cost_only["trace_id"], cost_only["span_id"], cost_only["body"],
                cost_only["log_attributes"], cost_only["resource_attributes"]]])
    assert logs and logs[0].get("turn") is None, logs
    merged, _ = agg.merge_native(billed, logs)
    daily = agg.summarize_daily(merged)
    assert daily[0]["cost"] == 0.005, daily  # no link: both kept
    assert daily[0]["llm_spans"] == 1, daily


def test_native_cost_kept_separate_from_estimated():
    est = span_row("2026-09-21 10:00:00", "t8", "e", None, "chat",
                   "s8", None, "omp", "svc", 5, 5, 0.003, "estimated")
    nat = span_row("2026-09-21 10:01:00", "t8", "n", None, "chat",
                   "s8", None, "omp", "svc", 5, 5, None, None, native=0.004)
    both = span_row("2026-09-21 10:02:00", "t8", "b", None, "chat",
                    "s8", None, "omp", "svc", 5, 5, 0.003, "estimated",
                    native=0.004)
    spans = [agg.norm_span(est), agg.norm_span(nat), agg.norm_span(both)]
    got = [agg.resolve_cost(s) for s in spans]
    assert got[0] == (0.003, "estimated"), got
    assert got[1] == (0.004, "native"), got  # raw vendor value, own label
    assert got[2] == (0.003, "estimated"), got  # estimated wins, never summed
    assert agg.cost_label(spans) == "mixed", spans  # never one merged number

def test_ns_timestamp_typed_conversion():
    # Live Greptime returns TimestampNanosecond ints like 1789977727964984000;
    # the old ms-only path blew up with `year 56724106 is out of range`.
    srv = serve()
    try:
        Handler.cols = ["timestamp", "span_id"]
        Handler.types = ["TimestampNanosecond", "String"]
        Handler.rows = [[1789977727964984000, "s1"]]
        base = "http://127.0.0.1:%d" % srv.server_port
        cols, rows = agg.fetch_rows(base, "YXV0aA==", "db",
                                    "SELECT timestamp, span_id FROM t")
        assert rows[0][0].year == 2026, rows[0]  # real date, not year 56M
        assert rows[0][0].month == 9 and rows[0][0].day == 21, rows[0]
        # untyped fallback by magnitude + float refusal
        assert agg.parse_ts(1789977727964984000).year == 2026
        assert agg.parse_ts(1789977727) is not None  # seconds
        assert agg.parse_ts(1789977727.5) is None  # float: never guessed
        assert agg.parse_ts(True) is None
    finally:
        Handler.types = []
        srv.shutdown()




def test_native_resource_and_incomplete_metadata():
    import json as _json
    cols = ["timestamp", "resource_attributes", "log_attributes"]
    logs = agg.dedupe_logs(cols, [[
        "2026-09-21 10:00:00",
        _json.dumps({"service.name": "claude_code"}),
        _json.dumps({"event.name": "api_request", "session.id": "native-session",
                     "request_id": "native-request", "input_tokens": 17,
                     "output_tokens": 6, "cost_usd": 0.012}),
    ]])
    # 'claude_code' (underscore) is the native metric/event namespace, not a
    # verified service identity: client stays unknown, usage still bills.
    assert logs[0]["client"] is None, logs
    merged, _ = agg.merge_native([], logs)
    daily = agg.summarize_daily(merged)
    assert daily[0]["client"] == "unknown"
    assert daily[0]["provider"] == daily[0]["model"] == "unknown"
    assert (daily[0]["input"], daily[0]["output"], daily[0]["cost"]) == (17, 6, 0.012)
    first = billed_span("2026-09-21 10:00:00", "s", "c", "tool-1",
                        None, None, None, tool="read", dur=20)
    first["error"] = True
    second = billed_span("2026-09-21 10:00:01", "s", "c", "tool-2",
                         None, None, None, tool="read")
    tools = agg.summarize_tools([first, second])
    assert (tools[0]["calls"], tools[0]["errors"], tools[0]["avg_ms"]) == (2, 1, 20)


def test_tool_result_folds_into_matching_span_once():
    import json as _json
    span = billed_span("2026-09-21 10:00:00", "s1", "codex", "call-9",
                       None, None, None, tool="read")
    result = {"timestamp": "2026-09-21 10:00:01", "severity_text": "INFO",
              "severity_number": 9, "scope_name": "s", "trace_id": None,
              "span_id": None, "body": "",
              "log_attributes": _json.dumps(
                  {"event.name": "codex.tool_result", "session.id": "s1",
                   "coding_agent.client": "codex", "tool_name": "read",
                   "gen_ai.tool.call.id": "call-9", "duration_ms": 40.0}),
              "resource_attributes": _json.dumps({"service.name": "codex"})}
    cols = ["timestamp", "severity_text", "severity_number", "scope_name",
            "trace_id", "span_id", "body", "log_attributes",
            "resource_attributes"]
    logs = agg.dedupe_logs(
        cols, [[result["timestamp"], result["severity_text"],
                result["severity_number"], result["scope_name"],
                result["trace_id"], result["span_id"], result["body"],
                result["log_attributes"], result["resource_attributes"]],
               [result["timestamp"], result["severity_text"],
                result["severity_number"], result["scope_name"],
                result["trace_id"], result["span_id"], result["body"],
                result["log_attributes"], result["resource_attributes"]]])
    assert len(logs) == 1, logs  # retransmitted terminal result dedupes
    merged, _ = agg.merge_native([], logs)
    both = [span, merged[0]]
    tools = agg.summarize_tools(both)
    assert tools[0]["calls"] == 1, tools  # span + result is one logical call
    assert tools[0]["avg_ms"] == 40.0, tools  # result duration fills the gap
    sess = agg.summarize_sessions(both)
    assert sess[0]["tool_calls"] == 1, sess  # session shares the policy
    daily = agg.summarize_daily(both)
    assert daily[0]["tool_calls"] == 1, daily  # daily shares the policy


def test_tool_decision_and_distinct_tools_not_counted_as_calls():
    import json as _json
    cols = ["timestamp", "severity_text", "severity_number", "scope_name",
            "trace_id", "span_id", "body", "log_attributes",
            "resource_attributes"]
    decision = {"timestamp": "2026-09-21 10:00:00", "severity_text": "INFO",
                "severity_number": 9, "scope_name": "s", "trace_id": None,
                "span_id": None, "body": "",
                "log_attributes": _json.dumps(
                    {"event.name": "codex.tool_decision", "session.id": "s1",
                     "coding_agent.client": "codex",
                     "gen_ai.tool.call.id": "call-9"}),
                "resource_attributes": _json.dumps({"service.name": "codex"})}
    rows = [[decision["timestamp"], decision["severity_text"],
             decision["severity_number"], decision["scope_name"],
             decision["trace_id"], decision["span_id"], decision["body"],
             decision["log_attributes"], decision["resource_attributes"]]]
    assert agg.dedupe_logs(cols, rows) == []  # decisions are never calls
    first = billed_span("2026-09-21 10:00:00", "s1", "codex", "call-a",
                        None, None, None, tool="read")
    other_session = billed_span("2026-09-21 10:00:01", "s2", "codex",
                                "call-a", None, None, None, tool="read")
    no_id = billed_span("2026-09-21 10:00:02", "s1", "codex", None,
                        None, None, None, tool="read")
    tools = agg.summarize_tools([first, other_session, no_id])
    assert tools[0]["calls"] == 3, tools  # scoped ids + id-less stay distinct


def test_cost_only_missing_duration_still_money_without_call():
    billed = [billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                          10, 5, 0.001)]
    tool = billed_span("2026-09-21 10:00:01", "s1", "codex", "call-9",
                       None, None, None, tool="read")
    import json as _json
    cost_only = {"timestamp": "2026-09-21 10:00:05", "severity_text": "INFO",
                 "severity_number": 9, "scope_name": "s", "trace_id": None,
                 "span_id": None, "body": "",
                 "log_attributes": _json.dumps(
                     {"event.name": "codex.turn_cost", "session.id": "s1",
                      "coding_agent.client": "codex",
                      "usage.estimated_usd": 0.004}),
                 "resource_attributes": _json.dumps({"service.name": "codex"})}
    cols = ["timestamp", "severity_text", "severity_number", "scope_name",
            "trace_id", "span_id", "body", "log_attributes",
            "resource_attributes"]
    logs = agg.dedupe_logs(
        cols, [[cost_only["timestamp"], cost_only["severity_text"],
                cost_only["severity_number"], cost_only["scope_name"],
                cost_only["trace_id"], cost_only["span_id"], cost_only["body"],
                cost_only["log_attributes"], cost_only["resource_attributes"]]])
    # No turn.id on either side: no linkage may be fabricated, so this stays
    # an additive money-only row (the .001+.004=.005 case is only valid here).
    assert logs[0].get("turn") is None, logs
    merged, _ = agg.merge_native(billed, logs)
    rows = merged + [tool]  # tool row has no duration_ms
    daily = agg.summarize_daily(rows)
    assert daily[0]["cost"] == 0.005, daily
    assert daily[0]["llm_spans"] == 1, daily  # money added, call count kept
    tools = agg.summarize_tools(rows)
    assert (tools[0]["calls"], tools[0]["avg_ms"]) == (1, None), tools


def _reset_table_fixtures():
    Handler.span_cols = None
    Handler.span_rows = None
    Handler.span_types = None
    Handler.log_cols = None
    Handler.log_rows = None
    Handler.cols = []
    Handler.rows = []
    Handler.types = []
    Handler.seen.clear()


def _ai_cfg(**over):
    cfg = {"base_url": "", "db": "db", "user": "u", "password": "p",
           "lookback_h": 30, "interval_s": 1, "max_rows": 1000,
           "otel_ttl": "", "ai_full_rebuild": True}
    cfg.update(over)
    return cfg




def test_same_session_id_across_clients_stays_separate():
    a = billed_span("2026-09-21 10:00:00", "shared", "codex", "r1", 5, 5, 0.001)
    b = billed_span("2026-09-21 10:01:00", "shared", "claude-code", "r2",
                    7, 3, 0.002)
    sess = agg.summarize_sessions([a, b])
    assert sorted((s["client"], s["input"]) for s in sess) == [
        ("claude-code", 7), ("codex", 5)], sess
    missing = billed_span("2026-09-21 10:02:00", "shared", None, "r3",
                          1, 1, 0.001)
    missing["client"] = None  # neither span attr nor service fallback
    unknown = agg.summarize_sessions([missing])
    assert unknown[0]["client"] == "unknown", unknown  # non-null PK, not NULL

def test_native_codex_custom_service_folds_into_canonical_span():
    import json as _json
    span = billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                       5, 5, 0.001)
    custom = {"timestamp": "2026-09-21 10:00:01", "severity_text": "INFO",
              "severity_number": 9, "scope_name": "s", "trace_id": None,
              "span_id": None, "body": "",
              "log_attributes": _json.dumps(
                  {"event.name": "codex.sse_event",
                   "event.kind": "response.completed",
                   "session.id": "s1", "request_id": "r1",
                   "input_token_count": 10, "output_token_count": 3,
                   "usage.estimated_usd": 0.002}),
              "resource_attributes": _json.dumps(
                  {"service.name": "custom-originator"})}
    explicit = dict(custom)
    explicit["log_attributes"] = _json.dumps(
        {**_json.loads(custom["log_attributes"]),
         "coding_agent.client": "other"})
    cols = ["timestamp", "severity_text", "severity_number", "scope_name",
            "trace_id", "span_id", "body", "log_attributes",
            "resource_attributes"]
    rows = lambda r: [[r["timestamp"], r["severity_text"],
                       r["severity_number"], r["scope_name"], r["trace_id"],
                       r["span_id"], r["body"], r["log_attributes"],
                       r["resource_attributes"]]]
    logs = agg.dedupe_logs(cols, rows(custom))
    assert logs[0]["client"] == "codex", logs  # runtime name not the client
    merged, _ = agg.merge_native([span], logs)
    assert len(merged) == 1, merged  # same call folds, never two rows
    assert (merged[0]["input"], merged[0]["output"]) == (10, 3), merged[0]
    kept = agg.dedupe_logs(cols, rows(explicit))
    assert kept[0]["client"] == "other", kept  # explicit client wins


def test_arbitrary_span_service_never_becomes_client():
    a = span_row("2026-09-21 10:00:00", "t9", "a", None, "chat",
                 "s1", None, None, "my-fork", 5, 5, 0.001, "estimated")
    assert agg.norm_span(a)["client"] is None, agg.norm_span(a)
    unknown = agg.summarize_sessions([agg.norm_span(a)])
    assert unknown[0]["client"] == "unknown", unknown


@patch.object(agg, "load_price_table", lambda: None)
def test_ttl_preserves_partly_expired_windows_but_recomputes_retained():
    import datetime as dt
    now = dt.datetime(2026, 9, 21, 12, 0, 0)
    old_session = billed_span("2026-09-10 10:00:00", "old", "codex", "r1",
                              5, 5, 0.001)
    new_first = billed_span("2026-09-21 10:00:00", "new", "codex", "r2",
                            11, 5, 0.004)
    new_late = billed_span("2026-09-21 09:00:00", "new", "codex", "r3",
                           2, 1, 0.001)
    srv = serve()
    try:
        _reset_table_fixtures()
        first = span_row("2026-09-21 10:00:00", "t", "n1", None, "chat",
                         "new", None, "codex", "svc", 11, 5, 0.004,
                         "estimated")
        late = span_row("2026-09-21 09:00:00", "t", "n2", None, "chat",
                        "new", None, "codex", "svc", 2, 1, 0.001, "estimated")
        old = span_row("2026-09-10 10:00:00", "t", "o1", None, "chat",
                       "old", None, "codex", "svc", 5, 5, 0.001, "estimated")
        Handler.span_cols = list(first)
        Handler.span_rows = [[r[c] for c in Handler.span_cols]
                             for r in (first, late, old)]
        Handler.log_cols = ["timestamp", "severity_text", "severity_number",
                            "scope_name", "trace_id", "span_id", "body",
                            "log_attributes", "resource_attributes"]
        Handler.log_rows = []
        base = "http://127.0.0.1:%d" % srv.server_port
        ctx = (base, "YXV0aA==", "db")
        cfg = _ai_cfg()
        cfg["base_url"] = base
        cfg["otel_ttl"] = "7d"
        real_utcnow = agg.utcnow
        agg.utcnow = lambda: now
        try:
            agg.ai_section(ctx, cfg)
        finally:
            agg.utcnow = real_utcnow
        inserts = [s for s in Handler.seen
                   if s.startswith("INSERT INTO ai_session_summary")]
        daily_inserts = [s for s in Handler.seen
                         if s.startswith("INSERT INTO ai_daily_summary")]
        sessions = agg.summarize_sessions([old_session, new_first, new_late])
        kept = [s for s in sessions if agg.fully_retained(
            s["session_start"], "7d", now)]
        dropped = [s for s in sessions if not agg.fully_retained(
            s["session_start"], "7d", now)]
        assert len(kept) == 1 and kept[0]["session_id"] == "new", sessions
        assert (kept[0]["input"], kept[0]["output"]) == (13, 6), kept[0]
        assert len(dropped) == 1 and dropped[0]["session_id"] == "old", sessions
        assert any("'new'" in s for s in inserts), inserts
        assert not any("'old'" in s for s in inserts), inserts
        assert any("2026-09-21 00:00:00" in s for s in daily_inserts), daily_inserts
        assert not any("2026-09-10 00:00:00" in s for s in daily_inserts), daily_inserts
    finally:
        _reset_table_fixtures()
        srv.shutdown()


def test_log_fetch_starts_at_full_day_boundary():
    import datetime as dt
    srv = serve()
    try:
        _reset_table_fixtures()
        Handler.cols = ["timestamp", "severity_text", "severity_number",
                        "scope_name"]
        Handler.rows = []
        base = "http://127.0.0.1:%d" % srv.server_port
        ctx = (base, "YXV0aA==", "db")
        cfg = _ai_cfg()
        cfg["base_url"] = base
        real_utcnow = agg.utcnow
        agg.utcnow = lambda: dt.datetime(2026, 9, 21, 10, 7, 42)
        try:
            agg.log_section(ctx, cfg)
        finally:
            agg.utcnow = real_utcnow
        selects = [s for s in Handler.seen if s.startswith("SELECT")]
        # 30h lookback from 09-21 10:07 lands 09-20 04:07, floored to the
        # full-day boundary: the first written day is fed by full-day data.
        assert selects and "2026-09-20 00:00:00" in selects[0], selects
    finally:
        _reset_table_fixtures()
        srv.shutdown()


def test_retention_boundary_never_moves_backwards():
    import datetime as dt
    srv = serve()
    try:
        previous = dt.datetime(2026, 9, 20, 10)
        now = dt.datetime(2026, 9, 21, 10)
        Handler.retention_rows = [[previous.isoformat()]]
        ctx = ("http://127.0.0.1:%d" % srv.server_port, "YXV0aA==", "db")
        assert agg.retention_boundary(ctx, "otel", "90d", now) == previous
        assert agg.retention_boundary(ctx, "otel", "0s", now) == previous
        assert agg.retention_boundary(ctx, "otel", "12h", now) == \
            now - dt.timedelta(hours=12)
    finally:
        Handler.retention_rows = [[None]]
        srv.shutdown()


def test_native_scope_selection_preserves_context_without_double_billing():
    span = billed_span("2026-09-21 10:00:00", "scope", "claude-code",
                       "span-id", 99, 11, 0.01)
    usage = agg.norm_log(log_row("2026-09-21 10:00:05", "scope", "claude-code",
                                 "native-id", 13, 6, 0.002, native="claude"))
    merged, _ = agg.merge_native([span], [usage])
    session = agg.summarize_sessions(merged)[0]
    assert (session["input"], session["output"], session["llm_spans"]) == (13, 6, 1)
    assert session["cost"] == 0.002, session
    assert session["duration_s"] == 5, session


def test_missing_session_never_suppresses_unrelated_span_usage():
    span = billed_span("2026-09-21 10:00:00", None, "codex",
                       "unrelated-span", 99, 11, 0.001)
    usage = agg.norm_log(log_row("2026-09-21 10:00:05", None, "codex",
                                 "unrelated-native", 13, 6, 0.002))
    merged, _ = agg.merge_native([span], [usage])
    daily = agg.summarize_daily(merged)[0]
    assert (daily["input"], daily["output"], daily["llm_spans"]) == (112, 17, 2)
    assert daily["cost"] == 0.003, daily


def test_session_preserves_every_observed_model():
    first = billed_span("2026-09-21 10:00:00", "models", "codex",
                        "first", 10, 5, 0.001)
    second = billed_span("2026-09-21 10:01:00", "models", "codex",
                         "second", 20, 7, 0.002)
    first["model"], second["model"] = "model-z", "model-a"
    session = agg.summarize_sessions([first, second])[0]
    assert session["models"] == ["model-a", "model-z"], session
    assert session["model_count"] == 2, session


def _priced(model="m", provider="openai", rates=(0.001, 0.002, 0.0005, 0.004, 0.002),
            mode="chat"):
    return {model: rates + (mode, provider)}


def test_supplemental_mixed_present_missing_zero_untouched():
    # Reported costs (including explicit 0) are never overwritten: the
    # estimate covers only the missing-cost call; totals stay separate.
    missing = billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                          110, 5, None)
    missing.update(model="m", provider="openai", cache_read=10,
                   cache_write=0, reasoning=0)
    present = billed_span("2026-09-21 10:01:00", "s1", "codex", "r2",
                          5, 5, 0.01)
    present.update(model="m", provider="openai")
    zero = billed_span("2026-09-21 10:02:00", "s1", "codex", "r3",
                       5, 5, 0.0)
    zero.update(model="m", provider="openai")
    daily = agg.summarize_daily([missing, present, zero], _priced())[0]
    assert daily["cost"] == 0.01, daily  # reported kept, never summed in
    assert daily["cost_source"] == "estimated", daily
    assert abs(daily["cost_estimated_usd"] - 0.115) < 1e-12, daily
    assert daily["cost_unpriced_calls"] == 0, daily
    sess = agg.summarize_sessions([missing, present, zero], _priced())[0]
    assert (sess["cost"], sess["cost_estimated_usd"],
            sess["cost_unpriced_calls"]) == (0.01, daily["cost_estimated_usd"], 0)


def test_supplemental_unknown_model_counts_unpriced():
    row = billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                      10, 5, None)
    row.update(model="unknown-model", provider="openai")
    daily = agg.summarize_daily([row], _priced())[0]
    assert daily["cost"] is None and daily["cost_estimated_usd"] is None
    assert daily["cost_unpriced_calls"] == 1, daily


def test_supplemental_never_runs_without_prices_or_unverified_semantics():
    # Legacy default (no prices arg) preserves NULLs for unprocessed rows.
    row = billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                      10, 5, None)
    row.update(model="m", provider="openai")
    legacy = agg.summarize_daily([row])[0]
    assert legacy["cost_estimated_usd"] is None
    assert legacy["cost_unpriced_calls"] is None, legacy
    # agy carries length-heuristic estimates (plugins/agy/hook.mjs), and
    # unknown clients have no verified token contract: never estimated.
    for client in ("agy", "unknown-client"):
        unverified = billed_span("2026-09-21 10:00:00", "s1", client,
                                 "r1", 10, 5, None)
        unverified.update(model="m", provider="openai")
        got = agg.summarize_daily([unverified], _priced())[0]
        assert got["cost_estimated_usd"] is None
        assert got["cost_unpriced_calls"] == 1, got


def test_supplemental_cache_math_invalid_data_and_receipt_suppression():
    table = _priced()
    # claude-code input excludes cache buckets; opencode output includes
    # reasoning; codex input includes cache (verified plugin mappings).
    claude = billed_span("2026-09-21 10:00:00", "s1", "claude-code",
                         "r1", 100, 5, None)
    claude.update(model="m", provider="openai", cache_read=10,
                  cache_write=0, reasoning=0)
    assert abs(agg.estimate_call(claude, table) -
               (100 * 0.001 + 10 * 0.0005 + 5 * 0.002)) < 1e-12
    opencode = billed_span("2026-09-21 10:00:00", "s1", "opencode",
                           "r1", 100, 7, None)
    opencode.update(model="m", provider="openai", reasoning=2)
    assert abs(agg.estimate_call(opencode, table) -
               (100 * 0.001 + 5 * 0.002 + 2 * 0.002)) < 1e-12
    codex = dict(opencode, client="codex")
    assert abs(agg.estimate_call(codex, table) - 0.114) < 1e-12
    assert agg.estimate_call(dict(codex, input=None), table) is None
    assert agg.estimate_call(dict(codex, output=None), table) is None
    assert agg.estimate_call(dict(codex, client="oh-my-pi"), table) is None
    assert agg.estimate_call(claude, {"m": (0.001, 0.002, None, None,
                                            None, "chat", "openai")}) is None
    tiered = agg._parse_price_table({"m": {
        "litellm_provider": "openai", "mode": "chat",
        "input_cost_per_token": 0.001, "output_cost_per_token": 0.002,
        "input_cost_per_token_above_200k_tokens": 0.002}})
    assert agg.estimate_call(dict(codex, input=300000), tiered) is None
    # Non-int counts, negative split remainder, missing rate, vendor or
    # mode mismatch all fail closed (None, counted unpriced downstream).
    bad = billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                      10, 5, None)
    bad.update(model="m", provider="openai", cache_read="x")
    assert agg.estimate_call(bad, table) is None
    assert agg.estimate_call(claude, {"m": (None, 0.002, 0.0005, 0.004,
                                            0.002, "chat", "openai")}) is None
    assert agg.estimate_call(claude, {"m": (0.001, 0.002, 0.0005, 0.004,
                                            0.002, "chat", "anthropic")}) is None
    assert agg.estimate_call(claude, {"m": (0.001, 0.002, 0.0005, 0.004,
                                            0.002, "embedding", "openai")}) is None
    # Turn-suppressed parts are covered by the turn total: neither
    # estimated nor counted unpriced.
    part = billed_span("2026-09-21 10:00:00", "s1", "codex", "r1",
                       10, 5, None)
    part.update(model="m", provider="openai", turn="t1")
    total = dict(part)
    total.update(turn_total=True, input=None, output=None, cost_est=0.5,
                 cost_source="estimated")
    daily = agg.summarize_daily([part, total], table)[0]
    assert daily["cost"] == 0.5 and daily["cost_estimated_usd"] is None
    assert daily["cost_unpriced_calls"] == 0, daily


@patch.dict(agg._PRICES, table=None, ok_at=0.0, attempt_at=0.0)
def test_price_loader_caches_refresh_failure_and_rejects_bad_payload():
    calls = {"n": 0}

    def bad():
        calls["n"] += 1
        raise OSError("registry down")

    assert agg.load_price_table(now=10000.0, fetch=bad) is None
    assert calls["n"] == 1
    # Retry backoff: no refetch every aggregate pass.
    assert agg.load_price_table(now=10001.0, fetch=bad) is None
    assert calls["n"] == 1
    import json as _json
    good = {"m": {"litellm_provider": "openai", "mode": "chat",
                   "input_cost_per_token": 1, "output_cost_per_token": 2}}
    table = agg.load_price_table(
        now=20000.0, fetch=lambda: _json.dumps(good).encode())
    assert table["m"][0] == 1.0
    # Daily cache: no fetch; expired refresh failure keeps last-good.
    assert agg.load_price_table(now=20001.0, fetch=bad)["m"][0] == 1.0
    assert calls["n"] == 1
    assert agg.load_price_table(now=20000.0 + 86400 + 1,
                                fetch=bad)["m"][0] == 1.0
    assert calls["n"] == 2
    assert agg.load_price_table(now=20000.0 + 86400 + 3601,
                                fetch=lambda: b"{}")["m"][0] == 1.0
    # Prose/non-model keys skipped; non-object payload rejected.
    assert agg._parse_price_table({"sample_spec": {},
                                    "x": {"mode": "chat"}}) == {}
    assert agg._parse_price_table(["nope"]) is None

@patch.object(agg, "load_price_table", lambda: None)
def test_session_batch_replacement_isolation_and_failure_keeps_anchor():
    # Persisted-state regression over a local SQLite-backed HTTP store:
    # earlier session start replaces the stale anchor, client identity stays
    # isolated, an expired stored anchor is untouched, a faulted session
    # INSERT batch keeps old anchors, and a clean restart converges to one
    # current start per (client, session_id).
    import datetime as dt
    import sqlite3
    now = dt.datetime(2026, 9, 21, 12, 0, 0)
    db = sqlite3.connect(":memory:", check_same_thread=False)
    db.execute("CREATE TABLE store (client TEXT, session_id TEXT,"
               " session_start TEXT, input_tokens INTEGER,"
               " output_tokens INTEGER, cost_usd REAL)")
    db.executemany(
        "INSERT INTO store VALUES (?, ?, ?, ?, ?, ?)",
        [("codex", "move", "2026-09-21 10:00:00", 5, 5, 0.001),
         ("oh-my-pi", "move", "2026-09-21 10:00:00", 7, 3, 0.002),
         ("codex", "old", "2026-09-10 10:00:00", 5, 5, 0.001)])
    lock = threading.Lock()
    source = {"cols": [], "rows": []}
    faults = {"session_inserts": 0, "fail_at": None}

    class SessionStoreHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_POST(self):
            length = int(self.headers.get("Content-Length", 0))
            stmt = urllib.parse.parse_qs(
                self.rfile.read(length).decode()).get("sql", [""])[0]
            payload = self.route(stmt)
            data = json.dumps(payload).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def route(self, stmt):
            if stmt.startswith("SELECT"):
                if "FROM opentelemetry_traces" in stmt:
                    return _records(source["cols"], source["rows"])
                if "FROM opentelemetry_logs" in stmt:
                    return _records(list(agg.LOG_COLS), [])
                if "FROM ai_session_summary" in stmt:
                    with lock:
                        rows = db.execute(
                            "SELECT client, session_id, session_start"
                            " FROM store WHERE " + stmt.split(" WHERE ", 1)[1]).fetchall()
                    cols = [c.strip().split(" AS ")[-1]
                            for c in stmt.split(" FROM ", 1)[0][7:].split(",")]
                    return _records(cols, [[start, sid, client] + [None] * (len(cols) - 3)
                                           for client, sid, start in rows])
                if "FROM raw_retention_watermark" in stmt:
                    return _records(["deleted_before"], [[None]])
                if "FROM ai_" in stmt and "FROM ai_aggregate_state" not in stmt:
                    cols = [c.strip().split(" AS ")[-1] for c in stmt.split(" FROM ", 1)[0][7:].split(",")]
                    return _records(cols, [])
                return _records(["table_name", "create_options"], [])
            if stmt.startswith("INSERT INTO ai_session_summary"):
                faults["session_inserts"] += 1
                if faults["fail_at"] == faults["session_inserts"]:
                    return {"error": "boom"}
                with lock:
                    for client, sid, start, inp, outp, cost in _lit_rows(stmt):
                        # Same (client, session, start) overwrites, mirroring
                        # the production upsert; a new start adds a row the
                        # scoped delete below then reconciles.
                        db.execute("DELETE FROM store WHERE client = ?"
                                   " AND session_id = ? AND session_start = ?",
                                   (client, sid, start))
                        db.execute("INSERT INTO store VALUES (?, ?, ?, ?, ?, ?)",
                                   (client, sid, start, inp, outp, cost))
                    db.commit()
                return {"output": [{"affectedrows": 1}]}
            if stmt.startswith("INSERT INTO"):
                return {"output": [{"affectedrows": 1}]}
            if stmt.startswith("DELETE FROM ai_session_summary"):
                with lock:
                    db.execute(stmt.replace("DELETE FROM ai_session_summary",
                                            "DELETE FROM store", 1))
                    db.commit()
                return {"output": [{"affectedrows": 1}]}
            return {"output": [{"affectedrows": 1}]}

    def _s(ts, span, session, client):
        return span_row(ts, "t-%s-%s" % (session, span), span, None,
                        "chat", session, None, client, "svc",
                        5, 5, 0.001, "estimated")
    rows = [_s("2026-09-21 10:00:00", "late", "move", "codex"),
            _s("2026-09-21 09:00:00", "early", "move", "codex"),
            _s("2026-09-21 10:30:00", "other1", "move", "oh-my-pi"),
            _s("2026-09-10 10:00:00", "old1", "old", "codex")]
    source["cols"] = list(rows[0])
    source["rows"] = [[r[c] for c in source["cols"]] for r in rows]
    srv = http.server.HTTPServer(("127.0.0.1", 0), SessionStoreHandler)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    ctx = ("http://127.0.0.1:%d" % srv.server_port, "YXV0aA==", "db")
    cfg = _ai_cfg()
    cfg["otel_ttl"] = "7d"
    real_utcnow = agg.utcnow
    agg.utcnow = lambda: now
    try:
        agg.ai_section(ctx, cfg)
        got = {(c, s): (ts, i, o, m)
               for c, s, ts, i, o, m in db.execute(
                   "SELECT client, session_id, session_start, input_tokens,"
                   " output_tokens, cost_usd FROM store").fetchall()}
        assert got[("codex", "move")][0].startswith("2026-09-21 09:00:00"), got
        assert got[("codex", "move")][1:] == (10, 10, 0.002), got
        assert got[("oh-my-pi", "move")][0].startswith("2026-09-21 10:30:00"), got
        assert got[("oh-my-pi", "move")][1:] == (5, 5, 0.001), got
        assert got[("codex", "old")] == ("2026-09-10 10:00:00", 5, 5, 0.001), got
        # 501 input sessions reach the second INSERT batch; the injected
        # fault fails it after the first batch landed, so old anchors stay.
        bulk = [_s("2026-09-21 11:%02d:00" % (i % 60), "sp-%d" % i,
                    "bulk-%d" % i, "codex") for i in range(501)]
        source["cols"] = list(bulk[0])
        source["rows"] = [[r[c] for c in source["cols"]] for r in bulk]
        before = set(db.execute(
            "SELECT client, session_id, session_start FROM store").fetchall())
        faults["session_inserts"] = 0
        faults["fail_at"] = 2
        try:
            agg.ai_section(ctx, cfg)
        except agg.SqlError:
            pass
        else:
            raise AssertionError("expected SqlError on session batch failure")
        assert before <= set(db.execute(
            "SELECT client, session_id, session_start FROM store").fetchall())
        # Clean restart converges to one current start per affected session.
        faults["session_inserts"] = 0
        faults["fail_at"] = None
        source["cols"] = list(rows[0])
        source["rows"] = [[r[c] for c in source["cols"]] for r in rows]
        agg.ai_section(ctx, cfg)
        final = db.execute(
            "SELECT client, session_id, session_start FROM store").fetchall()
        assert sum(1 for c, s, ts in final
                   if (c, s) == ("codex", "move")
                   and str(ts).startswith("2026-09-21 09:00:00")) == 1, final
        assert sum(1 for c, s, ts in final
                   if (c, s) == ("oh-my-pi", "move")
                   and str(ts).startswith("2026-09-21 10:30:00")) == 1, final
        assert ("codex", "old", "2026-09-10 10:00:00") in [
            (c, s, str(ts)) for c, s, ts in final], final
    finally:
        agg.utcnow = real_utcnow
        _reset_table_fixtures()
        srv.shutdown()
        srv.server_close()
        db.close()


def _records(cols, rows):
    return {"output": [{"records": {
        "schema": {"column_schemas": [{"name": c} for c in cols]},
        "rows": rows}}], "execution_time_ms": 1}


def _lit(text):
    # Leading single-quoted literal ('' unescapes to ').
    text = text.lstrip()
    assert text.startswith("'"), text
    out, i = [], 1
    while i < len(text):
        if text[i] == "'" and text[i:i + 2] == "''":
            out.append("'")
            i += 2
        elif text[i] == "'":
            return "".join(out)
        else:
            out.append(text[i])
            i += 1
    raise AssertionError("unterminated literal: " + text)


def _split_cells(tup):
    parts, cur, quoted, i = [], "", False, 0
    while i < len(tup):
        ch = tup[i]
        if quoted:
            if ch == "'" and tup[i:i + 2] == "''":
                cur += "''"
                i += 2
                continue
            if ch == "'":
                quoted = False
            cur += ch
        elif ch == "'":
            quoted = True
            cur += ch
        elif ch == ",":
            parts.append(cur.strip())
            cur = ""
        else:
            cur += ch
        i += 1
    parts.append(cur.strip())
    return parts


def _lit_rows(stmt):
    # Session INSERT tuples in column order: session_start, session_id,
    # client, ..., input_tokens, output_tokens, ... cost_usd. Only the
    # persisted-state cells below are extracted; the rest ride along.
    vals = stmt.split("VALUES", 1)[1]
    tuples, depth, quoted, buf = [], 0, False, ""
    i, n = 0, len(vals)
    while i < n:
        ch = vals[i]
        if quoted:
            if ch == "'" and vals[i:i + 2] == "''":
                buf += "''"
                i += 2
                continue
            if ch == "'":
                quoted = False
            if depth:
                buf += ch
        elif ch == "'":
            quoted = True
            if depth:
                buf += ch
        elif ch == "(":
            if depth:
                buf += ch
            else:
                buf = ""
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth:
                buf += ch
            else:
                tuples.append(buf)
        elif depth:
            buf += ch
        i += 1
    out = []
    for tup in tuples:
        parts = _split_cells(tup)
        def _num(text):
            return None if text == "NULL" else float(text)
        out.append((_lit(parts[2]), _lit(parts[1]), _lit(parts[0]),
                    _num(parts[8]), _num(parts[9]), _num(parts[14])))
    return out

def test_operational_status_failure_recovery_and_atomic_replace():
    import tempfile
    from pathlib import Path
    with tempfile.TemporaryDirectory() as directory:
        path = str(Path(directory, "aggregate-status.json"))
        real_replace = agg.os.replace
        replaced = []

        def replace(source, target):
            # The replacement source is always a complete JSON document.
            state = agg.json.loads(Path(source).read_text())
            replaced.append(state)
            real_replace(source, target)

        def success(ctx, cfg, progress):
            progress("ai")
            current = agg.read_status(path)
            assert current["running"] == 1 and current["section"] == "ai"
            return {"ai": 2}, [], {"ai": 0.1}

        with patch.object(agg.time, "time", return_value=100), \
                patch.object(agg.os, "replace", replace), \
                patch.object(agg, "run_all", success):
            agg.run_pass(("", "", ""), {"interval_s": 300}, path)
        good = agg.read_status(path)
        assert good["success"] == 1 and good["running"] == 0
        last_success = good["last_success_timestamp_seconds"]
        with patch.object(agg.time, "time", return_value=200), \
                patch.object(agg, "run_all", lambda *args: ({}, ["ai"], {})):
            agg.run_pass(("", "", ""), {"interval_s": 300}, path)
        failed = agg.read_status(path)
        assert failed["success"] == 0 and failed["running"] == 0
        assert failed["last_success_timestamp_seconds"] == last_success
        with patch.object(agg.time, "time", return_value=300):
            agg.startup_failure(path)
        assert agg.read_status(path)["last_success_timestamp_seconds"] == last_success
        with patch.object(agg.time, "time", return_value=400), \
                patch.object(agg, "run_all", success):
            agg.run_pass(("", "", ""), {"interval_s": 300}, path)
        recovered = agg.read_status(path)
        assert recovered["success"] == 1
        assert recovered["last_success_timestamp_seconds"] == 400
        assert recovered["last_failure_timestamp_seconds"] == 300
        assert not list(Path(directory).glob(".aggregate-status-*"))
        assert replaced[0]["running"] == 1
        with patch.object(agg.os, "replace", side_effect=OSError("synthetic interruption")):
            try:
                agg.write_status({"timestamp_seconds": 500, "success": 0}, path)
            except OSError:
                pass
            else:
                raise AssertionError("failed replacement must fail")
        assert agg.read_status(path) == recovered
        assert not list(Path(directory).glob(".aggregate-status-*"))


def test_sql_diagnostics_never_emit_scope_literals_or_errors():
    import contextlib
    import io
    trace_id = "2025-01-02 03:04:05.000000006"
    stmt = ("SELECT * FROM opentelemetry_traces WHERE trace_id='" + trace_id + "'"
            " AND service_name='2025-02-03 04:05:06'"
            " AND span_name='timestamp >= ''2025-03-04 05:06:07'''"
            " /* timestamp >= '2025-04-05 06:07:08' */"
            " AND timestamp >= '2026-09-20 01:00:00.000000001'"
            " AND timestamp < '2026-09-20 02:00:00.000000001'")
    output = io.StringIO()
    with contextlib.redirect_stderr(output), \
            patch.object(agg.time, "monotonic", side_effect=[0, 0.2]), \
            patch.object(agg, "_request_sql",
                         side_effect=agg.SqlError("secret-error")):
        try:
            agg.request_sql("secret-url", "secret-auth", "secret-db", stmt)
        except agg.SqlError:
            pass
        else:
            raise AssertionError("SQL failure must propagate")
    diagnostic = output.getvalue()
    assert "secret" not in diagnostic and "SELECT *" not in diagnostic
    assert "status=failed" in diagnostic and "table=opentelemetry_traces" in diagnostic
    assert "operation=SELECT" in diagnostic and "fingerprint=" in diagnostic
    assert "elapsed_seconds=0.200" in diagnostic
    assert "range=2026-09-20T01:00:00.000000001Z,2026-09-20T02:00:00.000000001Z " in diagnostic
    assert "2025-" not in diagnostic and trace_id not in diagnostic
    output = io.StringIO()
    with contextlib.redirect_stderr(output), \
            patch.object(agg.time, "monotonic", side_effect=[0, 2]), \
            patch.object(agg, "_request_sql", return_value={}):
        agg.request_sql("secret-url", "secret-auth", "secret-db",
                        "INSERT INTO opentelemetry_traces (trace_id, timestamp) VALUES "
                        "('" + trace_id + "', '2026-09-20 01:00:00.000000001')")
    diagnostic = output.getvalue()
    assert "operation=INSERT" in diagnostic and "range= elapsed_seconds=" in diagnostic
    assert "2025-" not in diagnostic and "2026-" not in diagnostic
    assert "secret" not in diagnostic and "VALUES" not in diagnostic
    output = io.StringIO()
    with contextlib.redirect_stderr(output), \
            patch.object(agg.time, "monotonic", side_effect=[0, 0.2]), \
            patch.object(agg, "_request_sql", return_value={}):
        agg.request_sql("", "", "", stmt)
    assert output.getvalue() == ""


def test_log_group_counts_enforce_raw_cap_before_writes():
    import datetime as dt
    groups = [["2026-09-21 00:00:00", "unknown", "UNSPECIFIED", 6, 0]]
    with patch.object(agg, "guarded_fetch", return_value=([], groups)), \
            patch.object(agg, "retention_boundary") as retention, \
            patch.object(agg, "insert_rows") as insert, \
            patch.object(agg, "utcnow", return_value=dt.datetime(2026, 9, 21, 12)):
        try:
            agg.log_section(("", "", ""), {"lookback_h": 30, "max_rows": 5})
        except agg.SqlError:
            pass
        else:
            raise AssertionError("raw cap must not become a group cap")
        assert not retention.called and not insert.called


if __name__ == "__main__":
    test_schema_init_only_manages_retained_tables()
    test_log_group_counts_enforce_raw_cap_before_writes()
    test_sql_diagnostics_never_emit_scope_literals_or_errors()
    test_sql_error_raises()
    test_per_call_billing_excludes_rollups_and_cumulative_parents()
    test_session_client_fallbacks_and_mixed_cost()
    test_native_overrides_same_call_never_sums()
    test_same_usage_distinct_ids_clients_sessions_stay_separate()
    test_two_estimates_on_one_call_bill_once()
    test_cost_only_turn_cost_kept_without_double_count()
    test_turn_cost_without_shared_turn_never_links()
    test_native_resource_and_incomplete_metadata()
    test_tool_result_folds_into_matching_span_once()
    test_tool_decision_and_distinct_tools_not_counted_as_calls()
    test_cost_only_missing_duration_still_money_without_call()
    test_native_cost_kept_separate_from_estimated()
    test_ns_timestamp_typed_conversion()
    test_same_session_id_across_clients_stays_separate()
    test_native_codex_custom_service_folds_into_canonical_span()
    test_arbitrary_span_service_never_becomes_client()
    test_ttl_preserves_partly_expired_windows_but_recomputes_retained()
    test_log_fetch_starts_at_full_day_boundary()
    test_retention_boundary_never_moves_backwards()
    test_native_scope_selection_preserves_context_without_double_billing()
    test_missing_session_never_suppresses_unrelated_span_usage()
    test_session_preserves_every_observed_model()
    test_supplemental_mixed_present_missing_zero_untouched()
    test_supplemental_unknown_model_counts_unpriced()
    test_supplemental_never_runs_without_prices_or_unverified_semantics()
    test_supplemental_cache_math_invalid_data_and_receipt_suppression()
    test_price_loader_caches_refresh_failure_and_rejects_bad_payload()
    test_session_batch_replacement_isolation_and_failure_keeps_anchor()
    test_operational_status_failure_recovery_and_atomic_replace()
