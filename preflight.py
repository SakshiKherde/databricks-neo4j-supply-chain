"""
Preflight diagnostic — verifies every external dependency the CLI needs,
one at a time, with clear PASS/FAIL output. Run before `python main.py`.

    python preflight.py
"""
from dotenv import load_dotenv
load_dotenv()

import os
import sys

OK = "\033[92m✓\033[0m"
NO = "\033[91m✗\033[0m"


def check(label):
    def deco(fn):
        try:
            detail = fn()
            print(f"  {OK} {label}: {detail}")
            return True
        except Exception as exc:
            print(f"  {NO} {label}: {type(exc).__name__}: {exc}")
            return False
    return deco


print("\n── Preflight checks ─────────────────────────────────────────\n")

results = []

# 1. Env vars present
@check("Environment variables")
def _env():
    needed = ["ANTHROPIC_API_KEY", "NEO4J_URI", "NEO4J_USERNAME", "NEO4J_PASSWORD"]
    missing = [k for k in needed if not os.getenv(k) or "REPLACE_ME" in os.getenv(k, "")]
    if missing:
        raise RuntimeError(f"unset/placeholder: {', '.join(missing)}")
    return "all set"
results.append(_env)

# 2. Anthropic
@check("Anthropic API")
def _anthropic():
    import anthropic
    from agents.config import ANTHROPIC_API_KEY, CLAUDE_MODEL
    client = anthropic.Anthropic(api_key=ANTHROPIC_API_KEY)
    r = client.messages.create(model=CLAUDE_MODEL, max_tokens=8,
                               messages=[{"role": "user", "content": "ping"}])
    return f"model {CLAUDE_MODEL} reachable"
results.append(_anthropic)

# 3. Neo4j
@check("Neo4j AuraDB")
def _neo4j():
    from neo4j import GraphDatabase
    from agents.config import NEO4J_URI, NEO4J_USERNAME, NEO4J_PASSWORD, NEO4J_DATABASE
    drv = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USERNAME, NEO4J_PASSWORD))
    with drv.session(database=NEO4J_DATABASE) as s:
        n = s.run("MATCH (n) RETURN count(n) AS c").single()["c"]
    drv.close()
    return f"connected — {n} nodes currently in graph"
results.append(_neo4j)

# 4. Databricks warehouse
@check("Databricks SQL warehouse")
def _warehouse():
    from databricks.sdk import WorkspaceClient
    w = WorkspaceClient()
    whs = list(w.warehouses.list())
    if not whs:
        raise RuntimeError("no SQL warehouses in workspace")
    running = [x for x in whs if x.state and x.state.value in ("RUNNING", "STARTING")]
    pick = (running or whs)[0]
    return f"{len(whs)} warehouse(s); using '{pick.name}' ({pick.state.value if pick.state else '?'})"
results.append(_warehouse)

# 5. Gold tables exist + populated
@check("Gold tables")
def _gold():
    import time
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import StatementState
    from agents.config import (GOLD_SUPPLIER_RISK, GOLD_PART_AVAILABILITY,
                               GOLD_ACTIVE_POS, GOLD_SHIPMENT_PIPELINE, GOLD_BOM_EXPLOSION)
    w = WorkspaceClient()
    whs = list(w.warehouses.list())
    wid = ([x for x in whs if x.state and x.state.value in ("RUNNING", "STARTING")] or whs)[0].id
    tables = [GOLD_SUPPLIER_RISK, GOLD_PART_AVAILABILITY, GOLD_ACTIVE_POS,
              GOLD_SHIPMENT_PIPELINE, GOLD_BOM_EXPLOSION]
    counts = []
    for t in tables:
        stmt = w.statement_execution.execute_statement(warehouse_id=wid,
                                                        statement=f"SELECT count(*) FROM {t}")
        while stmt.status.state in (StatementState.PENDING, StatementState.RUNNING):
            time.sleep(0.5)
            stmt = w.statement_execution.get_statement(stmt.statement_id)
        if stmt.status.state != StatementState.SUCCEEDED:
            raise RuntimeError(f"{t}: {stmt.status.error}")
        counts.append(f"{t.split('.')[-1]}={stmt.result.data_array[0][0]}")
    return ", ".join(counts)
results.append(_gold)

print("\n─────────────────────────────────────────────────────────────")
passed = sum(1 for fn in results if fn() is not None) if False else None
print("If everything above is ✓, run:  python main.py\n")
