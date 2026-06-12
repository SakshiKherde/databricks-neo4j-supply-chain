"""
Deploy the demo notebook: applies all fixes + inline graph-viz cell + explanatory
markdown cells before every section, then uploads to the workspace.
Idempotent — always rebuilds from the pristine source file.
"""
import os
import re
from dotenv import load_dotenv
load_dotenv()
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ImportFormat, Language

w = WorkspaceClient()
me = w.current_user.me().user_name

with open("agents/supply_chain_agent_notebook.py") as f:
    nb = f.read()

# ── 1. Correctness fixes ──────────────────────────────────────────────────────
nb = nb.replace("neo4j+s://26bf512b.databases.neo4j.io", os.environ["NEO4J_URI"])
nb = nb.replace("AVG(aging_days) AS avg_delay_days", "AVG(days_overdue) AS avg_delay_days")
nb = nb.replace("status, aging_days, exposure_score",
                "status, age_days, days_overdue, aging_bucket, exposure_score")
old_pip = "%pip install anthropic>=0.49.0 neo4j>=5.18.0 --quiet"
new_pip = '%pip install --upgrade anthropic>=0.49.0 neo4j>=5.18.0 pyvis "typing_extensions>=4.12" --quiet'
nb = nb.replace(old_pip, new_pip)
nb = nb.replace(new_pip, new_pip + "\n\n# COMMAND ----------\n\ndbutils.library.restartPython()")

# ── 2. A few targeted inline comments on the trickiest lines ──────────────────
nb = nb.replace(
    "def run_sql(query: str) -> list[dict]:",
    "def run_sql(query: str) -> list[dict]:\n    # Runs SQL straight on the cluster via Spark — no SQL warehouse needed.")
nb = nb.replace(
    "        if subgraph_type in self._projected or self._already_projected(subgraph_type):",
    "        # Idempotent: if these edges already exist in Neo4j, skip the reload.\n        if subgraph_type in self._projected or self._already_projected(subgraph_type):")
nb = nb.replace(
    '            system=ROUTER_SYSTEM, tools=ROUTER_TOOLS, tool_choice={"type": "any"},',
    '            # tool_choice="any" forces Claude to pick exactly one route_to_* tool.\n            system=ROUTER_SYSTEM, tools=ROUTER_TOOLS, tool_choice={"type": "any"},')
nb = nb.replace(
    "    for _ in range(6):",
    "    for _ in range(6):  # tool-use loop: Claude writes SQL, we run it, feed rows back, repeat")
nb = nb.replace(
    "    for _ in range(8):\n        resp = client.messages.create(model=model, max_tokens=4096, thinking=_thinking(model), system=GRAPH_SYSTEM",
    "    for _ in range(8):  # tool-use loop: Claude writes Cypher, we run it, feed rows back, repeat\n        resp = client.messages.create(model=model, max_tokens=4096, thinking=_thinking(model), system=GRAPH_SYSTEM")

# ── 3. Inline graph-visualization cell (raw string keeps \n, \d literal) ───────
VIZ_CELL = r'''
# COMMAND ----------
# MAGIC %md
# MAGIC ## 📊 Visualize the subgraph the agent reasoned over
# MAGIC Scans the answer above for entity IDs, pulls their neighborhood from Neo4j, and draws an
# MAGIC interactive graph inline. Also callable manually with any Cypher that returns paths/nodes:
# MAGIC ```python
# MAGIC visualize_subgraph(cypher="MATCH p=(a:Part {id:'PRT-00113'})-[:REQUIRES]->(:Part) RETURN p")
# MAGIC ```

# COMMAND ----------
import re as _re
from neo4j import GraphDatabase as _GDB
from neo4j.graph import Node as _Node, Relationship as _Rel, Path as _Path
from pyvis.network import Network as _Network

_VIZ_COLOR = {"Supplier": "#FF6B6B", "Part": "#4ECDC4", "Facility": "#FFD93D", "Shipment": "#A78BFA"}

def visualize_subgraph(entity_ids=None, cypher=None, params=None, height="650px"):
    net = _Network(height=height, width="100%", directed=True,
                   bgcolor="#0e1117", font_color="#ffffff", cdn_resources="in_line")
    net.barnes_hut(spring_length=160)
    seen = set()
    def _add_node(n):
        if n.element_id in seen:
            return
        seen.add(n.element_id)
        lbl = list(n.labels)[0] if n.labels else "Node"
        nm = n.get("name") or n.get("id") or lbl
        det = "\n".join(f"{k}: {v}" for k, v in dict(n).items())
        net.add_node(n.element_id, label=str(nm), color=_VIZ_COLOR.get(lbl, "#cccccc"),
                     title=f"{lbl}\n{det}", size=22)
    def _add_rel(r):
        _add_node(r.start_node)
        _add_node(r.end_node)
        net.add_edge(r.start_node.element_id, r.end_node.element_id, label=r.type, arrows="to")
    if cypher is None:
        # Default: 1-hop neighborhood of the entities found in the answer
        cypher = "MATCH p=(n)--(m) WHERE n.id IN $ids RETURN p LIMIT 120"
        params = {"ids": entity_ids or []}
    drv = _GDB.driver(NEO4J_URI, auth=(NEO4J_USERNAME, NEO4J_PASSWORD))
    with drv.session(database=NEO4J_DATABASE) as s:
        for rec in s.run(cypher, params or {}):
            for v in rec.values():
                if isinstance(v, _Path):
                    for nd in v.nodes:
                        _add_node(nd)
                    for rl in v.relationships:
                        _add_rel(rl)
                elif isinstance(v, _Rel):
                    _add_rel(v)
                elif isinstance(v, _Node):
                    _add_node(v)
    drv.close()
    if not seen:
        displayHTML("<p style='font-family:sans-serif;color:#444'>No graph entities in this answer - try a graph-route question (impact / dependency / network).</p>")
        return
    print(f"Rendering {len(seen)} nodes")
    displayHTML(net.generate_html(notebook=False))  # displayHTML renders the pyvis HTML inline

# Auto-visualize whatever entities appear in the latest answer
_blob = json.dumps(inner, default=str)
_ids = sorted(set(_re.findall(r"(?:SUP|PRT|FAC|SHP)-\d+", _blob)))
print(f"Entities in answer: {_ids[:25]}")
visualize_subgraph(entity_ids=_ids[:30])
'''
anchor = "\n# COMMAND ----------\n# MAGIC %md\n# MAGIC ## Example questions to try"
assert anchor in nb, "viz anchor not found"
nb = nb.replace(anchor, VIZ_CELL + anchor)

# ── 4. Explanatory markdown cells before each section ─────────────────────────
# signature substring (unique to a code cell)  ->  markdown explanation
EXPLAINERS = {
    '%pip install --upgrade': """
### Step 1 — Install & restart
Installs the LLM + graph clients (`anthropic`, `neo4j`), the viz library (`pyvis`), and a current
`typing_extensions`. `restartPython()` reloads the kernel so the fresh packages take effect.
""",
    'dbutils.widgets.text("question"': """
### Step 2 — Inputs & credentials
Creates the three widgets at the top — **Question**, **Force Route** (auto/sql/graph/gds), **Model** —
and loads the Anthropic key + Neo4j password from the `supply_chain` **secret scope**.
Change the widgets and re-run the *Ask a question* cell to drive the demo.
""",
    'def _safe(val):': """
### Step 3 — SQL helper
`run_sql()` executes SQL **directly on the cluster with Spark** (no SQL warehouse required) and
returns rows as dicts. `ensure_cache_table()` creates the Delta table used for answer caching.
""",
    'def cache_hash(question: str)': """
### Step 4 — Answer cache (Delta)
Every answer is cached in a Delta table keyed by a hash of the question (24h TTL). Repeated
questions return instantly; bad/incomplete answers are evicted so they aren't served again.
""",
    'class Neo4jConnector:': """
### Step 5 — Neo4j connector & graph projection
The graph is **built on demand from the Delta gold tables**: each projector reads a gold table and
`MERGE`s the rows into Neo4j as nodes/relationships (idempotent — skips if already loaded). The GDS
section builds in-memory projections that algorithms (PageRank, Louvain, …) run against.
""",
    'ROUTER_SYSTEM = ': """
### Step 6 — Prompts & tools
The system prompts + tool schemas that steer each LLM. `ROUTER_SYSTEM` teaches Claude **when** to
choose SQL vs graph vs GDS; each agent prompt describes its schema and gives it one query tool.
""",
    'def _text(content):': """
### Step 7 — The agents
Each agent is a **tool-use loop**: Claude proposes a query → the notebook runs it (SQL or Cypher) →
feeds the rows back → Claude either runs another query or writes the final natural-language answer.
The graph/GDS agents first project the subgraph they need.
""",
    'def route_and_answer(': """
### Step 8 — The router
The orchestrator: check the cache → if a route is forced use it, otherwise **ask Claude to pick one
`route_to_*` tool** → dispatch to that agent → cache the result. The `[Route → …]` / `[Cypher] …`
prints are the live trace your audience watches.
""",
    'question       = dbutils.widgets.get("question")': """
### Step 9 — Ask a question  ▶️ (re-run this cell during the demo)
Reads the widgets, runs the router, and prints the chosen route, the answer, and how many queries ran.
""",
}

cells = re.split(r"\n# COMMAND ----------\n", nb)
out = []
for cell in cells:
    for sig, md in EXPLAINERS.items():
        if sig in cell:
            md_body = "# MAGIC %md\n" + "\n".join("# MAGIC " + ln for ln in md.strip().split("\n"))
            out.append(md_body)
            break
    out.append(cell)
nb = "\n# COMMAND ----------\n".join(out)

# ── 5. Storyline: stronger default question + curated, validated example list ──
nb = nb.replace('"Which suppliers have Critical risk scores?"',
                '"Which suppliers are at Critical risk? List them with risk score, tier and country."')
NEW_EXAMPLES = """# MAGIC ## Demo storyline — find the riskiest supplier, then trace the blast radius
# MAGIC Leave **Force Route = auto** and set the **Question** widget to each in turn:
# MAGIC
# MAGIC **1. SQL — rank the risk**
# MAGIC - `Which suppliers are at Critical risk? List them with risk score, tier and country.`
# MAGIC   → 16 suppliers, led by **Meridian Labs (SUP-00057)**, risk 59.
# MAGIC
# MAGIC **2. GRAPH — trace the cascade**
# MAGIC - `Supplier SUP-00057 (Meridian Labs) is our highest-risk supplier. If it fails, which parts does it supply and which downstream assemblies and facilities are impacted?`
# MAGIC   → 5 parts → 20+ downstream assemblies, Pittsburgh single point of failure.
# MAGIC
# MAGIC **3. VISUALIZE** — run the 📊 cell above, or:
# MAGIC ```python
# MAGIC visualize_subgraph(cypher="MATCH p=(s:Supplier {id:'SUP-00057'})-[:SUPPLIES]->(:Part) RETURN p")
# MAGIC ```
# MAGIC
# MAGIC **4. GDS — network-wide algorithm**
# MAGIC - `Which parts are the biggest structural bottlenecks in the BOM network? Use PageRank.`
# MAGIC
# MAGIC ---
# MAGIC **More validated questions**
# MAGIC - SQL: `Which active purchase orders are most overdue by exposure score?`
# MAGIC - GRAPH: `Which supplier supplies the most parts, and what facilities do they ship to?`
# MAGIC - GDS: `Detect supplier-part communities most exposed to risk using Louvain.`
"""
_cut = nb.index("# MAGIC ## Example questions to try")
nb = nb[:_cut] + NEW_EXAMPLES

assert nb.startswith("# Databricks notebook source")
assert "visualize_subgraph" in nb and "Step 9" in nb and "26bf512b" not in nb and "aging_days)" not in nb

dest = f"/Workspace/Users/{me}/supply-chain-demo/supply_chain_agent"
w.workspace.upload(dest, nb.encode("utf-8"), format=ImportFormat.SOURCE, language=Language.PYTHON, overwrite=True)
print("uploaded fully-commented notebook ->", dest)
print("OPEN:", w.config.host.rstrip("/") + "/#workspace" + dest)
