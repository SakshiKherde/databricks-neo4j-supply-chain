"""Patch the agent notebook with all fixes + an inline graph-viz cell, then upload."""
import os
from dotenv import load_dotenv
load_dotenv()
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.workspace import ImportFormat, Language

w = WorkspaceClient()
me = w.current_user.me().user_name

with open("agents/supply_chain_agent_notebook.py") as f:
    nb = f.read()

# ── prior fixes ───────────────────────────────────────────────────────────────
nb = nb.replace("neo4j+s://26bf512b.databases.neo4j.io", os.environ["NEO4J_URI"])
nb = nb.replace("AVG(aging_days) AS avg_delay_days", "AVG(days_overdue) AS avg_delay_days")
nb = nb.replace("status, aging_days, exposure_score",
                "status, age_days, days_overdue, aging_bucket, exposure_score")
old_pip = "%pip install anthropic>=0.49.0 neo4j>=5.18.0 --quiet"
new_pip = '%pip install --upgrade anthropic>=0.49.0 neo4j>=5.18.0 pyvis "typing_extensions>=4.12" --quiet'
nb = nb.replace(old_pip, new_pip)
nb = nb.replace(new_pip, new_pip + "\n\n# COMMAND ----------\n\ndbutils.library.restartPython()")

# ── inline graph-visualization cell (raw string keeps \n, \d literal) ──────────
VIZ_CELL = r'''
# COMMAND ----------
# MAGIC %md
# MAGIC ## Visualize the subgraph the agent reasoned over
# MAGIC Renders the entities in the answer above (and their neighbors) as an interactive Neo4j graph.

# COMMAND ----------
import re as _re
from neo4j import GraphDatabase as _GDB
from neo4j.graph import Node as _Node, Relationship as _Rel, Path as _Path
from pyvis.network import Network as _Network

_VIZ_COLOR = {"Supplier": "#FF6B6B", "Part": "#4ECDC4", "Facility": "#FFD93D", "Shipment": "#A78BFA"}

def visualize_subgraph(entity_ids=None, cypher=None, params=None, height="650px"):
    """Render a Neo4j subgraph inline. Pass entity_ids (neighborhood) or a custom cypher
    that returns paths/nodes/relationships, e.g.:
        visualize_subgraph(cypher="MATCH p=(s:Supplier)-[:SHIPS_TO]->(f) RETURN p LIMIT 60")"""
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
    displayHTML(net.generate_html(notebook=False))

# Auto-visualize whatever entities appear in the latest answer
_blob = json.dumps(inner, default=str)
_ids = sorted(set(_re.findall(r"(?:SUP|PRT|FAC|SHP)-\d+", _blob)))
print(f"Entities in answer: {_ids[:25]}")
visualize_subgraph(entity_ids=_ids[:30])
'''

anchor = "\n# COMMAND ----------\n# MAGIC %md\n# MAGIC ## Example questions to try"
assert anchor in nb, "anchor for viz insertion not found"
nb = nb.replace(anchor, VIZ_CELL + anchor)

assert "restartPython" in nb and "visualize_subgraph" in nb and "26bf512b" not in nb and "aging_days)" not in nb

dest = f"/Workspace/Users/{me}/supply-chain-demo/supply_chain_agent"
w.workspace.upload(dest, nb.encode("utf-8"), format=ImportFormat.SOURCE, language=Language.PYTHON, overwrite=True)
print("uploaded notebook with viz cell ->", dest)
