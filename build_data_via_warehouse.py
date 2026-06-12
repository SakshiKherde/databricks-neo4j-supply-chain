"""
Build the supply-chain medallion data WITHOUT Databricks Connect / DLT.

Why: Databricks Connect has no Python 3.14 wheels, and the Lakeflow pipeline
needs a DLT deploy. But the data is tiny (~22k rows) and the gold layer is plain
SQL, so we:
  1. Generate the 6 raw datasets locally in pure Python (faithful port of
     data_gen/generate_supply_chain_data.py — same distributions/relationships).
  2. Load them into silver_* Delta tables on the SQL warehouse via batched INSERTs.
  3. Run the repo's own gold SQL (transformations/gold_*.sql), rewriting the
     CREATE OR REFRESH MATERIALIZED VIEW header to CREATE OR REPLACE TABLE.

Result: supplychain.supply_chain_medallion.{silver_*, gold_*} — exactly what the
CLI's SQL agent and Neo4j connector read.
"""
import os
import random
import time
from datetime import date, timedelta

from dotenv import load_dotenv
load_dotenv()

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

CATALOG = "supplychain"
SCHEMA = "supply_chain_medallion"
TX_DIR = os.path.join(os.path.dirname(__file__),
                      "src", "supply_chain_pipeline", "transformations")

random.seed(42)

# ── Warehouse plumbing ────────────────────────────────────────────────────────
w = WorkspaceClient()
_whs = list(w.warehouses.list())
WID = ([x for x in _whs if x.state and x.state.value in ("RUNNING", "STARTING")] or _whs)[0].id


def run(sql: str, label: str = ""):
    s = w.statement_execution.execute_statement(
        warehouse_id=WID, catalog=CATALOG, schema=SCHEMA, statement=sql, wait_timeout="50s")
    while s.status.state in (StatementState.PENDING, StatementState.RUNNING):
        time.sleep(0.5)
        s = w.statement_execution.get_statement(s.statement_id)
    if s.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"[{label}] FAILED: {s.status.error}\nSQL: {sql[:400]}")
    return s.result.data_array if (s.result and s.result.data_array) else []


# ── SQL literal helpers ───────────────────────────────────────────────────────
def S(v):  return "NULL" if v is None else "'" + str(v).replace("'", "''") + "'"
def D(v):  return "NULL" if v is None else f"DATE '{v.isoformat()}'"
def N(v):  return "NULL" if v is None else str(v)
def B(v):  return "TRUE" if v else "FALSE"


def insert_batches(table, cols, rows, fmt):
    """rows: list of dicts; fmt: fn(row)->list[str literal]. Batches of 400."""
    collist = ", ".join(cols + ["_ingested_at"])
    B_SZ = 400
    for i in range(0, len(rows), B_SZ):
        chunk = rows[i:i + B_SZ]
        vals = ",\n".join("(" + ", ".join(fmt(r)) + ", current_timestamp())" for r in chunk)
        run(f"INSERT INTO {table} ({collist}) VALUES {vals}", f"insert {table} [{i}]")
    print(f"    inserted {len(rows):,} rows into {table}")


# ══════════════════════════════════════════════════════════════════════════════
# 1. GENERATE DATA  (pure-Python port)
# ══════════════════════════════════════════════════════════════════════════════
END_DATE = date(2026, 4, 15)
START_DATE = END_DATE - timedelta(days=548)
DATE_RANGE = (END_DATE - START_DATE).days
TODAY = date(2026, 6, 9)

CITY_BY_COUNTRY = {
    "United States": ["Detroit", "Chicago", "Houston", "Los Angeles", "Charlotte",
                      "Nashville", "Columbus", "Indianapolis", "Cleveland", "Phoenix"],
    "Germany": ["Munich", "Stuttgart", "Hamburg", "Frankfurt", "Dusseldorf"],
    "Japan": ["Tokyo", "Osaka", "Nagoya", "Yokohama", "Kyoto"],
    "China": ["Shanghai", "Shenzhen", "Guangzhou", "Beijing", "Chengdu"],
    "South Korea": ["Seoul", "Busan", "Incheon", "Daegu"],
    "Mexico": ["Monterrey", "Guadalajara", "Tijuana", "Saltillo"],
    "Canada": ["Toronto", "Montreal", "Vancouver", "Windsor"],
    "India": ["Mumbai", "Chennai", "Pune", "Bangalore"],
    "Brazil": ["Sao Paulo", "Belo Horizonte", "Curitiba", "Campinas"],
    "United Kingdom": ["Birmingham", "Manchester", "Coventry", "Sheffield"],
    "France": ["Paris", "Lyon", "Toulouse", "Nantes"],
    "Italy": ["Turin", "Milan", "Genoa", "Bologna"],
}
COUNTRY_THRESHOLDS = [
    ("United States", 0.35), ("Germany", 0.50), ("Japan", 0.62), ("China", 0.72),
    ("South Korea", 0.78), ("Mexico", 0.84), ("Canada", 0.88), ("India", 0.91),
    ("Brazil", 0.94), ("United Kingdom", 0.96), ("France", 0.98), ("Italy", 1.00),
]
CERTS = {
    "Tier-1": ["ISO-9001, AS9100", "ISO-9001, IATF-16949, AS9100", "ISO-9001, ISO-14001, IATF-16949"],
    "Tier-2": ["ISO-9001", "ISO-9001, IATF-16949", "ISO-9001, ISO-14001"],
    "Tier-3": ["ISO-9001", "None", "ISO-9001"],
}
COMPANY_STEMS = ["Apex", "Vertex", "Summit", "Pioneer", "Atlas", "Nova", "Pinnacle", "Keystone",
                 "Meridian", "Vanguard", "Titan", "Quantum", "Precision", "Dynamic", "Allied",
                 "Global", "Continental", "Premier", "Unified", "Sterling", "Cardinal", "Granite"]
COMPANY_SUFFIX = ["Industries", "Components", "Systems", "Works", "Group", "Corp", "Partners", "Labs"]
FIRST = ["James", "Mary", "John", "Patricia", "Robert", "Jennifer", "Michael", "Linda", "David",
         "Elizabeth", "Wei", "Yuki", "Hans", "Sofia", "Raj", "Chen", "Maria", "Ahmed", "Anna", "Carlos"]
LAST = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis", "Tanaka",
        "Mueller", "Rossi", "Kim", "Singh", "Wang", "Silva", "Dubois", "Novak", "Costa", "Park", "Lee"]


def country_from(r):
    for val, thr in COUNTRY_THRESHOLDS:
        if r < thr:
            return val
    return COUNTRY_THRESHOLDS[-1][0]


print("Generating suppliers...")
# A cohort of deliberately high-risk suppliers so the data has a realistic
# Critical-risk tail (low reliability + concentrated late/cancelled orders).
PROBLEM_IDX = set(random.sample(range(200), 18))
PROBLEM_SUPPLIER_IDS = {f"SUP-{i:05d}" for i in PROBLEM_IDX}
suppliers = []
for i in range(200):
    rt = random.random()
    tier = "Tier-1" if rt < 0.15 else ("Tier-2" if rt < 0.55 else "Tier-3")
    country = country_from(random.random())
    if tier == "Tier-1":
        rel = random.betavariate(9, 1.5)
    elif tier == "Tier-2":
        rel = random.betavariate(5, 2)
    else:
        rel = random.betavariate(3, 2)
    rel = min(1.0, max(0.50, round(rel, 3)))
    if i in PROBLEM_IDX:
        rel = round(random.uniform(0.50, 0.60), 3)  # problem cohort: poor reliability
    mu = {"Tier-1": 20.0, "Tier-2": 17.5, "Tier-3": 15.5}[tier]
    rp = random.random()
    pay = 15 if rp < 0.10 else (30 if rp < 0.40 else (45 if rp < 0.70 else (60 if rp < 0.90 else 90)))
    suppliers.append({
        "supplier_id": f"SUP-{i:05d}",
        "supplier_name": f"{random.choice(COMPANY_STEMS)} {random.choice(COMPANY_SUFFIX)} Manufacturing",
        "country": country,
        "city": random.choice(CITY_BY_COUNTRY[country]),
        "tier": tier,
        "reliability_score": rel,
        "contact_email": f"procurement{i}@supplier{i}.example.com",
        "established_year": 1970 + random.randint(0, 44),
        "annual_revenue_usd": round(random.lognormvariate(mu, 0.8), 2),
        "certifications": random.choice(CERTS[tier]),
        "payment_terms_days": pay,
    })

print("Generating parts...")
PART_BASES = {
    "Raw Material": ["Steel Sheet", "Aluminum Ingot", "Copper Wire", "Rubber Compound", "Plastic Pellet",
                     "Carbon Fiber Roll", "Titanium Rod", "Glass Fiber Mat", "Epoxy Resin", "Zinc Alloy Bar",
                     "Magnesium Sheet", "Nickel Alloy", "ABS Resin", "Nylon Granule"],
    "Sub-Assembly": ["Brake Assembly", "Engine Mount", "Transmission Unit", "Cooling Module",
                     "Fuel Injector Assembly", "Suspension Kit", "Steering Column", "Exhaust Manifold",
                     "Turbocharger Unit", "Differential Assembly", "Hydraulic Actuator", "Gear Box Sub-Assy",
                     "Power Steering Pump", "Drive Shaft Assembly", "Clutch Assembly"],
    "Component": ["Bearing Set", "Fastener Pack", "Gasket Kit", "Oil Seal Ring", "Air Filter Element",
                  "Pressure Sensor", "Control Valve Body", "Solenoid Actuator", "Mounting Bracket",
                  "Hex Bolt Set", "O-Ring Kit", "Spring Assembly", "Heat Shield", "Wire Harness Clip"],
}
parts = []
for i in range(500):
    rc = random.random()
    cat = "Raw Material" if rc < 0.30 else ("Sub-Assembly" if rc < 0.70 else "Component")
    rs = random.random()
    if cat == "Raw Material":
        sub = "Metal" if rs < 0.40 else ("Polymer" if rs < 0.70 else "Composite")
        uomr = random.random()
        uom = "KG" if uomr < 0.40 else ("LB" if uomr < 0.70 else "M")
        cost = round(random.lognormvariate(2.5, 0.8), 2)
        lead = int(random.random() * 14 + 1)
        moq = int(random.random() * 900 + 100)
    elif cat == "Sub-Assembly":
        sub = "Powertrain" if rs < 0.50 else ("Chassis" if rs < 0.75 else "Electronics")
        uom = "EA"
        cost = round(random.lognormvariate(5.5, 0.8), 2)
        lead = int(random.random() * 60 + 14)
        moq = int(random.random() * 9 + 1)
    else:
        sub = "Mechanical" if rs < 0.40 else ("Electrical" if rs < 0.70 else "Structural")
        uom = "EA"
        cost = round(random.lognormvariate(3.5, 0.8), 2)
        lead = int(random.random() * 30 + 3)
        moq = int(random.random() * 49 + 1)
    parts.append({
        "part_id": f"PRT-{i:05d}",
        "part_name": f"{random.choice(PART_BASES[cat])} #{i + 1:03d}",
        "category": cat,
        "subcategory": sub,
        "unit_cost_usd": max(0.01, cost),
        "unit_of_measure": uom,
        "lead_time_days": max(1, lead),
        "min_order_qty": max(1, moq),
        "weight_kg": round(random.random() * 99.9 + 0.1, 2),
        "is_critical": random.random() < 0.20,
    })

print("Generating facilities...")
REGION_THRESHOLDS = [("Midwest", 0.125), ("South", 0.25), ("Southwest", 0.375), ("West", 0.50),
                     ("Northeast", 0.625), ("Southeast", 0.75), ("Mountain", 0.875), ("Plains", 1.00)]
FAC_CITY = {
    "Midwest": ["Detroit", "Chicago", "Columbus", "Indianapolis", "Cleveland"],
    "South": ["Houston", "Charlotte", "Nashville", "Atlanta", "Memphis"],
    "Southwest": ["Phoenix", "Dallas", "San Antonio", "Denver", "Albuquerque"],
    "West": ["Los Angeles", "Seattle", "San Jose", "Portland", "Sacramento"],
    "Northeast": ["Boston", "Philadelphia", "Pittsburgh", "Buffalo", "Baltimore"],
    "Southeast": ["Miami", "Tampa", "Raleigh", "Jacksonville", "Richmond"],
    "Mountain": ["Salt Lake City", "Boise", "Tucson", "Spokane", "Helena"],
    "Plains": ["Kansas City", "Omaha", "Wichita", "Sioux Falls", "Fargo"],
}
def region_from(r):
    for val, thr in REGION_THRESHOLDS:
        if r < thr:
            return val
    return REGION_THRESHOLDS[-1][0]
facilities = []
for i in range(50):
    rf = random.random()
    ftype = "Manufacturing" if rf < 0.40 else ("Assembly" if rf < 0.70 else "Warehouse")
    region = region_from(random.random())
    city = random.choice(FAC_CITY[region])
    if ftype == "Warehouse":
        cap = int(random.random() * 45000 + 5000)
    elif ftype == "Manufacturing":
        cap = int(random.random() * 15000 + 2000)
    else:
        cap = int(random.random() * 8000 + 1000)
    facilities.append({
        "facility_id": f"FAC-{i:05d}",
        "facility_name": f"{city} {ftype} Facility",
        "facility_type": ftype,
        "region": region,
        "city": city,
        "state": "US",
        "country": "United States",
        "capacity_units": cap,
        "current_utilization_pct": round(random.random() * 45 + 50, 1),
        "manager_name": f"{random.choice(FIRST)} {random.choice(LAST)}",
        "opened_year": 1980 + random.randint(0, 39),
    })

print("Generating BOM...")
asm = sorted([p["part_id"] for p in parts if p["category"] in ("Sub-Assembly", "Component")])
allp = sorted([p["part_id"] for p in parts])
n_asm, n_all = len(asm), len(allp)
bom = []
seen = set()
idd = 0
while len(bom) < 2000 and idd < int(2000 * 1.15) + 5000:
    parent = asm[idd % n_asm]
    child = allp[(idd * 37 + 11) % n_all]
    idd += 1
    if parent == child:
        continue
    bom.append({
        "parent_part_id": parent,
        "child_part_id": child,
        "quantity": float(round(random.random() * 19 + 1)),
        "unit_of_measure": "EA",
        "effective_date": TODAY - timedelta(days=random.randint(0, 729)),
        "is_active": random.random() > 0.05,
    })
for n, b in enumerate(sorted(bom, key=lambda x: (x["parent_part_id"], x["child_part_id"])), start=1):
    b["bom_id"] = f"BOM-{n:05d}"

print("Generating purchase orders...")
sup_sorted = sorted(suppliers, key=lambda x: x["supplier_id"])
parts_sorted = sorted(parts, key=lambda x: x["part_id"])
fac_sorted = sorted(facilities, key=lambda x: x["facility_id"])
n_sup, n_prt, n_fac = len(sup_sorted), len(parts_sorted), len(fac_sorted)
pos = []
for i in range(8000):
    sup = sup_sorted[i % n_sup]
    prt = parts_sorted[(i * 31 + 7) % n_prt]
    fac = fac_sorted[(i * 11 + 3) % n_fac]
    rs = random.random()
    if sup["supplier_id"] in PROBLEM_SUPPLIER_IDS:
        # Problem suppliers: ~55% of POs end up Delayed/Cancelled
        status = ("Open" if rs < 0.10 else "In-Transit" if rs < 0.22 else
                  "Received" if rs < 0.45 else "Delayed" if rs < 0.80 else "Cancelled")
    else:
        status = ("Open" if rs < 0.20 else "In-Transit" if rs < 0.50 else
                  "Received" if rs < 0.85 else "Delayed" if rs < 0.92 else "Cancelled")
    rpr = random.random()
    priority = ("Critical" if rpr < 0.10 else "High" if rpr < 0.30 else
                "Medium" if rpr < 0.70 else "Low")
    cost = float(prt["unit_cost_usd"])
    rq = random.random()
    if cost < 50:
        qty = int(rq * 490 + 10)
        lead = int(random.random() * 14 + 3)
    elif cost < 500:
        qty = int(rq * 90 + 10)
        lead = int(random.random() * 60 + 7)
    else:
        qty = int(rq * 18 + 2)
        lead = int(random.random() * 60 + 7)
    qty = max(1, qty)
    unit_price = round(cost * (1.0 + random.random() * 0.20), 2)
    order_date = START_DATE + timedelta(days=int(random.random() * DATE_RANGE))
    expected = order_date + timedelta(days=lead)
    actual = (expected + timedelta(days=int(random.random() * 10 - 2))) if status == "Received" else None
    pos.append({
        "po_id": f"PO-{i:07d}",
        "facility_id": fac["facility_id"],
        "supplier_id": sup["supplier_id"],
        "part_id": prt["part_id"],
        "quantity": qty,
        "unit_price_usd": unit_price,
        "total_value_usd": round(qty * unit_price, 2),
        "order_date": order_date,
        "expected_delivery_date": expected,
        "actual_delivery_date": actual,
        "status": status,
        "priority": priority,
    })

print("Generating shipments...")
CARRIERS = [("FastFreight LLC", 0.30), ("GlobalShip Express", 0.30), ("PacificCargo Co", 0.20),
            ("AtlasLogistics", 0.12), ("SwiftTransit", 0.08)]
def pick_carrier():
    r = random.random()
    cum = 0.0
    for name, p in CARRIERS:
        cum += p
        if r < cum:
            return name
    return CARRIERS[-1][0]
shipments = []
for po in pos:
    if po["status"] not in ("In-Transit", "Received", "Delayed"):
        continue
    n_ship = 2 if random.random() < 0.25 else 1
    for _ in range(n_ship):
        if n_ship == 2:
            qsh = max(1, int(po["quantity"] * (random.random() * 0.40 + 0.30)))
        else:
            qsh = po["quantity"]
        ship_date = po["order_date"] + timedelta(days=int(random.random() * 5 + 1))
        transit = (po["expected_delivery_date"] - po["order_date"]).days
        exp_arr = ship_date + timedelta(days=transit)
        rss = random.random()
        _problem = po["supplier_id"] in PROBLEM_SUPPLIER_IDS
        if _problem and rss < 0.15:
            status = "Lost"
        elif _problem and rss < 0.55:
            status = "Delayed"
        elif rss < 0.04:
            status = "Lost"
        elif rss < 0.10:
            status = "Delayed"
        elif exp_arr <= TODAY:
            status = "Delivered"
        else:
            status = "In-Transit"
        delay = int(random.random() * 30 + 1) if status == "Delayed" else 0
        actual_arr = (exp_arr + timedelta(days=delay)) if status == "Delivered" else None
        shipments.append({
            "po_id": po["po_id"], "supplier_id": po["supplier_id"],
            "facility_id": po["facility_id"], "part_id": po["part_id"],
            "quantity_shipped": qsh, "ship_date": ship_date,
            "expected_arrival_date": exp_arr, "actual_arrival_date": actual_arr,
            "carrier": pick_carrier(),
            "tracking_number": f"TRK{random.randint(1_000_000_000, 9_999_999_999)}",
            "status": status, "delay_days": delay,
            "freight_cost_usd": round(random.lognormvariate(4.5, 0.8), 2),
        })
for n, sh in enumerate(sorted(shipments, key=lambda x: x["po_id"]), start=1):
    sh["shipment_id"] = f"SHP-{n:08d}"

print(f"\nGenerated: {len(suppliers)} suppliers, {len(parts)} parts, {len(facilities)} facilities, "
      f"{len(bom)} bom, {len(pos)} POs, {len(shipments)} shipments\n")


# ══════════════════════════════════════════════════════════════════════════════
# 2. CREATE SILVER TABLES + LOAD
# ══════════════════════════════════════════════════════════════════════════════
print("Creating + loading silver tables...")

run("DROP TABLE IF EXISTS silver_suppliers")
run("""CREATE TABLE silver_suppliers (
  supplier_id STRING, supplier_name STRING, country STRING, city STRING, tier STRING,
  reliability_score DECIMAL(4,3), contact_email STRING, established_year INT,
  annual_revenue_usd DECIMAL(18,2), certifications STRING, payment_terms_days INT,
  _ingested_at TIMESTAMP)""")
insert_batches("silver_suppliers",
    ["supplier_id", "supplier_name", "country", "city", "tier", "reliability_score",
     "contact_email", "established_year", "annual_revenue_usd", "certifications", "payment_terms_days"],
    suppliers,
    lambda r: [S(r["supplier_id"]), S(r["supplier_name"]), S(r["country"]), S(r["city"]), S(r["tier"]),
               N(r["reliability_score"]), S(r["contact_email"]), N(r["established_year"]),
               N(r["annual_revenue_usd"]), S(r["certifications"]), N(r["payment_terms_days"])])

run("DROP TABLE IF EXISTS silver_parts")
run("""CREATE TABLE silver_parts (
  part_id STRING, part_name STRING, category STRING, subcategory STRING,
  unit_cost_usd DECIMAL(12,2), unit_of_measure STRING, lead_time_days INT,
  min_order_qty INT, weight_kg DECIMAL(8,2), is_critical BOOLEAN, _ingested_at TIMESTAMP)""")
insert_batches("silver_parts",
    ["part_id", "part_name", "category", "subcategory", "unit_cost_usd", "unit_of_measure",
     "lead_time_days", "min_order_qty", "weight_kg", "is_critical"],
    parts,
    lambda r: [S(r["part_id"]), S(r["part_name"]), S(r["category"]), S(r["subcategory"]),
               N(r["unit_cost_usd"]), S(r["unit_of_measure"]), N(r["lead_time_days"]),
               N(r["min_order_qty"]), N(r["weight_kg"]), B(r["is_critical"])])

run("DROP TABLE IF EXISTS silver_facilities")
run("""CREATE TABLE silver_facilities (
  facility_id STRING, facility_name STRING, facility_type STRING, region STRING, city STRING,
  state STRING, country STRING, capacity_units INT, current_utilization_pct DECIMAL(5,1),
  manager_name STRING, opened_year INT, _ingested_at TIMESTAMP)""")
insert_batches("silver_facilities",
    ["facility_id", "facility_name", "facility_type", "region", "city", "state", "country",
     "capacity_units", "current_utilization_pct", "manager_name", "opened_year"],
    facilities,
    lambda r: [S(r["facility_id"]), S(r["facility_name"]), S(r["facility_type"]), S(r["region"]),
               S(r["city"]), S(r["state"]), S(r["country"]), N(r["capacity_units"]),
               N(r["current_utilization_pct"]), S(r["manager_name"]), N(r["opened_year"])])

run("DROP TABLE IF EXISTS silver_bom")
run("""CREATE TABLE silver_bom (
  bom_id STRING, parent_part_id STRING, child_part_id STRING, quantity DECIMAL(10,3),
  unit_of_measure STRING, effective_date DATE, is_active BOOLEAN, _ingested_at TIMESTAMP)""")
insert_batches("silver_bom",
    ["bom_id", "parent_part_id", "child_part_id", "quantity", "unit_of_measure",
     "effective_date", "is_active"],
    bom,
    lambda r: [S(r["bom_id"]), S(r["parent_part_id"]), S(r["child_part_id"]), N(r["quantity"]),
               S(r["unit_of_measure"]), D(r["effective_date"]), B(r["is_active"])])

run("DROP TABLE IF EXISTS silver_purchase_orders")
run("""CREATE TABLE silver_purchase_orders (
  po_id STRING, facility_id STRING, supplier_id STRING, part_id STRING, quantity INT,
  unit_price_usd DECIMAL(12,2), total_value_usd DECIMAL(18,2), order_date DATE,
  expected_delivery_date DATE, actual_delivery_date DATE, status STRING, priority STRING,
  _ingested_at TIMESTAMP)""")
insert_batches("silver_purchase_orders",
    ["po_id", "facility_id", "supplier_id", "part_id", "quantity", "unit_price_usd",
     "total_value_usd", "order_date", "expected_delivery_date", "actual_delivery_date",
     "status", "priority"],
    pos,
    lambda r: [S(r["po_id"]), S(r["facility_id"]), S(r["supplier_id"]), S(r["part_id"]),
               N(r["quantity"]), N(r["unit_price_usd"]), N(r["total_value_usd"]),
               D(r["order_date"]), D(r["expected_delivery_date"]), D(r["actual_delivery_date"]),
               S(r["status"]), S(r["priority"])])

run("DROP TABLE IF EXISTS silver_shipments")
run("""CREATE TABLE silver_shipments (
  shipment_id STRING, po_id STRING, supplier_id STRING, facility_id STRING, part_id STRING,
  quantity_shipped INT, ship_date DATE, expected_arrival_date DATE, actual_arrival_date DATE,
  carrier STRING, tracking_number STRING, status STRING, delay_days INT,
  freight_cost_usd DECIMAL(10,2), _ingested_at TIMESTAMP)""")
insert_batches("silver_shipments",
    ["shipment_id", "po_id", "supplier_id", "facility_id", "part_id", "quantity_shipped",
     "ship_date", "expected_arrival_date", "actual_arrival_date", "carrier", "tracking_number",
     "status", "delay_days", "freight_cost_usd"],
    shipments,
    lambda r: [S(r["shipment_id"]), S(r["po_id"]), S(r["supplier_id"]), S(r["facility_id"]),
               S(r["part_id"]), N(r["quantity_shipped"]), D(r["ship_date"]), D(r["expected_arrival_date"]),
               D(r["actual_arrival_date"]), S(r["carrier"]), S(r["tracking_number"]), S(r["status"]),
               N(r["delay_days"]), N(r["freight_cost_usd"])])


# ══════════════════════════════════════════════════════════════════════════════
# 3. BUILD GOLD TABLES from the repo's own SQL
# ══════════════════════════════════════════════════════════════════════════════
print("\nBuilding gold tables from repo SQL...")
GOLD = ["gold_supplier_risk", "gold_part_availability", "gold_active_purchase_orders",
        "gold_shipment_pipeline", "gold_bom_explosion"]
for name in GOLD:
    with open(os.path.join(TX_DIR, name + ".sql")) as f:
        content = f.read()
    lines = content.splitlines()
    body_start = next(i for i, l in enumerate(lines) if l.strip() == "AS")
    body = "\n".join(lines[body_start + 1:]).rstrip().rstrip(";")
    run(f"DROP TABLE IF EXISTS {name}")
    run(f"CREATE TABLE {name} AS\n{body}", name)
    cnt = run(f"SELECT count(*) FROM {name}")[0][0]
    print(f"    {name}: {cnt} rows")

print("\n── Final verification ──────────────────────────────────────")
for t in ["silver_suppliers", "silver_parts", "silver_facilities", "silver_bom",
          "silver_purchase_orders", "silver_shipments"] + GOLD:
    cnt = run(f"SELECT count(*) FROM {t}")[0][0]
    print(f"  {t:32s} {cnt:>8} rows")
print("\nDONE. Gold tables ready for the CLI.")
