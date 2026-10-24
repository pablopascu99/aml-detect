"""Esquema del grafo AML: constraints, índices y sentencias de carga (Cypher)."""

CONSTRAINTS = [
    "CREATE CONSTRAINT country_code IF NOT EXISTS FOR (c:Country) REQUIRE c.code IS UNIQUE",
    "CREATE CONSTRAINT city_key IF NOT EXISTS FOR (c:City) REQUIRE c.key IS UNIQUE",
    "CREATE CONSTRAINT account_iban IF NOT EXISTS FOR (a:Account) REQUIRE a.iban IS UNIQUE",
    "CREATE CONSTRAINT transaction_id IF NOT EXISTS FOR (t:Transaction) REQUIRE t.transaction_id IS UNIQUE",
]

INDEXES = [
    "CREATE INDEX account_id IF NOT EXISTS FOR (a:Account) ON (a.account_id)",
    "CREATE INDEX account_kind IF NOT EXISTS FOR (a:Account) ON (a.kind)",
    "CREATE INDEX tx_timestamp IF NOT EXISTS FOR (t:Transaction) ON (t.timestamp)",
    "CREATE INDEX tx_type IF NOT EXISTS FOR (t:Transaction) ON (t.type)",
    "CREATE INDEX tx_amount IF NOT EXISTS FOR (t:Transaction) ON (t.amount)",
    "CREATE INDEX tx_category IF NOT EXISTS FOR (t:Transaction) ON (t.category)",
]

# ---- Reference data (account directory) -------------------------------------------------------

MERGE_COUNTRIES = """
UNWIND $rows AS r
MERGE (c:Country {code: r.code})
SET c.is_eu = r.is_eu, c.is_high_risk_third_country = r.is_high_risk
"""

MERGE_CITIES = """
UNWIND $rows AS r
MATCH (country:Country {code: r.country})
MERGE (c:City {key: r.key})
SET c.name = r.name, c.region = r.region, c.country = r.country
MERGE (c)-[:IN_COUNTRY]->(country)
"""

MERGE_ACCOUNTS = """
UNWIND $rows AS r
MERGE (a:Account {iban: r.iban})
SET a.account_id = r.account_id, a.kind = r.kind, a.country = r.country,
    a.postcode = r.postcode, a.community = r.community
FOREACH (_ IN CASE WHEN r.kind = 'merchant' THEN [1] ELSE [] END | SET a:Merchant)
FOREACH (_ IN CASE WHEN r.kind = 'customer' THEN [1] ELSE [] END | SET a:Customer)
WITH a, r
MATCH (city:City {key: r.city_key})
MERGE (a)-[:LOCATED_IN]->(city)
"""

# ---- Transactions ------------------------------------------------------------------------------

MERGE_TRANSACTIONS = """
UNWIND $rows AS r
MERGE (orig:Account {iban: r.orig})
  ON CREATE SET orig.kind = 'unknown'
MERGE (dest:Account {iban: r.dest})
  ON CREATE SET dest.kind = 'unknown'
MERGE (t:Transaction {transaction_id: r.transaction_id})
SET t += r.props,
    t.timestamp = datetime(r.timestamp)
MERGE (orig)-[:SENT]->(t)
MERGE (t)-[:TO]->(dest)
"""

# Aggregated edge for fast path / cycle queries; fully recomputed so it stays consistent after reloads
REBUILD_TRANSFERRED_TO = """
MATCH (a:Account)-[:SENT]->(t:Transaction)-[:TO]->(b:Account)
WITH a, b, count(t) AS n, sum(t.amount) AS total, min(t.timestamp) AS first_at, max(t.timestamp) AS last_at,
     sum(CASE WHEN t.is_cross_border THEN 1 ELSE 0 END) AS cross_border
CALL {
  WITH a, b, n, total, first_at, last_at, cross_border
  MERGE (a)-[r:TRANSFERRED_TO]->(b)
  SET r.count = n, r.total_amount = total, r.first_at = first_at, r.last_at = last_at,
      r.cross_border_count = cross_border
} IN TRANSACTIONS OF 10000 ROWS
"""

DELETE_TRANSFERRED_TO = """
MATCH ()-[r:TRANSFERRED_TO]->()
CALL { WITH r DELETE r } IN TRANSACTIONS OF 50000 ROWS
"""

RESET_GRAPH = """
MATCH (n)
CALL { WITH n DETACH DELETE n } IN TRANSACTIONS OF 20000 ROWS
"""

# ---- Streaming upsert (graph-loader) -----------------------------------------------------------
# Idempotent under at-least-once delivery: TRANSFERRED_TO is only incremented when the Transaction
# node is created in this statement, so reprocessed events never inflate the aggregates.

UPSERT_EVENTS = """
UNWIND $rows AS r
MERGE (orig:Account {iban: r.orig})
  ON CREATE SET orig.kind = 'customer', orig.country = r.orig_country, orig.postcode = r.orig_postcode, orig:Customer
MERGE (dest:Account {iban: r.dest})
  ON CREATE SET dest.kind = r.dest_kind, dest.country = r.dest_country
FOREACH (_ IN CASE WHEN dest.kind = 'merchant' THEN [1] ELSE [] END | SET dest:Merchant)
FOREACH (_ IN CASE WHEN dest.kind = 'customer' THEN [1] ELSE [] END | SET dest:Customer)
FOREACH (_ IN CASE WHEN r.dest_country IS NOT NULL THEN [1] ELSE [] END |
  MERGE (dc:Country {code: r.dest_country})
    ON CREATE SET dc.is_eu = r.dest_is_eu, dc.is_high_risk_third_country = r.dest_is_high_risk)
WITH r, orig, dest
OPTIONAL MATCH (orig)-[:LOCATED_IN]->(known:City)
FOREACH (_ IN CASE WHEN known IS NULL AND r.orig_city_key IS NOT NULL THEN [1] ELSE [] END |
  MERGE (oc:Country {code: r.orig_country})
  MERGE (city:City {key: r.orig_city_key})
    ON CREATE SET city.name = r.orig_city, city.region = r.orig_region, city.country = r.orig_country
  MERGE (city)-[:IN_COUNTRY]->(oc)
  MERGE (orig)-[:LOCATED_IN]->(city))
WITH r, orig, dest
MERGE (t:Transaction {transaction_id: r.transaction_id})
  ON CREATE SET t._new = true
  ON MATCH SET t._new = false
SET t += r.props,
    t.timestamp = datetime(r.timestamp),
    t.source_timestamp = datetime(r.source_timestamp)
MERGE (orig)-[:SENT]->(t)
MERGE (t)-[:TO]->(dest)
WITH orig, dest, t, t._new AS is_new
REMOVE t._new
WITH orig, dest, t, is_new
WHERE is_new
MERGE (orig)-[agg:TRANSFERRED_TO]->(dest)
  ON CREATE SET agg.count = 0, agg.total_amount = 0.0, agg.cross_border_count = 0
SET agg.count = agg.count + 1,
    agg.total_amount = agg.total_amount + coalesce(t.amount, 0.0),
    agg.cross_border_count = agg.cross_border_count + CASE WHEN t.is_cross_border THEN 1 ELSE 0 END,
    agg.first_at = CASE WHEN agg.first_at IS NULL OR t.timestamp < agg.first_at THEN t.timestamp ELSE agg.first_at END,
    agg.last_at = CASE WHEN agg.last_at IS NULL OR t.timestamp > agg.last_at THEN t.timestamp ELSE agg.last_at END
RETURN count(t) AS created
"""

SUMMARY_NODES = "MATCH (n) UNWIND labels(n) AS label RETURN label, count(*) AS count ORDER BY label"
SUMMARY_RELS = "MATCH ()-[r]->() RETURN type(r) AS type, count(*) AS count ORDER BY type"
