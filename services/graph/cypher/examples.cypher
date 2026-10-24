// Patrones de ejemplo para el detector (ver README §4). Ejecutar sobre un recorte cargado.

// Layering: cadena a->b->c en ventana de 72 h con importes decrecientes
MATCH (a:Account)-[:SENT]->(t1:Transaction)-[:TO]->(b:Customer)-[:SENT]->(t2:Transaction)-[:TO]->(c:Customer)
WHERE t2.timestamp > t1.timestamp AND t2.timestamp < t1.timestamp + duration('PT72H')
  AND t2.amount <= t1.amount AND t2.amount >= t1.amount * 0.5
RETURN a.iban AS a, b.iban AS b, c.iban AS c, round(t1.amount) AS amount1, round(t2.amount) AS amount2 LIMIT 3;

// Structuring: suma por cuenta en ventanas de 24 h de operaciones bajo el umbral de 10.000 EUR
MATCH (a:Account)-[:SENT]->(t:Transaction)
WHERE t.amount < 10000 AND t.amount >= 2000 AND t.type IN ['CASH_WITHDRAWAL', 'SEPA_CT', 'SEPA_INST']
WITH a, t ORDER BY t.timestamp
WITH a, collect(t) AS txs
UNWIND range(0, size(txs) - 1) AS i
WITH a, txs[i] AS head, [x IN txs WHERE x.timestamp >= txs[i].timestamp AND x.timestamp < txs[i].timestamp + duration('P1D')] AS win
WHERE size(win) >= 3 AND reduce(s = 0.0, x IN win | s + x.amount) >= 10000
RETURN a.iban AS iban, head.timestamp AS t0, size(win) AS ops, round(reduce(s = 0.0, x IN win | s + x.amount)) AS total LIMIT 3;

// Integration: fan-in hacia un comercio de alto riesgo desde varias cuentas distintas
MATCH (src:Account)-[r:TRANSFERRED_TO]->(m:Merchant)<-[:TO]-(t:Transaction)
WHERE t.merchant_risk_level = 'high'
WITH m, count(DISTINCT src) AS sources, sum(r.total_amount) AS inflow
WHERE sources >= 3
RETURN m.iban AS merchant, m.country AS country, sources, round(inflow) AS inflow ORDER BY inflow DESC LIMIT 3;

// GDS: proyección del grafo de transferencias y PageRank ponderado por importe
CALL gds.graph.project('transfers', 'Account', {TRANSFERRED_TO: {properties: 'total_amount'}})
YIELD nodeCount, relationshipCount RETURN nodeCount, relationshipCount;
CALL gds.pageRank.stream('transfers', {relationshipWeightProperty: 'total_amount'})
YIELD nodeId, score RETURN gds.util.asNode(nodeId).iban AS iban, round(score, 3) AS score ORDER BY score DESC LIMIT 3;
CALL gds.graph.drop('transfers') YIELD graphName RETURN graphName;
