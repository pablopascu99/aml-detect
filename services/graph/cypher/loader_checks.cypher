// Comprobaciones del graph-loader (streaming)

// Recuentos
MATCH (n) UNWIND labels(n) AS label RETURN label, count(*) AS n ORDER BY label;
MATCH ()-[r]->() RETURN type(r) AS type, count(*) AS n ORDER BY type;

// Eje temporal: timestamp rebasado (reloj del stream) frente al original del dataset
MATCH (t:Transaction)
RETURN min(t.timestamp) AS stream_first, max(t.timestamp) AS stream_last,
       min(t.source_timestamp) AS source_first, max(t.source_timestamp) AS source_last;

// Idempotencia: los agregados incrementales deben coincidir con el recálculo desde SENT/TO
MATCH (a:Account)-[:SENT]->(t:Transaction)-[:TO]->(b:Account)
WITH a, b, count(t) AS n, sum(t.amount) AS total
MATCH (a)-[agg:TRANSFERRED_TO]->(b)
WITH count(*) AS edges,
     sum(CASE WHEN agg.count = n THEN 1 ELSE 0 END) AS count_ok,
     sum(CASE WHEN abs(agg.total_amount - total) < 0.01 THEN 1 ELSE 0 END) AS total_ok
RETURN edges, count_ok, total_ok;

// Sin marcas temporales de trabajo residuales
MATCH (t:Transaction) WHERE t._new IS NOT NULL RETURN count(t) AS leftover_flags;
