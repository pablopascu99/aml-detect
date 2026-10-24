// Consultas de validación del grafo AML (ejecutar con cypher-shell o Neo4j Browser)

// Plugins disponibles
RETURN apoc.version() AS apoc, gds.version() AS gds;

// Rango temporal cargado
MATCH (t:Transaction) RETURN min(t.timestamp) AS first, max(t.timestamp) AS last, count(*) AS n;

// Structuring: varias operaciones justo por debajo de 10.000 EUR el mismo día
MATCH (a:Account)-[:SENT]->(t:Transaction)
WHERE t.amount >= 8000 AND t.amount < 10000 AND t.type IN ['SEPA_CT', 'SEPA_INST', 'CASH_WITHDRAWAL']
WITH a, date(t.timestamp) AS d, count(t) AS n, sum(t.amount) AS total
WHERE n >= 2
RETURN a.iban AS account, d, n, round(total) AS total ORDER BY n DESC LIMIT 3;

// Layering: cadenas de 3 saltos entre clientes sobre la arista agregada
MATCH p = (a:Account)-[:TRANSFERRED_TO]->(b:Customer)-[:TRANSFERRED_TO]->(c:Customer)-[:TRANSFERRED_TO]->(d:Account)
WHERE a <> c AND b <> d AND a <> d
RETURN count(p) AS three_hop_chains;

// Integration: flujos hacia comercios de riesgo medio/alto por sector
MATCH (:Account)-[:SENT]->(t:Transaction)-[:TO]->(:Merchant)
WHERE t.merchant_risk_level IN ['high', 'medium']
RETURN t.merchant_category AS sector, count(*) AS n, round(sum(t.amount)) AS total ORDER BY total DESC;

// Riesgo geográfico: transferencias hacia terceros países de alto riesgo
MATCH (:Account)-[:SENT]->(t:Transaction)-[:TO]->(:Account)-[:LOCATED_IN]->(:City)-[:IN_COUNTRY]->(c:Country)
WHERE c.is_high_risk_third_country
RETURN c.code AS country, count(t) AS n, round(sum(t.amount)) AS total;
