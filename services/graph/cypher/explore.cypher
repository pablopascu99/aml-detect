// Consultas para VISUALIZAR el grafo en Neo4j Browser (http://localhost:7474).
// Devuelven nodos y relaciones (no tablas) para que Browser los pinte. Ajusta los LIMIT a tu máquina:
// Browser renderiza bien hasta ~1.000 nodos (ajustable en :config initialNodeDisplay).

// 1. Arquitectura del grafo: metamodelo con todas las etiquetas y tipos de relación (sin datos)
CALL db.schema.visualization();

// 2. Esquema en forma de tabla: constraints e índices
SHOW CONSTRAINTS;
SHOW INDEXES;

// 3. Muestra de N nodos de cualquier tipo con sus relaciones
MATCH (n) WITH n LIMIT 100
OPTIONAL MATCH (n)-[r]-(m)
RETURN n, r, m;

// 4. Jerarquía geográfica completa: países y ciudades (89 nodos, siempre ligero)
MATCH p = (:City)-[:IN_COUNTRY]->(:Country) RETURN p;

// 5. Un camino completo de la solución: país <- ciudad <- cuenta -> transacción -> cuenta -> ciudad -> país
MATCH p = (:Country)<-[:IN_COUNTRY]-(:City)<-[:LOCATED_IN]-(:Account)-[:SENT]->(:Transaction)-[:TO]->(:Account)-[:LOCATED_IN]->(:City)-[:IN_COUNTRY]->(:Country)
RETURN p LIMIT 25;

// 6. Vecindario de una cuenta concreta: todo lo que envía y recibe, con geografía (sustituye el IBAN)
MATCH (a:Account) WITH a ORDER BY a.iban LIMIT 1          // o: MATCH (a:Account {iban: 'ES...'})
OPTIONAL MATCH p1 = (a)-[:SENT]->(:Transaction)-[:TO]->(:Account)
OPTIONAL MATCH p2 = (:Account)-[:SENT]->(:Transaction)-[:TO]->(a)
OPTIONAL MATCH p3 = (a)-[:LOCATED_IN]->(:City)-[:IN_COUNTRY]->(:Country)
RETURN a, p1, p2, p3 LIMIT 200;

// 7. Red de transferencias agregada (solo cuentas y TRANSFERRED_TO): la vista que usará el detector de layering
MATCH p = (a:Account)-[r:TRANSFERRED_TO]->(b:Account)
WHERE r.count >= 3
RETURN p LIMIT 300;

// 8. Las cuentas más conectadas y su red a 2 saltos
MATCH (a:Account)-[r:TRANSFERRED_TO]-()
WITH a, count(r) AS degree ORDER BY degree DESC LIMIT 3
MATCH p = (a)-[:TRANSFERRED_TO*1..2]-(:Account)
RETURN p LIMIT 400;

// 9. Flujos transfronterizos hacia terceros países de alto riesgo
MATCH p = (:Account)-[:SENT]->(t:Transaction)-[:TO]->(:Account)-[:LOCATED_IN]->(:City)-[:IN_COUNTRY]->(c:Country)
WHERE c.is_high_risk_third_country
RETURN p LIMIT 100;

// 10. Comercios de alto riesgo y quién les paga
MATCH p = (:Account)-[:TRANSFERRED_TO]->(m:Merchant)<-[:TO]-(t:Transaction)
WHERE t.merchant_risk_level = 'high'
RETURN p LIMIT 150;

// 11. Lo último que ha entrado por el stream (últimos 5 minutos)
MATCH p = (:Account)-[:SENT]->(t:Transaction)-[:TO]->(:Account)
WHERE t.timestamp > datetime() - duration('PT5M')
RETURN p ORDER BY t.timestamp DESC LIMIT 100;

// ---------------------------------------------------------------- Investigación (alert-engine)

// 12. Un caso escalado completo: alertas, transacciones de disparo y cuenta investigada
MATCH (c:Case {status: 'escalated'})
WITH c ORDER BY c.risk_score DESC, c.alert_count DESC LIMIT 1
MATCH p = (c)-[:INCLUDES]->(:Alert)-[:TRIGGERED_BY]->(:Transaction)-[:TO]->(:Account)
OPTIONAL MATCH q = (c)-[:CONCERNS]->(:Account)
RETURN p, q;

// 13. Casos activos conectados por transferencias directas entre sus cuentas
//     (candidatos a unirse en una misma investigación)
MATCH (c1:Case)-[:CONCERNS]->(a1:Account)-[t:TRANSFERRED_TO]->(a2:Account)<-[:CONCERNS]-(c2:Case)
WHERE c1 <> c2 AND c1.status IN ['open', 'escalated'] AND c2.status IN ['open', 'escalated']
RETURN c1, a1, t, a2, c2 LIMIT 50;
