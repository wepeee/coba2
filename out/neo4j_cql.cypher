UNWIND $elements AS e
MERGE (n:Element {id:e.id})
SET n.label = e.label, n.type = e.type;

UNWIND $seq AS r
MATCH (a:Element {id:r.src}), (b:Element {id:r.dst})
MERGE (a)-[:SEQUENCE]->(b);

UNWIND $msg AS r
MATCH (a:Element {id:r.src}), (b:Element {id:r.dst})
MERGE (a)-[:MESSAGE {name: coalesce(r.name, 'msg')}]->(b);

UNWIND $violations AS v
MERGE (x:Violation {id:v.id})
SET x.property = v.property, x.reason = v.reason
WITH v, x
UNWIND v.nodes AS nid
MATCH (n:Element {id:nid})
MERGE (x)-[:AT]->(n);

UNWIND range(0, size($trace)-1) AS i
MERGE (s:State {idx:i})
SET s.active = $trace[i].active, s.msgs = $trace[i].msgs
WITH i
WHERE i < size($trace)-1
MATCH (s1:State {idx:i}), (s2:State {idx:i+1})
MERGE (s1)-[:NEXT]->(s2);