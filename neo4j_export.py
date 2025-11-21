# neo4j_export.py
from neo4j import GraphDatabase

def build_payload(g, ltl_ok, trace_steps, violated_specs=None):
    elements = [{"id": n["id"], "label": n["name"], "type": n["type"]}
                for n in g["nodes"].values()]
    seq = [{"src": s, "dst": t} for (s, t) in g["seq"]]
    msg = [{"src": m["src"], "dst": m["dst"], "name": m["name"] or m["id"]} for m in g["msg"]]

    # Mark violations: if LTL failed, tag last state's active nodes
    violations = []
    if not ltl_ok and trace_steps:
        last = trace_steps[-1]
        active_nodes = set(last["pools"].values())
        vio_id = "viol_1"
        violations.append({
            "id": vio_id,
            "property": "LTL_FAIL",
            "reason": "Counterexample reached",
            "nodes": [n for n in active_nodes if not n.startswith("END_")]
        })

    payload = {
        "elements": elements,
        "seq": seq,
        "msg": msg,
        "violations": violations,
        "trace": [{"active": st["pools"], "msgs": st["msgs"]} for st in trace_steps],
    }
    return payload

def print_cql_and_params(payload):
    print("-- Neo4j CQL to create graph and annotate violations / trace")
    print("""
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
""".strip())
    print("\n-- Params (JSON):")
    import json
    print(json.dumps(payload, indent=2))

def push_to_neo4j(payload, uri, user, password):
    driver = GraphDatabase.driver(uri, auth=(user, password))
    cql = """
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
"""
    with driver.session() as sess:
        sess.run(cql, **payload)
    driver.close()
