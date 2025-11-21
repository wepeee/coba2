# bpmn_ltl_pipeline.py
# Stdlib-only pipeline:
# BPMN 2.0 XML -> Kripke-ish model -> .smv text -> graph analysis -> Neo4j CQL + JSON params
# Usage:
#   python bpmn_ltl_pipeline.py --bpmn "Diagram 1.bpmn" [--write-files]
#
# If --write-files is given, writes:
#   - model.smv
#   - neo4j_cql.txt  (CQL + params JSON)
#   - neo4j_payload.json

import argparse
import json
from pathlib import Path
import xml.etree.ElementTree as ET
from collections import defaultdict, deque

# ---------- BPMN parsing ----------
BPMN_NS = "http://www.omg.org/spec/BPMN/20100524/MODEL"
NS = {"bpmn": BPMN_NS}

def parse_bpmn(xml_path: str):
    tree = ET.parse(xml_path)
    root = tree.getroot()

    nodes = {}
    node_proc = {}
    node_type = {}
    seq = []
    msg = []
    processes = defaultdict(lambda: {"nodes": [], "start": [], "end": []})
    node_out = defaultdict(list)
    node_in = defaultdict(list)

    # all processes (pools)
    all_process = root.findall(".//bpmn:process", NS)

    def add_node(el, typ, pid):
        nid = el.get("id")
        nodes[nid] = {"id": nid, "name": el.get("name") or nid, "type": typ, "process": pid}
        node_proc[nid] = pid
        node_type[nid] = typ
        processes[pid]["nodes"].append(nid)
        return nid

    for p in all_process:
        pid = p.get("id")
        # tasks
        for el in p.findall(".//bpmn:task", NS):
            add_node(el, "task", pid)
        # start/end
        for el in p.findall(".//bpmn:startEvent", NS):
            nid = add_node(el, "start", pid)
            processes[pid]["start"].append(nid)
        for el in p.findall(".//bpmn:endEvent", NS):
            nid = add_node(el, "end", pid)
            processes[pid]["end"].append(nid)
        # gateways
        for xp, typ in [
            (".//bpmn:exclusiveGateway", "xor"),
            (".//bpmn:parallelGateway", "and"),
            (".//bpmn:inclusiveGateway", "or"),
        ]:
            for el in p.findall(xp, NS):
                add_node(el, typ, pid)
        # intermediate message events
        for el in p.findall(".//bpmn:intermediateThrowEvent", NS):
            has_msg = el.find(".//bpmn:messageEventDefinition", NS) is not None
            add_node(el, "send" if has_msg else "event", pid)
        for el in p.findall(".//bpmn:intermediateCatchEvent", NS):
            has_msg = el.find(".//bpmn:messageEventDefinition", NS) is not None
            add_node(el, "receive" if has_msg else "event", pid)
        # sequence flows
        for f in p.findall(".//bpmn:sequenceFlow", NS):
            s = f.get("sourceRef")
            t = f.get("targetRef")
            if s and t:
                seq.append((s, t))
                node_out[s].append(t)
                node_in[t].append(s)

    # collaboration message flows
    for f in root.findall(".//bpmn:messageFlow", NS):
        mid = f.get("id")
        s = f.get("sourceRef")
        t = f.get("targetRef")
        mname = f.get("name")
        if s and t:
            msg.append({"id": mid, "src": s, "dst": t, "name": mname})

    # bind send/receive nodes to message ids (best-effort by endpoint ids)
    send_nodes = {}
    recv_nodes = {}
    for m in msg:
        src, dst = m["src"], m["dst"]
        if src in node_type and node_type[src] == "send":
            send_nodes[src] = m["id"]
        if dst in node_type and node_type[dst] == "receive":
            recv_nodes[dst] = m["id"]

    return {
        "nodes": nodes,
        "seq": seq,
        "msg": msg,
        "processes": dict(processes),
        "node_out": dict(node_out),
        "node_in": dict(node_in),
        "send_nodes": send_nodes,
        "recv_nodes": recv_nodes,
        "node_type": node_type,
        "node_proc": node_proc,
    }

# ---------- Kripke-ish model builder ----------
def build_kripke_from_bpmn(g):
    processes = g["processes"]
    node_out = g["node_out"]

    pools = {}
    init = {}
    pool_of_node = {}

    for idx, (pid, info) in enumerate(processes.items(), start=1):
        var = f"P{idx}"
        states = list(info["nodes"]) + [f"END_{pid}"]
        pools[var] = states

        # init: prefer startEvent, else any indegree-0, else first node / END
        if info["start"]:
            init_node = info["start"][0]
        else:
            indeg0 = [n for n in info["nodes"] if len([x for x in g["seq"] if x[1] == n]) == 0]
            init_node = indeg0[0] if indeg0 else (info["nodes"][0] if info["nodes"] else f"END_{pid}")
        init[var] = init_node

        for n in info["nodes"]:
            pool_of_node[n] = var
        pool_of_node[f"END_{pid}"] = var

    msgs = [f"MSG_{m['id']}" for m in g["msg"]]
    msg_by_id = {m["id"]: f"MSG_{m['id']}" for m in g["msg"]}

    # group send/receive by message id
    send_by_msg = defaultdict(list)
    recv_by_msg = defaultdict(list)
    for n, mid in g["send_nodes"].items():
        send_by_msg[mid].append(n)
    for n, mid in g["recv_nodes"].items():
        recv_by_msg[mid].append(n)

    model = {
        "pools": pools,
        "init": init,
        "pool_of_node": pool_of_node,
        "outgoing": g["node_out"],
        "node_type": g["node_type"],
        "msgs": msgs,
        "msg_by_id": msg_by_id,
        "send_by_msg": dict(send_by_msg),
        "recv_by_msg": dict(recv_by_msg),
    }
    return model

# ---------- SMV generator ----------
def _enum(vals):
    return "{" + ",".join(vals) + "}"

def smv_from_kripke(model, user_ltl=None):
    pools = model["pools"]
    init = model["init"]
    pool_of_node = model["pool_of_node"]
    outgoing = model["outgoing"]
    recv_by_msg = model["recv_by_msg"]
    send_by_msg = model["send_by_msg"]
    msg_by_id = model["msg_by_id"]
    msgs = model["msgs"]

    lines = ["MODULE main", "VAR"]
    for p, states in pools.items():
        lines.append(f"  {p} : {_enum(states)};")
    for m in msgs:
        lines.append(f"  {m} : boolean;")

    lines.append("ASSIGN")
    for p, s in init.items():
        lines.append(f"  init({p}) := {s};")
    for m in msgs:
        lines.append(f"  init({m}) := FALSE;")

    # transitions for each pool variable
    for p, states in pools.items():
        lines.append(f"  next({p}) := case")
        for s in states:
            if s.startswith("END_"):
                lines.append(f"    {p} = {s} : {s};")
                continue
            outs = outgoing.get(s, [])
            recv_mids = [mid for mid, nodes in recv_by_msg.items() if s in nodes]
            if recv_mids:
                mid = recv_mids[0]
                mvar = msg_by_id[mid]
                options = _enum(outs) if outs else [st for st in states if st.startswith("END_")][0]
                lines.append(f"    {p} = {s} & {mvar} : {options};")
                lines.append(f"    {p} = {s} & !{mvar} : {s};")
            else:
                options = _enum(outs) if outs else [st for st in states if st.startswith("END_")][0]
                lines.append(f"    {p} = {s} : {options};")
        lines.append(f"    TRUE : {p};")
        lines.append("  esac;")

    # message booleans evolve: set on send, clear on receive
    for mid, mvar in msg_by_id.items():
        cond_set, cond_clr = [], []
        for n in send_by_msg.get(mid, []):
            pv = pool_of_node.get(n)
            if pv: cond_set.append(f"({pv} = {n})")
        for n in recv_by_msg.get(mid, []):
            pv = pool_of_node.get(n)
            if pv: cond_clr.append(f"({pv} = {n} & {mvar})")
        lines.append(f"  next({mvar}) := case")
        if cond_set: lines.append(f"    {' | '.join(cond_set)} : TRUE;")
        if cond_clr: lines.append(f"    {' | '.join(cond_clr)} : FALSE;")
        lines.append(f"    TRUE : {mvar};")
        lines.append("  esac;")

    # done flag: all pools at END_proc
    done_terms = []
    for p, states in pools.items():
        end_state = [st for st in states if st.startswith("END_")][0]
        done_terms.append(f"({p} = {end_state})")
    lines.append("DEFINE")
    lines.append("  done := " + " & ".join(done_terms) + ";")

    # default LTL + user-specified
    lines.append("-- LTL specifications")
    lines.append("LTLSPEC F done")  # eventually all end
    for m in msgs:
        lines.append(f"LTLSPEC G( {m} -> F !{m} )")  # any raised message eventually consumed
    if user_ltl:
        for spec in user_ltl:
            lines.append(f"LTLSPEC {spec}")

    return "\n".join(lines)

# ---------- Graph analysis (reachability, SCC, imbalance) ----------
def build_adj(seq_edges):
    adj = defaultdict(list)
    for s, t in seq_edges:
        adj[s].append(t)
    return adj

def reachable_from(adj, starts):
    seen = set()
    dq = deque(starts)
    while dq:
        u = dq.popleft()
        if u in seen: continue
        seen.add(u)
        for v in adj.get(u, []):
            if v not in seen: dq.append(v)
    return seen

def tarjan_scc(nodes, adj):
    index = 0
    stack = []
    indices, lowlink = {}, {}
    onstack = set()
    sccs = []

    def strongconnect(v):
        nonlocal index
        indices[v] = lowlink[v] = index
        index += 1
        stack.append(v); onstack.add(v)
        for w in adj.get(v, []):
            if w not in indices:
                strongconnect(w)
                lowlink[v] = min(lowlink[v], lowlink[w])
            elif w in onstack:
                lowlink[v] = min(lowlink[v], indices[w])
        if lowlink[v] == indices[v]:
            comp = []
            while True:
                w = stack.pop(); onstack.discard(w)
                comp.append(w)
                if w == v: break
            sccs.append(comp)

    for v in nodes:
        if v not in indices:
            strongconnect(v)
    return sccs

def scc_no_exit(seq_edges, end_nodes):
    nodes = set()
    adj = defaultdict(list)
    for s, t in seq_edges:
        nodes.add(s); nodes.add(t)
        adj[s].append(t)
    sccs = tarjan_scc(nodes, adj)
    end_set = set(end_nodes)
    bad = []
    for comp in sccs:
        cyclic = len(comp) > 1 or any((u in adj and u in adj[u]) for u in comp)
        if not cyclic: continue
        outgoing = any(any(v not in comp for v in adj.get(u, [])) for u in comp)
        has_end = any(n in end_set for n in comp)
        if (not outgoing) and (not has_end):
            bad.append(comp)
    return bad

def has_path(adj, s, t):
    if s == t: return True
    seen = {s}
    dq = deque([s])
    while dq:
        u = dq.popleft()
        for v in adj.get(u, []):
            if v == t: return True
            if v not in seen:
                seen.add(v); dq.append(v)
    return False

def message_imbalance(seq_edges, send_nodes_by_mid, recv_nodes_by_mid):
    adj = build_adj(seq_edges)
    mids = set(send_nodes_by_mid.keys()) | set(recv_nodes_by_mid.keys())
    imbalances = []
    for mid in mids:
        sends = send_nodes_by_mid.get(mid, [])
        recvs = recv_nodes_by_mid.get(mid, [])
        if not recvs:
            imbalances.append({"msg": mid, "cause": "no receive nodes"}); continue
        ok = False
        for s in sends:
            for r in recvs:
                if has_path(adj, s, r):
                    ok = True; break
            if ok: break
        if not ok:
            imbalances.append({"msg": mid, "cause": "no path from send to receive"})
    return imbalances

# ---------- Neo4j export helpers ----------
def build_payload(g, ltl_ok=True, trace_steps=None):
    elements = [{"id": n["id"], "label": n["name"], "type": n["type"]}
                for n in g["nodes"].values()]
    seq = [{"src": s, "dst": t} for (s, t) in g["seq"]]
    msg = [{"src": m["src"], "dst": m["dst"], "name": m["name"] or m["id"]} for m in g["msg"]]
    return {
        "elements": elements,
        "seq": seq,
        "msg": msg,
        "violations": [],                 # isi setelah punya counterexample mapping
        "trace": trace_steps or []        # idem
    }

def cql_text():
    return """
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
""".strip()

# ---------- Main ----------
def main():
    ap = argparse.ArgumentParser(description="Enhanced LTL Model Checking for BPMN (parser -> SMV -> graph analysis -> Neo4j CQL)")
    ap.add_argument("--bpmn", required=True, help="Path to BPMN 2.0 XML (.bpmn)")
    ap.add_argument("--ltl", nargs="*", default=[], help='Extra LTL, e.g. G(p -> F q)')
    ap.add_argument("--write-files", action="store_true", help="Write model.smv, neo4j_cql.txt, neo4j_payload.json")
    args = ap.parse_args()

    # 1) Parse
    g = parse_bpmn(args.bpmn)

    # 2) Build model & SMV text
    model = build_kripke_from_bpmn(g)
    smv_txt = smv_from_kripke(model, user_ltl=args.ltl)

    # 3) Graph analysis
    adj = build_adj(g["seq"])
    starts, ends = [], []
    for info in g["processes"].values():
        starts += info["start"]; ends += info["end"]
    reachable = reachable_from(adj, starts)
    unreachable = [n for n in g["nodes"].keys() if n not in reachable]
    scc_bad = scc_no_exit(g["seq"], ends)
    # message imbalance
    sends = defaultdict(list)
    for n, mid in g["send_nodes"].items():
        sends[mid].append(n)
    recvs = defaultdict(list)
    for n, mid in g["recv_nodes"].items():
        recvs[mid].append(n)
    msg_imb = message_imbalance(g["seq"], sends, recvs)

    # 4) Neo4j payload & CQL
    payload = build_payload(g, ltl_ok=True, trace_steps=[])
    cql = cql_text()
    payload_json = json.dumps(payload, indent=2)

    # ---- OUTPUT (print) ----
    print("=== SUMMARY ===")
    print(json.dumps({
        "counts": {
            "nodes": len(g["nodes"]),
            "sequence_flows": len(g["seq"]),
            "message_flows": len(g["msg"]),
            "processes": len(g["processes"]),
            "send_nodes": len(g["send_nodes"]),
            "receive_nodes": len(g["recv_nodes"]),
            "unreachable_nodes": len(unreachable),
            "scc_no_exit": len(scc_bad),
            "message_imbalance": len(msg_imb),
        },
        "message_flows": g["msg"],
        "unreachable_nodes": unreachable,
        "scc_no_exit_components": scc_bad,
        "message_imbalance": msg_imb
    }, indent=2))

    print("\n=== SMV (copy to model.smv) ===\n")
    print(smv_txt)

    print("\n=== Neo4j CQL (copy to Neo4j Browser) ===\n")
    print(cql)

    print("\n=== Neo4j Params JSON (paste as parameters) ===\n")
    print(payload_json)

    # Optionally write files
    if args.write_files:
        Path("model.smv").write_text(smv_txt, encoding="utf-8")
        Path("neo4j_cql.txt").write_text(cql + "\n\n-- Params:\n" + payload_json, encoding="utf-8")
        Path("neo4j_payload.json").write_text(payload_json, encoding="utf-8")
        print("\n[files written] model.smv, neo4j_cql.txt, neo4j_payload.json")

if __name__ == "__main__":
    main()
