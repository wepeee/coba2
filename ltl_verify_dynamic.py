# ltl_verify_dynamic.py
# BPMN 2.0 ➜ Kripke (message-aware) ➜ LTLf checker ➜ Tulis SEMUA output ke folder
# Output (di --out-dir):
#  - results.json             : ringkasan verifikasi
#  - neo4j_payload.json       : elemen, SEQUENCE, MESSAGE (siap import)
#  - neo4j_cql.cypher         : skrip Cypher UNWIND + MERGE
#  - ap_map.json              : mapping nodeId ➜ AP
#  - model_meta.json          : info model (state_count, dsb)
#  - model.smv                : (opsional --write-smv) SMV untuk nuXmv

import argparse, json, re
from dataclasses import dataclass
from collections import defaultdict, deque
from pathlib import Path
from typing import Dict, List, Tuple, Set, Optional

# ─────────────── BPMN PARSER (stdlib) ───────────────
import xml.etree.ElementTree as ET
BPMN_NS = "http://www.omg.org/spec/BPMN/20100524/MODEL"
NS = {"bpmn": BPMN_NS}

def parse_bpmn(xml_path: str):
    root = ET.parse(xml_path).getroot()

    # participant (pool) -> processRef
    proc_to_pool = {}
    for p in root.findall(".//bpmn:participant", NS):
        pref = p.get("processRef")
        pname = p.get("name") or pref or "Pool"
        if pref: proc_to_pool[pref] = pname

    nodes, node_type, node_proc = {}, {}, {}
    seq, msg = [], []
    processes = defaultdict(lambda: {"nodes": [], "start": [], "end": [], "pool": None})
    node_out, node_in = defaultdict(list), defaultdict(list)

    for p in root.findall(".//bpmn:process", NS):
        pid = p.get("id")
        processes[pid]["pool"] = proc_to_pool.get(pid, pid)

        def add_node(el, typ):
            nid = el.get("id")
            nodes[nid] = {
                "id": nid,
                "name": el.get("name") or nid,
                "type": typ,
                "process": pid,
                "pool": processes[pid]["pool"],
            }
            node_type[nid] = typ
            node_proc[nid] = pid
            processes[pid]["nodes"].append(nid)
            return nid

        for el in p.findall(".//bpmn:task", NS): add_node(el, "task")
        for el in p.findall(".//bpmn:startEvent", NS):
            nid = add_node(el, "start"); processes[pid]["start"].append(nid)
        for el in p.findall(".//bpmn:endEvent", NS):
            nid = add_node(el, "end");   processes[pid]["end"].append(nid)

        for xp, typ in [
            (".//bpmn:exclusiveGateway", "xor"),
            (".//bpmn:parallelGateway", "and"),
            (".//bpmn:inclusiveGateway", "or"),
        ]:
            for el in p.findall(xp, NS): add_node(el, typ)

        for el in p.findall(".//bpmn:intermediateThrowEvent", NS):
            add_node(el, "send" if el.find(".//bpmn:messageEventDefinition", NS) is not None else "event")
        for el in p.findall(".//bpmn:intermediateCatchEvent", NS):
            add_node(el, "receive" if el.find(".//bpmn:messageEventDefinition", NS) is not None else "event")

        for f in p.findall(".//bpmn:sequenceFlow", NS):
            s, t = f.get("sourceRef"), f.get("targetRef")
            if s and t:
                seq.append((s, t))
                node_out[s].append(t); node_in[t].append(s)

    for f in root.findall(".//bpmn:messageFlow", NS):
        mid, s, t = f.get("id"), f.get("sourceRef"), f.get("targetRef")
        if s and t:
            msg.append({"id": mid, "src": s, "dst": t, "name": f.get("name")})

    send_nodes, recv_nodes = {}, {}
    # hanya bind kalau endpoint-nya event message
    for m in msg:
        # biarkan masuk payload walau bukan event message; semantics checker pakai yang terbind
        pass
    # cari event message yang kebetulan jadi endpoint messageFlow
    for m in msg:
        if m["src"] in node_type and node_type[m["src"]] == "send":
            send_nodes[m["src"]] = m["id"]
        if m["dst"] in node_type and node_type[m["dst"]] == "receive":
            recv_nodes[m["dst"]] = m["id"]

    return {
        "nodes": nodes, "seq": seq, "msg": msg,
        "processes": dict(processes),
        "node_out": dict(node_out), "node_in": dict(node_in),
        "send_nodes": send_nodes, "recv_nodes": recv_nodes,
        "node_type": node_type, "node_proc": node_proc,
    }

# ─────────────── AP / Label helpers ───────────────
def slug(s: str) -> str:
    return re.sub(r'[^a-z0-9]+', '_', (s or "").lower()).strip('_') or "x"

def ap_for_node(n: dict) -> str:
    return f"{n['type']}_{slug(n['name'])}"

def ap_end_for(pool: str, end_name: str) -> str:
    return f"end_{slug(pool)}_{slug(end_name or 'end')}"

def build_ap_maps(g):
    id2ap = {nid: ap_for_node(n) for nid, n in g["nodes"].items()}
    pool_end_aps = {}
    for pid, info in g["processes"].items():
        pool = info["pool"]
        for eid in info["end"]:
            pool_end_aps[(pool, eid)] = ap_end_for(pool, g["nodes"][eid]["name"])
    return id2ap, pool_end_aps

# ─────────────── Kripke (message-aware, interleaving) ───────────────
from typing import NamedTuple
class State(NamedTuple):
    pos: Tuple[str, ...]    # posisi aktif per pool (nodeId)
    msgs: Tuple[bool, ...]  # pending flag per message (urutan mids)

def build_model(g, max_states=20000):
    pools = []
    for pid, info in g["processes"].items():
        pool = info["pool"]
        node_ids = list(info["nodes"])
        start = info["start"][0] if info["start"] else (node_ids[0] if node_ids else None)
        ends  = list(info["end"])
        pools.append((pool, node_ids, start, ends))

    mids = [m["id"] for m in g["msg"]]
    mid_to_idx = {m:i for i,m in enumerate(mids)}
    send_by_mid, recv_by_mid = defaultdict(list), defaultdict(list)
    for n, mid in g["send_nodes"].items(): send_by_mid[mid].append(n)
    for n, mid in g["recv_nodes"].items(): recv_by_mid[mid].append(n)

    node_out = g["node_out"]; nodes = g["nodes"]
    id2ap, pool_end_aps = build_ap_maps(g)

    init = State(tuple(p[2] for p in pools), tuple(False for _ in mids))

    def next_states(st: State):
        outs = []
        for pi, nid in enumerate(st.pos):
            for t in node_out.get(nid, []):
                new_pos = list(st.pos)
                new_msg = list(st.msgs)
                ok = True
                # receive? butuh pending lalu clear
                recv_mids = [mid for mid, arr in recv_by_mid.items() if nid in arr]
                if recv_mids:
                    mid = recv_mids[0]; mi = mid_to_idx.get(mid)
                    if mi is None or not st.msgs[mi]: ok=False
                    else: new_msg[mi] = False
                # send? set pending
                send_mids = [mid for mid, arr in send_by_mid.items() if nid in arr]
                if send_mids:
                    mid = send_mids[0]; mi = mid_to_idx.get(mid)
                    if mi is not None: new_msg[mi] = True
                if ok:
                    new_pos[pi] = t
                    outs.append(State(tuple(new_pos), tuple(new_msg)))
        return outs

    def label_state(st: State) -> Set[str]:
        aps = set()
        for pi, nid in enumerate(st.pos):
            if nid in nodes: aps.add(id2ap[nid])
            pool_name, _, _, ends = pools[pi]
            for eid in ends:
                if nid == eid: aps.add(pool_end_aps[(pool_name, eid)])
        for i, pend in enumerate(st.msgs):
            if pend: aps.add(f"msg_{slug(mids[i])}_pending")
        if not next_states(st): aps.add("deadlock")
        return aps

    trans, labels = defaultdict(set), {}
    seen = {init}; q = deque([init])
    while q and len(seen) < max_states:
        s = q.popleft()
        succ = next_states(s)
        trans[s].update(succ)
        labels[s] = label_state(s)
        for t in succ:
            if t not in seen:
                seen.add(t); q.append(t)
    for s in list(seen):
        labels.setdefault(s, label_state(s))

    return {
        "pools": pools, "mids": mids,
        "send_by_mid": dict(send_by_mid), "recv_by_mid": dict(recv_by_mid),
        "trans": trans, "labels": labels, "initial": init,
        "state_count": len(seen), "id2ap": id2ap,
        "pool_end_aps": pool_end_aps, "nodes": nodes,
    }

# ─────────────── LTL PARSER & EVALUATOR (LTLf) ───────────────
class Node: pass
@dataclass
class Var(Node):  name: str
@dataclass
class Not(Node):  child: Node
@dataclass
class And(Node):  left: Node; right: Node
@dataclass
class Or(Node):   left: Node; right: Node
@dataclass
class Imp(Node):  left: Node; right: Node
@dataclass
class Next(Node): child: Node
@dataclass
class Glob(Node): child: Node
@dataclass
class Fin(Node):  child: Node
@dataclass
class Until(Node):left: Node; right: Node

Token = Tuple[str,str]

def tokenize(text: str)->List[Token]:
    s = (text.replace('□','G').replace('◇','F').replace('○','X')
               .replace('∧','&').replace('∨','|').replace('¬','!')
               .replace('→','->').replace('&&','&').replace('||','|'))
    spec = [
        ('SPACE', r'\s+'),
        ('ARROW', r'->'),
        ('U',     r'\bU\b'),
        ('G',     r'\bG\b'),
        ('F',     r'\bF\b'),
        ('X',     r'\bX\b'),
        ('NOT',   r'!'),
        ('AND',   r'&'),
        ('OR',    r'\|'),
        ('LP',    r'\('),
        ('RP',    r'\)'),
        ('ID',    r'[A-Za-z_][A-Za-z0-9_]*'),
    ]
    rx = re.compile('|'.join(f'(?P<{k}>{v})' for k,v in spec))
    i,out=0,[]
    while i<len(s):
        m=rx.match(s,i)
        if not m: raise SyntaxError(f"Bad char at {i}: {s[i:i+16]}")
        k=m.lastgroup; v=m.group(); i=m.end()
        if k=='SPACE': continue
        out.append((k,v))
    out.append(('EOF',''))
    return out

class Parser:
    def __init__(self,toks:List[Token]): self.toks=toks; self.i=0
    def cur(self): return self.toks[self.i]
    def eat(self,kind=None):
        t=self.toks[self.i]
        if kind and t[0]!=kind: raise SyntaxError(f"Expected {kind}, got {t}")
        self.i+=1; return t
    # precedence: ->  |  &  U  unary
    def parse(self)->Node:
        n=self.parse_imp(); self.eat('EOF'); return n
    def parse_imp(self)->Node:
        left=self.parse_or()
        while self.cur()[0]=='ARROW':
            self.eat('ARROW'); right=self.parse_or(); left=Imp(left,right)
        return left
    def parse_or(self)->Node:
        left=self.parse_and()
        while self.cur()[0]=='OR':
            self.eat('OR'); right=self.parse_and(); left=Or(left,right)
        return left
    def parse_and(self)->Node:
        left=self.parse_until()
        while self.cur()[0]=='AND':
            self.eat('AND'); right=self.parse_until(); left=And(left,right)
        return left
    def parse_until(self)->Node:
        left=self.parse_unary()
        if self.cur()[0]=='U':
            self.eat('U'); right=self.parse_unary(); return Until(left,right)
        return left
    def parse_unary(self)->Node:
        t=self.cur()
        if t[0]=='NOT': self.eat('NOT'); return Not(self.parse_unary())
        if t[0]=='G':   self.eat('G');   return Glob(self.parse_unary())
        if t[0]=='F':   self.eat('F');   return Fin(self.parse_unary())
        if t[0]=='X':   self.eat('X');   return Next(self.parse_unary())
        if t[0]=='LP':
            self.eat('LP'); n=self.parse_imp(); self.eat('RP'); return n
        if t[0]=='ID':  self.eat('ID');  return Var(t[1])
        raise SyntaxError(f"Unexpected token {t}")

def parse_ltl(text:str)->Node:
    return Parser(tokenize(text)).parse()

def eval_on_path(formula: Node, labels: List[Set[str]], start: int=0) -> bool:
    n=len(labels)
    def at(node:Node,i:int)->bool:
        if isinstance(node,Var):  return node.name in labels[i]
        if isinstance(node,Not):  return not at(node.child,i)
        if isinstance(node,And):  return at(node.left,i) and at(node.right,i)
        if isinstance(node,Or):   return at(node.left,i) or  at(node.right,i)
        if isinstance(node,Imp):  return (not at(node.left,i)) or at(node.right,i)
        if isinstance(node,Next): return (i+1<n) and at(node.child,i+1)
        if isinstance(node,Fin):  return any(at(node.child,j) for j in range(i,n))
        if isinstance(node,Glob): return all(at(node.child,j) for j in range(i,n))
        if isinstance(node,Until):
            for j in range(i,n):
                if at(node.right,j) and all(at(node.left,k) for k in range(i,j)):
                    return True
            return False
        raise ValueError("Unknown node")
    return at(formula,start)

# ─────────────── Path enumeration ───────────────
def enumerate_paths(model, max_depth=64, max_paths=50000):
    trans=model["trans"]; labels=model["labels"]; initial=model["initial"]
    adj={s:list(trans[s]) for s in trans}
    paths=[]; stack=[(initial,[initial],set([initial]))]
    while stack and len(paths)<max_paths:
        s,path,seen=stack.pop()
        succ=adj.get(s,[])
        if not succ:
            paths.append((path,"DEADLOCK")); continue
        extended=False
        for t in succ:
            if len(path)>=max_depth:
                paths.append((path+[t],"BOUND")); continue
            if t in seen:
                paths.append((path+[t],"CYCLE")); continue
            extended=True
            stack.append((t,path+[t],seen|{t}))
        if not extended:
            paths.append((path,"END"))
    traces=[([labels[s] for s in path],kind,path) for path,kind in paths]
    return traces

# ─────────────── Properties (dinamis) ───────────────
@dataclass
class Property:
    pid: str
    formula: str
    category: str
    description: str

def generate_properties(g, model, user_extras: List[Tuple[str,str]])->List[Property]:
    props=[]; ends_aps=[]
    for pool_name, _, _, ends in model["pools"]:
        if not ends: continue
        ap = model["pool_end_aps"].get((pool_name, ends[0]))
        if ap:
            props.append(Property(
                pid=f"{slug(pool_name)}_completes",
                formula=f"G F {ap}",
                category="liveness",
                description=f"{pool_name} eventually reaches end"))
            ends_aps.append(ap)
    if ends_aps:
        props.append(Property(
            pid="all_pools_complete",
            formula=f"F ({' && '.join(ends_aps)})",
            category="liveness",
            description="All pools eventually reach their end states"))
    id2ap=model["id2ap"]; nodes=model["nodes"]
    for m in g["msg"]:
        s,d=m["src"],m["dst"]
        if s in id2ap and d in id2ap:
            props.append(Property(
                pid=f"msg_{slug(m.get('name') or m['id'])}_delivered",
                formula=f"G ( {id2ap[s]} -> F {id2ap[d]} )",
                category="message_sync",
                description=f"Message '{nodes[s]['name']}' ➜ '{nodes[d]['name']}' eventually received"))
    for name,form in user_extras:
        props.append(Property(pid=slug(name), formula=form, category="custom", description=name))
    return props

def verify_all(model, props: List[Property], max_depth=64, max_paths=50000):
    traces=enumerate_paths(model, max_depth=max_depth, max_paths=max_paths)
    results=[]
    for p in props:
        ast=parse_ltl(p.formula)
        ok=True; ce=None
        for lbls,kind,path in traces:
            if not eval_on_path(ast,lbls,0):
                ok=False; ce=(lbls,kind,path); break
        results.append((p,ok,ce))
    return results, traces

# ─────────────── Neo4j payload & CQL ───────────────
def build_neo4j_payload(g):
    elements=[{"id":n["id"],"label":n["name"],"type":n["type"]} for n in g["nodes"].values()]
    seq=[{"src":s,"dst":t} for (s,t) in g["seq"]]
    msg=[{"src":m["src"],"dst":m["dst"],"name":m.get("name") or m["id"]} for m in g["msg"]]
    return {"elements":elements,"seq":seq,"msg":msg,"violations":[],"trace":[]}

def neo4j_cql_text():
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

# ─────────────── Optional: SMV writer (untuk nuXmv) ───────────────
def gen_smv_from_bpmn(g, user_specs: List[str]) -> str:
    processes=g["processes"]; node_out=g["node_out"]; node_type=g["node_type"]
    pools={}; init={}; pool_of_node={}
    for idx,(pid,info) in enumerate(processes.items(), start=1):
        var=f"P{idx}"
        states=list(info["nodes"])+[f"END_{pid}"]
        pools[var]=states
        if info["start"]:
            init_node=info["start"][0]
        else:
            indeg0=[n for n in info["nodes"] if len([x for x in g["seq"] if x[1]==n])==0]
            init_node=indeg0[0] if indeg0 else (info["nodes"][0] if info["nodes"] else f"END_{pid}")
        init[var]=init_node
        for n in info["nodes"]: pool_of_node[n]=var
        pool_of_node[f"END_{pid}"]=var

    msgs=[f"MSG_{m['id']}" for m in g["msg"]]
    msg_by_id={m["id"]:f"MSG_{m['id']}" for m in g["msg"]}
    send_by_msg, recv_by_msg = defaultdict(list), defaultdict(list)
    for n, mid in g["send_nodes"].items(): send_by_msg[mid].append(n)
    for n, mid in g["recv_nodes"].items(): recv_by_msg[mid].append(n)

    def _enum(vals): return "{"+",".join(vals)+"}"

    lines=["MODULE main","VAR"]
    for p,states in pools.items(): lines.append(f"  {p} : {_enum(states)};")
    for m in msgs: lines.append(f"  {m} : boolean;")
    lines.append("ASSIGN")
    for p,s in init.items(): lines.append(f"  init({p}) := {s};")
    for m in msgs: lines.append(f"  init({m}) := FALSE;")

    for p,states in pools.items():
        lines.append(f"  next({p}) := case")
        for s in states:
            if s.startswith("END_"): lines.append(f"    {p} = {s} : {s};"); continue
            outs=node_out.get(s,[])
            recv_mids=[mid for mid,nodes in recv_by_msg.items() if s in nodes]
            if recv_mids:
                mid=recv_mids[0]; mvar=msg_by_id[mid]
                options="{"+",".join(outs)+"}" if outs else [st for st in states if st.startswith("END_")][0]
                lines.append(f"    {p} = {s} & {mvar} : {options};")
                lines.append(f"    {p} = {s} & !{mvar} : {s};")
            else:
                options="{"+",".join(outs)+"}" if outs else [st for st in states if st.startswith("END_")][0]
                lines.append(f"    {p} = {s} : {options};")
        lines.append(f"    TRUE : {p};")
        lines.append("  esac;")

    for mid,mvar in msg_by_id.items():
        cond_set=[]; cond_clr=[]
        for n in send_by_msg.get(mid,[]): 
            pv=pool_of_node.get(n); 
            if pv: cond_set.append(f"({pv} = {n})")
        for n in recv_by_msg.get(mid,[]):
            pv=pool_of_node.get(n); 
            if pv: cond_clr.append(f"({pv} = {n} & {mvar})")
        lines.append(f"  next({mvar}) := case")
        if cond_set: lines.append(f"    {' | '.join(cond_set)} : TRUE;")
        if cond_clr: lines.append(f"    {' | '.join(cond_clr)} : FALSE;")
        lines.append(f"    TRUE : {mvar};")
        lines.append("  esac;")

    done_terms=[]
    for p,states in pools.items():
        end_state=[st for st in states if st.startswith("END_")][0]
        done_terms.append(f"({p} = {end_state})")
    lines.append("DEFINE")
    lines.append("  done := " + " & ".join(done_terms) + ";")

    lines.append("-- Default LTL")
    lines.append("LTLSPEC F done")
    for m in msgs: lines.append(f"LTLSPEC G( {m} -> F !{m} )")
    for spec in user_specs: lines.append(f"LTLSPEC {spec}")
    return "\n".join(lines)

# ─────────────── CLI / OUTPUT FOLDER WRITER ───────────────
def main():
    ap = argparse.ArgumentParser(description="Dynamic BPMN LTLf Verification (outputs to folder)")
    ap.add_argument("--bpmn", required=True, help="Path to BPMN 2.0 XML (.bpmn)")
    ap.add_argument("--out-dir", default="out", help="Output directory")
    ap.add_argument("--max-states", type=int, default=20000)
    ap.add_argument("--max-depth", type=int, default=64)
    ap.add_argument("--max-paths", type=int, default=50000)
    ap.add_argument("--extra", action="append", default=[], help='Extra property "name=formula" (repeatable)')
    ap.add_argument("--write-smv", action="store_true", help="Also write model.smv for nuXmv")
    args = ap.parse_args()

    extras=[]
    for e in args.extra:
        if "=" not in e: raise SystemExit(f'Bad --extra "{e}", use name=formula')
        name,formula=e.split("=",1)
        extras.append((name.strip(), formula.strip()))

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    print("╔══════════════════════════════════════════════════════════════════════╗")
    print("║               FOOD ORDERING SYSTEM LTL VERIFICATION                  ║")
    print("╚══════════════════════════════════════════════════════════════════════╝\n")

    print("[1/5] Loading BPMN...")
    g=parse_bpmn(args.bpmn)
    node_count=len(g["nodes"]); edge_count=len(g["seq"])+len(g["msg"])
    print(f"      ✓ Loaded {node_count} nodes, {edge_count} edges")

    print("\n[2/5] Building Kripke structure...")
    model=build_model(g, max_states=args.max_states)
    print(f"      ✓ State space: {model['state_count']} states")

    print("\n[3/5] Initializing LTL model checker...")
    print("      ✓ Ready")

    print("\n[4/5] Loading LTL properties...")
    props=generate_properties(g, model, extras)
    print(f"      ✓ {len(props)} properties to verify")

    print("\n[5/5] Verifying properties...\n")
    results,_=verify_all(model, props, max_depth=args.max_depth, max_paths=args.max_paths)

    passed=failed=errors=0
    rows=[]
    for i,(p,ok,ce) in enumerate(results, start=1):
        print(f"[{i}/{len(results)}] Checking: {p.pid}")
        print(f"    Formula: {p.formula}")
        if ok:
            print("    ✓ PASSED\n"); passed+=1
        else:
            print("    ✗ FAILED\n"); failed+=1
        rows.append({
            "id": p.pid, "formula": p.formula, "status": "PASSED" if ok else "FAILED",
            "category": p.category, "description": p.description
        })

    print("══════════════════════════════════════════════════════════════════════")
    print("VERIFICATION REPORT")
    print("══════════════════════════════════════════════════════════════════════\n")
    total=len(results)
    print(f"Total Properties: {total}")
    print(f"  ✓ Passed: {passed}")
    print(f"  ✗ Failed: {failed}")
    print(f"  ⚠ Errors: {errors}\n")

    # ── write outputs to folder
    payload = build_neo4j_payload(g)
    cql     = neo4j_cql_text()
    id2ap, pool_end_aps = build_ap_maps(g)

    (out_dir/"neo4j_payload.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
    (out_dir/"neo4j_cql.cypher").write_text(cql, encoding="utf-8")
    (out_dir/"ap_map.json").write_text(json.dumps({
        "id2ap": id2ap, 
        "pool_end_aps": {f"{k[0]}::{k[1]}": v for k,v in pool_end_aps.items()}
    }, indent=2), encoding="utf-8")
    (out_dir/"model_meta.json").write_text(json.dumps({
        "bpmn": Path(args.bpmn).name,
        "nodes": node_count, "edges": edge_count,
        "state_count": model["state_count"],
        "pools": [p[0] for p in model["pools"]],
        "messages": model["mids"]
    }, indent=2), encoding="utf-8")
    (out_dir/"results.json").write_text(json.dumps({
        "total": total, "passed": passed, "failed": failed, "errors": errors,
        "properties": rows
    }, indent=2), encoding="utf-8")

    if args.write_smv:
        smv = gen_smv_from_bpmn(g, user_specs=[p.formula for p in props if p.category!="message_sync"])
        (out_dir/"model.smv").write_text(smv, encoding="utf-8")

    print(f"📁 Semua file ditulis ke folder: {out_dir.resolve()}")

if __name__ == "__main__":
    main()
