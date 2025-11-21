# main.py
import argparse
from parser_bpmn import parse_bpmn
from model_build import build_kripke_from_bpmn
from smv_gen import smv_from_kripke
from checker import run_nuxmv
from cex_parse import extract_counterexample
from analysis_graph import build_digraph, reachability_hints, scc_no_exit, message_imbalance
from neo4j_export import build_payload, print_cql_and_params, push_to_neo4j

def analyze_graph(g):
    G = build_digraph(g["seq"])
    starts = []
    for info in g["processes"].values():
        starts += info["start"]
    unreachable = reachability_hints(G, starts, list(g["nodes"].keys()))

    ends = []
    for info in g["processes"].values():
        ends += info["end"]
    scc_bad = scc_no_exit(G, ends)

    # message imbalance: use messageFlow IDs keyed map
    # map send_nodes/recv_nodes keyed by message id
    sends = {}
    for n, mid in g["send_nodes"].items():
        sends.setdefault(mid, []).append(n)
    recvs = {}
    for n, mid in g["recv_nodes"].items():
        recvs.setdefault(mid, []).append(n)

    msg_imb = message_imbalance(G, sends, recvs)
    return {"unreachable": unreachable, "sccNoExit": scc_bad, "messageImbalance": msg_imb}

def main():
    ap = argparse.ArgumentParser(description="Enhanced LTL Model Checking for BPMN (Python+nuXmv+Neo4j)")
    ap.add_argument("bpmn", help="Path to BPMN 2.0 XML (.bpmn)")
    ap.add_argument("--ltl", nargs="*", default=[], help="Additional LTL specs (e.g. \"G(p -> F q)\")")
    ap.add_argument("--push-neo4j", action="store_true", help="Push results to Neo4j")
    ap.add_argument("--neo4j-uri", default="bolt://localhost:7687")
    ap.add_argument("--neo4j-user", default="neo4j")
    ap.add_argument("--neo4j-pass", default="password")
    ap.add_argument("--print-cql", action="store_true", help="Print CQL + params instead of pushing")
    args = ap.parse_args()

    print(f"[1/6] Parse BPMN: {args.bpmn}")
    g = parse_bpmn(args.bpmn)
    print(f"  nodes={len(g['nodes'])}, seq={len(g['seq'])}, msgFlow={len(g['msg'])}")

    print("[2/6] Build Kripke approx model")
    model = build_kripke_from_bpmn(g)

    print("[3/6] Generate SMV + LTL")
    smv_path = smv_from_kripke(model, args.ltl, "model.smv")
    print(f"  generated: {smv_path}")

    print("[4/6] Run nuXmv (if installed)")
    ok, raw = run_nuxmv(smv_path)
    if ok is None:
        print("  WARNING:", raw.strip())
    else:
        print("  LTL status:", "OK" if ok else "FAIL")
        # print a short verdict summary
        bad_specs = []
        for line in raw.splitlines():
            if "LTLSPEC" in line and "is false" in line:
                bad_specs.append(line.strip())
        if bad_specs:
            print("  Violated:", *bad_specs, sep="\n    ")

    print("[5/6] Parse counterexample (best-effort)")
    pool_vars = list(model["pools"].keys())
    msg_vars = model["msgs"]
    steps = extract_counterexample(raw if raw else "", pool_vars, msg_vars)
    print(f"  counterexample steps: {len(steps)}")

    print("[6/6] Graph analysis hints")
    hints = analyze_graph(g)
    print("  unreachable:", hints["unreachable"])
    print("  sccNoExit:", hints["sccNoExit"])
    print("  messageImbalance:", hints["messageImbalance"])

    # Build export payload
    payload = build_payload(g, ltl_ok=(ok if isinstance(ok, bool) else True), trace_steps=steps)

    if args.print_cql:
        print_cql_and_params(payload)
    elif args.push_neo4j:
        print(f"  pushing to Neo4j at {args.neo4j_uri} ...")
        push_to_neo4j(payload, args.neo4j_uri, args.neo4j_user, args.neo4j_pass)
        print("  done.")
    else:
        print("\nTip: use --print-cql to get Cypher + params or --push-neo4j to send directly.")

if __name__ == "__main__":
    main()
