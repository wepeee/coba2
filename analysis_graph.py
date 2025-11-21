# analysis_graph.py
import networkx as nx
from collections import defaultdict

def build_digraph(seq_edges):
    g = nx.DiGraph()
    g.add_edges_from(seq_edges)
    return g

def reachability_hints(graph, starts, all_nodes):
    """
    starts: list of start node ids (can be multi-process)
    """
    reachable = set()
    for s in starts:
        if s in graph:
            reachable |= nx.descendants(graph, s) | {s}
    unreachable = [n for n in all_nodes if n not in reachable]
    return unreachable

def scc_no_exit(graph, end_nodes):
    sccs = list(nx.strongly_connected_components(graph))
    end_set = set(end_nodes)
    bad = []
    for comp in sccs:
        # if comp has no edge to outside and has no end node but has a cycle
        outgoing = False
        for u in comp:
            for v in graph.successors(u):
                if v not in comp:
                    outgoing = True
                    break
            if outgoing:
                break
        has_end = any(n in end_set for n in comp)
        # consider only multi-node or self-loop as SCC with cycle
        cyclic = any(graph.has_edge(n, n) for n in comp) or len(comp) > 1
        if (not outgoing) and (not has_end) and cyclic:
            bad.append(list(comp))
    return bad

def message_imbalance(graph, send_nodes, recv_nodes):
    """
    If a send node exists but no path to any receive node -> imbalance.
    """
    imbalances = []
    for mid, send_list in send_nodes.items():
        recvs = recv_nodes.get(mid, [])
        if not recvs:
            imbalances.append({"msg": mid, "cause": "no receive nodes"})
            continue
        ok = False
        for s in send_list:
            for r in recvs:
                try:
                    if nx.has_path(graph, s, r):
                        ok = True
                        break
                except nx.NetworkXError:
                    pass
            if ok:
                break
        if not ok:
            imbalances.append({"msg": mid, "cause": "no path from send to receive"})
    return imbalances
