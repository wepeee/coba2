# model_build.py
from collections import defaultdict

def build_kripke_from_bpmn(g):
    """
    Approximate Kripke model suitable for SMV generation.
    One enumerated variable per process (pool) -> current node in that process or END_<proc>.
    Boolean for each messageFlow id -> pending flag.
    """
    processes = g["processes"]
    node_proc = g["node_proc"]
    node_out = g["node_out"]
    node_type = g["node_type"]

    # build pools
    pools = {}
    init = {}
    pool_of_node = {}

    for idx, (pid, info) in enumerate(processes.items(), start=1):
        var = f"P{idx}"
        states = list(info["nodes"]) + [f"END_{pid}"]
        pools[var] = states

        # choose first start as init; if none, fallback: any node with in-degree 0
        if info["start"]:
            init_node = info["start"][0]
        else:
            # fallback
            candidates = [n for n in info["nodes"] if len([x for x in g["seq"] if x[1] == n]) == 0]
            init_node = candidates[0] if candidates else info["nodes"][0]
        init[var] = init_node

        for n in info["nodes"]:
            pool_of_node[n] = var
        pool_of_node[f"END_{pid}"] = var

    # messages
    msgs = [f"MSG_{m['id']}" for m in g["msg"]]
    msg_by_id = {m["id"]: f"MSG_{m['id']}" for m in g["msg"]}

    # send/receive binders grouped by message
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
        "node_type": node_type,
        "msgs": msgs,
        "msg_by_id": msg_by_id,
        "send_by_msg": dict(send_by_msg),
        "recv_by_msg": dict(recv_by_msg),
    }
    return model
