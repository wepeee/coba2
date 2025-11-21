# parser_bpmn.py
from lxml import etree
from collections import defaultdict

BPMN_NS = "http://www.omg.org/spec/BPMN/20100524/MODEL"
NS = {"bpmn": BPMN_NS}

def _text(x):
    return (x or "").strip()

def parse_bpmn(xml_path):
    """
    Return dict:
      nodes: {id: {id,name,type,process}}
      seq:   [(src,dst)]
      msg:   [{id,src,dst,name}]
      processes: {procId: {"nodes":[ids], "start":[id], "end":[id]}}
      node_out: {nodeId: [targetIds]}
      node_in:  {nodeId: [sourceIds]}
      send_nodes: {nodeId: msgId}
      recv_nodes: {nodeId: msgId}
      node_type: {nodeId: type}
      node_proc: {nodeId: processId}
    """
    doc = etree.parse(xml_path)
    root = doc.getroot()

    # participants (pool) -> processRef
    participant_to_proc = {}
    for p in root.xpath("//bpmn:participant", namespaces=NS):
        pid = p.get("id")
        pref = p.get("processRef")
        if pref:
            participant_to_proc[pid] = pref

    nodes = {}
    node_proc = {}
    node_type = {}
    seq = []
    msg = []

    processes = defaultdict(lambda: {"nodes": [], "start": [], "end": []})
    node_out = defaultdict(list)
    node_in  = defaultdict(list)

    # collect processes
    all_process = root.xpath("//bpmn:process", namespaces=NS)
    proc_ids = [p.get("id") for p in all_process]

    # helper to add nodes
    def add_node(el, typ, proc_id):
        nid = el.get("id")
        nodes[nid] = {"id": nid, "name": el.get("name") or nid, "type": typ, "process": proc_id}
        node_proc[nid] = proc_id
        node_type[nid] = typ
        processes[proc_id]["nodes"].append(nid)
        return nid

    # iterate processes and add items
    for p in all_process:
        pid = p.get("id")
        # tasks
        for el in p.xpath(".//bpmn:task", namespaces=NS):
            add_node(el, "task", pid)

        # events
        for el in p.xpath(".//bpmn:startEvent", namespaces=NS):
            nid = add_node(el, "start", pid)
            processes[pid]["start"].append(nid)
        for el in p.xpath(".//bpmn:endEvent", namespaces=NS):
            nid = add_node(el, "end", pid)
            processes[pid]["end"].append(nid)

        # gateways
        for xp, typ in [
            (".//bpmn:exclusiveGateway", "xor"),
            (".//bpmn:parallelGateway", "and"),
            (".//bpmn:inclusiveGateway", "or"),
        ]:
            for el in p.xpath(xp, namespaces=NS):
                add_node(el, typ, pid)

        # intermediate message events
        for el in p.xpath(".//bpmn:intermediateThrowEvent", namespaces=NS):
            # if it has messageEventDefinition child => send
            has_msg = el.xpath(".//bpmn:messageEventDefinition", namespaces=NS)
            if has_msg:
                add_node(el, "send", pid)
            else:
                add_node(el, "event", pid)

        for el in p.xpath(".//bpmn:intermediateCatchEvent", namespaces=NS):
            has_msg = el.xpath(".//bpmn:messageEventDefinition", namespaces=NS)
            if has_msg:
                add_node(el, "receive", pid)
            else:
                add_node(el, "event", pid)

        # sequence flows
        for f in p.xpath(".//bpmn:sequenceFlow", namespaces=NS):
            s = f.get("sourceRef")
            t = f.get("targetRef")
            if s and t:
                seq.append((s, t))
                node_out[s].append(t)
                node_in[t].append(s)

    # message flows (collaboration level)
    for f in root.xpath("//bpmn:messageFlow", namespaces=NS):
        mid = f.get("id")
        s = f.get("sourceRef")
        t = f.get("targetRef")
        mname = f.get("name")
        if s and t:
            msg.append({"id": mid, "src": s, "dst": t, "name": mname})

    # map send/receive nodes to messageFlow IDs (best effort by endpoint ID)
    send_nodes = {}
    recv_nodes = {}
    # if a messageFlow connects exactly to a send/receive node, bind them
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
