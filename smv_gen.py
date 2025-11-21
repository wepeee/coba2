# smv_gen.py
def _enum(vals):
    return "{" + ",".join(vals) + "}"

def smv_from_kripke(model, ltl_list, fname="model.smv"):
    """
    Generate a nuXmv/NuSMV model.
    Rules (approx):
      - next(Pi) nondet picks any outgoing target; if none -> END_proc
      - send node sets MSG_m := TRUE
      - receive node consumes MSG_m when available, otherwise stutter on that Pi
      - messages persist unless consumed
      - DEFINE done := & (Pi = END_proc)
      - For each MSG_m: LTLSPEC G( MSG_m -> F !MSG_m )
      - Global completion: LTLSPEC F done
    """
    pools = model["pools"]
    init = model["init"]
    pool_of_node = model["pool_of_node"]
    outgoing = model["outgoing"]
    ntype = model["node_type"]
    msgs = model["msgs"]
    msg_by_id = model["msg_by_id"]
    send_by_msg = model["send_by_msg"]
    recv_by_msg = model["recv_by_msg"]

    lines = ["MODULE main", "VAR"]

    # variables for pools
    for p, states in pools.items():
        lines.append(f"  {p} : {_enum(states)};")
    # messages
    for m in msgs:
        lines.append(f"  {m} : boolean;")

    # init
    lines.append("ASSIGN")
    for p, s in init.items():
        lines.append(f"  init({p}) := {s};")
    for m in msgs:
        lines.append(f"  init({m}) := FALSE;")

    # next for pool variables
    for p, states in pools.items():
        lines.append(f"  next({p}) := case")
        for s in states:
            # end state stays in end
            if s.startswith("END_"):
                lines.append(f"    {p} = {s} : {s};")
                continue

            outs = outgoing.get(s, [])
            # receive semantics: if s is a receive node tied to some message, require MSG to be TRUE to move
            recv_mids = [mid for mid, nodes in recv_by_msg.items() if s in nodes]
            send_mids = [mid for mid, nodes in send_by_msg.items() if s in nodes]

            if recv_mids:
                # assume only one mid per receive node (common BPMN); take first
                mid = recv_mids[0]
                mvar = msg_by_id[mid]
                if outs:
                    options = "{" + ",".join(outs) + "}"
                else:
                    # no outs -> end
                    # find process id
                    end_state = [st for st in states if st.startswith("END_")][0]
                    options = end_state
                # block until message available
                lines.append(f"    {p} = {s} & {mvar} : {options};")
                lines.append(f"    {p} = {s} & !{mvar} : {s};")
            else:
                if outs:
                    options = "{" + ",".join(outs) + "}"
                    lines.append(f"    {p} = {s} : {options};")
                else:
                    end_state = [st for st in states if st.startswith("END_")][0]
                    lines.append(f"    {p} = {s} : {end_state};")
        lines.append(f"    TRUE : {p}; -- stutter")
        lines.append("  esac;")

    # next for messages: OR over sends, consume on receives
    for mid, mvar in msg_by_id.items():
        cond_set = []
        for n in send_by_msg.get(mid, []):
            pv = pool_of_node.get(n)
            if pv:
                cond_set.append(f"({pv} = {n})")
        cond_clr = []
        for n in recv_by_msg.get(mid, []):
            pv = pool_of_node.get(n)
            if pv:
                cond_clr.append(f"({pv} = {n} & {mvar})")

        lines.append(f"  next({mvar}) := case")
        if cond_set:
            lines.append(f"    {' | '.join(cond_set)} : TRUE;")
        if cond_clr:
            lines.append(f"    {' | '.join(cond_clr)} : FALSE;")
        lines.append(f"    TRUE : {mvar};")
        lines.append("  esac;")

    # DEFINE convenience
    done_terms = []
    for p, states in pools.items():
        end_state = [st for st in states if st.startswith("END_")][0]
        done_terms.append(f"({p} = {end_state})")
    lines.append("DEFINE")
    lines.append(f"  done := " + " & ".join(done_terms) + ";")

    # LTL SPECS
    lines.append("-- LTL specifications")
    # Always eventually complete
    lines.append("LTLSPEC F done")
    # For every message: eventually consumed
    for m in msgs:
        lines.append(f"LTLSPEC G( {m} -> F !{m} )")
    # Extra user-specified LTL
    if ltl_list:
        for spec in ltl_list:
            lines.append(f"LTLSPEC {spec}")

    with open(fname, "w", encoding="utf-8") as f:
        f.write("\n".join(lines))
    return fname
