# cex_parse.py
import re

STATE_RE = re.compile(r"-> State: \d+\.\d+ <-")
ASSIGN_RE = re.compile(r"(?P<var>\w+)\s*=\s*(?P<val>[A-Za-z0-9_{}]+)")

def extract_counterexample(raw_output, pool_vars, msg_vars):
    """
    Parse a single counterexample trace (best effort).
    Return list of steps: [{"pools": {Pi: state}, "msgs": {M: bool}}]
    """
    if not raw_output:
        return []

    # split on 'Trace Type: Counterexample'
    parts = raw_output.split("Trace Type: Counterexample")
    if len(parts) < 2:
        return []

    # take the first counterexample
    trail = parts[1]
    blocks = STATE_RE.split(trail)
    steps = []
    for b in blocks:
        assigns = dict((m.group("var"), m.group("val")) for m in ASSIGN_RE.finditer(b))
        if not assigns:
            continue
        pools = {}
        msgs = {}
        for v in pool_vars:
            if v in assigns:
                pools[v] = assigns[v]
        for m in msg_vars:
            if m in assigns:
                val = assigns[m]
                if val in ("TRUE", "FALSE"):
                    msgs[m] = (val == "TRUE")
        steps.append({"pools": pools, "msgs": msgs})
    return steps
