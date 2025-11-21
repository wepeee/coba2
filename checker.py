# checker.py
import subprocess

def run_nuxmv(smv_path):
    """
    Return (ok:boolean, raw_output:str).
    ok=True if all LTLSPEC hold (naive check); else False and output contains counterexample sections.
    """
    try:
        proc = subprocess.run(["nuxmv", smv_path], capture_output=True, text=True)
    except FileNotFoundError:
        return None, "[nuxmv not found] Install nuXmv and ensure it's in PATH."

    out = proc.stdout + "\n" + proc.stderr
    # naive: if "is false" appears => some property failed
    ok = ("is false" not in out)
    return ok, out
