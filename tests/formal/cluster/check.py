#!/usr/bin/env python3
"""Run the TLC models listed in models.json and compare with the expected result.

Usage: check.py [--suite pr|nightly] [--model NAME ...]

Each model entry has:
  name     config file models/<name>.cfg
  suites   suites that run it ("pr", "nightly")
  expect   "pass", or "violation:<Invariant>" for a known issue
  mode     "bfs" (exhaustive) or "simulate" (random behaviors)
  timeout  seconds; a bfs run that times out without an error counts as pass
           only if "partial_ok" is true
  args     extra TLC arguments

Exits non-zero if any model gives a result other than the expected one.
Writes a markdown summary to $GITHUB_STEP_SUMMARY when it is set.
"""
import argparse
import json
import os
import re
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))


def run_model(m):
    cmd = [os.path.join(HERE, "run.sh"), m["name"]]
    if m.get("mode") == "simulate":
        cmd += ["-simulate", "num=%d" % m.get("traces", 2000), "-depth", str(m.get("depth", 100))]
    cmd += m.get("args", [])
    start = time.time()
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=m.get("timeout", 600))
        text = out.stdout + out.stderr
        timed_out = False
    except subprocess.TimeoutExpired as e:
        text = (e.stdout or b"").decode() if isinstance(e.stdout, bytes) else (e.stdout or "")
        timed_out = True
    secs = int(time.time() - start)
    viol = re.search(r"Invariant (\w+) is violated", text)
    if viol:
        result = "violation:" + viol.group(1)
    elif "No error has been found" in text:
        result = "pass"
    elif m.get("mode") == "simulate" and "Finished in" in text and "Error:" not in text:
        result = "pass"
    elif timed_out:
        result = "timeout"
    elif "Error:" in text:
        result = "error"
    else:
        result = "unknown"
    states = re.findall(r"([\d,]+) distinct states found", text)
    return result, secs, states[-1] if states else "?", text


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--suite", default="pr")
    ap.add_argument("--model", action="append")
    ap.add_argument("--logs", default=os.environ.get("TLC_LOG_DIR", "/tmp/tlc-logs"))
    args = ap.parse_args()
    os.makedirs(args.logs, exist_ok=True)
    models = json.load(open(os.path.join(HERE, "models.json")))
    if args.model:
        models = [m for m in models if m["name"] in args.model]
    else:
        models = [m for m in models if args.suite in m["suites"]]

    rows, failed = [], []
    for m in models:
        result, secs, states, text = run_model(m)
        log = os.path.join(args.logs, "%s-%s.log" % (m["name"], m.get("mode", "bfs")))
        open(log, "w").write(text)
        ok = result == m["expect"] or (result == "timeout" and m.get("partial_ok"))
        rows.append((m["name"], m["expect"], result, secs, states, ok))
        print(f"{'OK  ' if ok else 'FAIL'} {m['name']}: expected {m['expect']}, got {result} "
              f"({secs}s, {states} states)", flush=True)
        if not ok:
            failed.append((m, result, text))

    summary = ["| model | expected | result | time | states |", "|---|---|---|---|---|"]
    for name, exp, res, secs, states, ok in rows:
        mark = "" if ok else " :x:"
        summary.append(f"| {name} | {exp} | {res}{mark} | {secs}s | {states} |")
    for m, result, text in failed:
        summary.append(f"\n### {m['name']}: {result}\n")
        if result.startswith("violation"):
            tr = subprocess.run([sys.executable, os.path.join(HERE, "trace.py")],
                                input=text, capture_output=True, text=True).stdout
            summary.append("```\n" + tr[-20000:] + "\n```")
        elif m["expect"].startswith("violation"):
            summary.append("A known issue no longer reproduces. If a fix landed, update "
                           "models.json and KNOWN.md.")
    md = "\n".join(summary)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        open(os.environ["GITHUB_STEP_SUMMARY"], "a").write(md + "\n")
    print(md)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
