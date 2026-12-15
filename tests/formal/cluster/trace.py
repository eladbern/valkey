#!/usr/bin/env python3
"""Print a TLC counterexample as a short list of steps.

Reads TLC output on stdin (or a file argument). For each state it prints the
action name and the variables that changed, skipping noisy variables unless
--all is given.
"""
import re
import sys

NOISY = {"bus", "disk", "dirty", "reports", "rq"}


def parse(text):
    states = []
    cur = None
    for line in text.splitlines():
        m = re.match(r"^State (\d+): <(\S+)", line)
        if m:
            cur = {"n": int(m.group(1)), "action": m.group(2), "vars": {}, "last": None}
            states.append(cur)
            continue
        if cur is None:
            continue
        m = re.match(r"^/\\ (\w+) = (.*)$", line)
        if m:
            cur["last"] = m.group(1)
            cur["vars"][m.group(1)] = m.group(2)
        elif line.strip() and cur["last"] and not line.startswith(("Error", "Progress")):
            cur["vars"][cur["last"]] += " " + line.strip()
        elif not line.strip():
            cur["last"] = None
    return states


def main():
    show_all = "--all" in sys.argv
    args = [a for a in sys.argv[1:] if a != "--all"]
    text = open(args[0]).read() if args else sys.stdin.read()
    for line in text.splitlines():
        if "is violated" in line or line.startswith("Error: ") and "behavior" not in line:
            print(line)
    states = parse(text)
    prev = {}
    for st in states:
        changed = {k: v for k, v in st["vars"].items() if prev.get(k) != v}
        if not show_all:
            changed = {k: v for k, v in changed.items() if k not in NOISY}
        print(f"{st['n']:>3} {st['action']}")
        if st["n"] > 1 or show_all:
            for k, v in changed.items():
                print(f"      {k} = {re.sub(' +', ' ', v)[:200]}")
        prev = st["vars"]


if __name__ == "__main__":
    main()
