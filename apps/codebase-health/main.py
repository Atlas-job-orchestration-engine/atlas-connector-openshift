"""Atlas codebase health: scans the Atlas source tree baked into this image at build time and
reports size per module, test coverage indicators (test classes / @Test methods), TODO/FIXME
markers, the largest files, Flyway migrations and the ADR ledger. Ends with ATLAS_RESULT {json}."""
import json
import os
import re
import sys
from collections import Counter, defaultdict

ROOT = os.environ.get("SOURCE_ROOT", "/src")
MAX_TODOS = int(os.environ.get("MAX_TODOS", "1000"))


def lines(path):
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            return f.read().splitlines()
    except OSError:
        return []


def main():
    print(f"[1/3] scanning {ROOT}", flush=True)
    modules = defaultdict(lambda: Counter())
    largest, todos, migrations = [], [], []
    for dirpath, _, files in os.walk(ROOT):
        for name in files:
            path = os.path.join(dirpath, name)
            rel = os.path.relpath(path, ROOT)
            module = rel.split(os.sep)[0]
            if name.endswith(".java"):
                text = lines(path)
                code = [l for l in text if l.strip() and not l.strip().startswith(("//", "*", "/*", "import "))]
                is_test = f"{os.sep}test{os.sep}" in rel
                m = modules[module]
                m["files"] += 1
                m["testFiles" if is_test else "mainFiles"] += 1
                m["testLoc" if is_test else "mainLoc"] += len(code)
                m["testMethods"] += sum(1 for l in text if l.strip() == "@Test")
                largest.append((len(code), rel))
                for i, l in enumerate(text, 1):
                    if re.search(r"\b(TODO|FIXME|XXX)\b", l):
                        todos.append(f"{rel}:{i}")
            elif name.endswith(".sql") and "db/migration" in rel:
                migrations.append(rel)
    print(f"      {sum(m['files'] for m in modules.values())} Java files in {len(modules)} modules", flush=True)

    print("[2/3] reading the decision ledger", flush=True)
    adr = Counter()
    for l in lines(os.path.join(ROOT, "docs", "DECISIONS.md")):
        m = re.match(r"\|\s*ADR-\d+\w*\s*\|.*\|\s*([^|]+?)\s*\|[^|]*\|\s*$", l)
        if m:
            status = m.group(1).split()[0].strip("*").rstrip(";,:")
            adr[status] += 1

    print("[3/3] report\n", flush=True)
    print("=" * 72)
    print(" ATLAS CODEBASE HEALTH")
    print("=" * 72)
    print(f" {'module':<28}{'main LOC':>9}{'test LOC':>9}{'tests':>7}{'test/main':>11}")
    for name, m in sorted(modules.items()):
        ratio = m["testLoc"] / m["mainLoc"] if m["mainLoc"] else 0
        print(f" {name:<28}{m['mainLoc']:>9}{m['testLoc']:>9}{m['testMethods']:>7}{ratio:>11.2f}")
    total_main = sum(m["mainLoc"] for m in modules.values())
    total_test = sum(m["testLoc"] for m in modules.values())
    tests = sum(m["testMethods"] for m in modules.values())
    print(f" {'TOTAL':<28}{total_main:>9}{total_test:>9}{tests:>7}{(total_test / total_main if total_main else 0):>11.2f}")
    print("\n largest files")
    for n, rel in sorted(largest, reverse=True)[:5]:
        print(f"   {n:>5}  {rel}")
    print(f"\n TODO/FIXME markers {len(todos)}" + ("".join(f"\n   {t}" for t in todos[:5])))
    vendors = Counter(p.split("db/migration/")[1].split(os.sep)[0] for p in migrations)
    print(f" Flyway migrations  " + ", ".join(f"{v}: {n}" for v, n in sorted(vendors.items())))
    print(" ADR ledger         " + ", ".join(f"{k} {v}" for k, v in adr.most_common()))
    print("=" * 72)

    result = {"app": "codebase-health", "modules": {k: dict(v) for k, v in sorted(modules.items())},
              "mainLoc": total_main, "testLoc": total_test, "testMethods": tests,
              "testToMainRatio": round(total_test / total_main, 2) if total_main else 0,
              "todos": len(todos), "migrations": dict(vendors), "adrStatus": dict(adr),
              "largest": [{"loc": n, "file": f} for n, f in sorted(largest, reverse=True)[:5]]}
    print("ATLAS_RESULT " + json.dumps(result, separators=(",", ":")), flush=True)
    if len(todos) > MAX_TODOS:
        print(f"{len(todos)} TODO/FIXME markers exceed the limit {MAX_TODOS}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
