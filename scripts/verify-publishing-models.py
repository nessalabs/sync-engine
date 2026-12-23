#!/usr/bin/env python3
"""Check the publishing, shared log, outbox and local copy models, wider bounds and their controls with pinned TLC."""
import argparse
import concurrent.futures
import hashlib
import json
import re
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
MODELS = ROOT / "docs/state/tla"
JAR_SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
OWNERS = {
    "published-item": "PublishedItem",
    "publishing-run": "PublishingRun",
    "shelf-read": "ShelfRead",
    "shared-log": "SharedLog",
    "shared-log-carry": "SharedLogCarry",
    "outbox": "Outbox",
    "local-copy": "LocalCopy",
}
WIDER = [
    (
        "published-item",
        {"TurnsOn": 1, "TurnsOff": 1, "Failures": 2, "Stops": 1},
        ["NothingAfterOff", "StoppedElsewhereStays"],
    ),
    (
        "published-item",
        {"TurnsOff": 1, "Stops": 1, "Fades": 1, "LateWrites": 1},
        [],
    ),
    ("published-item", {"Changes": 3, "LateWrites": 1}, []),
    ("published-item", {"Restores": 1}, []),
    ("publishing-run", {"TurnsOff": 1, "Failures": 1}, []),
    ("publishing-run", {"TurnsOn": 2, "TurnsOff": 1, "Failures": 1}, []),
    ("publishing-run", {"TurnsOn": 2, "LateWrites": 1}, []),
    ("shelf-read", {"Reads": "{1, 2}", "MaxSpans": 3, "MaxRevisions": 3, "MaxForgets": 2}, []),
    ("shared-log-carry", {"MaxLost": 2, "MaxGen": 3}, []),
    ("shared-log-carry", {"OutsideSaves": "TRUE"}, []),
    ("shared-log-carry", {"SlowSwap": "TRUE", "TooLarge": "TRUE"}, []),
    ("shared-log-carry", {"LogGoesBack": "TRUE", "SlowSwap": "TRUE", "MaxLost": 2}, []),
    ("shared-log-carry", {"SlowSwap": "TRUE", "Unsaved": "TRUE", "MaxLost": 2, "MaxGen": 3}, []),
    ("outbox", {"Changes": 3, "MaxForgets": 1, "DiskFails": "TRUE", "Bad": "{1}", "LooksAgain": "TRUE"}, []),
    ("outbox", {"Windows": "{1, 2, 3}", "MaxForgets": 1, "Bad": "{1}", "LooksAgain": "TRUE"}, []),
    ("outbox", {"Windows": "{1, 2, 3}", "Changes": 3}, []),
    ("outbox", {"Blind": "TRUE", "Bad": "{1}", "LooksAgain": "TRUE"}, []),
    ("local-copy", {"Windows": "{1, 2}", "MaxTurns": 2, "Late": "TRUE"}, []),
    ("local-copy", {"Windows": "{1, 2}", "Changes": 2, "MaxTurns": 0}, []),
    ("local-copy", {"Windows": "{1, 2}", "MaxTurns": 0, "MaxClears": 1, "Late": "TRUE"}, []),
    ("local-copy", {"Windows": "{1, 2}", "MaxTurns": 1, "MaxClears": 2}, []),
]


def configured(text, bounds, rules):
    for name, value in bounds.items():
        text, found = re.subn(rf"(?m)^(.*\b{name} = ).*$", rf"\g<1>{value}", text)
        if found != 1:
            raise SystemExit(f"{name} is not a bound")
    return text + "".join(f"INVARIANT {rule}\n" for rule in rules)


def only(config, rule):
    return "".join(
        line
        for line in config.splitlines(keepends=True)
        if line.split()[0] not in ("INVARIANT", "PROPERTY") or line.split()[1] == rule
    )


def check(jar, case):
    with tempfile.TemporaryDirectory(prefix="publishing-tlc-") as temp:
        folder = Path(temp)
        spec = folder / f"{case['model']}.tla"
        config = folder / f"{case['model']}.cfg"
        spec.write_text(case["spec"])
        config.write_text(case["config"])
        run = subprocess.run(
            ["java", f"-Djava.io.tmpdir={temp}", "-XX:+UseParallelGC", "-Xmx3g", "-cp", str(jar), "tlc2.TLC"]
            + ["-workers", "1", "-metadir", str(folder / "states")]
            + ["-config", str(config), str(spec)],
            cwd=folder,
            text=True,
            capture_output=True,
            timeout=600,
        )
    broken = re.search(r"Error: Invariant (\w+) is violated", run.stdout)
    broken = broken and broken[1]
    if "Temporal properties were violated" in run.stdout:
        broken = case["temporal"]
    states = re.findall(r"([\d,]+) distinct states found", run.stdout)
    clean = run.returncode == 0 and "No error has been found" in run.stdout
    passed = broken == case["breaks"] if case["breaks"] else clean
    result = {
        "model": case["model"],
        "case": case["name"],
        "expected": case["breaks"],
        "broke": broken,
        "states": int(states[-1].replace(",", "")) if states else None,
        "passed": passed,
    }
    if not passed:
        result["output"] = run.stdout[-3000:]
    return result


def cases():
    controls = [
        control
        for name in ("controls.json", "wide-controls.json")
        for control in json.loads((ROOT / "verification/state-models" / name).read_text())
    ]
    for owner, model in OWNERS.items():
        spec = (MODELS / f"{model}.tla").read_text()
        config = (MODELS / f"{model}.cfg").read_text()
        base = {"model": model, "spec": spec, "config": config, "breaks": None, "temporal": None}
        yield {**base, "name": "baseline"}
        for wide, bounds, rules in WIDER:
            if wide == owner:
                yield {**base, "name": "wider", "config": configured(config, bounds, rules)}
        mine = [control for control in controls if control["owner"] == owner]
        if not mine:
            raise SystemExit(f"{owner} has no controls")
        for control in mine:
            if spec.count(control["from"]) != 1:
                raise SystemExit(f"{control['name']} must match exactly once")
            broken = spec.replace(control["from"], control["to"])
            yield {
                **base,
                "name": control["name"],
                "spec": broken,
                "config": configured(
                    only(config, control["rule"]), control.get("bounds", {}), []
                ),
                "breaks": control["rule"],
                "temporal": control["rule"] if f"PROPERTY {control['rule']}" in config else None,
            }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jar", type=Path, required=True)
    parser.add_argument("--jobs", type=int, default=3)
    arguments = parser.parse_args()
    jar = arguments.jar.resolve()
    if hashlib.sha256(jar.read_bytes()).hexdigest() != JAR_SHA256:
        raise SystemExit("use the official TLC v1.7.4 release")
    with concurrent.futures.ThreadPoolExecutor(arguments.jobs) as pool:
        longest_first = sorted(cases(), key=lambda case: case["name"] != "wider")
        results = list(pool.map(lambda case: check(jar, case), longest_first))
    print(json.dumps(results, indent=1))
    raise SystemExit(0 if all(result["passed"] for result in results) else 1)


if __name__ == "__main__":
    main()
