#!/usr/bin/env python3
"""Measure one armed receiver per isolated TCP/SQLite fixture, including unfinished updates."""
import argparse
import bisect
from concurrent.futures import ThreadPoolExecutor
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import platform
import sys
import subprocess
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("links", ROOT / "scripts/verify-session-e2e.py")
links = importlib.util.module_from_spec(spec)
spec.loader.exec_module(links)


class MeasuredLink(links.Forwarder):
    def __init__(self, port, kbit, rtt):
        self.events = []
        self.peak_batch = 0
        super().__init__(port, "session", framed=True, kbit=kbit, rtt=rtt)

    def pump(self, source, target, up):
        try:
            while not self.stop.is_set():
                packet = links.frame(source)
                with self.lock:
                    self.events.append((time.time_ns(), up, len(packet), packet[10]))
                    if not up and packet[4:8] == b"NSR1" and packet[10] in (134, 135, 147) and packet[11] == 0:
                        # The origin stages a single bounded reply. Total is repeated
                        # across fragments and covers metadata plus encoded records.
                        self.peak_batch = max(self.peak_batch, int.from_bytes(packet[40:44], "big"))
                self.send(target, packet)
        except (EOFError, OSError):
            pass
        finally:
            for sock in (source, target):
                try:
                    sock.shutdown(links.socket.SHUT_RDWR)
                except OSError:
                    pass


def session(args, profile, route, index, count):
    kbit, rtt, workload = (10000, .1, "small") if profile == "wan" else (32, .8, "batch")
    if args.guardrails:
        workload = "guards"
    result = dict(mode=args.mode, profile=profile, route=route, session=index,
                  expected=count, samples=[], kbit_s=kbit, rtt_ms=rtt * 1000)
    with tempfile.TemporaryDirectory() as directory:
        child = subprocess.Popen([args.binary, "samples", args.mode, directory, workload, str(count)],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        hops = []
        try:
            origin = int(child.stdout.readline())
            if route == "relay":
                hops.append(links.Forwarder(origin, "session"))
            wire = MeasuredLink(hops[-1].port if hops else origin, kbit, rtt)
            hops.append(wire)
            out, err = child.communicate(f"127.0.0.1:{wire.port}\n", timeout=60 + count * 16)
            result["exit"] = child.returncode
            if child.returncode:
                result["error"] = err[-1500:]
            with wire.lock:
                events = sorted(wire.events)
            times = [event[0] for event in events]
            for line in out.splitlines():
                fields = line.split()
                phase = fields.pop(0) if args.guardrails else "warm"
                head, ns, start, end, *timing = map(int, fields)
                active = events[bisect.bisect_left(times, start):bisect.bisect_right(times, end)]
                useful = 0 if phase == "idle" else (4126 if workload == "batch" else 256)
                if phase == "warm" and args.mode == "live" and any(e[1] for e in active):
                    result["error"] = f"warm receiver issued a request after commit at {head}"
                result["samples"].append(dict(position=head, phase=phase, elapsed_ms=ns / 1e6, useful_bytes=useful,
                    requests_before_apply=sum(e[1] for e in active),
                    frame_bytes_before_apply=sum(e[2] for e in active)))
                if timing:
                    settled, since_previous = timing
                    result["samples"][-1]["apply_to_pass_return_ms"] = settled / 1e6
                    if since_previous:
                        result["samples"][-1]["previous_apply_to_this_commit_ms"] = since_previous / 1e6
            result["peak_staged_batch_bytes"] = wire.peak_batch
            result["frame_bytes"] = sum(e[2] for e in events)
            result["frame_requests"] = sum(e[1] for e in events)
            useful_bytes = sum(s["useful_bytes"] for s in result["samples"])
            if not child.returncode and useful_bytes:
                result["framing_and_control_per_payload_byte"] = (result["frame_bytes"] - useful_bytes) / useful_bytes
        except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
            result["error"] = str(exc)
        finally:
            if child.poll() is None:
                child.kill()
            child.wait()
            for hop in reversed(hops):
                hop.close()
    result["misses"] = count - sum(s["phase"] != "idle" for s in result["samples"])
    result["deadline_misses"] = result["misses"] + sum(
        s["elapsed_ms"] > 10000 for s in result["samples"] if s["phase"] == "warm")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", required=True, choices=["freshness", "live"])
    parser.add_argument("--binary", default=str(ROOT / "target/debug/examples/session_follow"))
    parser.add_argument("--guardrails", action="store_true", help="measure cold, reconnect and 12 s idle windows")
    parser.add_argument("--sessions", type=int, default=6)
    parser.add_argument("--wan", type=int, default=1000)
    parser.add_argument("--slow", type=int, default=100)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if not 1 <= args.sessions <= min(args.wan, args.slow):
        parser.error("each session needs at least one sample in each profile")
    report = dict(revision=subprocess.check_output(["git", "rev-parse", "HEAD"],cwd=ROOT,text=True).strip(),
                  environment=platform.platform(), mode=args.mode, sessions_per_cell=args.sessions,
                  rustc=subprocess.check_output(["rustc", "-V"], text=True).strip(),
                  binary_sha256=hashlib.sha256(Path(args.binary).read_bytes()).hexdigest(),
                  harness_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  command=sys.argv, guardrails=args.guardrails, warm_deadline_ms=10000,
                  dirty=bool(subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT)),
                  transport="loopback TCP, fixture credentials, application-frame shaping", cases=[])
    # Sessions overlap on independent links. Baseline and candidate use the same fixed concurrency.
    for profile, total in [("wan", args.wan), ("slow", args.slow)]:
        for route in ["direct", "relay"]:
            with ThreadPoolExecutor(max_workers=args.sessions) as pool:
                jobs = [pool.submit(session, args, profile, route, i, total // args.sessions + (i < total % args.sessions))
                        for i in range(args.sessions)]
                cases = [job.result() for job in jobs]
            report["cases"].extend(cases)
            args.output.write_text(json.dumps(report, indent=2) + "\n")
            samples = sorted(s["elapsed_ms"] for c in cases for s in c["samples"] if s["phase"] != "idle")
            p95 = samples[math.ceil(len(samples) * .95)-1] if samples else None
            print(profile, route, len(samples), "p95 ms", p95, flush=True)
            if any(c.get("exit") != 0 or c.get("error") or c["deadline_misses"] for c in cases):
                raise SystemExit(f"failed session, inspect {args.output}")


if __name__ == "__main__":
    main()

