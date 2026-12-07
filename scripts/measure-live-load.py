#!/usr/bin/env python3
"""Measure LivePage fanout and competing scopes with bounded shaped links."""
import argparse
import gzip
import hashlib
import importlib.util
import json
import math
from pathlib import Path
import platform
import os
import queue
import resource
import socket
import subprocess
import sys
import tempfile
import threading
import time

sys.dont_write_bytecode = True

ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("links", ROOT / "scripts/verify-session-e2e.py")
LINKS = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(LINKS)
PAGE_CAP = 192 * 1024
WIRE_FRAME_CAP = 1024 * 1024 + 4
MAX_IN_FLIGHT_BYTES = 2 * WIRE_FRAME_CAP
MAX_IN_FLIGHT_FRAMES = 16 * 1024


class Pacer:
    """Reserve a frame at the link's fixed rate before its propagation delay."""

    def __init__(self, kbit):
        self.rate = kbit * 1000 / 8
        self.available = 0
        self.lock = threading.Lock()

    def reserve(self, size):
        with self.lock:
            self.available = max(time.monotonic(), self.available) + size / self.rate
            return self.available + .050


class LoadLink(LINKS.Forwarder):
    """Shape fixture frames with independent serialization and propagation."""

    def __init__(self, upstream, pacers):
        self.pacers = pacers
        self.forwarded = [0, 0]
        self.pending = [0, 0]
        self.peak_pending = [0, 0]
        self.peak_staged = 0
        self.page_encodes = 0
        super().__init__(upstream, "session", framed=True)

    def pump(self, source, target, up):
        direction = int(up)
        messages = queue.Queue(maxsize=MAX_IN_FLIGHT_FRAMES)
        credit = threading.BoundedSemaphore(MAX_IN_FLIGHT_FRAMES)
        space = threading.Condition(self.lock)
        eof = threading.Event()

        def deliver():
            try:
                while not self.stop.is_set():
                    try:
                        due, data = messages.get(timeout=.05)
                    except queue.Empty:
                        if eof.is_set():
                            return
                        continue
                    if self.stop.wait(max(0, due - time.monotonic())):
                        return
                    target.sendall(data)
                    with space:
                        self.forwarded[direction] += len(data)
                        self.pending[direction] -= len(data)
                        space.notify()
                    credit.release()
            except OSError:
                pass
            finally:
                for sock in (source, target):
                    try:
                        sock.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass

        sender = threading.Thread(target=deliver, daemon=True)
        sender.start()
        try:
            while not self.stop.is_set():
                if not credit.acquire(timeout=.05):
                    if not sender.is_alive():
                        break
                    continue
                with space:
                    space.wait_for(
                        lambda: self.pending[direction] <= MAX_IN_FLIGHT_BYTES - WIRE_FRAME_CAP
                        or self.stop.is_set() or not sender.is_alive(),
                        timeout=.05,
                    )
                    if self.stop.is_set() or not sender.is_alive():
                        break
                    if self.pending[direction] > MAX_IN_FLIGHT_BYTES - WIRE_FRAME_CAP:
                        credit.release()
                        continue
                data = LINKS.frame(source)
                due = self.pacers[direction].reserve(len(data))
                with self.lock:
                    self.pending[direction] += len(data)
                    self.peak_pending[direction] = max(
                        self.peak_pending[direction], self.pending[direction])
                    staged = None if up else LINKS.record_reply_staged_bytes(data)
                    if staged is not None:
                        self.page_encodes += 1
                        self.peak_staged = max(self.peak_staged, staged)
                messages.put_nowait((due, data))
        except (EOFError, OSError):
            pass
        finally:
            eof.set()
            sender.join(timeout=25)

    def stats(self):
        with self.lock:
            return dict(
                wire_bytes_to_reader=self.forwarded[0],
                wire_bytes_to_origin=self.forwarded[1],
                peak_proxy_frame_bytes_down=self.peak_pending[0],
                peak_proxy_frame_bytes_up=self.peak_pending[1],
                peak_encoded_reply_bytes=self.peak_staged,
                encoded_replies=self.page_encodes,
            )


def percentiles(values, expected):
    ordered = sorted(values)
    return {f"p{round(p * 100)}_ms": ordered[math.ceil(p * expected) - 1]
            if expected and len(ordered) >= math.ceil(p * expected) else None
            for p in (.50, .95, .99)}


def linux_cpu():
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def parse_trace(text, case, count, readers, cut, drain_slow):
    summary = {}
    commits = {}
    applied = [[] for _ in range(readers)]
    elapsed = []
    cut_at = None
    started = None
    for line in text.splitlines():
        event, *fields = line.split()
        row = list(map(int, fields))
        if event == "start":
            started, = row
        elif event == "commit":
            pos, stamp = row
            assert pos not in commits
            commits[pos] = stamp
        elif event == "apply":
            reader, pos, stamp, size = row
            applied[reader].append(dict(position=pos, monotonic_ns=stamp, bytes=size))
        elif event == "reader":
            reader, pos, target, opens, heads, pages, source_ns = row
            summary[reader] = dict(head=pos, target=target, source_views=opens,
                                   source_heads=heads, source_pages=pages, source_ns=source_ns)
        elif event == "cut":
            _, cut_at = row
        else:
            raise ValueError(f"unknown observation {event}")
    assert started is not None and len(commits) == count and len(summary) == readers
    for reader in range(readers):
        receipt = summary[reader]
        rows = applied[reader]
        assert [r["position"] for r in rows] == list(range(1, receipt["head"] + 1))
        if reader != cut or drain_slow:
            assert receipt["head"] == receipt["target"]
        receipt["applied"] = rows
        receipt["applied_payload_bytes"] = sum(r["bytes"] for r in rows)
        receipt["after_cut_records"] = sum(r["monotonic_ns"] > cut_at for r in rows) if cut_at else None
        if case == "pair" and reader == 1:
            receipt["history_finish_ms"] = ((rows[-1]["monotonic_ns"] - started) / 1e6
                                              if receipt["head"] == receipt["target"] else None)
            receipt["history_records_during_foreground"] = sum(
                started <= row["monotonic_ns"] <= commits[count] for row in rows)
        else:
            receipt["elapsed_ms"] = [
                (row["monotonic_ns"] - commits[row["position"]]) / 1e6 for row in rows
            ]
            assert all(duration >= 0 for duration in receipt["elapsed_ms"])
            if reader != cut:
                elapsed.extend(receipt["elapsed_ms"])
    if case == "pair" and cut is not None:
        assert cut_at and 0 < summary[cut]["head"] < summary[cut]["target"], summary[cut]["head"]
        assert summary[1 - cut]["after_cut_records"] > 0
    eligible = (1 if case == "pair" else readers) - (
        int(cut is not None) if case == "fanout" else int(cut == 0))
    expected = eligible * count
    slow_drain_ms = None
    if drain_slow:
        assert cut is not None and cut_at is None
        slow_drain_ms = (applied[cut][-1]["monotonic_ns"] - commits[count]) / 1e6
        assert slow_drain_ms >= 0
    return dict(slow_drain_ms=slow_drain_ms,
                commit_ns=commits, start_ns=started, cut_ns=cut_at,
                readers=list(summary.values()), healthy_expected=expected,
                healthy_observed=len(elapsed), healthy_elapsed_ms=elapsed,
                **percentiles(elapsed, expected))


def run_case(args, case, readers, cut, session):
    pair = case == "pair"
    count = args.pair_count if pair else args.fanout_count
    cadence = 1000 if pair else 40
    size = 256 if pair else 1024
    interrupt = None if args.drain_slow else cut
    report = dict(workload=case, audience=readers, cut_reader=interrupt, session=session,
                  shaped_slow_reader=cut if not pair else None,
                  count=count, cadence_ms=cadence, payload_bytes=size,
                  history_page_kib=args.history_page_kib if pair and readers == 2 else None)
    with tempfile.TemporaryDirectory() as temp:
        command = [str(args.binary), "load", temp, case, str(count), str(cadence),
                   str(size), str(readers), str(interrupt) if interrupt is not None else "none",
                   str(args.history_page_kib)]
        cpu_start = linux_cpu()
        child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, text=True)
        hops = []
        try:
            ports = [int(child.stdout.readline()) for _ in range(readers)]
            shared = [Pacer(10000), Pacer(10000)]
            for reader, port in enumerate(ports):
                rate = 32 if not pair and reader == cut else 10000
                pacers = shared if pair else [Pacer(rate), Pacer(rate)]
                hops.append(LoadLink(port, pacers))
            out, err = child.communicate("".join(f"127.0.0.1:{link.port}\n" for link in hops),
                                         timeout=(180 if pair else 75) + count)
            report["exit"] = child.returncode
            if child.returncode:
                raise RuntimeError(err[-2500:])
            report.update(parse_trace(out, case, count, readers, cut, args.drain_slow))
        except (OSError, ValueError, AssertionError, RuntimeError, subprocess.TimeoutExpired) as exc:
            report["error"] = str(exc) or type(exc).__name__
        finally:
            if child.poll() is None:
                child.kill()
            child.wait()
            for link in hops:
                link.close()
            report["rust_process_cpu_seconds"] = linux_cpu() - cpu_start
            if child.returncode and not child.stderr.closed:
                stderr = child.stderr.read().strip()
                if stderr:
                    report["fixture_stderr"] = stderr[-2500:]
            report["links"] = [link.stats() for link in hops]
    if not report.get("error"):
        for reader, stats in zip(report["readers"], report["links"], strict=True):
            if reader["head"] and not stats["encoded_replies"]:
                report["error"] = "applied records lacked an observed encoded reply"
            if (stats["peak_encoded_reply_bytes"] > PAGE_CAP
                or max(stats["peak_proxy_frame_bytes_down"], stats["peak_proxy_frame_bytes_up"])
                > MAX_IN_FLIGHT_BYTES):
                report["error"] = "receive or reply staging exceeded the stated cap"
    return report


def save(args, report):
    path = args.output.with_suffix(args.output.suffix + ".tmp")
    if args.output.suffix == ".gz":
        with path.open("wb") as compressed:
            with gzip.GzipFile(filename="", mode="wb", fileobj=compressed, mtime=0) as stream:
                stream.write(json.dumps(report, separators=(",", ":")).encode() + b"\n")
    else:
        path.write_text(json.dumps(report, indent=2) + "\n")
    path.replace(args.output)


def grouped(cases):
    cells = {}
    for case in cases:
        if "error" not in case:
            name = (case["workload"], case["audience"], case["cut_reader"],
                    case["shaped_slow_reader"])
            cells.setdefault(name, []).append(case)
    output = []
    for (workload, audience, cut, slow), cell in cells.items():
        tracks = [reader for case in cell for reader in case["readers"]]
        links = [link for case in cell for link in case["links"]]
        latencies = [ms for case in cell for ms in case["healthy_elapsed_ms"]]
        expected = sum(case["healthy_expected"] for case in cell)
        commits = sum(case["count"] for case in cell)
        result = dict(
            workload=workload, audience=audience, cut_reader=cut, shaped_slow_reader=slow,
            sessions=len(cell),
            expected=expected, observed=len(latencies), source_commits=commits,
            origin_source_views_per_commit=sum(r["source_views"] for r in tracks) / commits,
            origin_source_heads_per_commit=sum(r["source_heads"] for r in tracks) / commits,
            origin_source_pages_per_commit=sum(r["source_pages"] for r in tracks) / commits,
            origin_encoded_replies_per_commit=sum(r["encoded_replies"] for r in links) / commits,
            origin_source_call_elapsed_ms=sum(r["source_ns"] for r in tracks) / 1e6,
            rust_process_cpu_seconds=sum(case["rust_process_cpu_seconds"] for case in cell),
            bytes_to_readers=sum(r["wire_bytes_to_reader"] for r in links),
            bytes_to_origin=sum(r["wire_bytes_to_origin"] for r in links),
            payload_bytes_applied=sum(r["applied_payload_bytes"] for r in tracks),
            peak_encoded_reply_bytes=max(r["peak_encoded_reply_bytes"] for r in links),
            peak_proxy_bytes_down=max(r["peak_proxy_frame_bytes_down"] for r in links),
            peak_proxy_bytes_up=max(r["peak_proxy_frame_bytes_up"] for r in links),
            **percentiles(latencies, expected),
        )
        if workload == "pair" and audience == 2:
            background = [case["readers"][1] for case in cell]
            result["history_finish_ms"] = [r["history_finish_ms"] for r in background]
            result["history_records_during_foreground"] = [
                r["history_records_during_foreground"] for r in background
            ]
        output.append(result)
    return output


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/examples/session_follow")
    parser.add_argument("--workload", choices=["pair", "fanout", "all"], default="all")
    parser.add_argument("--sessions", type=int, default=3)
    parser.add_argument("--pair-count", type=int, default=15)
    parser.add_argument("--fanout-count", type=int, default=60)
    parser.add_argument("--history-page-kib", type=int, default=128)
    parser.add_argument("--no-interruptions", action="store_true")
    parser.add_argument("--drain-slow", action="store_true",
                        help="run only the 50-reader slow case and let every reader converge")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if min(args.sessions, args.pair_count, args.fanout_count) < 1:
        parser.error("counts must be positive")
    if not 16 <= args.history_page_kib <= 128:
        parser.error("history pages must be between 16 and 128 KiB")
    if not args.no_interruptions and args.pair_count < 4:
        parser.error("interruption runs need at least four foreground updates")
    if args.drain_slow and args.workload != "fanout":
        parser.error("--drain-slow requires --workload fanout")
    report = dict(revision=subprocess.check_output(["git", "rev-parse", "HEAD"],
                                                   cwd=ROOT, text=True).strip(),
                  environment=platform.platform(), machine=platform.machine(),
                  cpu_count=len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity")
                  else os.cpu_count(),
                  nproc=int(subprocess.check_output(["nproc"], text=True).strip())
                  if platform.system() == "Linux" else None,
                  dirty=bool(subprocess.check_output(["git", "status", "--porcelain"],
                                                      cwd=ROOT)),
                  rustc=subprocess.check_output(["rustc", "-V"], text=True).strip(),
                  binary_sha256=hashlib.sha256(args.binary.read_bytes()).hexdigest(),
                  harness_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  command=vars(args) | {"binary": str(args.binary), "output": str(args.output)},
                  profile=dict(rtt_ms=100, healthy_kbit_s=10000, slow_kbit_s=32,
                               cap_page_bytes=PAGE_CAP,
                               proxy_frames_per_direction=MAX_IN_FLIGHT_FRAMES,
                               proxy_bytes_per_direction=MAX_IN_FLIGHT_BYTES,
                               cap_wire_frame_bytes=WIRE_FRAME_CAP), cases=[])
    cells = []
    if args.workload in ("all", "pair"):
        cells.extend([("pair", 1, None), ("pair", 2, None)])
        if not args.no_interruptions:
            cells.extend([("pair", 2, 0), ("pair", 2, 1)])
    if args.drain_slow:
        cells.append(("fanout", 50, 49))
    elif args.workload in ("all", "fanout"):
        cells.extend(("fanout", readers, cut) for readers in (1, 10, 50)
                     for cut in (None, readers - 1))
    for session in range(args.sessions):
        sequence = cells if session % 2 == 0 else reversed(cells)
        for case, readers, cut in sequence:
            result = run_case(args, case, readers, cut, session)
            report["cases"].append(result)
            report["summary"] = grouped(report["cases"])
            save(args, report)
            print(case, readers, cut, session, result.get("healthy_observed"),
                  result.get("p95_ms"), result.get("error", ""), flush=True)
            if result.get("error"):
                raise SystemExit(f"fixture failed; inspect {args.output}")


if __name__ == "__main__":
    main()
