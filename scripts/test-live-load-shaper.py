#!/usr/bin/env python3
"""Regression checks for the fixture byte rate and reply counter."""
import importlib.util
from pathlib import Path
import socket
import sys
import threading
import time
import unittest

sys.dont_write_bytecode = True
SPEC = importlib.util.spec_from_file_location(
    "live_load", Path(__file__).with_name("measure-live-load.py"))
LOAD = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(LOAD)


def reply_fragment(offset, total):
    header = bytearray(48)
    header[0:4] = (8192).to_bytes(4, "big")
    header[4:8] = b"NSR1"
    header[10] = 147
    header[40:44] = total.to_bytes(4, "big")
    header[44:48] = offset.to_bytes(4, "big")
    return bytes(header) + bytes(8196 - len(header))


class LoadShaperTests(unittest.TestCase):
    def test_full_rate_fragments_pipeline_through_propagation(self):
        count = 32
        frames = [reply_fragment(index * 8000, count * 8000) for index in range(count)]
        link = LOAD.LoadLink(0, [LOAD.Pacer(10000), LOAD.Pacer(10000)])
        try:
            ingress, source = socket.socketpair()
            target, egress = socket.socketpair()
            with ingress, source, target, egress:
                egress.settimeout(3)
                pump = threading.Thread(target=link.pump, args=(source, target, False))

                def publish():
                    ingress.sendall(b"".join(frames))
                    ingress.shutdown(socket.SHUT_WR)

                sender = threading.Thread(target=publish)
                start = time.monotonic()
                pump.start()
                sender.start()
                actual = [LOAD.LINKS.frame(egress) for _ in frames]
                elapsed = time.monotonic() - start
                sender.join()
                pump.join()
            self.assertEqual(actual, frames)
            ideal = sum(map(len, frames)) / 1_250_000 + 0.05
            self.assertLess(elapsed, ideal + 0.30)
            stats = link.stats()
            self.assertEqual(stats["encoded_replies"], 1)
            self.assertEqual(stats["peak_encoded_reply_bytes"], count * 8000)
            self.assertLessEqual(stats["peak_proxy_frame_bytes_down"], LOAD.MAX_IN_FLIGHT_BYTES)
        finally:
            link.close()

    def test_staged_reply_counts_only_first_fragment(self):
        self.assertEqual(LOAD.LINKS.record_reply_staged_bytes(reply_fragment(0, 16000)), 16000)
        self.assertIsNone(LOAD.LINKS.record_reply_staged_bytes(reply_fragment(8000, 16000)))


if __name__ == "__main__":
    unittest.main()
