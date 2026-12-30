"""Runs the real programs and talks to them over TCP and multicast.

Usage: test_exchange.py BUILD_DIR   (ctest does this)
"""

import os
import random
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import time
import unittest

BUILD = ""
DOLLAR = 10**8
BUY, SELL = 0, 1
GTC, IOC, FOK = 0, 1, 2
EXEC = ["New", "PartialFill", "Fill", "Canceled", "Rejected", "Modified"]
UNKNOWN_SYMBOL, UNKNOWN_ORDER, ENGINE_DOWN = 1, 10, 42
SLOW = float(os.environ.get("EXSIM_SLOW", "1"))  # sanitizer builds need more time


class Report:
    def __init__(self, raw):
        (self.cid, self.order_id, self.trade_id, _, self.price, self.account, self.symbol,
         self.qty, self.leaves, self.cum, kind, self.side, self.reason) = struct.unpack(
             "<QQQQqIIIIIBBH", raw)
        self.type = EXEC[kind]

    def __repr__(self):
        return f"<{self.type} cid={self.cid} qty={self.qty} leaves={self.leaves} why={self.reason}>"


class Client:
    def __init__(self, port, account, logon=True):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.buf = b""
        self.accepted = None
        if logon:
            self.s.sendall(struct.pack("<HBBI", 8, 1, 2, account))
            _, _, _, self.accepted, self.reason = struct.unpack("<HBBHH", self._read(8))

    def _read(self, n, timeout=5):
        self.s.settimeout(timeout * SLOW)
        while len(self.buf) < n:
            data = self.s.recv(1 << 16)
            if not data:
                raise ConnectionError("closed")
            self.buf += data
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def new(self, cid, side, price, qty, symbol=1, tif=GTC, type_=0):
        self.s.sendall(struct.pack("<HBBIQqIBBBB", 32, 2, 2, symbol, cid, price, qty, side, type_,
                                   tif, 0))

    def cancel(self, cid, order_id, symbol=1):
        self.s.sendall(struct.pack("<HBBIQQ", 24, 3, 2, symbol, cid, order_id))

    def report(self, timeout=5):
        return Report(self._read(72, timeout)[8:])

    def nothing_for(self, seconds):
        try:
            return not self.report(seconds / SLOW)
        except socket.timeout:
            return True

    def close(self):
        self.s.close()


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class ExchangeTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="exsim-")
        self.name = f"exsim-e2e-{os.getpid()}-{random.randrange(10**9)}"
        self.port, self.md, self.recovery = free_port(), free_port() % 50000 + 10000, free_port()
        self.procs, self.clients = [], []
        self.engine_args = ["--shards", "2", "--symbols", "8", "--durability", "async"]

    def client(self, account, **kw):
        c = Client(self.port, account, **kw)
        self.clients.append(c)
        return c

    def tearDown(self):
        for c in self.clients:
            c.close()
        for p in self.procs:
            if p.poll() is None:
                p.kill()
            p.communicate()
        shutil.rmtree(self.dir)
        try:
            os.unlink(f"/dev/shm/{self.name}")
        except FileNotFoundError:
            pass

    def start(self, program, *args, ready):
        p = subprocess.Popen([os.path.join(BUILD, program), *args], stdout=subprocess.PIPE,
                             stderr=subprocess.STDOUT, text=True, cwd=self.dir)
        self.procs.append(p)
        p.head = ""
        while ready not in p.head:
            line = p.stdout.readline()
            if not line:
                self.fail(f"{program} stopped: {p.head}")
            p.head += line
        return p

    def engine(self):
        return self.start("matching_engine", "--instance", self.name, "--md-port", str(self.md),
                          "--md-recovery-port", str(self.recovery), *self.engine_args,
                          ready="ready:")

    def gateway(self, *extra):
        return self.start("order_gateway", "--instance", self.name, "--port", str(self.port),
                          "--rate-limit", "0", *extra, ready="connected")

    def md_client(self, *extra):
        return self.start("md_client", "--shards", "2", "--port", str(self.md), "--recovery-port",
                          str(self.recovery), "--quiet-ms", str(int(1000 * SLOW)), *extra,
                          ready="listening")

    def stop(self, p):
        p.send_signal(signal.SIGTERM)
        out = p.communicate(timeout=20 * SLOW)[0]
        self.assertEqual(p.returncode, 0, p.head + out)
        return out

    @staticmethod
    def books(text):
        """{(shard, symbol): (next sequence, digest)} for books with orders or history."""
        return {(int(m[1]), int(m[3])): (int(m[2]), m[4]) for m in re.finditer(
            r"book shard=(\d+) next=(\d+) symbol=(\d+).*digest=(\w+)", text)}

    # ------------------------------------------------------------------------

    def test_trading_between_two_clients(self):
        engine, _ = self.engine(), self.gateway()
        a, b = self.client(1), self.client(2)
        a.new(7, BUY, 100 * DOLLAR, 10)
        resting = a.report()
        self.assertEqual(resting.type, "New")

        b.new(8, SELL, 100 * DOLLAR, 4)
        self.assertEqual(b.report().type, "New")
        self.assertEqual(b.report().type, "Fill")
        fill = a.report()  # the resting side is told too
        self.assertEqual((fill.type, fill.cid, fill.leaves, fill.cum), ("PartialFill", 7, 6, 4))

        b.cancel(9, resting.order_id)  # not b's order
        r = b.report()
        self.assertEqual((r.type, r.reason), ("Rejected", UNKNOWN_ORDER))
        self.assertTrue(a.nothing_for(0.2))

        a.new(10, BUY, 100 * DOLLAR, 1, symbol=1000)  # used to crash the engine
        self.assertEqual(a.report().reason, UNKNOWN_SYMBOL)
        for symbol in range(8):  # every symbol works, whichever shard owns it
            a.new(20 + symbol, BUY, 50 * DOLLAR, 1, symbol=symbol)
            self.assertEqual(a.report().type, "New")
        self.stop(engine)

    def test_gateway_protects_itself(self):
        self.engine(), self.gateway()
        good = self.client(1)
        for garbage in (b"\xff" * 100, b"\0" * 100, struct.pack("<HBBI", 8, 1, 99, 1),
                        os.urandom(5000)):
            bad = self.client(0, logon=False)
            bad.s.sendall(garbage)
            with self.assertRaises((ConnectionError, socket.timeout)):
                bad.report()
        early = self.client(0, logon=False)
        early.new(1, BUY, DOLLAR, 1)
        self.assertEqual(struct.unpack("<HBBHH", early._read(8))[3], 0)  # refused
        self.assertEqual(self.client(1).accepted, 0)       # account already in use
        self.assertEqual(self.client(10**6).accepted, 0)   # no such account

        # A message that arrives one byte at a time is still one message.
        for byte in struct.pack("<HBBIQqIBBBB", 32, 2, 2, 1, 5, DOLLAR, 1, BUY, 0, GTC, 0):
            good.s.sendall(bytes([byte]))
            time.sleep(0.001)
        self.assertEqual(good.report().type, "New")

        good.close()
        time.sleep(0.2)
        self.assertEqual(self.client(1).accepted, 1)  # free again after a disconnect

    def test_slow_reader_gets_every_report(self):
        self.engine(), self.gateway()
        c, n = self.client(1), 20000
        orders = b"".join(struct.pack("<HBBIQqIBBBB", 32, 2, 2, i % 8, i, 50 * DOLLAR, 1, BUY, 0,
                                      IOC, 0) for i in range(n))
        c.s.settimeout(30)
        c.s.sendall(orders)
        time.sleep(0.5)
        seen = [c.report(20) for _ in range(2 * n)]  # New, then Canceled, for each
        self.assertEqual({r.cid for r in seen if r.type == "New"}, set(range(n)))

    def test_engine_killed_again_and_again(self):
        """Every order that a client was told about is still there after kill -9."""
        engine, _ = self.engine(), self.gateway()
        c = self.client(1)
        rng, acked, cid = random.Random(4), {}, 0

        def read_answer():
            r = c.report()
            self.assertEqual(r.type, "New")
            acked[r.cid] = (r.order_id, r.symbol)

        for _ in range(6):
            deadline = time.time() + rng.uniform(0.05, 0.4)
            in_flight = 0
            while time.time() < deadline:
                cid += 1  # buys only, so nothing trades and every order must stay open
                c.new(cid, BUY, rng.randrange(1, 90) * DOLLAR, 1, symbol=cid % 8)
                in_flight += 1
                if in_flight > 200:
                    read_answer()
                    in_flight -= 1
            engine.kill()
            engine.wait()
            # Read what had already been sent. While the engine is down, or for
            # orders it never accepted, the answer is a clear "engine down".
            time.sleep(1.2)
            c.new(0, BUY, DOLLAR, 1)
            while (r := c.report()).cid != 0:
                if r.type == "New":
                    acked[r.cid] = (r.order_id, r.symbol)
                else:
                    self.assertEqual(r.reason, ENGINE_DOWN)
            self.assertEqual(r.reason, ENGINE_DOWN)
            engine = self.engine()
            time.sleep(0.3)
            while not c.nothing_for(0.3):  # the backlog is refused, never run late
                pass
        self.assertGreater(len(acked), 100)
        orders = list(acked.items())
        for at in range(0, len(orders), 500):
            for i, (order_id, symbol) in orders[at:at + 500]:
                c.cancel(i, order_id, symbol)
            for _ in orders[at:at + 500]:
                r = c.report()
                self.assertEqual(r.type, "Canceled", f"order was lost: {r}")
        self.stop(engine)

    def test_gateway_restart_keeps_the_book(self):
        self.engine()
        gateway = self.gateway()
        c = self.client(1)
        c.new(1, BUY, 10 * DOLLAR, 1)
        order_id = c.report().order_id
        gateway.kill()
        gateway.wait()
        self.gateway()
        c = self.client(1)
        c.cancel(1, order_id)
        self.assertEqual(c.report().type, "Canceled")

    def test_lossy_feed_rebuilds_the_same_books(self):
        engine, _ = self.engine(), self.gateway()
        feed = self.md_client("--drop", "20")
        load = subprocess.run([os.path.join(BUILD, "load_gen"), "--port", str(self.port), "--rate",
                               "5000", "--seconds", "2", "--symbols", "8"], capture_output=True,
                              text=True, timeout=60 * SLOW)
        self.assertEqual(load.returncode, 0, load.stdout + load.stderr)
        seen = feed.communicate(timeout=60 * SLOW)[0]
        late = self.md_client()  # joins when everything has already happened
        late_seen = late.communicate(timeout=60 * SLOW)[0]
        truth = self.books(self.stop(engine))
        self.assertEqual(len(truth), 8)
        self.assertEqual(self.books(seen), truth, seen)
        self.assertEqual(self.books(late_seen), truth, late_seen)
        self.assertGreater(int(re.search(r"gaps (\d+)", seen)[1]), 5)

        # After a restart the feed continues with the same numbers and books.
        engine = self.engine()
        again = self.md_client().communicate(timeout=60 * SLOW)[0]
        self.assertEqual(self.books(again), truth)
        self.assertEqual(self.books(self.stop(engine)), truth)


if __name__ == "__main__":
    BUILD = os.path.abspath(sys.argv.pop(1))
    unittest.main(verbosity=2)
