from __future__ import annotations

import asyncio
import contextlib
import importlib
import importlib.util
import json
import math
import os
import socket
import sqlite3
import statistics
import subprocess
import sys
import threading
import time
import webbrowser
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Optional

APP = "radar"

HOST = "127.0.0.1"
PORT = int(os.environ.get("CW_PORT", "8770") or 8770)
OPEN_BROWSER = os.environ.get("CW_NO_BROWSER", "") != "1"
SESSION_DB = "radar-session.db"
TELEMETRY_DB = "radar-telemetry.db"
VENV_DIR = ".venv"

PINGS = 1.0
ACK_TIMEOUT = 7.0
WINDOW = 180
HIST_MAX = 12000
CONNECT_TIMEOUT = 8.0
LIVE_WIN = 600
MIN_WIN = 45

DEPS = ("fastapi", "uvicorn", "neonize")

STATES = ["offline", "sleep", "idle", "fg", "degraded"]

BASE_PROFILE = {
    "ios": {"sleep": (2000, 0.30), "idle": (1000, 0.25), "fg": (340, 0.30), "degraded": (2600, 0.40)},
    "android": {"sleep": (3200, 0.45), "idle": (1500, 0.35), "fg": (650, 0.45), "degraded": (4200, 0.55)},
    "unknown": {"sleep": (2600, 0.40), "idle": (1250, 0.32), "fg": (500, 0.40), "degraded": (3400, 0.50)},
}
NEIGHBOURS = {
    "offline": ["sleep"], "sleep": ["offline", "idle"],
    "idle": ["sleep", "fg", "degraded"], "fg": ["idle", "degraded"],
    "degraded": ["idle", "fg", "offline"],
}


def _missing() -> list[str]:
    return [m for m in DEPS if importlib.util.find_spec(m) is None]


def _in_venv() -> bool:
    return sys.prefix != getattr(sys, "base_prefix", sys.prefix)


def _apt_deps() -> None:
    import ctypes.util
    import shutil

    need = []
    if shutil.which("ffmpeg") is None:
        need.append("ffmpeg")
    try:
        if ctypes.util.find_library("magic") is None:
            need.append("libmagic1")
    except Exception:
        pass
    if not need:
        return
    print(f"missing system packages: {' '.join(need)}", flush=True)
    if os.geteuid() == 0:
        subprocess.run(["apt-get", "install", "-y", "--no-install-recommends", *need])
    else:
        print(f"  run:  sudo apt install {' '.join(need)}", flush=True)


def _pip(extra: list[str]) -> bool:
    cmd = [sys.executable, "-m", "pip", "install", "--quiet",
           "--disable-pip-version-check", *extra, *DEPS]
    try:
        return subprocess.run(cmd).returncode == 0
    except Exception:
        return False


def _bootstrap() -> None:
    missing = _missing()
    if not missing:
        return

    if _in_venv():
        print(f"installing {', '.join(missing)} into the current venv …", flush=True)
        _pip([])
        importlib.invalidate_caches()
        return

    here = os.path.dirname(os.path.abspath(__file__))
    venv = os.path.join(here, VENV_DIR)
    py = os.path.join(venv, "bin", "python")

    _apt_deps()

    if not os.path.exists(py):
        print(f"first run: building {VENV_DIR} (one time) …", flush=True)
        r = subprocess.run([sys.executable, "-m", "venv", venv])
        if r.returncode != 0 or not os.path.exists(py):
            print("\nvenv creation failed (install python3-venv and retry)", file=sys.stderr)
            print("  sudo apt install python3-venv", file=sys.stderr)
            print("trying system-wide instead …", file=sys.stderr)
            for extra in (["--break-system-packages", "--ignore-installed"],
                          ["--break-system-packages"], ["--user"]):
                if _pip(extra):
                    importlib.invalidate_caches()
                    return
            print("could not install deps", file=sys.stderr)
            sys.exit(1)

    print(f"installing {', '.join(missing)} into {VENV_DIR} …", flush=True)
    r = subprocess.run([py, "-m", "pip", "install", "--quiet",
                        "--disable-pip-version-check", *DEPS])
    if r.returncode != 0:
        print("install failed inside the venv", file=sys.stderr)
        sys.exit(1)

    print("restarting inside the venv …\n", flush=True)
    os.environ["CW_BOOT"] = "1"
    try:
        os.execv(py, [py, os.path.abspath(__file__), *sys.argv[1:]])
    except OSError as exc:
        print(f"could not re-exec: {exc}", file=sys.stderr)
        sys.exit(1)


if os.environ.get("CW_BOOT") != "1":
    _bootstrap()

try:
    import uvicorn
    from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
    from fastapi.responses import HTMLResponse, JSONResponse, Response
except ImportError:
    print("missing deps. delete .venv and run again", file=sys.stderr)
    sys.exit(1)

try:
    from neonize.aioze.client import NewAClient
    from neonize.utils import build_jid
    import neonize.aioze.events as waev
except Exception as exc:
    print(f"\nneonize did not load: {exc}", file=sys.stderr)
    print("  pip install neonize", file=sys.stderr)
    print("  sudo apt install libmagic1 ffmpeg", file=sys.stderr)
    sys.exit(1)


def now() -> float:
    return time.time()


def iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(ts or now(), timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def clock(ts: float) -> str:
    return datetime.fromtimestamp(ts).strftime("%H:%M:%S")


def clamp(v: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, v))


def mid_of(x: Any) -> str:
    v = getattr(x, "ID", x)
    if isinstance(v, bytes):
        return v.decode("utf-8", "replace")
    return v if isinstance(v, str) else str(v)


def normalise_number(raw: str) -> str:
    n = (raw or "").strip()
    if n.startswith("+"):
        n = n[1:]
    for ch in " -()\t":
        n = n.replace(ch, "")
    if not n.isdigit():
        raise ValueError("international digits only, e.g. 4915112345678")
    return n


def ws_available() -> bool:
    for mod in ("websockets", "wsproto"):
        try:
            __import__(mod)
            return True
        except ImportError:
            continue
    return False


def free_port(start: int) -> int:
    for p in range(start, start + 25):
        with socket.socket() as s:
            try:
                s.bind((HOST, p))
                return p
            except OSError:
                continue
    return start


class Stats:
    def __init__(self) -> None:
        self.buf: deque[float] = deque(maxlen=WINDOW)
        self.last: deque[float] = deque(maxlen=6)
        self.n = 0

    def add(self, x: float) -> None:
        self.buf.append(x)
        self.last.append(x)
        self.n += 1

    @property
    def count(self) -> int:
        return len(self.buf)

    @property
    def median(self) -> float:
        return statistics.median(self.buf) if self.buf else 0.0

    @property
    def jitter(self) -> float:
        if len(self.last) < 2:
            return 0.0
        a = list(self.last)
        return statistics.fmean([abs(a[i] - a[i - 1]) for i in range(1, len(a))])


class StateModel:
    def __init__(self, platform: str = "unknown") -> None:
        self.platform = platform if platform in BASE_PROFILE else "unknown"
        self.prof: dict[str, tuple[float, float]] = dict(BASE_PROFILE[self.platform])
        self.belief: dict[str, float] = {s: 0.0 for s in STATES}
        self.belief.update({"offline": 0.10, "sleep": 0.20, "idle": 0.50, "fg": 0.20})
        self.cusum_hi = 0.0
        self.cusum_lo = 0.0
        self.ref = 0.0
        self.scale = 1.0
        self.misses = 0
        self.seen = 0
        self.state = "idle"
        self.conf = 0.0

    def _trans(self, dt: float) -> dict[str, dict[str, float]]:
        dt = clamp(dt, 0.05, 600.0)
        T: dict[str, dict[str, float]] = {}
        for s in STATES:
            stay = clamp(math.exp(-dt / (600.0 if s == "offline" else 45.0)), 0.55, 0.995)
            rest = 1.0 - stay
            nb = NEIGHBOURS[s]
            T[s] = {t: (stay if t == s else (rest / len(nb) if t in nb else 0.0)) for t in STATES}
        return T

    def _calibrate(self, x: float) -> None:
        self.seen += 1
        if self.seen == 8:
            self.ref = max(x, 20.0)
        if self.seen > 8:
            self.ref = 0.97 * self.ref + 0.03 * x
            self.scale = clamp(self.ref / BASE_PROFILE[self.platform]["idle"][0], 0.02, 6.0)
            for s in ("sleep", "idle", "fg", "degraded"):
                mu, cv = BASE_PROFILE[self.platform][s]
                self.prof[s] = (max(mu * self.scale, 12.0), cv)

    def _posterior(self, x: float, jit: float, dt: float) -> dict[str, float]:
        T = self._trans(dt)
        prior = {s: sum(self.belief[p] * T[p][s] for p in STATES) for s in STATES}
        lx = math.log(max(x, 1.0))
        lk: dict[str, float] = {}
        for s in ("sleep", "idle", "fg", "degraded"):
            mu, cv = self.prof[s]
            lsd = max(0.06, max(20.0, mu * cv) / mu)
            a = math.exp(-0.5 * ((lx - math.log(mu)) / lsd) ** 2) / (lsd * 2.5066)
            jmu = max(mu * cv * 0.45, 6.0)
            jsd = max(mu * cv, 8.0)
            b = math.exp(-0.5 * ((jit - jmu) / jsd) ** 2) / (jsd * 2.5066)
            lk[s] = max(a * b, 1e-12)
        lk["offline"] = 1e-9
        post = {s: prior[s] * lk[s] for s in STATES}
        tot = sum(post.values()) or 1.0
        post = {s: v / tot for s, v in post.items()}
        self.belief = post
        return post

    def update(self, x: float, jit: float, dt: float) -> str:
        self._calibrate(x)
        post = self._posterior(x, jit, dt)
        state = max(post, key=post.get)
        self.state, self.conf = state, post[state]
        if self.conf > 0.62 and state != "offline":
            mu, cv = self.prof[state]
            self.prof[state] = (
                mu * 0.94 + x * 0.06,
                clamp(cv * 0.97 + 0.03 * max(jit, 1.0) / max(x, 1.0), 0.06, 1.2),
            )
        lx = math.log(max(x, 1.0))
        lref = math.log(max(self.ref or x, 1.0))
        sd = 0.12
        self.cusum_hi = max(0.0, self.cusum_hi + (lx - lref) - 0.5 * sd)
        self.cusum_lo = max(0.0, self.cusum_lo + (lref - lx) - 0.5 * sd)
        if self.cusum_hi > 5 * sd or self.cusum_lo > 5 * sd:
            self.cusum_hi = self.cusum_lo = 0.0
            self.ref = x
        return state

    def miss(self) -> None:
        self.misses += 1
        if self.misses >= 2:
            self.belief = {s: (0.92 if s == "offline" else 0.02) for s in STATES}
            self.state, self.conf = "offline", 0.92

    def ack(self) -> None:
        self.misses = 0


@dataclass
class Sample:
    ts: float
    rtt: float
    device: int
    state: str


@dataclass
class Device:
    index: int
    jid: str
    model: StateModel = field(default_factory=StateModel)
    stats: Stats = field(default_factory=Stats)
    history: deque = field(default_factory=lambda: deque(maxlen=HIST_MAX))
    last_seen: float = 0.0
    acks: int = 0
    misses: int = 0


@dataclass
class Probe:
    mid: str
    target: str
    sent: float
    devices: set = field(default_factory=set)


@dataclass
class Target:
    number: str
    jid: Any = None
    running: bool = False
    created: float = field(default_factory=now)
    started: Optional[float] = None
    devices: dict = field(default_factory=dict)
    probes: dict = field(default_factory=dict)
    sent: int = 0
    bytes: int = 0
    rx: int = 0
    err: int = 0
    last_err: str = ""
    task: Optional[asyncio.Task] = None
    sweep: Optional[asyncio.Task] = None
    inflight: int = 0
    warn: str = ""
    bands: deque = field(default_factory=lambda: deque(maxlen=3000))

    def dev(self, index: int) -> Device:
        d = self.devices.get(index)
        if d is None:
            d = Device(index=index, jid=f"{self.number}:{index}@s.whatsapp.net")
            self.devices[index] = d
        return d

    def main_dev(self) -> Optional[Device]:
        return self.devices.get(0) or (next(iter(self.devices.values())) if self.devices else None)


class Store:
    def __init__(self, path: str) -> None:
        self.lock = threading.Lock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS targets(number TEXT PRIMARY KEY, created REAL);
            CREATE TABLE IF NOT EXISTS samples(
                id INTEGER PRIMARY KEY AUTOINCREMENT, target TEXT, ts REAL,
                device INTEGER, rtt REAL, state TEXT);
            CREATE INDEX IF NOT EXISTS ix_samples ON samples(target, ts);
            """
        )
        self.db.commit()
        self._buf: list[tuple] = []

    def target(self, t: Target) -> None:
        with self.lock:
            self.db.execute("INSERT OR REPLACE INTO targets(number, created) VALUES(?,?)",
                            (t.number, t.created))
            self.db.commit()

    def sample(self, t: Target, s: Sample) -> None:
        self._buf.append((t.number, s.ts, s.device, s.rtt, s.state))
        if len(self._buf) >= 120:
            self.flush()

    def flush(self) -> None:
        if not self._buf:
            return
        with self.lock:
            self.db.executemany(
                "INSERT INTO samples(target, ts, device, rtt, state) VALUES(?,?,?,?,?)", self._buf)
            self.db.commit()
        self._buf.clear()

    def rows(self, number: str) -> list[dict]:
        self.flush()
        cur = self.db.execute(
            "SELECT ts, device, rtt, state FROM samples WHERE target=? ORDER BY ts", (number,))
        return [dict(zip(("ts", "device", "rtt", "state"), r)) for r in cur.fetchall()]


class Hub:
    def __init__(self) -> None:
        self.clients: set[WebSocket] = set()
        self.queue: deque = deque(maxlen=1500)
        self.task: Optional[asyncio.Task] = None

    def start(self) -> None:
        if not self.task:
            self.task = asyncio.create_task(self._flush())

    async def _flush(self) -> None:
        while True:
            await asyncio.sleep(0.1)
            if not self.queue or not self.clients:
                if self.queue and not self.clients:
                    self.queue.clear()
                continue
            batch = list(self.queue)
            self.queue.clear()
            payload = json.dumps({"type": "batch", "items": batch})
            for ws in list(self.clients):
                try:
                    await ws.send_text(payload)
                except Exception:
                    self.clients.discard(ws)

    def pub(self, item: dict) -> None:
        if item.get("type") == "sample" and len(self.queue) > 900:
            return
        self.queue.append(item)

    async def push_state(self, eng: "Engine") -> None:
        self.pub({"type": "state", "state": eng.snapshot()})


class Bridge:
    def __init__(self, eng: "Engine", session: str) -> None:
        self.eng = eng
        self.session = session
        self.client: Any = None
        self.thread: Optional[threading.Thread] = None
        self.qr: Optional[str] = None
        self.connected = False
        self.me: Optional[str] = None
        self.error: Optional[str] = None

    async def _wa(self, coro):
        loop = getattr(self.client, "loop", None)
        if loop is None:
            raise RuntimeError("whatsapp not connected")
        if loop is asyncio.get_running_loop():
            return await coro
        return await asyncio.wrap_future(asyncio.run_coroutine_threadsafe(coro, loop))

    def call(self, fn: Callable, *a, **kw):
        return self._wa(fn(*a, **kw))

    async def call_to(self, fn: Callable, *a, timeout: float = CONNECT_TIMEOUT, **kw):
        return await asyncio.wait_for(self.call(fn, *a, **kw), timeout)

    def start(self) -> None:
        self.client = NewAClient(self.session)
        self.thread = threading.Thread(target=self._run, daemon=True, name="wa")
        self.thread.start()

    def _run(self) -> None:
        client = self.client
        main = self.eng.loop

        def hop(coro):
            return asyncio.run_coroutine_threadsafe(coro, main)

        @client.event(waev.ConnectedEv)
        async def on_connected(_c, _e):
            self.connected = True
            self.qr = None
            try:
                self.me = str(client.me.JID.User)
            except Exception:
                self.me = None
            await asyncio.wrap_future(hop(self.eng.on_connected()))

        @client.event(waev.ReceiptEv)
        async def on_receipt(_c, ev):
            await asyncio.wrap_future(hop(self.eng.on_receipt(ev)))

        for name, handler in (("QRCodeEv", self._on_qr), ("DisconnectedEv", self._on_disc),
                              ("LoggedOutEv", self._on_disc)):
            cls = getattr(waev, name, None)
            if cls is not None:
                client.event(cls)(handler)

        async def main_loop():
            await client.connect()
            await client.idle()

        try:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)
            loop.run_until_complete(main_loop())
        except Exception as exc:
            self.error = str(exc)
            try:
                asyncio.run_coroutine_threadsafe(self.eng.on_disconnected(), main)
            except Exception:
                pass

    async def _on_qr(self, _c, ev):
        self.qr = getattr(ev, "Code", None)
        await self.eng.on_qr(self.qr)

    async def _on_disc(self, _c, _ev):
        self.connected = False
        await self.eng.on_disconnected()

    async def stop(self) -> None:
        try:
            if self.client and getattr(self.client, "loop", None):
                await self._wa(self.client.stop())
        except Exception:
            pass


class Engine:
    def __init__(self, store: Store, hub: Hub, session: str) -> None:
        self.store = store
        self.hub = hub
        self.bridge = Bridge(self, session)
        self.targets: dict[str, Target] = {}
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.bucket_tokens = 10.0
        self.bucket_last = now()
        self.pending: dict[str, Probe] = {}
        self.rx_all = 0
        self.rx_hit = 0

    async def start(self) -> None:
        self.loop = asyncio.get_running_loop()
        self.hub.start()
        self.bridge.start()

    async def stop(self) -> None:
        for t in list(self.targets.values()):
            await self.stop_target(t)
        await self.bridge.stop()
        self.store.flush()

    async def on_connected(self) -> None:
        for t in self.targets.values():
            if t.running and not t.task:
                await self.check_number(t)
                self._spawn(t)
        await self.broadcast_state()

    async def on_qr(self, code: Optional[str]) -> None:
        self.hub.pub({"type": "qr", "code": code})

    async def on_disconnected(self) -> None:
        for t in self.targets.values():
            for task in (t.task, t.sweep):
                if task:
                    task.cancel()
            t.task = t.sweep = None
        await self.broadcast_state()

    async def broadcast_state(self) -> None:
        try:
            await self.hub.push_state(self)
        except Exception:
            pass

    async def token(self) -> None:
        while True:
            t = now()
            self.bucket_tokens = min(10.0, self.bucket_tokens + (t - self.bucket_last) * 10.0)
            self.bucket_last = t
            if self.bucket_tokens >= 1.0:
                self.bucket_tokens -= 1.0
                return
            await asyncio.sleep(0.02)

    def target(self, number: str) -> Target:
        t = self.targets.get(number)
        if t is None:
            t = Target(number=number)
            self.targets[number] = t
            self.store.target(t)
        return t

    async def clear_targets(self) -> None:
        for number in list(self.targets):
            t = self.targets.pop(number, None)
            if t:
                await self.stop_target(t)
        self.pending.clear()

    async def check_number(self, t: Target) -> None:
        if not self.bridge.connected:
            return
        try:
            res = await self.bridge.call_to(self.bridge.client.is_on_whatsapp, f"+{t.number}")
            if res and not res[0].IsIn:
                t.warn = "not on whatsapp"
            else:
                t.warn = ""
        except Exception:
            t.warn = "registration check failed"

    async def add_target(self, raw: str) -> Target:
        number = normalise_number(raw)
        await self.clear_targets()
        t = self.target(number)
        t.jid = build_jid(number)
        await self.check_number(t)
        await self.broadcast_state()
        return t

    def _spawn(self, t: Target) -> None:
        if t.task or not self.bridge.connected:
            return
        t.task = asyncio.create_task(self._probe_loop(t))
        t.sweep = asyncio.create_task(self._sweep_loop(t))

    async def start_target(self, t: Target) -> None:
        if t.running:
            return
        t.running = True
        t.started = now()
        t.sent = 0
        t.bytes = 0
        t.rx = 0
        t.err = 0
        t.last_err = ""
        t.bands.clear()
        self._spawn(t)
        await self.broadcast_state()

    async def stop_target(self, t: Target) -> None:
        t.running = False
        for task in (t.task, t.sweep):
            if task:
                task.cancel()
        t.task = t.sweep = None
        await self.broadcast_state()

    async def _probe_loop(self, t: Target) -> None:
        while t.running and self.bridge.connected:
            if t.inflight < 48:
                asyncio.create_task(self._fire(t))
            await asyncio.sleep(PINGS)

    async def _fire(self, t: Target) -> None:
        t.inflight += 1
        try:
            await self.send_probe(t)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            t.err += 1
            t.last_err = str(exc)[:120]
        finally:
            t.inflight -= 1

    async def send_probe(self, t: Target) -> None:
        if not self.bridge.connected or t.jid is None:
            return
        await self.token()
        t0 = now()
        fake = await self.bridge.call(self.bridge.client.generate_message_id)
        msg = await self.bridge.call(self.bridge.client.build_reaction,
                                     chat=t.jid, sender=t.jid, message_id=fake, reaction="👍")
        resp = await self.bridge.call(self.bridge.client.send_message, t.jid, msg)
        rid = getattr(resp, "ID", None)
        mid = mid_of(rid) if rid is not None else ""
        if not mid:
            return
        t.sent += 1
        t.bytes += 220
        p = Probe(mid=mid, target=t.number, sent=t0)
        self.pending[mid] = p
        t.probes[mid] = p

    async def _sweep_loop(self, t: Target) -> None:
        while t.running:
            await asyncio.sleep(0.4)
            cutoff = now() - ACK_TIMEOUT
            for mid, p in list(t.probes.items()):
                if p.sent < cutoff:
                    t.probes.pop(mid, None)
                    self.pending.pop(mid, None)
                    if not p.devices:
                        for d in list(t.devices.values()):
                            if d.last_seen < cutoff:
                                self.miss(t, d)
            self.store.flush()

    async def on_receipt(self, ev) -> None:
        self.rx_all += 1
        if self.rx_all == 1:
            try:
                print(f"[receipt] {ev!r}"[:600], flush=True)
            except Exception:
                pass

        try:
            ids = list(ev.MessageIDs)
        except Exception:
            return
        src = getattr(ev, "MessageSource", None)
        sender = getattr(src, "Sender", None) if src is not None else None
        chat = getattr(src, "Chat", None) if src is not None else None

        for m in ids:
            mid = mid_of(m)
            p = self.pending.get(mid)
            if not p:
                continue
            t = self.targets.get(p.target)
            if not t:
                continue
            self.rx_hit += 1
            t.rx += 1
            dev = 0
            for jid in (sender, chat):
                if jid is None:
                    continue
                if str(getattr(jid, "User", "") or "") == t.number:
                    dev = int(getattr(jid, "Device", 0) or 0)
                    break
            else:
                dev = int(getattr(sender, "Device", 0) or 0)
            rtt = (now() - p.sent) * 1000
            p.devices.add(dev)
            t.probes.pop(mid, None)
            self.pending.pop(mid, None)
            await self.ingest(t, dev, rtt)

    async def ingest(self, t: Target, dev: int, rtt: float) -> None:
        d = t.dev(dev)
        d.acks += 1
        d.last_seen = now()
        dt = (d.last_seen - (d.history[-1].ts if d.history else d.last_seen - 5)) or 5.0
        d.stats.add(rtt)
        state = d.model.update(rtt, d.stats.jitter, dt)
        d.model.ack()
        s = Sample(now(), rtt, dev, state)
        d.history.append(s)
        t.bands.append({"ts": s.ts, "s": state})
        self.store.sample(t, s)
        self.hub.pub({"type": "sample", "target": t.number, "device": dev, "ts": s.ts,
                      "rtt": round(rtt, 1), "state": state})

    def miss(self, t: Target, d: Device) -> None:
        before = d.model.state
        d.model.miss()
        if before != "offline":
            t.bands.append({"ts": now(), "s": "offline"})

    def recent(self, t: Target, after: float, cap: int = 400) -> list[dict]:
        out = []
        for d in t.devices.values():
            for s in d.history:
                if s.ts > after:
                    out.append({"ts": s.ts, "dev": s.device, "rtt": round(s.rtt, 1), "state": s.state})
        out.sort(key=lambda x: x["ts"])
        return out[-cap:]

    def history(self, t: Target) -> list[dict]:
        d = t.main_dev()
        if not d:
            return []
        return [{"ts": s.ts, "device": s.device, "rtt": round(s.rtt, 1), "state": s.state}
                for s in d.history]

    def snapshot(self) -> dict:
        tlist = []
        for t in self.targets.values():
            main = t.main_dev()
            tlist.append({
                "number": t.number, "running": t.running, "warn": t.warn,
                "uptime": (now() - t.started) if t.started and t.running else 0,
                "elapsed": ((now() - t.started) / 60.0) if t.started else 0,
                "started_at": clock(t.started) if t.started else "—",
                "started_ts": t.started or 0.0,
                "sent": t.sent, "rx": t.rx, "err": t.err, "last_err": t.last_err,
                "acks": sum(d.acks for d in t.devices.values()),
                "state": main.model.state if main else "offline",
                "conf": round(main.model.conf, 3) if main else 0.0,
                "devices": [{"index": d.index, "state": d.model.state,
                             "stats": {"median": round(d.stats.median, 1), "n": d.stats.count}}
                            for d in sorted(t.devices.values(), key=lambda x: x.index)],
                "bands": list(t.bands)[-900:],
            })
        return {
            "connected": self.bridge.connected,
            "me": self.bridge.me, "qr": self.bridge.qr, "error": self.bridge.error,
            "rx_all": self.rx_all, "rx_hit": self.rx_hit,
            "ws": ws_available(), "targets": tlist,
        }


def build_app(eng: Engine) -> FastAPI:
    @contextlib.asynccontextmanager
    async def lifespan(_app: FastAPI):
        await eng.start()
        try:
            yield
        finally:
            await eng.stop()

    app = FastAPI(title=APP, docs_url=None, redoc_url=None, lifespan=lifespan)

    @app.get("/", response_class=HTMLResponse)
    async def index():
        return PAGE

    @app.get("/favicon.ico")
    async def favicon():
        return Response(status_code=204)

    @app.get("/api/health")
    async def health():
        return {"ok": True, "linked": eng.bridge.connected,
                "rx_all": eng.rx_all, "rx_hit": eng.rx_hit, "error": eng.bridge.error}

    @app.get("/api/state")
    async def state():
        return JSONResponse(eng.snapshot())

    @app.get("/api/recent/{number}")
    async def recent(number: str, after: float = 0.0):
        t = eng.targets.get(number)
        if not t:
            return {"ok": False, "samples": []}
        return {"ok": True, "samples": eng.recent(t, after)}

    @app.get("/api/history/{number}")
    async def history(number: str):
        t = eng.targets.get(number)
        if not t:
            return {"ok": False, "samples": []}
        return {"ok": True, "samples": eng.history(t)}

    @app.get("/api/export/{number}")
    async def export(number: str):
        return {"target": number, "exported": iso(), "samples": eng.store.rows(number)}

    @app.post("/api/targets")
    async def add_target(req: Request):
        body = await req.json()
        try:
            t = await eng.add_target(body.get("number", ""))
        except ValueError as exc:
            return JSONResponse({"ok": False, "error": str(exc)}, status_code=400)
        except Exception as exc:
            return JSONResponse({"ok": False, "error": f"add failed: {exc}"}, status_code=500)
        if body.get("autostart", True):
            await eng.start_target(t)
        return {"ok": True, "number": t.number}

    @app.post("/api/targets/{number}/start")
    async def start(number: str):
        t = eng.targets.get(number)
        if not t:
            return JSONResponse({"ok": False}, status_code=404)
        await eng.start_target(t)
        return {"ok": True}

    @app.post("/api/targets/{number}/stop")
    async def stop(number: str):
        t = eng.targets.get(number)
        if t:
            await eng.stop_target(t)
        return {"ok": True}

    @app.websocket("/ws")
    async def ws(sock: WebSocket):
        await sock.accept()
        eng.hub.clients.add(sock)
        try:
            await sock.send_text(json.dumps({"type": "state", "state": eng.snapshot()}))
            while True:
                await sock.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            eng.hub.clients.discard(sock)

    return app


PAGE = r"""<!DOCTYPE html>
<html lang="en"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>radar</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;700&family=Inter:wght@400;500;600&display=swap" rel="stylesheet">
<style>
:root{--bg:#05080a;--panel:#0a0f13;--panel2:#0d141a;--line:#17222b;--line2:#203040;
--fg:#d0e0ea;--dim:#788d9d;--mint:#3ef2a6;--blue:#5ec8ff;--rose:#ff4d6d;--amber:#ffcc55;--violet:#a98cff}
*{box-sizing:border-box;margin:0;padding:0}
html,body{height:100%}
body{background:var(--bg);color:var(--fg);font:12.5px/1.5 "JetBrains Mono",ui-monospace,monospace;overflow:hidden}
body:before{content:"";position:fixed;inset:0;pointer-events:none;z-index:0;
background:radial-gradient(900px 500px at 12% -10%,rgba(62,242,166,.07),transparent 60%),
radial-gradient(700px 400px at 90% 110%,rgba(94,200,255,.06),transparent 60%)}
body:after{content:"";position:fixed;inset:0;pointer-events:none;z-index:0;opacity:.03;
background:repeating-linear-gradient(0deg,#fff 0 1px,transparent 1px 3px)}
#app{position:relative;z-index:1;display:grid;grid-template-columns:250px 1fr;height:100vh}
aside{border-right:1px solid var(--line);display:flex;flex-direction:column;background:rgba(8,12,16,.75)}
.brand{padding:15px 16px 11px;border-bottom:1px solid var(--line)}
.brand h1{font:600 13px/1.2 Inter,sans-serif;letter-spacing:.16em;text-transform:uppercase}
.brand h1 b{color:var(--mint)}
.brand p{color:var(--dim);font-size:10px;margin-top:4px}
.dot{display:inline-block;width:6px;height:6px;border-radius:50%;background:var(--rose);margin-right:6px}
.dot.on{background:var(--mint);box-shadow:0 0 8px var(--mint);animation:pulse 2.4s infinite}
@keyframes pulse{50%{opacity:.35}}
.sect{padding:9px 12px;border-bottom:1px solid var(--line)}
.sect>label{display:block;color:var(--dim);font-size:9px;letter-spacing:.16em;text-transform:uppercase;margin-bottom:6px}
input,button{font-family:inherit;font-size:11.5px}
input{width:100%;background:#070c10;border:1px solid var(--line2);color:var(--fg);padding:7px 8px;border-radius:2px;outline:0}
input:focus{border-color:var(--mint)}
button{background:#101820;border:1px solid var(--line2);color:var(--fg);padding:7px 10px;border-radius:2px;
cursor:pointer;letter-spacing:.05em;text-transform:uppercase;font-size:10px;transition:.15s}
button:hover{border-color:var(--mint);color:var(--mint)}
button:disabled{opacity:.5;cursor:wait}
button.primary{background:linear-gradient(180deg,#0f352b,#0a2a21);border-color:#1d6b57;color:var(--mint)}
button.danger:hover{border-color:var(--rose);color:var(--rose)}
.grow{flex:1}
main{display:flex;flex-direction:column;overflow:hidden}
header{padding:9px 16px;border-bottom:1px solid var(--line);display:flex;align-items:center;gap:10px;
background:rgba(8,12,16,.6)}
header .id{font:600 14px Inter,sans-serif;display:flex;align-items:center;gap:8px}
header .sub{color:var(--dim);font-size:10px}
.mut{color:var(--dim)}
.warn{color:var(--amber)}
.bad{color:var(--rose)}
.wrap{flex:1;padding:11px;display:flex}
.card{background:var(--panel);border:1px solid var(--line);border-radius:3px;flex:1;display:flex;flex-direction:column}
.card h3{padding:8px 11px;border-bottom:1px solid var(--line);font:500 9.5px/1 Inter,sans-serif;
letter-spacing:.15em;text-transform:uppercase;color:var(--dim);display:flex;justify-content:space-between;align-items:center}
.card h3 em{font-style:normal;color:#3d4b5a;letter-spacing:0;text-transform:none;font-family:"JetBrains Mono",monospace}
.card h3 button{padding:3px 7px;font-size:9px}
.tools{display:flex;gap:4px;align-items:center}
.toolbtn.on{border-color:var(--rose);color:var(--rose);background:#1a1114}
.cw{padding:9px;flex:1;display:flex;position:relative}
.chart{position:relative;flex:1}
canvas{display:block;cursor:grab}
canvas:active{cursor:grabbing}
canvas.pen,canvas.pen:active{cursor:crosshair}
canvas.txt{cursor:text}
.noteinput{position:absolute;z-index:6;width:auto;min-width:90px;max-width:340px;
background:transparent;border:0;outline:0;padding:0;border-radius:0;
color:#fff;font:700 12px/1.2 "JetBrains Mono",ui-monospace,monospace;letter-spacing:.01em;
text-shadow:0 0 3px #000,0 0 6px #000,0 1px 0 #000;caret-color:#fff}
.noteinput:focus{border:0}
.hint{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;
color:#3b4a59;font-size:11px;letter-spacing:.1em;text-transform:uppercase;pointer-events:none;text-align:center;padding:20px}
.hint b{color:var(--mint);font-weight:500}
.zoombadge{position:absolute;left:12px;top:8px;font-size:9px;letter-spacing:.1em;text-transform:uppercase;
color:var(--amber);background:#111a20;border:1px solid #2b3644;padding:2px 6px;border-radius:2px;display:none}
.zoombadge.on{display:block}
#qrbox img,#qrbox canvas{display:block;margin:0 auto}
</style></head><body>
<div id="app">
<aside>
<div class="brand"><h1>rad<b>_</b>ar</h1>
<p><span id="lnk" class="dot"></span><span id="lnktxt">not linked</span></p></div>
<div class="sect"><label>link</label><div id="qrbox"></div>
<div id="qrhint" class="mut" style="font-size:9px;line-height:1.5">scan with WhatsApp → linked devices</div></div>
<div class="sect"><label>target · 1/s</label>
<input id="num" placeholder="4915112345678" autocomplete="off">
<button class="primary" id="add" style="width:100%;margin-top:5px">add + start</button></div>
<div class="grow"></div>
</aside>
<main>
<header>
<div><div class="id" id="tid">no target</div>
<div class="sub" id="tsub">not linked</div></div>
<div class="grow"></div>
<span class="mut" id="hrtt" style="font-size:11px">—</span>
<button id="btnpng" title="render the entire session to a PNG">export png</button>
<button id="btnhist">history</button>
<button id="btnstart" class="primary">start</button>
<button id="btnstop" class="danger">stop</button>
</header>
<div class="wrap">
<div class="card"><h3>round-trip time <em id="c1t">phone · local time · ms · drag = pan · wheel = zoom · pen/text = annotate</em>
<div class="tools">
<button class="toolbtn" id="toolpen" title="draw a red stroke">pen</button>
<button class="toolbtn" id="tooltext" title="click the graph to drop a white note">text</button>
<button class="toolbtn" id="toolundo" title="remove the last annotation">undo</button>
<button class="toolbtn" id="toolclear" title="remove all annotations">clear</button>
<button id="scale">linear</button>
</div></h3>
<div class="cw"><div class="chart"><canvas id="c1"></canvas>
<div class="zoombadge" id="zbadge">zoomed · dbl-click to reset</div></div>
<div class="hint" id="hint">linking to whatsapp…</div></div></div>
</div>
</main></div>
<script>
const $=id=>document.getElementById(id);
const cl=(v,a,b)=>v<a?a:v>b?b:v;
const LIVE_WIN=600,MIN_WIN=45;
const S={state:null,sel:null,scale:"log",seen:0,t0:0,qr:null,mode:"live",view:null,tool:null,ann:[],stroke:null,main:0};
const TINT={offline:"#5b6675",sleep:"#5ec8ff",idle:"#3ef2a6",fg:"#ffcc55",degraded:"#ff4d6d"};
const DCOL=["#3ef2a6","#5ec8ff","#ffcc55","#a98cff","#ff4d6d","#5fd0ff"];
const INK="#ff3a4e";
const fmt=n=>n==null?"—":(n<10?n.toFixed(1):Math.round(n));
const hhmmss=ts=>new Date(ts*1000).toLocaleTimeString([],{hour:"2-digit",minute:"2-digit",second:"2-digit",hour12:false});
const median=a=>{if(!a.length)return 0;const s=a.slice().sort((x,y)=>x-y);const m=s.length>>1;
  return s.length%2?s[m]:(s[m-1]+s[m])/2;};
const fmtDur=s=>{s=Math.round(s);const h=Math.floor(s/3600),m=Math.floor(s%3600/60),x=s%60;
  return h?`${h}h ${String(m).padStart(2,"0")}m ${String(x).padStart(2,"0")}s`
          :(m?`${m}m ${String(x).padStart(2,"0")}s`:`${x}s`);};

class MiniChart{
  constructor(cv,cfg){
    this.cv=cv;this.ctx=cv.getContext("2d");
    this.type=cfg.type||"line";
    this.data=cfg.data||{datasets:[]};
    this.options=cfg.options||{};
    this.options.scales=this.options.scales||{};
    this.options.scales.x=this.options.scales.x||{};
    this.options.scales.y=this.options.scales.y||{};
    this.plugins=(cfg.plugins||[]).filter(Boolean);
    this.chartArea={left:0,top:0,right:1,bottom:1};
    this.scales={x:{min:0,max:1,getPixelForValue:v=>v},y:{min:0,max:1,getPixelForValue:v=>v}};
    this._fit();
    addEventListener("resize",()=>{this._fit();this.draw();});
    this.draw();
  }
  _fit(){
    const p=this.cv.parentElement;
    const r=p?p.getBoundingClientRect():{width:300,height:100};
    const d=window.devicePixelRatio||1;
    this.w=Math.max(30,Math.round(r.width||300));
    this.h=Math.max(30,Math.round(r.height||100));
    this.cv.width=Math.round(this.w*d);this.cv.height=Math.round(this.h*d);
    this.cv.style.width=this.w+"px";this.cv.style.height=this.h+"px";
    this.ctx.setTransform(d,0,0,d,0,0);
  }
  update(){this._fit();this.draw();}
  draw(){
    const ctx=this.ctx,W=this.w,H=this.h;
    ctx.clearRect(0,0,W,H);
    const xs=this.options.scales.x||{},ys=this.options.scales.y||{};
    const left=44,right=Math.max(60,W-8),top=6,bottom=Math.max(20,H-16);
    const bar=this.type==="bar";
    const xmin=xs.min!=null?xs.min:0;
    const xmax=(xs.max!=null?xs.max:xmin+1)||xmin+1;
    const log=ys.type==="logarithmic";
    let ymin=ys.min!=null?ys.min:0,ymax;
    if(bar){
      ymax=1;(this.data.datasets[0]&&this.data.datasets[0].data||[]).forEach(v=>{if(v>ymax)ymax=v;});
      ymax*=1.15;
    }else if(log){ymin=ys.min!=null?ys.min:80;ymax=ys.max!=null?ys.max:5000;}
    else{ymax=ys.max!=null?ys.max:(ymin+1);}
    if(!(ymax>ymin))ymax=ymin+1;
    const xp=v=>left+cl((v-xmin)/((xmax-xmin)||1),0,1)*(right-left);
    const yp=v=>{
      if(log){const a=Math.log10(Math.max(v,1)),b=Math.log10(Math.max(ymin,1)),c=Math.log10(Math.max(ymax,1));
        return bottom-cl((a-b)/((c-b)||1),0,1)*(bottom-top);}
      return bottom-cl((v-ymin)/((ymax-ymin)||1),0,1)*(bottom-top);
    };
    this.scales.x={min:xmin,max:xmax,getPixelForValue:xp};
    this.scales.y={min:ymin,max:ymax,getPixelForValue:yp};
    this.chartArea={left,top,right,bottom};
    ctx.font="9px JetBrains Mono,monospace";ctx.lineWidth=1;
    for(let i=0;i<=4;i++){
      const v=log?Math.pow(10,Math.log10(Math.max(ymin,1))+i*((Math.log10(Math.max(ymax,1))-Math.log10(Math.max(ymin,1)))/4)):ymin+(ymax-ymin)*i/4;
      const y=yp(v);
      ctx.strokeStyle="#16202a";ctx.beginPath();ctx.moveTo(left,y);ctx.lineTo(right,y);ctx.stroke();
      ctx.fillStyle="#3b4a59";ctx.fillText(Math.round(v),4,y+3);
    }
    if(!bar)for(let i=0;i<=4;i++){const v=xmin+(xmax-xmin)*i/4;
      ctx.fillStyle="#3b4a59";ctx.fillText(hhmmss(v),cl(xp(v)-20,left,right-40),H-4);}
    for(const p of this.plugins)if(p.beforeDatasetsDraw)try{p.beforeDatasetsDraw(this);}catch(_){}
    if(bar){
      const lab=this.data.labels||[],d0=this.data.datasets[0];
      if(d0&&lab.length){const bw=(right-left)/lab.length;
        lab.forEach((l,i)=>{const v=d0.data[i]||0,h=Math.max(1,(v/ymax)*(bottom-top));
          ctx.fillStyle=(d0.backgroundColor&&d0.backgroundColor[i])||"#5ec8ff55";
          ctx.fillRect(left+i*bw+1,bottom-h,Math.max(1,bw-2),h);});
        ctx.fillStyle="#3b4a59";
        lab.forEach((l,i)=>{if(lab.length>9&&i%Math.ceil(lab.length/9))return;
          ctx.fillText(String(l),left+i*((right-left)/lab.length)+2,H-4);});}
    }else{
      for(const d of this.data.datasets){
        if(!d.data||!d.data.length)continue;
        if(d.fill){ctx.beginPath();ctx.moveTo(xp(d.data[0].x),bottom);
          for(const pt of d.data)ctx.lineTo(xp(pt.x),yp(pt.y));
          ctx.lineTo(xp(d.data[d.data.length-1].x),bottom);ctx.closePath();
          ctx.fillStyle=d.backgroundColor||"#3ef2a622";ctx.fill();}
        ctx.beginPath();let st=false;
        for(const pt of d.data){const x=xp(pt.x),y=yp(pt.y);
          if(!st){ctx.moveTo(x,y);st=true;}else ctx.lineTo(x,y);}
        ctx.strokeStyle=d.borderColor||"#3ef2a6";ctx.lineWidth=d.borderWidth||1.5;
        ctx.lineJoin="round";ctx.stroke();
      }
    }
    for(const p of this.plugins)if(p.afterDatasetsDraw)try{p.afterDatasetsDraw(this);}catch(_){}
  }
}

const bands={id:"bands",beforeDatasetsDraw(c){const A=c.chartArea,x=c.scales.x;if(!A||!S.state)return;
const t=(S.state.targets||[]).find(z=>z.number===S.sel);if(!t||!t.bands)return;const ctx=c.ctx;
let prev=null;t.bands.forEach(b=>{if(prev){ctx.save();ctx.fillStyle=(TINT[b.s]||"#5b6675")+"16";
ctx.fillRect(x.getPixelForValue(prev),A.top,Math.max(1,x.getPixelForValue(b.ts)-x.getPixelForValue(prev)),A.bottom-A.top);ctx.restore();}
prev=b.ts;});}};
const thresh={id:"th",afterDatasetsDraw(c){const A=c.chartArea,y=c.scales.y;if(!A)return;const ctx=c.ctx;
[[400,"fg"],[1000,"idle"],[2000,"sleep"]].forEach(([v,k])=>{if(v<y.min||v>y.max)return;
ctx.save();ctx.strokeStyle=TINT[k]+"55";ctx.setLineDash([3,4]);ctx.beginPath();
ctx.moveTo(A.left,y.getPixelForValue(v));ctx.lineTo(A.right,y.getPixelForValue(v));ctx.stroke();
ctx.fillStyle=TINT[k]+"99";ctx.fillText(v+"ms",A.left+3,y.getPixelForValue(v)-3);ctx.restore();});}};

const annot={id:"annot",afterDatasetsDraw(c){
  if(!S.sel||!S.ann.length)return;
  const A=c.chartArea;if(!A)return;
  const ctx=c.ctx,xs=c.options.scales.x||{},ys=c.options.scales.y||{};
  const xmin=xs.min!=null?xs.min:0,xmax=xs.max!=null?xs.max:xmin+1;
  const ymin=ys.min!=null?ys.min:80,ymax=ys.max!=null?ys.max:5000;
  const log=ys.type==="logarithmic";
  const l0=Math.log10(Math.max(ymin,1)),l1=Math.log10(Math.max(ymax,1));
  const X=t=>A.left+(t-xmin)/((xmax-xmin)||1)*(A.right-A.left);
  const Y=v=>log?A.bottom-(Math.log10(Math.max(v,1))-l0)/((l1-l0)||1)*(A.bottom-A.top)
               :A.bottom-(v-ymin)/((ymax-ymin)||1)*(A.bottom-A.top);
  ctx.save();
  ctx.beginPath();ctx.rect(A.left,A.top,A.right-A.left,A.bottom-A.top);ctx.clip();
  ctx.lineJoin="round";ctx.lineCap="round";
  ctx.strokeStyle="rgba(255,58,78,.92)";ctx.lineWidth=1.1;
  for(const it of S.ann){
    if(it.k!=="s"||!it.p||it.p.length<2)continue;
    ctx.beginPath();
    it.p.forEach((pt,i)=>{const x=X(pt[0]),y=Y(pt[1]);i?ctx.lineTo(x,y):ctx.moveTo(x,y);});
    ctx.stroke();
  }
  if(S.stroke&&S.stroke.p.length>1){
    ctx.beginPath();
    S.stroke.p.forEach((pt,i)=>{const x=X(pt[0]),y=Y(pt[1]);i?ctx.lineTo(x,y):ctx.moveTo(x,y);});
    ctx.stroke();
  }
  ctx.font="700 12px 'JetBrains Mono',ui-monospace,monospace";
  ctx.textBaseline="alphabetic";
  ctx.shadowColor="rgba(0,0,0,.95)";
  ctx.shadowBlur=3;
  ctx.fillStyle="#ffffff";
  for(const it of S.ann){
    if(it.k!=="n")continue;
    ctx.fillText(it.text,X(it.t),Y(it.v));
  }
  ctx.restore();
}};

const c1=new MiniChart($("c1"),{type:"line",plugins:[bands,thresh,annot],data:{datasets:[]},
options:{scales:{x:{min:0,max:1},y:{type:"logarithmic",min:80,max:5000}}}});

function ds(){let d=c1.data.datasets[0];
if(!d){d={label:"phone",data:[],borderColor:"#3ef2a6",backgroundColor:"#3ef2a6",borderWidth:2};
c1.data.datasets=[d];}return d;}
function push(s){if(s.target!==S.sel||s.device!==S.main)return;
ds().data.push({x:s.ts,y:s.rtt});
if(c1.data.datasets[0].data.length>8000)c1.data.datasets[0].data.shift();
$("hrtt").textContent=fmt(s.rtt)+" ms";
$("hrtt").style.color=TINT[s.state]||"#8296a8";}
function qrShow(code){
  if(S.qr===code)return;S.qr=code;const box=$("qrbox");
  const paint=()=>{box.innerHTML="";
    if(typeof QRCode==="function"){try{new QRCode(box,{text:code,width:150,height:150});return;}catch(_){}}
    box.innerHTML='<div class="mut" style="font-size:9px">QR library blocked — link manually:</div>'+
      '<code style="font-size:8px;word-break:break-all;display:block;max-height:120px;overflow:auto">'+
      code.replace(/[<>]/g,"")+'</code>';};
  if(typeof QRCode==="function")return paint();
  const urls=["https://cdn.jsdelivr.net/npm/qrcodejs@1.0.0/qrcode.min.js",
              "https://unpkg.com/qrcodejs@1.0.0/qrcode.min.js",
              "https://cdnjs.cloudflare.com/ajax/libs/qrcodejs/1.0.0/qrcode.min.js"];
  let i=0;const next=()=>{if(i>=urls.length)return paint();
    const s=document.createElement("script");s.src=urls[i++];s.onload=paint;s.onerror=next;document.head.append(s);};
  next();
}
function render(){const st=S.state;if(!st)return;
$("lnk").className="dot"+(st.connected?" on":"");
$("lnktxt").textContent=st.connected?("linked"+(st.me?" +"+st.me:"")):"not linked";
if(st.qr)qrShow(st.qr);
$("qrhint").textContent=st.error?st.error:(st.connected?"linked — add a number":"scan with WhatsApp → linked devices");
const t=(st.targets||[]).find(x=>x.number===S.sel);
$("hint").style.display=t?"none":"flex";
if(!st.connected){$("hint").innerHTML="not linked — <b>scan the qr</b>";}
else if(!t){$("hint").innerHTML="type a number and press <b>add + start</b>";}
if(!t){$("tid").textContent="no target";
  $("tsub").textContent=st.connected?"enter a number":"not linked";
  $("tsub").className="sub";$("tsub").title="";
  $("hrtt").textContent="—";$("hrtt").style.color="";return;}
$("tid").textContent="+"+t.number;
const bits=[];
if(!st.connected)bits.push("link lost");
else if(t.running)bits.push("monitoring");
else bits.push("paused");
bits.push(`${t.sent} sent · ${t.rx} rx · ${t.acks} acks`);
bits.push(`rx all ${st.rx_all} / hit ${st.rx_hit}`);
if(t.err)bits.push(`${t.err} err`);
if(S.mode==="hist")bits.push("history");
if(S.view)bits.push("zoomed");
if(S.ann.length)bits.push(S.ann.length+" marks");
if(t.warn)bits.push(t.warn);
if(t.running&&t.sent>15&&t.rx===0)bits.push("no receipts — is the phone online?");
$("tsub").textContent=bits.join(" · ");
$("tsub").className="sub"+(t.err?" bad":(t.warn||(t.running&&t.sent>15&&t.rx===0)?" warn":""));
$("tsub").title=t.last_err||"";
const m=t.devices.find(d=>d.index===0)||t.devices[0];
S.main=m?m.index:0;
if(m&&m.stats.n){$("hrtt").textContent=fmt(m.stats.median)+" ms";
  $("hrtt").style.color=TINT[t.state]||"#8296a8";}}

function akey(){return "radar.annot."+(S.sel||"");}
function loadAnnot(){S.ann=[];if(!S.sel)return;
  try{const j=JSON.parse(localStorage.getItem(akey())||"{}");
    if(Array.isArray(j.ann))S.ann=j.ann.filter(x=>x&&(x.k==="s"&&Array.isArray(x.p)||x.k==="n"&&typeof x.text==="string"));}
  catch(_){S.ann=[];}}
function saveAnnot(){if(!S.sel)return;
  try{localStorage.setItem(akey(),JSON.stringify({ann:S.ann}));}catch(_){}}
function pix2data(px,py){
  const A=c1.chartArea,x=c1.options.scales.x||{},y=c1.options.scales.y||{};
  const xmin=x.min!=null?x.min:0,xmax=x.max!=null?x.max:xmin+1;
  const ymin=y.min!=null?y.min:80,ymax=y.max!=null?y.max:5000;
  const fx=cl((px-A.left)/((A.right-A.left)||1),0,1);
  const fy=cl((A.bottom-py)/((A.bottom-A.top)||1),0,1);
  let v;
  if(y.type==="logarithmic"){
    const a=Math.log10(Math.max(ymin,1)),b=Math.log10(Math.max(ymax,1));
    v=Math.pow(10,a+fy*(b-a));
  }else v=ymin+fy*(ymax-ymin);
  return {t:xmin+fx*(xmax-xmin),v};
}
let noteInput=null;
function closeNote(){const n=noteInput;if(!n)return;noteInput=null;n.el.remove();c1.draw();}
function commitNote(){
  const n=noteInput;if(!n)return;
  noteInput=null;
  const txt=n.el.value.trim();
  n.el.remove();
  if(txt){S.ann.push({k:"n",t:n.pos.t,v:n.pos.v,text:txt});saveAnnot();}
  c1.draw();
}
function openNote(px,py){
  commitNote();
  const wrap=$("c1").parentElement;
  const el=document.createElement("input");
  el.className="noteinput";
  el.type="text";
  el.autocomplete="off";
  el.spellcheck=false;
  el.style.left=(px-1)+"px";el.style.top=(py-13)+"px";
  wrap.appendChild(el);
  noteInput={el,pos:pix2data(px,py)};
  el.focus();
  el.addEventListener("keydown",e=>{
    if(e.key==="Enter"){e.preventDefault();commitNote();}
    else if(e.key==="Escape"){e.preventDefault();e.stopPropagation();closeNote();}
    e.stopPropagation();
  });
  el.addEventListener("blur",()=>{if(noteInput&&noteInput.el===el)commitNote();});
}
function syncTools(){
  $("toolpen").className="toolbtn"+(S.tool==="pen"?" on":"");
  $("tooltext").className="toolbtn"+(S.tool==="text"?" on":"");
  $("c1").className=S.tool==="pen"?"pen":(S.tool==="text"?"txt":"");
}
function setTool(t){S.tool=S.tool===t?null:t;if(S.tool!=="text")commitNote();syncTools();}

function select(n){S.sel=n;S.seen=0;S.t0=0;S.mode="live";S.view=null;S.main=0;c1.data.datasets=[];
$("btnhist").textContent="history";$("zbadge").className="zoombadge";
if(S.state){const t=S.state.targets.find(z=>z.number===n);
if(t)S.t0=t.started_ts||0;}
loadAnnot();syncTools();render();c1.draw();}
function handle(m){if(m.type==="batch"){m.items.forEach(handle);return;}
if(m.type==="state"){S.state=m.state;
if(!S.sel&&m.state.targets.length)select(m.state.targets[0].number);
if(S.sel&&!m.state.targets.find(z=>z.number===S.sel)){S.sel=null;c1.data.datasets=[];loadAnnot();}
render();return;}
if(m.type==="qr"){if(S.state)S.state.qr=m.code;render();return;}
if(m.type==="sample"){if(m.ts>S.seen){S.seen=m.ts;push(m);}return;}}

async function pollState(){try{
const r=await fetch("/api/state",{cache:"no-store"});if(!r.ok)return;
const st=await r.json();S.state=st;
if(!S.sel&&st.targets.length)select(st.targets[0].number);
if(S.sel&&!st.targets.find(z=>z.number===S.sel)){S.sel=null;c1.data.datasets=[];loadAnnot();}
const cur=st.targets.find(z=>z.number===S.sel);
if(cur&&!S.t0)S.t0=cur.started_ts||0;
render();}catch(_){}}
async function pollSamples(){if(!S.sel)return;try{
const r=await fetch(`/api/recent/${S.sel}?after=${S.seen}`,{cache:"no-store"});if(!r.ok)return;
const j=await r.json();
(j.samples||[]).forEach(s=>{if(s.ts>S.seen){S.seen=s.ts;
push({target:S.sel,device:s.dev,ts:s.ts,rtt:s.rtt,state:s.state});}});}catch(_){}}
function connect(){try{
const ws=new WebSocket(`${location.protocol==="https:"?"wss":"ws"}://${location.host}/ws`);
ws.onmessage=e=>{try{handle(JSON.parse(e.data));}catch(_){}};
ws.onclose=()=>{setTimeout(connect,4000);};
ws.onerror=()=>{};
}catch(_){}}

function resetView(){S.view=null;$("zbadge").className="zoombadge";c1.draw();}
$("c1").addEventListener("wheel",e=>{
  e.preventDefault();
  if(!S.state||!S.sel)return;
  if(!S.view){S.view={lo:c1.options.scales.x.min,hi:c1.options.scales.x.max,
    y0:c1.options.scales.y.min,y1:c1.options.scales.y.max};}
  const v=S.view;
  $("zbadge").className="zoombadge on";
  const rect=$("c1").getBoundingClientRect();
  const A=c1.chartArea;
  const f=e.deltaY<0?0.82:1.22;
  if(e.shiftKey){
    const py=cl(e.clientY-rect.top,A.top,A.bottom);
    const yf=(A.bottom-py)/((A.bottom-A.top)||1);
    const llo=Math.log10(Math.max(v.y0,1)),lhi=Math.log10(Math.max(v.y1,1));
    const c=llo+(lhi-llo)*yf;
    v.y0=Math.pow(10,c+(llo-c)*f);
    v.y1=Math.pow(10,c+(lhi-c)*f);
    v.y0=cl(v.y0,20,20000);v.y1=cl(v.y1,Math.max(v.y0*1.2,60),200000);
  }else{
    const px=cl(e.clientX-rect.left,A.left,A.right);
    const xf=(px-A.left)/((A.right-A.left)||1);
    const anchor=v.lo+(v.hi-v.lo)*xf;
    let lo=anchor+(v.lo-anchor)*f,hi=anchor+(v.hi-anchor)*f;
    if(hi-lo<5){const m=(lo+hi)/2;lo=m-2.5;hi=m+2.5;}
    v.lo=lo;v.hi=hi;
  }
  c1.draw();
},{passive:false});

let drag=null;
$("c1").addEventListener("pointerdown",e=>{
  if(!S.state||!S.sel)return;
  const rect=$("c1").getBoundingClientRect();
  const A=c1.chartArea;
  const px=cl(e.clientX-rect.left,A.left,A.right);
  const py=cl(e.clientY-rect.top,A.top,A.bottom);
  if(S.tool==="text"){e.preventDefault();openNote(px,py);return;}
  if(S.tool==="pen"){
    e.preventDefault();
    S.stroke={p:[],lx:px,ly:py};
    const p0=pix2data(px,py);
    S.stroke.p.push([p0.t,p0.v]);
    try{$("c1").setPointerCapture(e.pointerId);}catch(_){}
    c1.draw();return;
  }
  drag={x:e.clientX,moved:false};
  try{$("c1").setPointerCapture(e.pointerId);}catch(_){}
});
$("c1").addEventListener("pointermove",e=>{
  if(S.stroke){
    const rect=$("c1").getBoundingClientRect();
    const A=c1.chartArea;
    const px=cl(e.clientX-rect.left,A.left,A.right);
    const py=cl(e.clientY-rect.top,A.top,A.bottom);
    if(Math.abs(px-S.stroke.lx)+Math.abs(py-S.stroke.ly)<2)return;
    S.stroke.lx=px;S.stroke.ly=py;
    const p=pix2data(px,py);
    S.stroke.p.push([p.t,p.v]);
    c1.draw();return;
  }
  if(!drag)return;
  if(!drag.moved){
    if(Math.abs(e.clientX-drag.x)<3)return;
    drag.moved=true;
    const n=Date.now()/1000;
    S.view={lo:n-LIVE_WIN,hi:n,y0:c1.options.scales.y.min,y1:c1.options.scales.y.max};
    $("zbadge").className="zoombadge on";
  }
  const rect=$("c1").getBoundingClientRect();
  const A=c1.chartArea;
  const per=(S.view.hi-S.view.lo)/Math.max(1,(A.right-A.left));
  const d=(e.clientX-drag.x)*per;
  S.view.lo-=d;S.view.hi-=d;
  drag.x=e.clientX;
  c1.draw();
});
const endDrag=()=>{
  if(S.stroke){
    if(S.stroke.p.length>1){S.ann.push({k:"s",p:S.stroke.p});saveAnnot();}
    S.stroke=null;c1.draw();
  }
  drag=null;
};
$("c1").addEventListener("pointerup",endDrag);
$("c1").addEventListener("pointercancel",endDrag);
$("c1").addEventListener("dblclick",resetView);
addEventListener("keydown",e=>{if(e.key==="Escape"){closeNote();resetView();}});

$("toolpen").onclick=()=>setTool("pen");
$("tooltext").onclick=()=>setTool("text");
$("toolundo").onclick=()=>{if(!S.sel||!S.ann.length)return;S.ann.pop();saveAnnot();c1.draw();};
$("toolclear").onclick=()=>{if(!S.sel||!S.ann.length)return;
if(!confirm("clear all annotations on this target?"))return;S.ann=[];saveAnnot();c1.draw();};

function tick(){const n=Date.now()/1000;
if(S.view){
  c1.options.scales.x.min=S.view.lo;c1.options.scales.x.max=S.view.hi;
  c1.options.scales.y.min=S.view.y0;c1.options.scales.y.max=S.view.y1;
}else if(S.mode==="live"){
  c1.options.scales.x.max=n;
  c1.options.scales.x.min=Math.min(Math.max(S.t0||0,n-LIVE_WIN),n-MIN_WIN);
}else{c1.options.scales.x.max=n;c1.options.scales.x.min=Math.min(S.t0||n-LIVE_WIN,n-MIN_WIN);}
c1.draw();}
setInterval(tick,250);
setInterval(pollState,1200);
setInterval(pollSamples,400);
setInterval(()=>{if(S.state)render();},900);
pollState();

async function exportPng(){
  if(!S.sel)return;
  const btn=$("btnpng"),label=btn.textContent;
  btn.disabled=true;btn.textContent="rendering";
  try{
    const r=await fetch(`/api/export/${S.sel}`,{cache:"no-store"});
    if(!r.ok)throw new Error("export endpoint failed");
    const j=await r.json();
    const rows=(j.samples||[]).filter(s=>s&&s.rtt>0).sort((a,b)=>a.ts-b.ts);
    if(rows.length<2)throw new Error("not enough data yet");

    const t0=rows[0].ts,t1=rows[rows.length-1].ts;
    const span=Math.max(t1-t0,1);
    const W=Math.round(cl(span*6,1700,14000)),H=1500;
    const L=76,R=W-236,T=118,B=H-70;

    const cv=document.createElement("canvas");
    cv.width=W;cv.height=H;
    const g=cv.getContext("2d");
    g.fillStyle="#05080a";g.fillRect(0,0,W,H);

    let lo=Infinity,hi=0;
    for(const s of rows){if(s.rtt<lo)lo=s.rtt;if(s.rtt>hi)hi=s.rtt;}
    lo=Math.max(20,lo*0.7);
    hi=Math.min(200000,Math.max(hi*1.35,lo*1.6));
    const ly0=Math.log10(lo),ly1=Math.log10(hi);
    const xp=t=>L+(t-t0)/span*(R-L);
    const yp=v=>B-cl((Math.log10(Math.max(v,1))-ly0)/(ly1-ly0),0,1)*(B-T);

    g.font="13px 'JetBrains Mono',monospace";
    for(let e=Math.floor(ly0);e<=Math.ceil(ly1);e++){
      const v=Math.pow(10,e);
      if(v<lo||v>hi)continue;
      const y=yp(v);
      g.strokeStyle="#131c25";g.lineWidth=1;
      g.beginPath();g.moveTo(L,y);g.lineTo(R,y);g.stroke();
      g.fillStyle="#3b4a59";
      g.fillText(v>=1000?(v/1000)+"s":v+"ms",16,y+4);
    }
    const step=Math.max(1,Math.round(span/14));
    for(let t=t0;t<=t1;t+=step){
      const x=xp(t);
      g.strokeStyle="#0e161d";g.beginPath();g.moveTo(x,T);g.lineTo(x,B);g.stroke();
      g.fillStyle="#3b4a59";g.fillText(hhmmss(t),x+4,B+22);
    }

    const phone=rows.filter(s=>s.device===S.main);
    let prev=null;
    for(const s of phone){
      if(prev){
        g.fillStyle=(TINT[prev.state]||"#5b6675")+"1f";
        g.fillRect(xp(prev.ts),T,Math.max(1,xp(s.ts)-xp(prev.ts)),B-T);
      }
      prev=s;
    }

    [[400,"fg"],[1000,"idle"],[2000,"sleep"]].forEach(([v,k])=>{
      if(v<lo||v>hi)return;
      g.save();g.setLineDash([6,7]);g.strokeStyle=TINT[k]+"66";
      g.beginPath();g.moveTo(L,yp(v));g.lineTo(R,yp(v));g.stroke();
      g.fillStyle=TINT[k]+"aa";g.fillText(v+"ms",L+8,yp(v)-7);g.restore();
    });

    const byDev=new Map();
    for(const s of rows){if(!byDev.has(s.device))byDev.set(s.device,[]);byDev.get(s.device).push(s);}
    const devs=[...byDev.entries()].sort((a,b)=>a[0]-b[0]);
    const legend=[];
    let ci=0;
    for(const [dev,arr] of devs){
      const col=DCOL[ci++%DCOL.length];
      legend.push({dev,col,arr});
      g.strokeStyle=col;g.lineWidth=dev===S.main?1.7:1.2;
      g.globalAlpha=dev===S.main?1:.72;
      g.beginPath();
      arr.forEach((s,i)=>{const x=xp(s.ts),y=yp(s.rtt);i?g.lineTo(x,y):g.moveTo(x,y);});
      g.stroke();g.globalAlpha=1;
      const med=median(arr.map(s=>s.rtt));
      for(const s of arr){
        if(s.rtt>Math.max(med*2.5,1200)){
          g.fillStyle=col;g.beginPath();g.arc(xp(s.ts),yp(s.rtt),3.2,0,7);g.fill();
        }
      }
    }

    if(S.ann.length){
      g.save();
      g.beginPath();g.rect(L,T,R-L,B-T);g.clip();
      g.lineJoin="round";g.lineCap="round";
      g.strokeStyle="rgba(255,58,78,.92)";g.lineWidth=1.2;
      for(const it of S.ann){
        if(it.k!=="s"||!it.p||it.p.length<2)continue;
        g.beginPath();
        it.p.forEach((pt,i)=>{const x=xp(pt[0]),y=yp(pt[1]);i?g.lineTo(x,y):g.moveTo(x,y);});
        g.stroke();
      }
      g.fillStyle="#ffffff";
      g.font="700 13px 'JetBrains Mono',monospace";
      g.shadowColor="rgba(0,0,0,.95)";g.shadowBlur=4;
      for(const it of S.ann){
        if(it.k!=="n")continue;
        g.fillText(it.text,xp(it.t),yp(it.v));
      }
      g.restore();
    }

    g.strokeStyle="#16202a";g.lineWidth=1;g.strokeRect(L-1,T-1,R-L+2,B-T+2);

    g.fillStyle="#d0e0ea";g.font="600 26px Inter,sans-serif";
    g.fillText("radar · session export",L,46);
    g.font="14px 'JetBrains Mono',monospace";g.fillStyle="#788d9d";
    g.fillText(`+${S.sel} · ${rows.length} receipts · ${devs.length} device(s) · ${fmtDur(span)} · ${S.ann.length} marks · exported ${new Date().toLocaleString()}`,L,76);

    const states={};
    for(const s of phone)states[s.state]=(states[s.state]||0)+1;
    let ly=T+6;
    g.font="12px 'JetBrains Mono',monospace";
    for(const l of legend){
      g.fillStyle=l.col;g.fillRect(R+18,ly-8,12,3);
      g.fillStyle="#9fb0c2";
      g.fillText(`#${l.dev} ${l.dev===S.main?"phone":"companion"} · ${l.arr.length} · med ${Math.round(median(l.arr.map(s=>s.rtt)))}ms`,R+38,ly);
      ly+=20;
    }
    ly+=10;
    for(const k of ["fg","idle","sleep","degraded","offline"]){
      if(!states[k])continue;
      g.fillStyle=TINT[k];g.fillRect(R+18,ly-8,12,3);
      g.fillStyle="#788d9d";g.fillText(`${k} ${states[k]}`,R+38,ly);
      ly+=18;
    }
    if(S.ann.length){
      g.fillStyle=INK;g.fillRect(R+18,ly-8,12,3);
      g.fillStyle="#788d9d";g.fillText(`annotations ${S.ann.length}`,R+38,ly);
    }

    const blob=await new Promise(res=>cv.toBlob(res,"image/png"));
    if(!blob)throw new Error("canvas encode failed");
    const a=document.createElement("a");
    a.href=URL.createObjectURL(blob);
    a.download=`radar-${S.sel}-${new Date().toISOString().replace(/[:.]/g,"-")}.png`;
    a.click();
    setTimeout(()=>URL.revokeObjectURL(a.href),8000);
    $("tsub").textContent=`exported ${rows.length} receipts`;
  }catch(err){
    $("tsub").textContent=String(err&&err.message||err);
  }finally{
    btn.disabled=false;btn.textContent=label;
  }
}

$("btnpng").onclick=exportPng;
$("scale").onclick=()=>{S.scale=S.scale==="log"?"linear":"log";
c1.options.scales.y.type=S.scale;
S.view=null;$("zbadge").className="zoombadge";
if(S.scale==="linear"){c1.options.scales.y.min=0;c1.options.scales.y.max=4200;}
else{c1.options.scales.y.min=80;c1.options.scales.y.max=5000;}
$("scale").textContent=S.scale==="log"?"linear":"log";c1.draw();};
$("btnhist").onclick=async()=>{
  if(S.mode==="hist"){S.mode="live";S.seen=0;S.view=null;c1.data.datasets=[];
    $("zbadge").className="zoombadge";
    $("btnhist").textContent="history";render();c1.draw();return;}
  if(!S.sel)return;
  const r=await fetch(`/api/history/${S.sel}`,{cache:"no-store"});const j=await r.json();
  const rows=(j.samples||[]).filter(s=>s.device===S.main);
  c1.data.datasets=[];
  if(rows.length){const d=ds();rows.forEach(s=>d.data.push({x:s.ts,y:s.rtt}));
    S.t0=rows[0].ts;}
  S.mode="hist";S.view=null;$("zbadge").className="zoombadge";
  $("btnhist").textContent="live";render();c1.draw();};
$("add").onclick=async()=>{const number=$("num").value.trim();if(!number)return;
const btn=$("add");btn.disabled=true;
try{
const r=await fetch("/api/targets",{method:"POST",headers:{"content-type":"application/json"},
body:JSON.stringify({number,autostart:true})});
const j=await r.json();
if(j.ok){$("num").value="";select(j.number);await pollState();}
else{$("tsub").textContent=j.error||"add failed";}
}catch(e){$("tsub").textContent="add failed";}
finally{btn.disabled=false;}};
$("num").addEventListener("keydown",e=>{if(e.key==="Enter")$("add").click();});
$("btnstart").onclick=()=>{if(S.sel)fetch(`/api/targets/${S.sel}/start`,{method:"POST"});};
$("btnstop").onclick=()=>{if(S.sel)fetch(`/api/targets/${S.sel}/stop`,{method:"POST"});};
syncTools();
connect();
</script></body></html>
"""


def main() -> None:
    here = os.path.dirname(os.path.abspath(__file__))
    store = Store(os.path.join(here, TELEMETRY_DB))
    hub = Hub()
    eng = Engine(store, hub, os.path.join(here, SESSION_DB))
    app = build_app(eng)

    port = free_port(PORT)
    url = f"http://{HOST}:{port}"
    print(f"\n  radar\n  {url}")
    print("  waiting for a WhatsApp link — scan the QR in the browser")
    if not ws_available():
        print("  [i] HTTP polling in use")
    print()
    if OPEN_BROWSER:
        threading.Timer(1.0, lambda: threading.Timer(0, lambda: webbrowser.open(url)).start()).start()
    uvicorn.run(app, host=HOST, port=port, log_level="warning")


if __name__ == "__main__":
    main()
