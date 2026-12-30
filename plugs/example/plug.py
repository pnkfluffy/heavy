"""The example plug: a small outside runner plug that runs nothing (tests/fixtures/outside-cases.json). It is also the fake
plug of the contract tests (tests/test_outside_runners.py). Standard library only.

  plug.py SOCKET MODE LOG [BEAT_S [SCRIPT]]

It serves SOCKET until SIGTERM and then removes it. It serves only callers of its own uid and appends one JSON line
per event to LOG: listening, each request with the peer's pid, released.
MODE picks its behaviour:
  ok            a good plug: free offers and quotes, a short run, cancel confirmed for a lease it holds
  slow          every reply after 2 s
  invalid       every reply is a line that is not JSON
  v2            every reply has v 2
  paid          offers and quotes take=true with cost paid; start is accepted with cost paid, then waits
  silent        start: accepted, phase transfer_in, then nothing; cancel confirmed
  crash         start: accepted, phase execution, then the process exits
  hold          start: accepted, phase execution, then a beat every BEAT_S until the caller goes away
  unconfirmed   start: accepted, phase execution, then nothing; cancel confirmed=false
  outcrash      start: accepted, one out event and no phase, then the process exits
  slowclaim     start: phase prepare and a beat every BEAT_S for 1 s, then the ok run
  claimforever  start: phase prepare and a beat every BEAT_S, never accepted
  noticket      offers take=true without a ticket
  ticket        start runs as ok only with a ticket of one of its offers, once; else end at prepare
  refuse        offer and quote say no; start ends at prepare at once, as a plug that refuses the money state or
                the paths
  cap1          a running cap of 1: a take holds the one place for 90 s, a quote holds nothing
  old           a plug older than quote: quote gets the unknown op error, everything else as ok
  beatforever   start: accepted, phase execution, then a beat every BEAT_S and never an end; cancel confirmed
  live          start: as ok, with the beats of LIVE_BEATS
  script        the JSON file SCRIPT, read again at each request, says what happens (heavy's job tests write it):
                offer {..}     fields over the free take (take false with a why: a refusal)
                refuse TEXT    start ends at prepare with this why, before any claim (a start-role plug, a command
                               that the plug refuses, money that moved)
                machine, cost  of `accepted` (default m-1, free)
                events [..]    sent after `accepted`: phase and beat rows as they are, out rows as {ev, fd, text}
                files {..}     relative path -> text, written into the start's output_root before the end (copy-back)
                read [..]      relative paths of the start's root whose text goes into the log (row ev read)
                close true     the connection closes with no end (cancel answers `confirmed` of the script)
                end {..}       fields over a passed end at copy_back
                A start needs the ticket of one of this plug's offers, one time.
Every mode answers `drain` (no new job for for_s seconds) and answers an op that it does not know with
{v, error: "unknown op '<op>'"}.
"""
import base64
import json
import os
import signal
import socket
import struct
import sys
import threading
import time
import uuid

V = 1
REFUSAL = "Fake day window: 3 free day starts (closed; opens at 20)"
DRAINING = "plug draining"
LIVE_BEATS = ({"live": {"cpu_pct": 42.5, "mem_pct": 25.0, "mem_used_gb": 4.0, "mem_limit_gb": 16.0, "cpus": 8}},
              {"live": {"cpu_pct": -1, "mem_pct": "50", "cpus": True, "mem_used_gb": float("nan"), "mem_limit_gb": 16,
                        "load": 3}},
              {"live": "busy"}, {"live": {}}, {})


def peer(conn):
    """(uid, pid) of the caller; (None, None) when this platform does not say."""
    try:
        if hasattr(socket, "SO_PEERCRED"):
            pid, uid, _ = struct.unpack("3i", conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i")))
            return uid, pid
        if hasattr(socket, "LOCAL_PEERCRED"):
            uid = struct.unpack_from("II", conn.getsockopt(0, socket.LOCAL_PEERCRED, struct.calcsize("IIh16I")))[1]
            return uid, struct.unpack("i", conn.getsockopt(0, 2, struct.calcsize("i")))[0]
    except OSError:
        pass
    return None, None


class Plug:
    def __init__(self, path, mode, log_path, beat_s=0.2, script_path=None):
        self.path, self.mode, self.log_path, self.script_path = path, mode, log_path, script_path
        self.beat_s = float(beat_s)
        self.leases = set()
        self.tickets = set()
        self.holds = {}
        self.started = []
        self.drain = {"until": 0.0}
        self.lock = threading.Lock()

    def script(self):
        if self.mode != "script":
            return {}
        with open(self.script_path) as stream:
            return json.load(stream)
    def log(self, row):
        with self.lock, open(self.log_path, "a") as out:
            out.write(json.dumps(row) + "\n")

    def send(self, conn, row):
        if self.mode == "invalid":
            conn.sendall(b"not json\n")
            return
        conn.sendall(json.dumps(dict(row, v=2 if self.mode == "v2" else V)).encode() + b"\n")

    def run_script(self, conn, request, plan):
        job = request.get("job")
        end = {"ev": "end", "exit": 0, "stage": "copy_back", "infra": False, "why": None, "copied": 1, "env_id": "env-1",
               "refused": None, "out_overflow": False, "facts": {}}
        refuse = plan.get("refuse")
        if not refuse and request.get("ticket") not in self.tickets:
            refuse = "start needs a live ticket from this plug's offer"
        if refuse:
            self.send(conn, dict(end, exit=98, stage="prepare", infra=True, why=refuse, copied=0, env_id=None))
            return
        self.tickets.discard(request.get("ticket"))
        self.started.append(job)
        self.send(conn, {"ev": "phase", "name": "prepare", "t": time.time()})
        lease = str(uuid.uuid4())
        self.leases.add(lease)
        self.send(conn, {"ev": "accepted", "lease": lease, "machine": plan.get("machine", "m-1"), "cost": plan.get("cost", "free")})
        self.log({"ev": "accepted", "job": job, "lease": lease})
        try:
            for event in plan.get("events") or ():
                if event.get("ev") == "out":
                    event = {"ev": "out", "fd": event.get("fd", 1), "b64": base64.b64encode(event["text"].encode()).decode()}
                self.send(conn, dict({"t": time.time()} if event.get("ev") in ("phase", "beat") else {}, **event))
            seen = {}
            for name in plan.get("read") or ():
                with open(os.path.join(request["root"], name)) as stream:
                    seen[name] = stream.read()
            if seen:
                self.log({"ev": "read", "job": job, "files": seen})
            for name, text in (plan.get("files") or {}).items():
                target = os.path.join(request["output_root"], name)
                os.makedirs(os.path.dirname(target), exist_ok=True)
                with open(target, "w") as stream:
                    stream.write(text)
            if plan.get("close"):
                return
            self.send(conn, dict(end, **(plan.get("end") or {})))
            self.leases.discard(lease)
        except OSError:
            self.leases.discard(lease)
            self.log({"ev": "released", "job": job, "lease": lease})

    def run(self, conn, request):
        job = request.get("job")
        if time.time() < self.drain["until"]:
            self.send(conn, {"ev": "end", "exit": 98, "stage": "prepare", "infra": True, "why": DRAINING, "copied": 0,
                        "env_id": None, "refused": None, "out_overflow": False, "facts": {}})
            return
        if self.mode == "script":
            return self.run_script(conn, request, self.script())
        if self.mode == "refuse" or (self.mode == "ticket" and request.get("ticket") not in self.tickets):
            why = REFUSAL if self.mode == "refuse" else "start needs a live ticket from this plug's offer"
            self.send(conn, {"ev": "end", "exit": 98, "stage": "prepare", "infra": True, "why": why, "copied": 0,
                        "env_id": None, "refused": None, "out_overflow": False, "facts": {}})
            return
        self.tickets.discard(request.get("ticket"))
        self.started.append(job)
        if self.mode in ("slowclaim", "claimforever"):
            self.send(conn, {"ev": "phase", "name": "prepare", "t": time.time()})
            began = time.time()
            while self.mode == "claimforever" or time.time() - began < 1.0:
                time.sleep(self.beat_s)
                self.send(conn, {"ev": "beat", "t": time.time()})
        lease = str(uuid.uuid4())
        self.leases.add(lease)
        paid = self.mode == "paid"
        self.send(conn, {"ev": "accepted", "lease": lease, "machine": "m-1", "cost": "paid" if paid else "free"})
        self.log({"ev": "accepted", "job": job, "lease": lease})
        if self.mode == "outcrash":
            self.send(conn, {"ev": "out", "fd": 1, "b64": base64.b64encode(b"ran\n").decode()})
            os._exit(3)
        if self.mode in ("ok", "slowclaim", "ticket", "live"):
            for name in ("prepare", "transfer_in", "execution", "copy_back"):
                self.send(conn, {"ev": "phase", "name": name, "t": time.time()})
            self.send(conn, {"ev": "out", "fd": 1, "b64": base64.b64encode(b"hello\n").decode()})
            for beat in LIVE_BEATS if self.mode == "live" else ({},):
                self.send(conn, dict(beat, ev="beat", t=time.time()))
            self.send(conn, {"ev": "end", "exit": 0, "stage": "copy_back", "infra": False, "why": None, "copied": 1,
                        "env_id": "env-1", "refused": None, "out_overflow": False, "facts": {}})
            self.leases.discard(lease)
            return
        if self.mode == "silent":
            self.send(conn, {"ev": "phase", "name": "transfer_in", "t": time.time()})
        else:
            self.send(conn, {"ev": "phase", "name": "execution", "t": time.time()})
        if self.mode == "crash":
            os._exit(3)
        while True:
            time.sleep(self.beat_s)
            if self.mode not in ("hold", "beatforever"):
                continue
            try:
                self.send(conn, {"ev": "beat", "t": time.time()})
            except OSError:
                self.leases.discard(lease)
                self.log({"ev": "released", "job": job, "lease": lease})
                return

    def serve(self, conn):
        with conn:
            uid, pid = peer(conn)
            if uid != os.getuid():
                return
            data = b""
            while b"\n" not in data:
                chunk = conn.recv(65536)
                if not chunk:
                    return
                data += chunk
            request = json.loads(data.split(b"\n", 1)[0])
            op = request.get("op")
            self.log({"op": op, "request": request, "peer_pid": pid})
            if self.mode == "slow":
                time.sleep(2.0)
            if op == "hello":
                self.send(conn, {"name": "fake", "label": "Fake runner", "version": "1", "health": "ok", "why": None})
            elif op == "status":
                self.send(conn, {"health": "ok", "why": None, "busy": len(self.leases) + len(self.holds), "waiting": 0,
                            "starts_today": len(self.started), "by": []})
            elif op == "offer" or op == "quote" and self.mode != "old":
                now = time.time()
                live = {one for one, at in self.holds.items() if now - at < 90 and one != request.get("job")}
                answer = {"take": True, "why": None, "cost": "paid" if self.mode == "paid" else "free", "eta_s": 30,
                          "class": "small", "valid_s": 20}
                answer.update(self.script().get("offer") or {})
                if self.mode == "refuse" or self.mode == "cap1" and live or now < self.drain["until"]:
                    why = (DRAINING if now < self.drain["until"] else REFUSAL if self.mode == "refuse"
                           else "%d jobs on Fake (limit 1)" % len(live))
                    answer = dict(answer, take=False, why=why, **{"class": None})
                if op == "offer":
                    for other in set(self.holds) - live:
                        del self.holds[other]
                    ticket = None if self.mode == "noticket" or not answer["take"] else str(uuid.uuid4())
                    self.tickets.add(ticket)
                    if answer["take"] and self.mode == "cap1":
                        self.holds[request.get("job")] = now
                    answer["ticket"] = ticket
                self.send(conn, answer)
            elif op == "cancel":
                held = request.get("lease") in self.leases
                confirmed = held and self.mode != "unconfirmed" and self.script().get("confirmed", True)
                if confirmed:
                    self.leases.discard(request.get("lease"))
                    self.log({"ev": "released", "job": request.get("job"), "lease": request.get("lease")})
                self.send(conn, {"confirmed": confirmed, "why": None if confirmed else "lease not stopped"})
            elif op == "start":
                self.run(conn, request)
            elif op == "drain" and self.mode != "old":
                for_s = request.get("for_s")
                for_s = for_s if type(for_s) in (int, float) and 0 <= for_s else 0
                self.drain["until"] = time.time() + min(for_s, 900)
                self.send(conn, {"busy": len(self.leases)})
            else:
                self.send(conn, {"error": "unknown op %r" % (op,)})

    def listen(self):
        os.makedirs(os.path.dirname(self.path), mode=0o700, exist_ok=True)
        if os.path.lexists(self.path):
            os.unlink(self.path)
        server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        old = os.umask(0o177)
        try:
            server.bind(self.path)
        finally:
            os.umask(old)
        server.listen(16)

        def stop(*_):
            try:
                os.unlink(self.path)
            finally:
                os._exit(0)
        signal.signal(signal.SIGTERM, stop)
        self.log({"ev": "listening", "pid": os.getpid()})
        while True:
            conn, _ = server.accept()
            threading.Thread(target=self.serve, args=(conn,), daemon=True).start()


if __name__ == "__main__":
    Plug(*sys.argv[1:]).listen()
