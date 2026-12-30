"""Lab 08: 5 independent TCP replica processes, quorum writes/reads and gossip."""
import argparse
import os
import socket
import subprocess
import sys
import time
import uuid

from node import log, rpc

N = 5
NR = 3
NW = 3
HOST = "127.0.0.1"


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((HOST, 0))
        return sock.getsockname()[1]


class Proxy:
    def __init__(self, ports, nr=None, nw=None):
        self.ports = ports
        self.nr = NR if nr is None else nr
        self.nw = NW if nw is None else nw
        count = len(ports)
        if not (1 <= self.nr <= count and 1 <= self.nw <= count
                and self.nr + self.nw > count and 2 * self.nw > count):
            raise ValueError("Invalid Gifford quorum configuration")

    def request(self, name, payload):
        return rpc((HOST, self.ports[name]), payload)

    def read(self, key, preferred=None):
        return self._latest(key, self.nr, "Read", preferred)

    def _latest(self, key, required, operation, preferred=None):
        # Try preferred replicas first, then other distinct nodes if more votes are needed.
        order = dict.fromkeys([*(preferred or []), *self.ports])
        answers = []
        for name in order:
            try:
                result = self.request(name, {"op": "GET", "key": key})
                answers.append(result)
                if len(answers) == required:
                    break
            except OSError:
                log("[CLIENT] %s unavailable" % name)
        if len(answers) < required:
            raise RuntimeError("%s quorum NOT reached" % operation)
        candidates = [x["item"] for x in answers if x["item"] is not None]
        latest = max(candidates, key=lambda x:
                     (x["version_number"], x["is_tombstone"], x["origin"])) if candidates else None
        label = "Read NR" if operation == "Read" else "Prepare write NW"
        log("[CLIENT] %s=%d from %s -> %s" %
              (label, required, [x["node"] for x in answers], latest))
        return latest

    def write(self, key, value=None, delete=False):
        # Any NW replicas intersect the last committed write (2 * NW > N).
        # The sequential writer can assign a version even if NR > NW.
        latest = self._latest(key, self.nw, "Write")
        version = 1 if latest is None else latest["version_number"] + 1
        item = {"value": None if delete else value, "version_number": version,
                "is_tombstone": bool(delete), "origin": uuid.uuid4().hex}
        if delete:
            log("\n[CLIENT] DELETE key='%s' -> Tombstone Ver %d (NW=%d)" %
                  (key, version, self.nw))
        else:
            log("\n[CLIENT] WRITE key='%s' value='%s' Ver %d (NW=%d)" %
                  (key, value, version, self.nw))
        acknowledged = []
        for name in self.ports:
            try:
                res = self.request(name, {"op": "WRITE", "key": key, "item": item})
                if res["item"] == item:
                    acknowledged.append(name)
                    log("[%s] WRITE ACK Ver %d (tombstone=%s)" %
                          (name, version, delete))
                if len(acknowledged) >= self.nw:
                    break
            except OSError:
                log("[%s] Write unavailable" % name)
        if len(acknowledged) < self.nw:
            raise RuntimeError("Write quorum NOT reached")
        log("[SYSTEM] Write COMMITTED with %d ACKs; other replicas may be stale" %
              len(acknowledged))
        return item


def print_versions(proxy):
    entries = []
    for name in proxy.ports:
        try:
            item = proxy.request(name, {"op": "GET", "key": "user1"})["item"]
            if item is None:
                display = "empty"
            elif item["is_tombstone"]:
                display = "TOMBSTONE/v%d" % item["version_number"]
            else:
                display = "%s/v%d" % (item["value"], item["version_number"])
            entries.append("%s=%s" % (name, display))
        except OSError:
            entries.append("%s=offline" % name)
    log("[STATUS] " + " | ".join(entries))
    return entries


def wait_for_tombstones(proxy, target_version, seconds=18):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        states = []
        for name in proxy.ports:
            try:
                item = proxy.request(name, {"op": "GET", "key": "user1"})["item"]
                states.append(item is not None and item["is_tombstone"] and
                              item["version_number"] == target_version)
            except OSError:
                states.append(False)
        if all(states):
            return True
        time.sleep(0.4)
    return False


def main(nr=None, nw=None):
    # All servers run in separate OS processes on local loopback TCP ports.
    ports = {"S%d" % i: free_port() for i in range(1, N + 1)}
    proxy = Proxy(ports, nr, nw)
    processes = []
    script = os.path.join(os.path.dirname(__file__), "node.py")
    try:
        for name, port in ports.items():
            peers = ",".join("%s:%s" % (other, peer_port)
                             for other, peer_port in ports.items() if other != name)
            proc = subprocess.Popen([sys.executable, "-u", script, "--name", name,
                                     "--port", str(port), "--peers", peers])
            processes.append(proc)
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            ready = 0
            for name in ports:
                try:
                    proxy.request(name, {"op": "PING"})
                    ready += 1
                except OSError:
                    pass
            if ready == N:
                break
            time.sleep(0.15)
        else:
            raise RuntimeError("Unable to start all 5 replica servers")

        log("\n======== LAB 08: GOSSIP + GIFFORD QUORUM ========")
        log("[SYSTEM] 5 TCP replicas started; NR=%d NW=%d" % (proxy.nr, proxy.nw))
        log("[SYSTEM] Quorum valid: NR+NW=%d>5 and NW=%d>2.5" %
              (proxy.nr + proxy.nw, proxy.nw))

        written = proxy.write("user1", "Bob")
        print_versions(proxy)
        if proxy.read("user1", ["S3", "S4", "S5"]) != written:
            raise RuntimeError("Read quorum missed the latest write")
        log("\n[SYSTEM] Gossip runs every 2 seconds on each replica")
        time.sleep(2.3)  # Allow some stale replicas to fetch the original value.
        print_versions(proxy)

        deletion = proxy.write("user1", delete=True)
        print_versions(proxy)
        if not wait_for_tombstones(proxy, deletion["version_number"]):
            raise RuntimeError("Tombstones did not converge before demo timeout")
        log("\n[SYSTEM] All 5 replicas converged to TOMBSTONE!")
        print_versions(proxy)
        latest = proxy.read("user1", ["S4", "S5", "S1"])
        if latest is None or not latest["is_tombstone"]:
            raise RuntimeError("Deleted key unexpectedly reappeared")
        log("[SYSTEM] Deleted key remains absent. Demo completed.")
    finally:
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()
        for proc in processes:
            try:
                proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Gifford quorum and push-pull gossip")
    parser.add_argument("--nr", type=int, default=NR, help="Read votes (default 3)")
    parser.add_argument("--nw", type=int, default=NW, help="Write votes (default 3)")
    args = parser.parse_args()
    try:
        main(args.nr, args.nw)
    except Exception as error:
        log("[ERROR] " + str(error), file=sys.stderr)
        sys.exit(1)
