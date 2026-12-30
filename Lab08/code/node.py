"""Replica TCP server: versioned key-value data + Push-Pull gossip."""
import argparse
import json
import random
import socket
import socketserver
import threading
import sys


def log(message, *, file=None):
    # Multiple processes share this console. Emit each line in one write.
    stream = sys.stdout if file is None else file
    stream.write(message + "\n")
    stream.flush()


def rpc(address, request, timeout=1.0):
    host, port = address
    with socket.create_connection((host, port), timeout=timeout) as conn:
        conn.settimeout(timeout)
        conn.sendall((json.dumps(request, ensure_ascii=False) + "\n").encode("utf-8"))
        with conn.makefile("r", encoding="utf-8") as incoming:
            line = incoming.readline()
    if not line:
        raise ConnectionError("No response from replica")
    result = json.loads(line)
    if not result.get("ok", False):
        raise RuntimeError(result.get("error", "Unknown error"))
    return result


def newer(candidate, current):
    """Version order; tombstone wins a tie to avoid reviving a deleted key."""
    if current is None:
        return True
    a = (candidate["version_number"], bool(candidate["is_tombstone"]), candidate["origin"])
    b = (current["version_number"], bool(current["is_tombstone"]), current["origin"])
    return a > b


class Replica:
    def __init__(self, name, peers):
        self.name = name
        self.peers = peers
        self.data = {}
        self.lock = threading.Lock()
        self.stop = threading.Event()

    def snapshot(self):
        with self.lock:
            return {k: dict(v) for k, v in self.data.items()}

    def merge(self, incoming):
        updated = []
        with self.lock:
            for key, value in incoming.items():
                if newer(value, self.data.get(key)):
                    self.data[key] = dict(value)
                    updated.append((key, value["version_number"], value["is_tombstone"]))
        return updated

    def handle(self, request):
        op = request.get("op")
        if op == "PING":
            return {"ok": True, "node": self.name}
        if op == "GET":
            key = request["key"]
            return {"ok": True, "node": self.name, "item": self.snapshot().get(key)}
        if op == "STATUS":
            return {"ok": True, "node": self.name, "state": self.snapshot()}
        if op == "WRITE":
            key, item = request["key"], request["item"]
            changed = self.merge({key: item})
            return {"ok": True, "node": self.name, "applied": bool(changed),
                    "item": self.snapshot()[key]}
        if op == "GOSSIP":
            updates = self.merge(request["state"])
            if updates:
                for key, version, tombstone in updates:
                    log("[%s] Gossip received: key=%s ver=%s tombstone=%s" %
                          (self.name, key, version, tombstone))
            return {"ok": True, "node": self.name, "state": self.snapshot()}
        raise ValueError("Unsupported operation: " + str(op))

    def gossip_loop(self):
        # Every 2 seconds choose a random peer and exchange states in both directions.
        while not self.stop.wait(2.0):
            if not self.peers:
                continue
            peer_name, peer_port = random.choice(self.peers)
            try:
                response = rpc(("127.0.0.1", peer_port),
                               {"op": "GOSSIP", "state": self.snapshot()})
                updates = self.merge(response["state"])
                log("[GOSSIP] %s <-> %s (Push-Pull), updated_keys=%d" %
                      (self.name, peer_name, len(updates)))
                for key, version, tombstone in updates:
                    log("[%s] Memory updated: key=%s ver=%s tombstone=%s" %
                          (self.name, key, version, tombstone))
            except (OSError, RuntimeError, ValueError) as exc:
                log("[GOSSIP] %s cannot reach %s: %s" %
                      (self.name, peer_name, exc))


class TCPHandler(socketserver.StreamRequestHandler):
    def handle(self):
        try:
            line = self.rfile.readline(1024 * 1024)
            if not line:
                return
            answer = self.server.replica.handle(json.loads(line.decode("utf-8")))
        except (ValueError, KeyError, TypeError) as exc:
            answer = {"ok": False, "error": str(exc)}
        self.wfile.write((json.dumps(answer, ensure_ascii=False) + "\n").encode("utf-8"))


class TCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--peers", required=True, help="S2:19142,S3:19143,...")
    args = parser.parse_args()
    peers = [(pair.split(":")[0], int(pair.split(":")[1]))
             for pair in args.peers.split(",") if pair]
    replica = Replica(args.name, peers)
    with TCPServer(("127.0.0.1", args.port), TCPHandler) as server:
        server.replica = replica
        thread = threading.Thread(target=replica.gossip_loop, daemon=True)
        thread.start()
        log("[%s] Listening on 127.0.0.1:%d" % (args.name, args.port))
        try:
            server.serve_forever(poll_interval=0.2)
        finally:
            replica.stop.set()


if __name__ == "__main__":
    main()
