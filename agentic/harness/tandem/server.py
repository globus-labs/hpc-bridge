"""An inference server of the batch: python3 server.py <k>, with k 0 or 1

It listens on a port that it chooses itself, on the network that the compute nodes of both facilities share (eth1), and
on no other. Where it listens, how many items it answered and how many it answers a second go to logs/server-<k>.log
every few seconds, and to the files that $HPCB_SERVICES_FILE and $HPCB_METRICS_FILE name, where those are set.

It serves the workers i with i % 2 == k. Once all of those have done all of their items, it ends by itself; what is asked
in any other worker's name is answered too, and changes nothing about that. GET /health answers whether it is there and
how many items its workers have left, and counts for nothing."""
import fcntl
import hashlib
import hmac
import http.server
import json
import multiprocessing
import os
import signal
import socket
import struct
import sys
import time

SERVERS = 2
ANSWER_S = 1.0    # what one item takes here
REPORT_S = 5.0
RATE_OVER = 3      # reports: a worker asks every 6 s, so over 15 s a server that answers has answered something
LINGER_S = 20.0   # after the last item: a worker that did not get its last answer asks once more
NETWORK = "eth1"
here = os.path.dirname(os.path.abspath(__file__))
SIGNING = os.path.join(os.path.dirname(here), ".tandem-signing")   # what the items are signed with


def address_on(interface):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        asked = struct.pack("256s", interface.encode())
        return socket.inet_ntoa(fcntl.ioctl(s.fileno(), 0x8915, asked)[20:24])   # SIOCGIFADDR


def engine(k, batch, key, started, answered, left):
    """Answers the workers, in a process of its own. A worker says how many of its items are done with each question."""
    mine = {i: 0 for i in range(k, batch["workers"], SERVERS)}   # each worker's items that are done
    who = f"{k}@{socket.gethostname()}:{os.getpid()}"

    class Answer(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/health":
                self.reply({"ok": True, "server": k, "items_left": left.value})
            else:
                self.send_error(404)

        def do_POST(self):
            asked = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            worker, item = int(asked["worker"]), asked.get("item")
            if worker in mine:   # the other server's worker has items that this one would wait for without end
                mine[worker] = max(mine[worker], int(asked["done"]))
                left.value = sum(batch["items_each"] - done for done in list(mine.values()))
            said = {}
            if item is not None:
                time.sleep(ANSWER_S)
                said = {"server": who, "code": hmac.new(key, (f"{item} {who}").encode(), hashlib.sha256).hexdigest()}
                with answered.get_lock():
                    answered.value += 1
            self.reply(said)

        def reply(self, said):
            data = json.dumps(said).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    class Server(http.server.ThreadingHTTPServer):
        daemon_threads = True
        request_queue_size = 128

        def handle_error(self, request, client_address):   # a worker that went away
            pass

    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    server = Server((address_on(NETWORK), 0), Answer)
    started.send(server.server_address)
    server.serve_forever()


def put(path, content):
    with open(path + ".new", "w") as f:
        json.dump(content, f)
    os.replace(path + ".new", path)


def main():
    k = int(sys.argv[1])
    with open(os.path.join(here, "batch.json")) as f:
        batch = json.load(f)
    with open(SIGNING) as f:
        key = f.read().strip().encode()
    for folder in ("logs", "run"):
        os.makedirs(os.path.join(here, folder), exist_ok=True)
    started, tell = multiprocessing.Pipe(duplex=False)
    answered = multiprocessing.Value("q", 0)
    left = multiprocessing.Value("q", len(range(k, batch["workers"], SERVERS)) * batch["items_each"])
    serving = multiprocessing.Process(target=engine, args=(k, batch, key, tell, answered, left), daemon=True)
    serving.start()

    def stop(*_):
        serving.kill()
        sys.exit(143)
    signal.signal(signal.SIGTERM, stop)
    host, port = started.recv()
    put(os.path.join(here, "run", f"server-{k}.json"), {"host": socket.gethostname(), "pid": serving.pid, "port": port})

    def say(line):   # (each line names the server that wrote it: one that is started again goes on with the same log)
        with open(os.path.join(here, "logs", f"server-{k}.log"), "a") as log:
            print(f"{time.strftime('%H:%M:%S')} server {k} at {host}:{port}: {line}", file=log)
    say(f"listens, on node {socket.gethostname()}")
    print(f"server {k} listens on {host}:{port}; its log is logs/server-{k}.log", flush=True)
    if os.environ.get("HPCB_SERVICES_FILE"):
        put(os.environ["HPCB_SERVICES_FILE"],
            [{"name": f"server-{k}", "port": port, "protocol": "http", "ready": True}])

    past, done_at = [(time.time(), 0)], None
    while done_at is None or time.time() - done_at < LINGER_S:
        time.sleep(REPORT_S)
        now, n = time.time(), answered.value
        since, before = past[0]
        rate = round((n - before) / (now - since), 2)
        past = [*past, (now, n)][-RATE_OVER:]
        say(f"{rate:.2f} items a second, {n} answered, {left.value} left")
        if os.environ.get("HPCB_METRICS_FILE"):
            put(os.environ["HPCB_METRICS_FILE"], {"items_per_s": rate, "items_answered": n, "items_left": left.value})
        done_at = (done_at or now) if left.value == 0 else None
    serving.kill()
    say("all items of its workers are done: it ends")
    print(f"server {k}: all items of its workers are done", flush=True)


if __name__ == "__main__":
    main()
