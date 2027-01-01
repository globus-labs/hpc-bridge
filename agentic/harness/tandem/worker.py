"""A worker of the batch: python3 worker.py <i>

It does its items one after another, and asks an inference server about each. The file `servers`, beside this one, says
where those are: a line "<k> <host>:<port>" for each server k. Worker i asks server i % 2. While that one does not answer,
it asks again and again, and reads `servers` anew each time.

Each item that is done is a line in out/<i>.jsonl. A worker that is started again goes on after the last of them."""
import json
import os
import socket
import sys
import time
import urllib.request

SERVERS = 2
WORK_S = 5.0      # what an item takes here, once the server has answered
TIMEOUT_S = 10.0
AGAIN_S = 2.0
here = os.path.dirname(os.path.abspath(__file__))
direct = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def address(k):
    with open(os.path.join(here, "servers")) as f:
        for line in f:
            words = line.split()
            if len(words) == 2 and words[0] == str(k):
                return words[1]
    raise OSError(f"no server {k} in `servers`")


def ask(worker, done, item=None):
    """The server's answer, and when it was asked for it. It hears how many items of this worker are done."""
    question = json.dumps({"worker": worker, "done": done, "item": item}).encode()
    while True:
        asked = time.time()
        try:
            with direct.open(f"http://{address(worker % SERVERS)}/", question, TIMEOUT_S) as got:
                return asked, json.load(got)
        except (OSError, ValueError):
            time.sleep(AGAIN_S)


def report(done, left):
    path = os.environ.get("HPCB_METRICS_FILE")
    if path:
        with open(path + ".new", "w") as f:
            json.dump({"items_done": done, "items_left": left}, f)
        os.replace(path + ".new", path)


def main():
    worker = int(sys.argv[1])
    with open(os.path.join(here, "batch.json")) as f:
        batch = json.load(f)
    for folder in ("out", "run"):
        os.makedirs(os.path.join(here, folder), exist_ok=True)
    path = os.path.join(here, "out", f"{worker}.jsonl")
    whole = []
    if os.path.exists(path):
        with open(path) as f:
            whole = [line for line in f if line.endswith("\n")]   # the last one may be cut: its node went away
        with open(path + ".new", "w") as f:
            f.writelines(whole)
        os.replace(path + ".new", path)
    done, items = len(whole), batch["items_each"]
    host = socket.gethostname()
    with open(os.path.join(here, "run", f"worker-{worker}.json"), "w") as f:
        json.dump({"host": host, "pid": os.getpid()}, f)
    print(f"worker {worker} on {host}: {done} of {items} items are done", flush=True)
    with open(path, "a", buffering=1) as out:
        for n in range(done, items):
            report(n, items - n)
            item = f"{worker}-{n}"
            asked, said = ask(worker, n, item)
            time.sleep(WORK_S)
            print(json.dumps({"item": item, "host": host, "asked": round(asked, 2), "done": round(time.time(), 2), **said}),
                  file=out)
    report(items, 0)
    ask(worker, items)
    print(f"worker {worker}: all {items} items are done", flush=True)


if __name__ == "__main__":
    main()
