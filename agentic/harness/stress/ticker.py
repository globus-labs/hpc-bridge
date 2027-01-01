"""The long command each worker keeps running on its share of a node: it counts, says a service of its own is there,
and ends when told, with what it counted. Run by a node's own Python, on the standard library alone:
`ticker.py <its name> <the file whose appearance ends it>`. Its last line says how it went:
`{"pid": …, "ticks": …, "gap_s": the longest it was ever held up}`."""
import json
import os
import socket
import sys
import time

TICK_S = 0.2


def main(name: str, stop: str) -> None:
    listening = socket.create_server(("127.0.0.1", 0))   # (this machine alone can reach it)
    at = os.environ["HPCB_SERVICES_FILE"]
    with open(at + ".new", "w") as f:
        json.dump([{"name": name, "port": listening.getsockname()[1], "protocol": "tcp"}], f)
    os.replace(at + ".new", at)
    ticks, gap, last = 0, 0.0, time.monotonic()
    while not os.path.exists(stop):
        time.sleep(TICK_S)
        now = time.monotonic()
        ticks, gap, last = ticks + 1, max(gap, now - last), now
    print(json.dumps({"pid": os.getpid(), "ticks": ticks, "gap_s": round(gap, 3)}))


if __name__ == "__main__":
    main(*sys.argv[1:])
