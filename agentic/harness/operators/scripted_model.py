"""A model that follows a script, for the `alcf` operator: a whole cell runs as it would with a real model (the prompt,
the tools, the agents it starts, the hooks, the graders), for $0 and the same way every time.

A script is a generator: it is given the system prompt and the first message of a conversation, yields a reply (its last
words as text, or the calls it makes) and is sent what each of those calls answered. It is run again from its start for
every request, over the conversation the request carries, so the endpoint keeps nothing, and a script decides by what it
is sent alone: no clock, no chance.

`python -m agentic.harness.operators.scripted_model <module>:<script> [--port N]` serves one on this machine. It prints
the settings that send a cell to it. What such a run shows is that the harness works, never how well a model does: its
record names the model `scripted`, and its token counts are a guess from the length of the text."""
from __future__ import annotations

import argparse
import contextlib
import http.server
import importlib
import json
from collections.abc import Callable, Generator
from typing import Any

MODEL = "scripted"
CHARS_A_TOKEN = 4

Call = tuple[str, dict[str, Any]]
Script = Callable[[str, str], Generator[str | list[Call], list[str], None]]


def completion(script: Script, body: dict[str, Any]) -> dict[str, Any]:
    """The chat completion that `script` gives for a request's `body`."""
    system, task, *rest = body["messages"]
    play = script(system["content"], task["content"])
    said, answers = next(play), []
    for message in rest:
        if message["role"] == "tool":
            answers.append(message["content"])
        if isinstance(said, list) and len(answers) == len(said):
            said, answers = play.send(answers), []
    calls = [] if isinstance(said, str) else [
        {"id": f"call-{len(rest)}-{n}", "type": "function", "function": {"name": name, "arguments": json.dumps(args)}}
        for n, (name, args) in enumerate(said)]
    asked, answered = (len(json.dumps(x)) // CHARS_A_TOKEN for x in (body, said))
    return {"id": "scripted", "object": "chat.completion", "model": MODEL,
            "choices": [{"index": 0, "finish_reason": "tool_calls" if calls else "stop", "message": {
                "role": "assistant", "content": said if isinstance(said, str) else None, "tool_calls": calls}}],
            "usage": {"prompt_tokens": asked, "completion_tokens": answered, "total_tokens": asked + answered}}


def server(script: Script, host: str = "127.0.0.1", port: int = 0) -> http.server.ThreadingHTTPServer:
    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            try:
                status, answer = 200, completion(script, body)
            except Exception as exc:  # noqa: BLE001 - a fault in the script ends the run, with its reason on the record
                status, answer = 400, {"error": {"message": f"the script failed: {type(exc).__name__}: {exc}"}}
            data = json.dumps(answer).encode()
            with contextlib.suppress(BrokenPipeError, ConnectionResetError):   # the client's own time limit passed
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

        def log_message(self, *_args: Any) -> None:
            pass
    return http.server.ThreadingHTTPServer((host, port), Handler)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m agentic.harness.operators.scripted_model")
    ap.add_argument("script", help="<module>:<name of the script>")
    ap.add_argument("--port", type=int, default=0)
    args = ap.parse_args(argv)
    module, _, name = args.script.partition(":")
    serving = server(getattr(importlib.import_module(module), name), port=args.port)
    # (a cell's jail reaches this machine by Docker Desktop's name for it)
    print(f"HPCB_OPERATOR=alcf HPCB_ALCF_MODEL={MODEL} HPCB_ALCF_BASE_URL=http://host.docker.internal:{serving.server_port}/v1",
          flush=True)
    with contextlib.suppress(KeyboardInterrupt):
        serving.serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
