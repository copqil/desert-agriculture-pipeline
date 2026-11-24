"""Loopback-published course service. Each connection replays the snapshot in order."""
import csv
import json
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

DATA = Path(__file__).resolve().parent / "irrigation"


def records():
    with (DATA / "gastat_qassim_2017.csv").open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            yield {"source": "GASTAT", "record": row}
    for row in json.loads((DATA / "sio_original.json").read_text(encoding="utf-8-sig")):
        yield {"source": "SIO", "record": row}


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/health":
            body = b'{"status":"ok"}\n'
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if self.path != "/stream":
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        try:
            for seq, event in enumerate(records(), start=1):
                if seq > 1:
                    time.sleep(1)
                event["sequence"] = seq
                line = json.dumps(event, ensure_ascii=False) + "\n"
                self.wfile.write(line.encode("utf-8"))
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            return


if __name__ == "__main__":
    print("Irrigation snapshot stream ready on port 8765", flush=True)
    ThreadingHTTPServer(("0.0.0.0", 8765), Handler).serve_forever()
