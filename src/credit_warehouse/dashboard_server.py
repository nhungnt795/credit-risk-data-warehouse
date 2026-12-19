"""Serve only generated reporting files, never model artifacts or raw records."""

import os
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

from .settings import OUTPUT_DIR

if __name__ == "__main__":
    server = ThreadingHTTPServer(
        (os.environ["DASHBOARD_BIND"], int(os.environ["DASHBOARD_CONTAINER_PORT"])),
        partial(SimpleHTTPRequestHandler, directory=str(OUTPUT_DIR / "reports")),
    )
    server.serve_forever()
