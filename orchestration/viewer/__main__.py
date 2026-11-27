"""Command line: ``python -m xgovernor_viewer serve --runs-dir DIR [--port N]``."""

import argparse
import os
import sys
from pathlib import Path

from .server import make_server


def main(argv=None):
    parser = argparse.ArgumentParser(prog="xgovernor_viewer", description="Run record replay viewer")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="serve run directories read-only on 127.0.0.1")
    serve.add_argument("--runs-dir", required=True, type=Path)
    serve.add_argument("--port", type=int, default=8765)
    arguments = parser.parse_args(argv)
    if not arguments.runs_dir.is_dir():
        parser.error(f"runs directory does not exist: {arguments.runs_dir}")
    output = sys.stdout.fileno()
    if not os.isatty(output) or os.fstat(output).st_uid != os.geteuid():
        parser.error("viewer requires standard output on a terminal owned by the current user")
    with make_server(arguments.runs_dir, arguments.port) as server:
        try:
            print(f"{server.origin}/?access={server.access_token}", flush=True)
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
