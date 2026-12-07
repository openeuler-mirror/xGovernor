"""Command line for the run record replay viewer."""

import argparse
import os
import stat
import sys
from pathlib import Path

from .server import DEFAULT_PORT, make_server


def main(argv=None):
    parser = argparse.ArgumentParser(prog="xgovernor_viewer", description="Run record replay viewer")
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve", help="serve run directories read-only in the foreground")
    serve.add_argument("--runs-dir", required=True, type=Path)
    serve.add_argument("--listen", default="127.0.0.1", help="address to listen on (default: 127.0.0.1)")
    serve.add_argument("--port", type=int, help=f"port to listen on (default: first free port from {DEFAULT_PORT})")
    serve.add_argument("--public-host", help="published host (required for a wildcard listen address)")
    serve.add_argument("--token-file", type=Path,
                       help="access token file (default: viewer/<runs directory name>/access-token alongside runs)")
    serve.add_argument("--show-share-link", action="store_true",
                       help="print the link containing the access token on a private terminal")
    arguments = parser.parse_args(argv)
    if not arguments.runs_dir.is_dir():
        parser.error(f"runs directory does not exist: {arguments.runs_dir}")
    if arguments.show_share_link:
        output = sys.stdout.fileno()
        terminal = os.fstat(output) if os.isatty(output) else None
        if (
            terminal is None
            or terminal.st_uid != os.geteuid()
            or terminal.st_mode & (stat.S_IRGRP | stat.S_IROTH)
        ):
            serve.error("--show-share-link requires a private terminal")
    try:
        server = make_server(
            arguments.runs_dir, arguments.port, listen=arguments.listen,
            public_host=arguments.public_host, token_file=arguments.token_file,
        )
    except (OSError, ValueError) as error:
        serve.error(str(error))
    with server:
        try:
            lines = [server.access_url]
            if server.token_file is not None:
                lines.append(f"Access token file: {server.token_file}")
                if arguments.show_share_link:
                    lines.append(f"{server.access_url}?access={server.access_token}")
            print("\n".join(lines), flush=True)
            server.serve_forever()
        except KeyboardInterrupt:
            pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
