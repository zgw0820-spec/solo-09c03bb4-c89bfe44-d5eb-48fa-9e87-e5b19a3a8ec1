"""Standalone server driver for the hard-kill / restart end-to-end test.

The normal test suite drives an in-process server; this helper exists so the
crash test can start the *real* HTTP server as its own OS process and send it
SIGKILL mid-export.  It binds an ephemeral port and prints ``PORT=<n>`` once
listening.  All state lives under the data directory passed on the command
line, so a fresh process against the same directory is a faithful restart.
"""

import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(
    os.path.abspath(__file__))))

from app.server import build_server


def main():
    data_dir = sys.argv[1]
    sample_dir = sys.argv[2]
    server = build_server("127.0.0.1", 0, data_dir, sample_dir)
    port = server.server_address[1]
    print("PORT=%d" % port, flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
