#!/usr/bin/env python3
"""
Example: talk to scribe-rs over Apache Thrift
(TBinaryProtocol + TFramedTransport — same as original Scribe).

Requires:
  pip install thrift

Generate Python stubs (once):
  thrift -r --gen py thrift/scribe.thrift

Or use this minimal client that speaks the wire format via the
official thrift library and the generated code under gen-py/.
"""

from __future__ import annotations

import sys

# After: thrift -r --gen py thrift/scribe.thrift
sys.path.insert(0, "gen-py")

from thrift.transport import TSocket, TTransport
from thrift.protocol import TBinaryProtocol

# Generated module name depends on namespace; adjust if needed.
try:
    from scribe.thrift import Scribe
    from scribe.thrift.ttypes import LogEntry, ResultCode
except ImportError:
    try:
        from scribe_thrift import Scribe
        from scribe_thrift.ttypes import LogEntry, ResultCode
    except ImportError:
        print("Generate stubs first:")
        print("  thrift -r --gen py thrift/scribe.thrift")
        print("  pip install thrift")
        sys.exit(1)


def main() -> None:
    host, port = "127.0.0.1", 1463
    socket = TSocket.TSocket(host, port)
    transport = TTransport.TFramedTransport(socket)
    protocol = TBinaryProtocol.TBinaryProtocol(transport)
    client = Scribe.Client(protocol)

    transport.open()
    try:
        entries = [
            LogEntry(category="access", message="GET /thrift 200"),
            LogEntry(category="error", message="thrift example error"),
        ]
        code = client.Log(entries)
        print("ResultCode:", code, "(0=OK, 1=TRY_LATER)")
    finally:
        transport.close()


if __name__ == "__main__":
    main()
