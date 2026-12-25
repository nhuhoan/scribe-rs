"""Regression checks: Thrift round-trip stalls and file-descriptor exhaustion."""
import json
import pathlib
import resource
import socket
import struct
import subprocess
import sys
import tempfile
import time


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def string(data):
    return struct.pack(">i", len(data)) + data


def receive(sock, size):
    data = b""
    while len(data) < size:
        part = sock.recv(size - len(data))
        if not part:
            raise EOFError("connection closed")
        data += part
    return data


def log(sock, category, message):
    entry = b"\x0b\0\x01" + string(category) + b"\x0b\0\x02" + string(message) + b"\0"
    body = struct.pack(">I", 0x80010001) + string(b"Log") + struct.pack(">i", 1)
    body += b"\x0f\0\x01\x0c" + struct.pack(">i", 1) + entry + b"\0"
    sock.sendall(string(body))
    reply = receive(sock, struct.unpack(">i", receive(sock, 4))[0])
    return struct.unpack(">i", reply[-5:-1])[0]


def limit():
    resource.setrlimit(resource.RLIMIT_NOFILE, (128, 128))


binary = pathlib.Path(sys.argv[1]).resolve() / "scribe-rs"
with tempfile.TemporaryDirectory(prefix="scribe-resilience-") as root:
    root = pathlib.Path(root)
    thrift = port()
    (root / "config.yaml").write_text(json.dumps({
        "listen_addr": f"127.0.0.1:{port()}",
        "thrift_listen_addr": f"127.0.0.1:{thrift}",
        "metrics_addr": f"127.0.0.1:{port()}",
        "default_store": {"type": "multifile", "path": str(root / "logs")},
        "categories": [{"name": "null", "store": {"type": "null"}}],
        "buffer": {"spill_dir": str(root / "buffer")},
    }))
    with (root / "server.log").open("w+") as output:
        server = subprocess.Popen([str(binary), "--config", str(root / "config.yaml")], stdout=output, stderr=output, preexec_fn=limit)
        try:
            for _ in range(100):
                try:
                    client = socket.create_connection(("127.0.0.1", thrift), timeout=10)
                    break
                except OSError:
                    time.sleep(0.05)
            else:
                output.seek(0)
                raise RuntimeError(output.read())
            # Nagle + delayed ACK costs about 40 ms on every reply.
            times = []
            for _ in range(30):
                start = time.monotonic()
                assert log(client, b"null", b"x") == 0
                times.append(time.monotonic() - start)
            median = sorted(times)[len(times) // 2]
            assert median < 0.02, f"Thrift replies stall: median {median * 1000:.1f} ms"
            # Each category holds two descriptors; exhaust them, then force accepts to fail.
            codes = [log(client, b"category%d" % n, b"x") for n in range(100)]
            assert 0 in codes and 1 in codes, codes
            extra = [socket.create_connection(("127.0.0.1", thrift), timeout=5) for _ in range(8)]
            time.sleep(1)
            assert server.poll() is None, "server exited on descriptor exhaustion"
            assert log(client, b"null", b"still alive") == 0
            for sock in extra:
                sock.close()
        finally:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
print(f"resilience OK: median Thrift reply {median * 1000:.2f} ms; survived descriptor exhaustion")
