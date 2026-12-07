"""Isolated smoke test: real server/client, durable output, metrics and SIGTERM."""
import json
import pathlib
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


bin_dir = pathlib.Path(sys.argv[1]).resolve()
with tempfile.TemporaryDirectory(prefix="scribe-smoke-") as root:
    root = pathlib.Path(root)
    grpc, metrics = port(), port()
    cfg = root / "config.yaml"
    cfg.write_text(json.dumps({
        "listen_addr": f"127.0.0.1:{grpc}",
        "metrics_addr": f"127.0.0.1:{metrics}",
        "default_store": {"type": "file", "path": str(root / "logs")},
        "buffer": {"spill_dir": str(root / "buffer"), "max_total_entries": 100},
    }))
    for message in ("smoke-before-restart", "smoke-after-restart"):
        with (root / "server.log").open("w+") as output:
            server = subprocess.Popen([str(bin_dir / "scribe-rs"), "--config", str(cfg)], stdout=output, stderr=output)
            try:
                for _ in range(100):
                    if server.poll() is not None:
                        output.seek(0)
                        raise RuntimeError(output.read())
                    try:
                        with socket.create_connection(("127.0.0.1", grpc), timeout=0.1):
                            break
                    except OSError:
                        time.sleep(0.05)
                else:
                    raise RuntimeError("server readiness timeout")
                subprocess.run([str(bin_dir / "scribe-client"), "--addr", f"http://127.0.0.1:{grpc}", "-c", "smoke", "-m", message], check=True, timeout=10)
                text = "".join(p.read_text() for p in (root / "logs").glob("scribe_*.log"))
                assert text.count(message) == 1, text
                rejected = subprocess.run([str(bin_dir / "scribe-client"), "--addr", f"http://127.0.0.1:{grpc}", "-c", "x" * 300, "-m", "reject"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=10)
                assert rejected.returncode != 0, "CLI silently accepted server error"
                # Keep stdin open: the one-second timer must flush a short tail.
                stream = subprocess.Popen([str(bin_dir / "scribe-client"), "--addr", f"http://127.0.0.1:{grpc}", "-c", "smoke"], stdin=subprocess.PIPE)
                try:
                    stream.stdin.write((message + "-stream\n").encode())
                    stream.stdin.flush()
                    for _ in range(100):
                        text = "".join(p.read_text() for p in (root / "logs").glob("scribe_*.log"))
                        if message + "-stream" in text:
                            break
                        time.sleep(0.05)
                    else:
                        raise RuntimeError("stdin batch did not flush before EOF")
                    stream.stdin.close()
                    assert stream.wait(timeout=5) == 0
                finally:
                    if stream.poll() is None:
                        stream.kill()
                        stream.wait()
                with urllib.request.urlopen(f"http://127.0.0.1:{metrics}/metrics", timeout=3) as response:
                    data = response.read().decode()
                assert "scribe_entries_received_total 2" in data, data
                assert "scribe_entries_flushed_total 2" in data, data
            finally:
                server.terminate()
                try:
                    code = server.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()
                    raise
            assert code == 0, f"graceful shutdown failed: {code}"
    text = "".join(p.read_text() for p in (root / "logs").glob("scribe_*.log"))
    assert "smoke-before-restart" in text and "smoke-after-restart" in text
print("smoke OK: persistent logs, metrics, restart and graceful SIGTERM")
