"""One disposable loopback connection. Discard the first write COMMIT reply."""
from concurrent.futures import ThreadPoolExecutor
from select import select
from socket import create_connection, socket
import subprocess
from urllib.parse import urlsplit


def interrupt(listener, address):
    peer, _ = listener.accept()
    with peer, create_connection(address, timeout=30) as server:
        peer.settimeout(30)
        pending = bytearray()
        inserted = False
        while True:
            ready, _, _ = select([peer, server], [], [], 30)
            if not ready:
                raise TimeoutError("no COMMIT received")
            for sender in ready:
                chunk = sender.recv(65536)
                if not chunk:
                    raise RuntimeError("connection ended before write COMMIT")
                if sender is peer:
                    server.sendall(chunk)
                    continue
                # TLS disabled only for this fixture. PostgreSQL backend frames
                # have a one-byte tag followed by a length including itself.
                pending.extend(chunk)
                while len(pending) >= 5:
                    end = 1 + int.from_bytes(pending[1:5], "big")
                    if end < 5 or end > 16 * 1024 * 1024:
                        raise ValueError("invalid backend frame")
                    if len(pending) < end:
                        break
                    if pending[0] == ord("C"):
                        tag = pending[5:end]
                        if inserted and tag == b"COMMIT\0":
                            return
                        inserted |= tag.startswith(b"INSERT ")
                    peer.sendall(pending[:end])
                    del pending[:end]


def isolation(binary, env):
    cmd = [binary, "shards::isolation::retry", "--ignored", "--exact", "--nocapture"]
    target = urlsplit(env["FLOW_URL_A"])
    with socket() as listener, ThreadPoolExecutor(max_workers=1) as threads:
        listener.bind(("127.0.0.1", 0))
        listener.settimeout(30)
        listener.listen(1)
        port = listener.getsockname()[1]
        url = f"postgres://flow:flow@127.0.0.1:{port}/flow?sslmode=disable"
        dropped = threads.submit(interrupt, listener, (target.hostname, target.port))
        subprocess.run(cmd, check=True, timeout=60, env=dict(env, FLOW_PHASE="prepare", FLOW_PROXY=url))
        dropped.result()
    subprocess.run(cmd, check=True, timeout=90, env=dict(env, FLOW_PHASE="retry"))
