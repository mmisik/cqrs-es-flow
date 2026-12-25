"""Qualify consumer layouts in a new disposable Docker cluster only."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time

LAYOUTS = [(4, 4), (0, 0), (4, 0), (0, 4), (16, 0), (0, 16), (16, 16)]


def run(*args, **kwargs):
    return subprocess.check_output(args, text=True, **kwargs).strip()


def build():
    messages = run("cargo", "test", "--locked", "-p", "postgres-es-flow",
                   "--features", "snapshot", "--test", "table_layouts",
                   "--no-run", "--message-format=json")
    return next(m["executable"] for m in map(json.loads, messages.splitlines())
                if m.get("executable") and m["target"]["name"] == "table_layouts")


def qualify(exe, version, output):
    cid = run("docker", "run", "--pull=never", "--rm", "-d", "-p", "127.0.0.1::5432",
              "-e", "POSTGRES_PASSWORD=flow", "-e", "POSTGRES_USER=flow",
              f"postgres:{version}-alpine")

    def pg(command, *args):
        return run("docker", "exec", cid, command, "-U", "flow", *args)

    def ready():
        for _ in range(60):
            try:
                pg("pg_isready", "-h", "127.0.0.1", "-q")
                return run("docker", "port", cid, "5432/tcp")
            except subprocess.CalledProcessError:
                time.sleep(.5)
        raise TimeoutError("PostgreSQL startup")

    def test(phase, db, e, s):
        env = dict(os.environ, LAYOUT_TEST_URL=f"postgres://flow:flow@{endpoint}/{db}",
                   LAYOUT_PHASE=phase, EVENT_PARTS=str(e), SNAP_PARTS=str(s))
        print(server, db, phase, flush=True)
        try:
            log = run(exe, "layout", "--exact", "--ignored", "--nocapture", env=env)
        except subprocess.CalledProcessError as error:
            print(error.output[-2000:])
            raise
        assert "1 passed" in log
        for line in log.splitlines():
            if line.startswith(("PLAN ", "RESULT ")):
                rows.append(dict(server=server, layout=[e, s], phase=phase,
                                 **json.loads(line.split(" ", 1)[1])))

    rows = []
    try:
        endpoint = ready()
        server = pg("psql", "-Atc", "SHOW server_version")
        env = dict(os.environ, DATABASE_URL=f"postgres://flow:flow@{endpoint}/flow")
        print(run(exe, env=env), flush=True)
        pg("psql", "-c", "CREATE ROLE layout_writer")
        for e, s in LAYOUTS:
            db = f"layout_{e}_{s}"
            pg("createdb", db)
            test("seed", db, e, s)
        run("docker", "restart", cid)
        endpoint = ready()
        for e, s in LAYOUTS:
            db = f"layout_{e}_{s}"
            test("restart", db, e, s)
            start = time.monotonic()
            pg("pg_dump", "-Fc", "-f", "/tmp/layout.dump", db)
            dumped = time.monotonic()
            pg("createdb", db + "_copy")
            pg("pg_restore", "-e", "-d", db + "_copy", "/tmp/layout.dump")
            restored = time.monotonic()
            test("restore", db + "_copy", e, s)
            test("drift", db, e, s)
            rows.append(dict(server=server, layout=[e, s], dump_ms=round((dumped-start)*1000),
                             restore_ms=round((restored-dumped)*1000)))
        output.mkdir(parents=True, exist_ok=True)
        (output / f"layouts-{version}.jsonl").write_text(
            "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
    finally:
        run("docker", "stop", cid)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("versions", nargs="+", type=int, choices=range(13, 18))
    parser.add_argument("--output", type=Path, default=Path("target"))
    args = parser.parse_args()
    # Each phase launches the same build, even if Cargo relinks during a run.
    with tempfile.TemporaryDirectory() as work:
        binary = shutil.copy(build(), work)
        for major in args.versions:
            qualify(binary, major, args.output)
