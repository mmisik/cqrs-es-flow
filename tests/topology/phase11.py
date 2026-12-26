"""Run Phase 11 qualification on disposable local PostgreSQL servers."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import sys
import time
import uuid

from shards import connect, run


def primary(stack, env, version, name):
    cid = run("docker", "run", "--pull=never", "--rm", "-d",
              "-p", "127.0.0.1::5432",
              "-e", "POSTGRES_PASSWORD=flow", "-e", "POSTGRES_USER=flow",
              f"postgres:{version}-alpine")
    stack.callback(run, "docker", "stop", cid)
    connect(env, name, cid)
    env[f"FLOW_SYSTEM_{name}"] = run("docker", "exec", cid, "psql", "-U", "flow",
                                     "-Atc", "SELECT system_identifier FROM pg_control_system()")
    return cid


def matrix(versions):
    failed = []
    for version in versions:
        with ExitStack() as stack:
            env = dict(os.environ, RUSTUP_TOOLCHAIN="1.96.0")
            # SQLx creates a separate database per test. Keep concurrent
            # database creation bounded on high-core-count Docker hosts.
            env.setdefault("RUST_TEST_THREADS", "4")
            primary(stack, env, version, "A")
            env["DATABASE_URL"] = env["FLOW_URL_A"]
            print("PostgreSQL", version, flush=True)
            result = subprocess.run(["cargo", "test", "--locked", "--workspace", "--all-features"],
                                    env=env, timeout=3600)
            if result.returncode:
                failed.append(version)
    if failed:
        raise RuntimeError(f"workspace failed on PostgreSQL {failed}")


def topology(versions):
    """Run the manual CI topology cases locally, recording each exit status."""
    cases = [("shards", mode) for mode in (
        "--local-checkout", "--checkout", "--authority", "--stopped", "--online", "--workflow-moves",
        "--online-load steady", "--online-load overload", "--online-load largest",
        "--example", "--isolation", "", "--combined", "--receipts", "--import-crashes",
        "--combined-replica", "--recovery", "--placement", "--partitioned",
        "--partitioned --combined")]
    cases += [("transfer", ""), ("replica", ""), ("generations", ""),
              ("table_layouts", "--output target/layouts")]
    failures = []
    for version in versions:
        for driver, options in cases:
            cmd = [sys.executable, "-B", f"tests/topology/{driver}.py", str(version), *options.split()]
            result = subprocess.run(cmd, env=dict(os.environ, RUSTUP_TOOLCHAIN="1.96.0"))
            print(json.dumps(dict(postgres=version, driver=driver, options=options,
                                  exit_code=result.returncode)), flush=True)
            if result.returncode:
                failures.append(cmd)
    if failures:
        raise RuntimeError(f"failed topology cases {failures}")


def replica(stack, version, source):
    network = "soak-" + uuid.uuid4().hex
    run("docker", "network", "create", network)
    stack.callback(run, "docker", "network", "rm", network)
    run("docker", "network", "connect", "--alias", "writer", network, source)
    cid = run("docker", "run", "--pull=never", "--rm", "-d", "--network", network,
              "-p", "127.0.0.1::5432", f"postgres:{version}-alpine", "sleep", "infinity")
    stack.callback(run, "docker", "stop", cid)

    def pg(*cmd):
        return run("docker", "exec", "-u", "postgres", "-e", "PGPASSWORD=flow", cid, *cmd)

    # PostgreSQL 13 can initialize the bootstrap role with an MD5 verifier.
    # Provision a dedicated SCRAM replication role on all supported versions.
    run("docker", "exec", source, "psql", "-U", "flow", "-v", "ON_ERROR_STOP=1",
        "-c", "SET password_encryption='scram-sha-256'; "
              "CREATE ROLE soak_replica LOGIN REPLICATION PASSWORD 'flow'")
    address = run("docker", "inspect", "-f",
                  "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", cid)
    run("docker", "exec", "-u", "postgres", source, "sh", "-c",
        'echo "host replication soak_replica $1/32 scram-sha-256" >> "$PGDATA/pg_hba.conf" && pg_ctl reload',
        "sh", address)
    pg("pg_basebackup", "-d", "host=writer user=soak_replica password=flow", "-R", "-c", "fast",
       "-D", "/tmp/standby")
    pg("pg_ctl", "-D", "/tmp/standby", "-l", "/tmp/log", "-o", "-h 0.0.0.0", "-w", "start")
    return cid


def promote(source, stop, standby):
    # The fixture has stopped all traffic. Wait for every prior commit,
    # physically fence the old server, then and only then promote its copy.
    def query(cid, sql):
        return run("docker", "exec", cid, "psql", "-U", "flow", "-Atc", sql)

    lsn = query(source, "SELECT pg_current_wal_flush_lsn()")
    until = time.monotonic() + 30
    while query(standby, f"SELECT pg_is_in_recovery() AND pg_last_wal_replay_lsn()>='{lsn}'") != "t":
        if time.monotonic() > until:
            raise TimeoutError("standby did not catch up")
        time.sleep(.1)
    stop.close()
    if query(standby, "SELECT pg_promote(true,30)") != "t":
        raise RuntimeError("promotion unsuccessful")
    addr = run("docker", "port", standby, "5432/tcp")
    return f"postgres://flow:flow@{addr}/flow"


def report(path):
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    if not rows or rows[0]["event"] != "start" or rows[-1]["event"] != "reconciled":
        raise ValueError("incomplete run")
    start, end = rows[0], rows[-1]
    full = start["requested_seconds"] >= 86400
    accelerated = start.get("accelerated", False)
    moving = start.get("moving_messages", False)
    endpoint = start.get("pause_endpoint", "writer_probe")
    if endpoint not in ("writer_probe", "committed_write"):
        raise ValueError("unknown pause endpoint")
    committed = endpoint == "committed_write"
    if accelerated:
        # 8,640 nominal ticks, six sends every fifth tick and on fault ticks.
        faults = {(8640 * i + 24) // 25 for i in range(1, 25)}
        intents = sum(6 if t % 5 == 0 or t in faults else 1 for t in range(8640))
        if (start["requested_seconds"] != 0 or end["ticks"] != 8640
                or end["west_intents"] != intents + (24 if moving else 0)
                or end["north_events"] != (1488 if committed else 1464)):
            raise ValueError("accelerated workload incomplete")
    count = 24 if full or accelerated else 4
    gaps = [b["elapsed_ms"] - a["elapsed_ms"] for a, b in zip(rows, rows[1:])]
    if start["elapsed_ms"] != 0 or min(gaps) < 0 or any(r["postgres"] != start["postgres"] for r in rows):
        raise ValueError("inconsistent timeline")
    if (start["moves"] != count or end["elapsed_ms"] < start["requested_seconds"] * 1000
            or (full and (max(gaps) > 600000 or end["ticks"] < 8000))):
        raise ValueError("insufficient duration or traffic")
    events = [r["event"] for r in rows if r["event"] != "sample"]
    expected = ["start"]
    for i in range(count):
        expected.extend(["worker_loss", "control_unreachable"])
        if i == 1:
            expected.extend(["promote", "promoted", "lost_target_commit"])
        expected.extend(["move", "recovered"])
    if events != expected + ["reconciled"]:
        raise ValueError("fault timeline mismatch")
    moves = [r for r in rows if r["event"] == "move"]
    recoveries = [r for r in rows if r["event"] == "recovered"]
    samples = [r for r in rows if r["event"] == "sample"]
    if (not samples or (accelerated and len(samples) != 288)
            or any(r["pending"] or r["oldest_ms"] for r in samples)
            or any(r["oldest_ms"] <= 0 for r in recoveries)
            or end["oldest_ms"] != max(r["oldest_ms"] for r in recoveries)):
        raise ValueError("inconsistent pending-age samples")
    # Older timelines do not establish which databases were sampled.
    sampler = start.get("pending_age", "unverified")
    if "pending_age" in start or "ledgers" in end or any("remote_pending_peak" in r for r in recoveries):
        if (not moving or sampler != "both_primaries"
                or any(r.get("remote_pending_peak") != 1 for r in recoveries)):
            raise ValueError("missing cross-shard age evidence")
        # North returns to A. Its test intents and effects stayed where
        # committed, half on each primary, while both message tables moved.
        west = end["west_intents"]
        half = count // 2
        if end.get("ledgers") != {
            "intents": {"A": west + half, "B": half},
            "outbox": {"A": west + count, "B": 0},
            "inbox": {"A": count, "B": west},
            "effects": {"A": half, "B": west + half},
        }:
            raise ValueError("physical ledger mismatch")
    if moving:
        losses = [r for r in rows if r["event"] == "worker_loss"]
        if (end.get("north_intents") != count or end.get("north_effects") != count
                or len({r.get("id") for r in losses if r.get("id")}) != count
                or any(r.get("pending") != 8 for r in losses)
                or any(r.get("north_workflows") != i or r.get("north_inbox") != i
                       for i, r in enumerate(recoveries, 1))):
            raise ValueError("moving message accounting mismatch")
    previous = 0
    for g, move in enumerate(moves, 2):
        src, dst = ("A", "B") if g % 2 == 0 else ("B", "A")
        if ((move["from"], move["to"], move["writer"], move["generation"]) != (src, dst, dst, g)
                or move["tombstones"] != 1 or move["north_events"] <= previous
                or move["image_bytes"] <= 0):
            raise ValueError("invalid generation or reconciliation")
        if committed and (move.get("resumed_sequence") != move["north_events"]
                          or move["north_events"] < previous + 2
                          or not 0 <= move["activation_ms"] <= move["pause_ms"]):
            raise ValueError("missing resumed write evidence")
        previous = move["north_events"]
    if (end["generation"] != count + 1 or end["north_events"] < previous
            or end["west_intents"] != end["south_effects"] or end["west_intents"] < count * 6
            or end["retries"] != count or end["duplicates_suppressed"] != count
            or end["pending"] or any(r["pending"] for r in recoveries)):
        raise ValueError("intent accounting mismatch")
    return dict(end, scope="accelerated" if accelerated else "24h" if full else "short",
                pending_age=sampler, pause_endpoint=endpoint,
                owners={"north": dict(events=end["north_events"], intents=end.get("north_intents"),
                                      effects=end.get("north_effects"), generation=end["generation"]),
                        "west": dict(intents=end["west_intents"]),
                        "south": dict(effects=end["south_effects"])},
                total_intents=end["west_intents"] + end.get("north_intents", 0),
                image_bytes=sum(r["image_bytes"] for r in moves),
                max_pause_ms=max(r["pause_ms"] for r in moves),
                max_catch_up_ms=max(r["catch_up_ms"] for r in moves),
                max_recovery_ms=max(r["recovery_ms"] for r in recoveries))


def soak(version, seconds, output):
    build = run("cargo", "test", "--locked", "-p", "postgres-es-flow", "--features", "snapshot",
                "--test", "command_ids", "--no-run", "--message-format=json-render-diagnostics")
    exe, = [item["executable"] for item in map(json.loads, build.splitlines())
            if item.get("executable") and item["target"]["name"] == "command_ids"]
    env = dict(os.environ, FLOW_SECONDS=str(seconds))
    with output.open("x", encoding="utf-8", buffering=1) as log, ExitStack() as stack:
        # Do not keep Cargo's Windows test executable locked during the soak.
        temp = stack.enter_context(tempfile.TemporaryDirectory(dir="target"))
        exe = shutil.copy2(exe, temp)
        primary(stack, env, version, "A")
        primary(stack, env, version, "C")
        replica_stack = stack.enter_context(ExitStack())
        stop = stack.enter_context(ExitStack())
        source = primary(stop, env, version, "B")
        # Ensure the source also exits before removing its private network.
        standby = replica(replica_stack, version, source)
        cmd = [exe, "shards::authority_drill::soak::combined", "--ignored", "--exact", "--nocapture"]
        result = None
        with subprocess.Popen(cmd, env=env, text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE) as child:
            try:
                for line in child.stdout:
                    print(line, end="", flush=True)
                    if line.startswith("PHASE11 "):
                        result = json.loads(line[8:])
                        result["postgres"] = version
                        result["utc"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                        log.write(json.dumps(result) + "\n")
                        if result["event"] == "promote":
                            url = promote(source, stop, standby)
                            child.stdin.write(url + "\n")
                            child.stdin.flush()
                if child.wait(timeout=30) or not result or result["event"] != "reconciled":
                    raise RuntimeError("no successful reconciliation")
            finally:
                if child.poll() is None:
                    child.kill()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--topology", action="store_true")
    parser.add_argument("--matrix", action="store_true")
    parser.add_argument("--postgres", type=int, choices=range(13, 18))
    timing = parser.add_mutually_exclusive_group()
    timing.add_argument("--seconds", type=int, default=86400)
    timing.add_argument("--accelerated", action="store_true",
                        help="run 8,640 producer ticks and 24 moves without producer sleeps")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.report:
        print(json.dumps(report(args.report)))
    elif args.topology:
        topology([args.postgres] if args.postgres else range(13, 18))
    elif args.matrix:
        matrix([args.postgres] if args.postgres else range(13, 18))
    elif not args.output or args.seconds < 10:
        parser.error("provide a new --output path and at least 10 seconds")
    else:
        soak(args.postgres or 16, 0 if args.accelerated else args.seconds, args.output)
        print(json.dumps(report(args.output)))
