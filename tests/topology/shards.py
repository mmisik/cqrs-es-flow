"""Run the fixed ownership drill on fresh Docker primaries per version."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import time
from contextlib import ExitStack


def run(*args):
    return subprocess.check_output(args, text=True, timeout=180).strip()


def connect(env, name, cid):
    for _ in range(60):
        try:
            run("docker", "exec", cid, "pg_isready", "-h", "127.0.0.1", "-U", "flow", "-q")
            break
        except subprocess.CalledProcessError:
            time.sleep(.5)
    else:
        raise TimeoutError(f"primary {name} did not become ready")
    addr = run("docker", "port", cid, "5432/tcp")
    env[f"FLOW_URL_{name}"] = f"postgres://flow:flow@{addr}/flow"


def recovery_drill(binary, version, env, clusters, outage):
    cmd = [binary, "shards::combined::recovery", "--ignored", "--exact", "--nocapture"]

    def phase(name):
        print(name, flush=True)
        subprocess.run(cmd, check=True, env=dict(env, FLOW_PHASE=name), timeout=90)

    def dump(cid, *options):
        return subprocess.check_output(["docker", "exec", cid, "pg_dump", "-U", "flow",
                                        *options, "flow"], timeout=60)

    def restore(cid, data):
        subprocess.run(["docker", "exec", "-i", cid, "psql", "-q", "-v", "ON_ERROR_STOP=1",
                        "-U", "flow"], input=data, check=True, timeout=60)

    phase("prepare")
    b = clusters["B"]
    backup = dump(b, "--data-only", "-t", "flow_imports", "-t", "flow_import_rows")
    phase("erase")
    restore(b, b"TRUNCATE flow_imports,flow_import_rows;\n" + backup)
    phase("replay")
    source = dump(clusters["A"])
    with subprocess.Popen(cmd, env=dict(env, FLOW_PHASE="outage"), text=True,
                          stdout=subprocess.PIPE, stdin=subprocess.PIPE) as child:
        for line in child.stdout:
            print(line, end="", flush=True)
            if "STOP_PRIMARY_A" in line:
                outage.close()
                child.stdin.write("stopped\n")
                child.stdin.flush()
        if child.wait(timeout=60):
            raise RuntimeError("outage drill failed")
    fresh = run("docker", "run", "--pull=never", "--rm", "-d",
                "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=flow",
                "-e", "POSTGRES_USER=flow", f"postgres:{version}-alpine")
    try:
        connect(env, "A", fresh)
        restore(fresh, source)
        env["FLOW_SYSTEM_A"] = run("docker", "exec", fresh, "psql", "-U", "flow", "-Atc",
                                   "SELECT system_identifier FROM pg_control_system()")
        phase("recover")
    finally:
        run("docker", "stop", fresh)


def standby(env, name, cid):
    def pg(*command):
        run("docker", "exec", "-u", "postgres", cid, *command)

    pg("pg_basebackup", "-h", "127.0.0.1", "-U", "flow", "-R", "-c", "fast", "-D", "/tmp/standby")
    pg("pg_ctl", "-D", "/tmp/standby", "-l", "/tmp/standby.log", "-o", "-p 5433", "-w", "start")
    addr = run("docker", "port", cid, "5433/tcp")
    env[f"FLOW_STANDBY_{name}"] = f"postgres://flow:flow@{addr}/flow"


def import_crashes(binary, env):
    cmd = [binary, "shards::combined::crash::replay", "--ignored", "--exact", "--nocapture"]
    for phase, expected in [("prepare", 0), ("fetched", 71), ("folding", 72),
                            ("committed", 73), ("retry", 0)]:
        print(phase, flush=True)
        result = subprocess.run(cmd, env=dict(env, FLOW_PHASE=phase), timeout=60)
        if result.returncode != expected:
            raise RuntimeError(f"{phase}: expected exit {expected}, got {result.returncode}")


def drill(binary, version, args):
    clusters = {}
    env = os.environ.copy()
    env.pop("FLOW_PARTITIONED", None)
    if args.partitioned:
        env["FLOW_PARTITIONED"] = "1"
    with ExitStack() as cleanup:
        names = ("S", "A", "B") if args.placement else ("A", "B")
        authority = args.authority or args.stopped or args.online or args.workflow_moves or args.online_load
        for name in (("A", "B", "C") if args.checkout or authority else names):
            ports = ["-p", "127.0.0.1::5433"] if args.combined_replica else []
            cid = run("docker", "run", "--pull=never", "--rm", "-d",
                      "-p", "127.0.0.1::5432", *ports, "-e", "POSTGRES_PASSWORD=flow",
                      "-e", "POSTGRES_USER=flow", f"postgres:{version}-alpine")
            stop = ExitStack()
            cleanup.callback(stop.close)
            stop.callback(run, "docker", "stop", cid)
            if name == "A":
                outage = stop
            clusters[name] = cid
            connect(env, name, cid)
            system = run("docker", "exec", cid, "psql", "-U", "flow", "-Atc",
                         "SELECT system_identifier FROM pg_control_system()")
            env[f"FLOW_SYSTEM_{name}"] = system
            print(version, name, system, flush=True)
        if authority:
            case = ("workflow_moves::load::continuous" if args.online_load else
                    "workflow_moves::round_trip" if args.workflow_moves else
                    "online" if args.online else "stopped" if args.stopped else "partitions")
            if args.online_load:
                env["FLOW_PROFILE"] = args.online_load
                env["FLOW_OWNER_ORDERS"] = str(args.owner_orders)
            result = subprocess.run([binary, f"shards::authority_drill::{case}", "--ignored", "--exact",
                                     "--nocapture"], env=env, timeout=900 if args.online_load == "largest" else 180, text=True,
                                    stdout=subprocess.PIPE if args.online_load else None)
            if args.online_load:
                print(result.stdout, flush=True)
            result.check_returncode()
            if args.online_load:
                row, = [json.loads(line.removeprefix("ONLINE_LOAD "))
                        for line in result.stdout.splitlines() if line.startswith("ONLINE_LOAD ")]
                if row["profile"] != args.online_load or row["pause_endpoint"] != "committed_write":
                    raise RuntimeError("unexpected online load result")
                if args.output:
                    with args.output.open("x", encoding="utf-8") as output:
                        print(json.dumps(dict(row, postgres=version)), file=output)
            return
        if args.isolation:
            from commit_loss import isolation
            isolation(binary, env)
            return
        if args.import_crashes:
            import_crashes(binary, env)
            return
        if args.receipts:
            subprocess.run([binary, "shards::receipts::scope", "--ignored", "--exact", "--nocapture"],
                           check=True, env=env, timeout=60)
            return
        if args.combined_replica:
            for name, cid in clusters.items():
                standby(env, name, cid)
            subprocess.run([binary, "shards::combined::replica", "--ignored", "--exact", "--nocapture"],
                           check=True, env=env, timeout=90)
            return
        if args.example:
            for phase in ("setup", "retry"):
                subprocess.run([binary, phase], check=True, env=env, timeout=60)
            return
        if args.placement:
            from placement import place
            place(binary, env, clusters)
            return
        if args.recovery:
            recovery_drill(binary, version, env, clusters, outage)
            return
        if args.local_checkout:
            subprocess.run([binary, "local::checkout", "--ignored", "--exact", "--nocapture"],
                           check=True, env=env, timeout=90)
            return
        if args.checkout:
            cmd = [binary, "split_checkout", "--ignored", "--exact", "--nocapture"]
            for phase, restart in [("before_source", "A"), ("after_source", "A"),
                                   ("before_destination", "B"), ("before_ack", "B"),
                                   ("after_ack", "A"), ("finish", "")]:
                print(phase, flush=True)
                subprocess.run(cmd, check=True, env=dict(env, FLOW_PHASE=phase), timeout=90)
                if restart:
                    run("docker", "restart", clusters[restart])
                    connect(env, restart, clusters[restart])
            return
        case = "shards::combined::projection" if args.combined else "shards::fixed"
        cmd = [binary, case, "--ignored", "--exact", "--nocapture"]
        subprocess.run(cmd, check=True, env=dict(env, FLOW_PHASE="prepare"), timeout=90)
        with subprocess.Popen(cmd, env=dict(env, FLOW_PHASE="retry"), text=True,
                              stdout=subprocess.PIPE, stdin=subprocess.PIPE) as child:
            stopped = False
            for line in child.stdout:
                print(line, end="", flush=True)
                if "STOP_PRIMARY_A" in line:
                    outage.close()
                    stopped = True
                    child.stdin.write("stopped\n")
                    child.stdin.flush()
            if child.wait(timeout=60) or not stopped:
                raise RuntimeError("shard drill failed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("versions", nargs="+", type=int, choices=range(13, 18))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--example", action="store_true", help="run the two_clusters example twice")
    mode.add_argument("--combined", action="store_true")
    mode.add_argument("--receipts", action="store_true")
    mode.add_argument("--authority", action="store_true")
    mode.add_argument("--workflow-moves", action="store_true")
    mode.add_argument("--online-load", choices=["steady", "overload", "largest"])
    parser.add_argument("--owner-orders", type=int, help="seed orders for largest profile (default 256)")
    parser.add_argument("--output", type=Path, help="new JSON file for one online load result")
    mode.add_argument("--online", action="store_true")
    mode.add_argument("--stopped", action="store_true")
    mode.add_argument("--isolation", action="store_true")
    mode.add_argument("--import-crashes", action="store_true")
    mode.add_argument("--combined-replica", action="store_true")
    mode.add_argument("--recovery", action="store_true")
    mode.add_argument("--placement", action="store_true")
    mode.add_argument("--checkout", action="store_true")
    mode.add_argument("--local-checkout", action="store_true")
    parser.add_argument("--partitioned", action="store_true",
                        help="use four hash leaves each for events and snapshots on both primaries")
    args = parser.parse_args()
    if args.output and (not args.online_load or len(args.versions) != 1):
        parser.error("--output requires one PostgreSQL version and --online-load")
    if args.owner_orders is not None and (args.online_load != "largest" or args.owner_orders < 128):
        parser.error("--owner-orders requires --online-load largest and at least 128 orders")
    args.owner_orders = args.owner_orders or 256
    if args.partitioned and (args.checkout or args.local_checkout or args.example):
        parser.error("--partitioned cannot be used with checkout or example modes")
    if args.example:
        target = "two_clusters"
        command = ["build", "-p", "postgres-es-flow", "--example", target]
    elif args.checkout or args.local_checkout:
        target = "split" if args.checkout else "postgres"
        command = ["test", "-p", "checkout", "--test", target, "--no-run"]
    else:
        target = "command_ids"
        command = ["test", "-p", "postgres-es-flow", "--features", "snapshot",
                   "--test", target, "--no-run"]
    build = run("cargo", *command, "--locked", "--message-format=json-render-diagnostics")
    exe, = [item["executable"] for item in map(json.loads, build.splitlines())
            if item.get("executable") and item["target"]["name"] == target]
    for major in args.versions:
        drill(exe, major, args)
