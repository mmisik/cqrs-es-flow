"""Exercise online generation changes with two application builds and a fresh cluster."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from shards import connect, run


def build(directory, old):
    env = os.environ.copy()
    env.pop("FLOW_OLD_PROJECTION_FIXTURE", None)
    if old:
        env["FLOW_OLD_PROJECTION_FIXTURE"] = "1"
    output = subprocess.check_output(
        ["cargo", "test", "--locked", "-p", "postgres-es-flow", "--test", "views",
         "--no-run", "--message-format=json-render-diagnostics"], env=env, text=True)
    binary, = [Path(m["executable"]) for m in map(json.loads, output.splitlines())
               if m.get("executable") and m["target"]["name"] == "views"]
    path = directory / (("old" if old else "new") + binary.suffix)
    shutil.copy2(binary, path)
    return [path, "generations::rollout", "--exact", "--ignored", "--nocapture"]


def cluster(version, cleanup):
    cid = run("docker", "run", "--pull=never", "--rm", "-d", "-p", "127.0.0.1::5432",
              "-e", "POSTGRES_PASSWORD=flow", "-e", "POSTGRES_USER=flow",
              f"postgres:{version}-alpine")
    cleanup.callback(run, "docker", "stop", cid)
    env = {}
    connect(env, "GEN", cid)
    return cid, env["FLOW_URL_GEN"]


def phase(url, name):
    return dict(os.environ, FLOW_GENERATION_URL=url, FLOW_GENERATION_PHASE=name)


def check(binary, url, name):
    print(name, flush=True)
    result = subprocess.check_output(binary, text=True, env=phase(url, name), timeout=90)
    if "1 passed" not in result:
        raise RuntimeError(result)


def qualify(version, old, new, directory):
    with ExitStack() as cleanup:
        source, url = cluster(version, cleanup)
        # Ensure the restored XIDs are beyond the new cluster's horizon.
        run("docker", "exec", source, "psql", "-U", "flow", "-v", "ON_ERROR_STOP=1", "-c",
            "DO $$ BEGIN FOR i IN 1..300 LOOP PERFORM pg_current_xact_id(); COMMIT; END LOOP; END $$")
        check(new, url, "seed")
        with subprocess.Popen(old, env=phase(url, "old"), text=True,
                              stdout=subprocess.PIPE, stdin=subprocess.PIPE) as child:
            try:
                for line in child.stdout:
                    if "OLD_WORKER_READY" in line:
                        break
                else:
                    raise RuntimeError("old worker never became ready")
                check(new, url, "new")
                output, _ = child.communicate("resume\n", timeout=60)
                if child.returncode or "1 passed" not in output:
                    raise RuntimeError(output)
            finally:
                if child.poll() is None:
                    child.kill()
        destination, restored = cluster(version, cleanup)
        dump = directory / "generations.dump"
        run("docker", "exec", source, "pg_dump", "-U", "flow", "-Fc", "-f", "/tmp/g.dump", "flow")
        run("docker", "cp", f"{source}:/tmp/g.dump", str(dump))
        run("docker", "cp", str(dump), f"{destination}:/tmp/g.dump")
        run("docker", "exec", destination, "pg_restore", "-U", "flow", "-e", "-d", "flow", "/tmp/g.dump")
        check(new, restored, "restore")
        print(f"PostgreSQL {version} generation drill passed", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("versions", nargs="+", type=int, choices=range(13, 18))
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        directory = Path(temp)
        old = build(directory, True)
        new = build(directory, False)
        for major in args.versions:
            qualify(major, old, new, directory)
