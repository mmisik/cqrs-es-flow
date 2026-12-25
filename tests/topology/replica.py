"""Run 6.10 on a disposable primary and physical standby sharing one container."""
import argparse
import os
import subprocess
import time


def run(*args):
    return subprocess.check_output(args, text=True).strip()


def drill(version):
    cid = run("docker", "run", "--pull=never", "--rm", "-d",
              "-p", "127.0.0.1::5432", "-p", "127.0.0.1::5433", "-p", "127.0.0.1::5434",
              "-e", "POSTGRES_PASSWORD=flow", "-e", "POSTGRES_USER=flow",
              f"postgres:{version}-alpine")

    def pg(*args):
        return run("docker", "exec", "-u", "postgres", cid, *args)

    def test(name, *args):
        subprocess.run(["cargo", "test", "--locked", "-p", "postgres-es-flow",
                        "--features", "snapshot", "--test", name, *args],
                       env=env, check=True, timeout=300)

    try:
        for _ in range(60):
            try:
                pg("pg_isready", "-h", "127.0.0.1", "-U", "flow", "-q")
                break
            except subprocess.CalledProcessError:
                time.sleep(.5)
        print(pg("psql", "-U", "flow", "-Atc", "SHOW server_version"), flush=True)
        pg("pg_basebackup", "-h", "127.0.0.1", "-U", "flow", "-R", "-c", "fast", "-D", "/tmp/standby")
        pg("pg_ctl", "-D", "/tmp/standby", "-l", "/tmp/standby.log", "-o", "-p 5433", "-w", "start")
        pg("sh", "-c", "echo flow > /tmp/control-pass")
        pg("initdb", "-D", "/tmp/control", "-U", "flow", "--auth-host=scram-sha-256",
           "--auth-local=trust", "--pwfile=/tmp/control-pass")
        pg("sh", "-c", "echo 'host postgres flow all scram-sha-256' >> /tmp/control/pg_hba.conf")
        pg("pg_ctl", "-D", "/tmp/control", "-l", "/tmp/control.log", "-o",
           "-p 5434 -h 0.0.0.0", "-w", "start")
        control = run("docker", "port", cid, "5434/tcp")
        writer, reader = [run("docker", "port", cid, f"{p}/tcp") for p in (5432, 5433)]
        primary = f"postgres://flow:flow@{writer}/flow"
        standby = f"postgres://flow:flow@{reader}/flow"
        env = dict(os.environ, DATABASE_URL=primary, FLOW_TEST_PRIMARY=primary,
                   FLOW_TEST_STANDBY=standby, FLOW_TEST_CONTROL=f"postgres://flow:flow@{control}/postgres")
        test("reads", "--", "--include-ignored", "--test-threads=1", "--nocapture")
    finally:
        run("docker", "stop", cid)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("versions", nargs="+", type=int, choices=range(13, 18))
    args = parser.parse_args()
    for major in args.versions:
        drill(major)
