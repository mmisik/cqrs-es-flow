"""Stopped single-store placement on three disposable primaries."""
import subprocess

from shards import connect, run
from transfer import check, fence, probe, sql


def place(binary, env, clusters):
    def phase(name, admin=True):
        settings = dict(env, FLOW_PHASE=name)
        if admin:
            for key, cid in clusters.items():
                probe(cid)
                url = "FLOW_URL_" + key
                settings[url] = env[url].replace("flow:flow@", "mover:drill@")
        print(name, flush=True)
        output = subprocess.check_output(
            [binary, "shards::placement::offline", "--exact", "--ignored", "--nocapture"],
            env=settings, text=True, timeout=90)
        print(output, flush=True)
        check("1 passed" in output, "placement phase did not run")

    phase("seed", admin=False)
    for cid in clusters.values():
        sql(cid, "CREATE ROLE mover SUPERUSER LOGIN PASSWORD 'drill'", "flow")
        fence(cid)

    phase("stage")
    # A committed but damaged stage must block both destinations.
    b = clusters["B"]
    sql(b, "UPDATE aggregate_snapshots SET schema_version=schema_version+1")
    phase("reject")
    sql(b, "UPDATE aggregate_snapshots SET schema_version=schema_version-1")
    for name in ("A", "B"):
        run("docker", "restart", clusters[name])
        connect(env, name, clusters[name])
    phase("validate")
    for name in ("A", "B"):
        sql(clusters[name], "ALTER ROLE flow LOGIN")
        probe(clusters[name], True)
    phase("activate", admin=False)
    run("docker", "restart", b)
    connect(env, "B", b)
    phase("retry", admin=False)
    probe(clusters["S"])
    check(sql(clusters["S"], "SELECT count(*) FROM events") == "6", "source changed")
