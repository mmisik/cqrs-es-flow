"""Single-coordinator checkout transfer drill on fresh, disposable primaries."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import time
import uuid

from shards import connect, run


def check(ok, message):
    if not ok:
        raise RuntimeError(message)


def sql(cid, script, user="mover", stderr=None):
    return subprocess.check_output(
        ["docker", "exec", "-i", cid, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1",
         "-U", user, "-d", "flow"], input=script.encode(), timeout=30, stderr=stderr
    ).decode().strip()


def disconnect_after(cid, script):
    # psql commits each statement before reading the next one. Lose the session
    # after the durable transition and recover its outcome on a new connection.
    try:
        sql(cid, script + "; SELECT pg_terminate_backend(pg_backend_pid());", stderr=subprocess.PIPE)
    except subprocess.CalledProcessError as err:
        if b"terminating connection due to administrator command" in err.stderr:
            return
        raise
    raise RuntimeError("expected connection loss")


def inventory(cid, tables):
    return json.loads(sql(cid, "SELECT json_object_agg(t,stats) FROM (" +
        " UNION ALL ".join(
            f"SELECT '{t}' t,json_build_array(count(*),md5(string_agg(r,'|' ORDER BY r))) stats "
            f"FROM (SELECT to_jsonb(x)::text r FROM {t} x) items" for t in tables
        ) + ") inventories"))


def fence(cid):
    sql(cid, "ALTER ROLE flow NOLOGIN; SELECT pg_terminate_backend(pid) "
             "FROM pg_stat_activity WHERE usename='flow'")
    for _ in range(50):
        if sql(cid, "SELECT count(*) FROM pg_stat_activity WHERE usename='flow'") == "0":
            return
    raise TimeoutError("sessions did not drain")


def probe(cid, active=False):
    result = subprocess.run(["docker", "exec", cid, "psql", "-XqAt", "-U", "flow",
        "-c", "BEGIN; UPDATE flow_sagas SET attempts=attempts; ROLLBACK"],
        capture_output=True, timeout=10)
    check(result.returncode == 0 if active else b"not permitted to log in" in result.stderr,
          f"unexpected access {result.stderr}")


def start_copy(source, destination, tables):
    sql(source, "CREATE PUBLICATION moving FOR ALL TABLES")
    sql(destination, f"""CREATE SUBSCRIPTION moving CONNECTION
        'host=A user=mover password=drill dbname=flow' PUBLICATION moving""")
    until = time.monotonic() + 60
    while sql(destination, "SELECT count(*) FROM pg_subscription_rel WHERE srsubstate='r'") != str(len(tables)):
        check(time.monotonic() < until, "base copy did not converge")
        time.sleep(.2)
    sql(destination, "ALTER SUBSCRIPTION moving DISABLE")


def exercise_abort(source, destination, advance):
    # Abort once while no destination has been published.
    with subprocess.Popen(["docker", "exec", source, "psql", "-XqAt", "-U", "flow",
            "-c", "BEGIN; UPDATE flow_sagas SET attempts=999; SELECT pg_sleep(30); COMMIT"],
            stderr=subprocess.PIPE) as stale:
        until = time.monotonic() + 10
        while sql(source, "SELECT count(*) FROM pg_stat_activity WHERE usename='flow' "
                     "AND wait_event='PgSleep'") != "1":
            check(time.monotonic() < until, "stale worker did not acquire its locks")
        fence(source)
        check(stale.wait(timeout=5) != 0, "stale completion succeeded")
    check(sql(source, "SELECT count(*) FROM flow_sagas WHERE attempts=999") == "0",
          "stale write survived")
    advance("copying", "fenced")
    probe(source)
    probe(destination)
    advance("fenced", "copying")
    sql(source, "ALTER ROLE flow LOGIN")
    probe(source, True)


def finish_copy(destination, online, dump):
    catch = time.monotonic()
    if online:
        sql(destination, "ALTER SUBSCRIPTION moving ENABLE")
        while sql(destination, "SELECT id FROM barrier") != "1":
            check(time.monotonic() - catch < 10, "catch-up timeout")
            time.sleep(.1)
        sql(destination, "DROP SUBSCRIPTION moving")
    else:
        sql(destination, "SET session_replication_role=replica;\n" + dump("--data-only"))
    return time.monotonic() - catch


def verify_copy(source, destination, tables):
    rows = inventory(source, tables)
    sql(destination, "UPDATE flow_outbox SET attempts=attempts+1")
    check(rows != inventory(destination, tables), "staged corruption went undetected")
    sql(destination, "UPDATE flow_outbox SET attempts=attempts-1")
    check(rows == inventory(destination, tables), "divergent stage")
    return rows


def publish(billing, old, new):
    # Commit the new route and matching evidence together. Forward only from here.
    disconnect_after(billing, f"""BEGIN;
        UPDATE flow_inbox SET message=jsonb_set(message,'{{origin_history,0}}',to_jsonb({new}::bigint))
            WHERE origin='A';
        UPDATE flow_message_routes SET system_id={new} WHERE shard='A';
        DO $$ BEGIN
            UPDATE transfer SET phase='published',revision=2 WHERE owner='shop'
                AND phase='translated' AND source={old} AND target={new} AND revision=1;
            IF NOT FOUND THEN RAISE EXCEPTION 'lost publication'; END IF;
        END $$; COMMIT""")


def activate(source, billing, destination, new):
    check(sql(billing, f"SELECT revision FROM transfer WHERE phase='published' AND target={new}") == "2",
          "unpublished target")
    probe(source)
    for cid in (billing, destination):
        disconnect_after(cid, "ALTER ROLE flow LOGIN")
        probe(cid, True)


def drill(exe, version, online):
    env = os.environ.copy()
    with ExitStack() as stack:
        network = "move-" + uuid.uuid4().hex
        run("docker", "network", "create", network)
        stack.callback(run, "docker", "network", "rm", network)

        def start(name):
            cid = run("docker", "run", "--pull=never", "--rm", "-d",
                      "--network", network, "--network-alias", name, "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=flow",
                      "-e", "POSTGRES_USER=flow", f"postgres:{version}-alpine",
                      "-c", "wal_level=logical", "-c", "max_slot_wal_keep_size=128MB")
            stack.callback(run, "docker", "stop", cid)
            connect(env, name, cid)
            sql(cid, "CREATE ROLE mover SUPERUSER LOGIN PASSWORD 'drill'", "flow")
            env["FLOW_SYSTEM_" + name] = sql(cid, "SELECT system_identifier FROM pg_control_system()")
            return cid

        source, billing, destination = map(start, "ABC")
        old, new = env["FLOW_SYSTEM_A"], env["FLOW_SYSTEM_C"]
        check(old != new, "destination must be a fresh primary")

        def fixture(phase):
            return subprocess.check_output(
                [exe, "split_checkout", "--ignored", "--exact", "--nocapture"],
                env=dict(env, FLOW_PHASE=phase), text=True, timeout=60)

        def advance(before, after, extra=""):
            disconnect_after(billing, f"""UPDATE transfer SET phase='{after}' {extra}
                WHERE owner='shop' AND source={old} AND target={new}
                AND phase='{before}' AND revision=1""")
            result = sql(billing, f"SELECT phase FROM transfer WHERE source={old} AND target={new}")
            check(result == after, "unexpected transfer phase")

        def dump(option):
            return subprocess.check_output(["docker", "exec", source, "pg_dump", "-U", "mover",
                "-d", "flow", option, "--no-publications"], timeout=30).decode()

        fence(destination)
        output = fixture("seed")
        env["FLOW_RECEIPT"] = next(line.split()[1] for line in output.splitlines()
                                   if line.startswith("RECEIPT "))
        sql(source, "CREATE TABLE barrier(id int PRIMARY KEY)")
        disconnect_after(billing, f"""CREATE TABLE transfer(owner text PRIMARY KEY, source bigint, target bigint,
                revision int, phase text, inventory jsonb);
                INSERT INTO transfer VALUES ('shop',{old},{new},1,'planned',NULL)""")
        sql(destination, dump("--schema-only"))
        tables = sql(source, "SELECT quote_ident(tablename) FROM pg_tables "
                        "WHERE schemaname='public' ORDER BY 1").splitlines()
        advance("planned", "copying")
        if online:
            start_copy(source, destination, tables)
        fixture("traffic")

        exercise_abort(source, destination, advance)
        pause = time.monotonic()
        fence(source)
        fence(billing)
        advance("copying", "fenced")
        check(sql(source, """SELECT NOT EXISTS(SELECT FROM flow_sagas WHERE status='running')
            AND NOT EXISTS(SELECT FROM flow_deadlines WHERE status='delivering')
            AND NOT EXISTS(SELECT FROM flow_outbox WHERE reply IS NULL AND ready_at>now())""") == "t",
            "outstanding lease")
        sql(source, "INSERT INTO barrier VALUES (1)")
        elapsed = finish_copy(destination, online, dump)
        rows = verify_copy(source, destination, tables)
        advance("fenced", "matched", f",inventory='{json.dumps(rows)}'")
        disconnect_after(destination, f"\\set new_system {new}\n" + Path(__file__).with_suffix(".sql").read_text())
        check(sql(destination, f"""SELECT NOT flow_restore_pending()
            AND (SELECT min(position) FROM flow_log)>4
            AND (SELECT count(*) FROM flow_commands WHERE tx='0')=3
            AND (SELECT count(*) FROM flow_outbox WHERE message#>>'{{origin_history,0}}'='{new}')=2
            AND NOT EXISTS(SELECT FROM events WHERE aggregate_type='Private')""") == "t",
            "incomplete translation")
        advance("matched", "translated")
        probe(source)
        probe(destination)
        check(time.monotonic() - pause < 25, "pause budget exceeded before publication")
        publish(billing, old, new)

        activate(source, billing, destination, new)
        paused = time.monotonic() - pause
        env.update(FLOW_URL_A=env["FLOW_URL_C"], FLOW_SYSTEM_A=new)
        fixture("resume")
        run("docker", "restart", destination)
        connect(env, "A", destination)
        activate(source, billing, destination, new)
        fixture("recover")
        probe(source)
        probe(destination, True)
        check(paused <= 30, "pause budget missed")
        print(json.dumps(dict(postgres=version, mode="online" if online else "paused",
            pause_ms=round(paused*1000), catch_up_ms=round(elapsed*1000),
            rows={t: v[0] for t,v in rows.items()})), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("versions", nargs="+", type=int, choices=range(13, 18))
    args = parser.parse_args()
    build = run("cargo", "test", "--locked", "-p", "checkout", "--test", "split",
                "--no-run", "--message-format=json-render-diagnostics")
    binary, = [item["executable"] for item in map(json.loads, build.splitlines())
               if item.get("executable") and item["target"]["name"] == "split"]
    for major in args.versions:
        for mode in (False, True):
            drill(binary, major, mode)
