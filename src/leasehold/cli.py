"""The ``leasehold`` command line."""

from __future__ import annotations

import argparse
import json
import os
import sys

from leasehold import __version__, naming, steps
from leasehold import kafka as lh_kafka
from leasehold.spec import (
    ServiceSpec,
    SpecError,
    check_registry,
    find_specs,
    load_spec,
    resource_names,
)


def _cmd_validate(args: argparse.Namespace) -> int:
    paths = find_specs(args.paths)
    if not paths:
        print("no service.yml files found", file=sys.stderr)
        return 1
    specs: list[ServiceSpec] = []
    failed = False
    for path in paths:
        try:
            spec = load_spec(path)
        except SpecError as e:
            failed = True
            print(f"FAIL {path}")
            for msg in e.messages:
                print(f"     {msg}")
            continue
        specs.append(spec)
        print(f"ok   {path} ({spec.name})")
    registry_errors = check_registry(specs, partial=args.partial)
    for msg in registry_errors:
        print(f"FAIL registry: {msg}")
    return 1 if failed or registry_errors else 0


def _cmd_names(args: argparse.Namespace) -> int:
    try:
        naming.check_env(args.env)
        spec = load_spec(args.path)
    except (SpecError, naming.NamingError) as e:
        print(e, file=sys.stderr)
        return 1
    rows = resource_names(spec, args.env)
    widths = [max(len(r[i]) for r in rows) for i in range(2)]
    for kind, declared, actual in rows:
        print(f"{kind:<{widths[0]}}  {declared:<{widths[1]}}  {actual}")
    return 0


def _load_all(paths: list[str]) -> list[ServiceSpec] | None:
    """Load and cross-check every service; print problems and return None if any."""
    specs: list[ServiceSpec] = []
    ok = True
    for path in find_specs(paths):
        try:
            specs.append(load_spec(path))
        except SpecError as e:
            ok = False
            print(f"FAIL {path}", file=sys.stderr)
            for msg in e.messages:
                print(f"     {msg}", file=sys.stderr)
    for msg in check_registry(specs):
        ok = False
        print(f"FAIL registry: {msg}", file=sys.stderr)
    if not specs:
        print("no service.yml files found", file=sys.stderr)
        ok = False
    return specs if ok else None


def _cmd_kafka_plan(args: argparse.Namespace) -> int:
    specs = _load_all(args.paths)
    if specs is None:
        return 1
    p = lh_kafka.plan(specs, args.env)
    print(f"# environment: {p.env}")
    print("\n# topics")
    for t in p.topics:
        configs = " ".join(f"{k}={v}" for k, v in t.configs)
        print(f"{t.name}  partitions={t.partitions}  {configs}")
    print("\n# principals (SCRAM users)")
    for user in p.principals:
        print(user)
    print("\n# ACLs")
    for acl in p.acls:
        print(acl)
    return 0


def _cmd_kafka_apply(args: argparse.Namespace) -> int:
    specs = _load_all(args.paths)
    if specs is None:
        return 1
    password = os.environ.get(args.password_env)
    if not password:
        print(f"set the admin password in ${args.password_env}", file=sys.stderr)
        return 1
    return _run_step(
        steps.kafka, specs, args.env, bootstrap=args.bootstrap, username=args.username,
        password=password, yes=args.yes, prune=args.prune,
        allow_cleanup_change=args.allow_cleanup_change,
    )  # fmt: skip


def _dsn(args: argparse.Namespace) -> str | None:
    dsn = os.environ.get(args.dsn_env)
    if not dsn:
        print(f"set the Postgres connection string in ${args.dsn_env}", file=sys.stderr)
    return dsn


def _cmd_frontier_migrate(args: argparse.Namespace) -> int:
    import psycopg

    from leasehold.frontier import schema

    if not (dsn := _dsn(args)):
        return 1
    with psycopg.connect(dsn, autocommit=True) as conn:
        before = schema.current_version(conn, args.env)
        if not args.yes:
            pending = [v for v, _ in schema.MIGRATIONS if v > before]
            print(f"schema {schema.schema_name(args.env)}: version {before}")
            print(f"pending migrations: {pending or 'none'}")
            if pending:
                print("\ndry run; pass --yes to apply")
            return 0
        applied = schema.migrate(conn, args.env)
    print(f"schema {schema.schema_name(args.env)}: applied {applied or 'nothing'}")
    return 0


def _cmd_frontier_apply(args: argparse.Namespace) -> int:
    import psycopg

    from leasehold.frontier import schema

    specs = _load_all(args.paths)
    if specs is None or not (dsn := _dsn(args)):
        return 1
    with psycopg.connect(dsn, autocommit=True) as conn:
        try:
            d = schema.diff_task_types(conn, args.env, specs)
        except RuntimeError as e:
            print(e, file=sys.stderr)
            return 1
        for w in d.warnings:
            print(f"warning  {w}")
        if d.empty:
            print("no changes")
            return 0
        for c in d.changes:
            print(c)
        if not args.yes:
            print("\ndry run; pass --yes to apply")
            return 0
        schema.apply_task_types(conn, args.env, d)
    print("applied")
    return 0


def _cmd_egress_migrate(args: argparse.Namespace) -> int:
    import psycopg

    from leasehold.egress import schema

    if not (dsn := _dsn(args)):
        return 1
    with psycopg.connect(dsn, autocommit=True) as conn:
        before = schema.current_version(conn, args.schema)
        if not args.yes:
            pending = [v for v, _ in schema.MIGRATIONS if v > before]
            print(f"schema {args.schema}: version {before}")
            print(f"pending migrations: {pending or 'none'}")
            for role in args.writer:
                print(
                    f"grant: {role} reads the schema, writes "
                    + ", ".join(schema.SHARED_WRITE_TABLES)
                )
            for role in args.reader:
                print(f"grant: {role} reads the schema except the credential columns")
            print("\ndry run; pass --yes to apply")
            return 0
        applied = schema.migrate(conn, args.schema)
        schema.grant_writers(conn, args.writer, args.schema)
        schema.grant_readers(conn, args.reader, args.schema)
    print(f"schema {args.schema}: applied {applied or 'nothing'}")
    for role in args.writer:
        print(f"granted {role}: read, and write {', '.join(schema.SHARED_WRITE_TABLES)}")
    for role in args.reader:
        print(f"granted {role}: read, except the credential columns")
    return 0


def _cmd_egress_apply(args: argparse.Namespace) -> int:
    import psycopg

    from leasehold.egress import config, schema

    try:
        cfg = config.load(args.directory)
    except config.ConfigError as e:
        print(e, file=sys.stderr)
        return 1
    if not (dsn := _dsn(args)):
        return 1
    with psycopg.connect(dsn, autocommit=True) as conn:
        try:
            d = schema.diff(conn, cfg, args.schema)
        except RuntimeError as e:
            print(e, file=sys.stderr)
            return 1
        if d.empty:
            print("no changes")
            return 0
        for line in d.lines():
            print(line)
        if not args.yes:
            print("\ndry run; pass --yes to apply")
            return 0
        schema.apply(conn, d, args.schema)
    print("applied")
    return 0


def _cmd_agent_serve(args: argparse.Namespace) -> int:
    from leasehold.agent.server import AgentSettings, serve

    try:
        settings = AgentSettings.from_env()
    except ValueError as e:
        print(e, file=sys.stderr)
        return 1
    serve(settings)
    return 0


def _cmd_exit_serve(args: argparse.Namespace) -> int:
    from leasehold.exit.server import ExitSettings, serve

    try:
        settings = ExitSettings.from_env()
    except ValueError as e:
        print(e, file=sys.stderr)
        return 1
    serve(settings)
    return 0


def _cmd_gateway_serve(args: argparse.Namespace) -> int:
    from leasehold.gateway.server import GatewaySettings, serve

    try:
        settings = GatewaySettings.from_env()
    except ValueError as e:
        print(e, file=sys.stderr)
        return 1
    serve(settings)
    return 0


def _cmd_exit_key(args: argparse.Namespace) -> int:
    import ipaddress

    from leasehold.exit.token import exit_key, parse_keys

    master = os.environ.get("LEASEHOLD_EXIT_KEYS", "")
    try:
        keys = parse_keys(master)
        egress = str(ipaddress.ip_address(args.egress))
    except ValueError as e:
        print(f"LEASEHOLD_EXIT_KEYS or --egress: {e}", file=sys.stderr)
        return 1
    print(",".join(exit_key(k, egress).hex() for k in keys))
    return 0


def _cmd_api_serve(args: argparse.Namespace) -> int:
    import logging

    import uvicorn

    from leasehold.api.app import create_app
    from leasehold.api.settings import Settings, SettingsError

    try:
        settings = Settings.from_env()
    except (SettingsError, naming.NamingError) as e:
        print(e, file=sys.stderr)
        return 1
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(name)s %(message)s")
    uvicorn.run(create_app(settings), host=args.host, port=args.port, proxy_headers=False)
    return 0


def _cmd_api_token(args: argparse.Namespace) -> int:
    from leasehold.api.auth import hash_token, new_token

    if bool(args.admin) == bool(args.component):
        print("pass either --admin NAME or --component SERVICE.COMPONENT", file=sys.stderr)
        return 1
    token = new_token()
    entry: dict[str, str] = {"sha256": hash_token(token)}
    if args.admin:
        entry["admin"] = args.admin
    else:
        service, _, component = args.component.partition(".")
        if not component:
            print("--component must look like SERVICE.COMPONENT", file=sys.stderr)
            return 1
        entry |= {"service": service, "component": component}
    print(f"token (shown once): {token}", file=sys.stderr)
    print(json.dumps(entry))
    return 0


def _load_with_dashboards(paths: list[str]):
    """Like _load_all, plus each service's own dashboard files."""
    from leasehold.spec import read_dashboard_files

    specs = _load_all(paths)
    if specs is None:
        return None
    by_name = {s.name: s for s in specs}
    out = []
    for path in find_specs(paths):
        spec = by_name[load_spec(path).name]
        out.append((spec, read_dashboard_files(path, spec)))
    return out


def _grafana_plan(args: argparse.Namespace):
    from leasehold import grafana

    services = _load_with_dashboards(args.paths)
    if services is None:
        return None
    ds = grafana.Datasources(prometheus=args.prometheus_uid, clickhouse=args.clickhouse_uid)
    return grafana.plan(services, args.env, ds)


def _cmd_grafana_plan(args: argparse.Namespace) -> int:
    from pathlib import Path

    p = _grafana_plan(args)
    if p is None:
        return 1
    print(f"# environment: {p.env}")
    print("\n# folders")
    for f in p.folders:
        print(f"{f.uid}  {f.title}")
    print("\n# dashboards")
    for d in p.dashboards:
        panels = sum(1 for x in d.dashboard["panels"] if x["type"] != "row")
        print(f"{d.uid}  {d.title}  [{d.source}, {panels} panels, folder {d.folder_uid}]")
    if args.out:
        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=True)
        for d in p.dashboards:
            (out / f"{d.uid}.json").write_text(json.dumps(d.dashboard, indent=2) + "\n")
        print(f"\nwrote {len(p.dashboards)} dashboards to {out}")
    return 0


def _cmd_grafana_apply(args: argparse.Namespace) -> int:
    services = _load_with_dashboards(args.paths)
    if services is None:
        return 1
    token = os.environ.get(args.token_env)
    password = os.environ.get(args.password_env) if args.user else None
    if not token and not password:
        print(
            f"set a service-account token in ${args.token_env}, "
            f"or pass --user and set ${args.password_env}",
            file=sys.stderr,
        )
        return 1
    if args.only and args.prune:
        print("--only and --prune can't be combined", file=sys.stderr)
        return 1
    return _run_step(
        steps.grafana, services, args.env, url=args.url, token=token, user=args.user,
        password=password, prometheus_uid=args.prometheus_uid,
        clickhouse_uid=args.clickhouse_uid, only=set(args.only or []) or None,
        yes=args.yes, prune=args.prune,
    )  # fmt: skip


def _nomad_plan(args: argparse.Namespace):
    from leasehold import nomad

    specs = _load_all(args.paths)
    if specs is None:
        return None
    platform = nomad.Platform(
        registry=args.registry,
        api_url=args.api_url,
        kafka_bootstrap=args.kafka_bootstrap,
        node_pool=args.node_pool,
        host_network=args.host_network,
        clickhouse_url=args.clickhouse_url,
        snapshot_image=args.snapshot_image,
        snapshot_settings=_loader_settings(specs, args.paths, args.env),
        gpu_node_pool=args.gpu_node_pool,
    )
    try:
        naming.image_ref(args.registry, "x", "x", args.sha)
        return nomad.plan(specs, args.env, args.sha, platform)
    except (ValueError, naming.NamingError) as e:
        print(e, file=sys.stderr)
        return None


def _cmd_nomad_plan(args: argparse.Namespace) -> int:
    from pathlib import Path

    p = _nomad_plan(args)
    if p is None:
        return 1
    print(f"# environment: {p.env}, namespace: {p.namespace}")
    if p.skipped_gpu:
        print(f"# no GPU node pool, left out: {', '.join(p.skipped_gpu)}")
    for j in p.jobs:
        task = j.job["TaskGroups"][0]["Tasks"][0]
        r = task["Resources"]
        mem = f"{r['MemoryMB']}" + (f"-{r['MemoryMaxMB']}" if "MemoryMaxMB" in r else "")
        count = (
            "periodic " + j.job["Periodic"]["Specs"][0]
            if j.periodic
            else (f"count {j.count_min}-{j.count_max}")
        )
        cpu = f"cpu {r['CPU']} MHz" if "CPU" in r else f"cores {r['Cores']}"
        gpus = "".join(f"  {d['Count']} {d['Name']}" for d in r.get("Devices", []))
        print(f"{j.job_id}  {j.job['Type']}  {count}  {cpu}  memory {mem} MB{gpus}  "
              f"{task['Config']['image']}")  # fmt: skip
    if args.out:
        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=True)
        for j in p.jobs:
            (out / f"{j.job_id}.json").write_text(json.dumps({"Job": j.job}, indent=2) + "\n")
        print(f"\nwrote {len(p.jobs)} jobs to {out}")
    return 0


def _cmd_nomad_apply(args: argparse.Namespace) -> int:
    specs = _load_all(args.paths)
    if specs is None:
        return 1
    if args.only and args.prune:
        print("--only and --prune can't be combined", file=sys.stderr)
        return 1
    return _run_step(
        steps.nomad, specs, args.env, url=args.url, token=os.environ.get(args.token_env),
        sha=args.sha, registry=args.registry, api_url=args.api_url,
        kafka_bootstrap=args.kafka_bootstrap, node_pool=args.node_pool,
        host_network=args.host_network, clickhouse_url=args.clickhouse_url,
        snapshot_image=args.snapshot_image,
        snapshot_settings=_loader_settings(specs, args.paths, args.env),
        gpu_node_pool=args.gpu_node_pool,
        only=set(args.only or []) or None, yes=args.yes, prune=args.prune,
    )  # fmt: skip


def _cmd_credentials_apply(args: argparse.Namespace) -> int:
    specs = _load_all(args.paths)
    if specs is None:
        return 1
    password = os.environ.get(args.kafka_password_env)
    if not password:
        print(f"set the Kafka admin password in ${args.kafka_password_env}", file=sys.stderr)
        return 1
    return _run_step(
        steps.credentials, specs, args.env, bootstrap=args.bootstrap,
        kafka_username=args.kafka_username, kafka_password=password, nomad_url=args.url,
        nomad_token=os.environ.get(args.token_env), rotate=args.rotate, yes=args.yes,
        prune=args.prune,
    )  # fmt: skip


def _cmd_storage_plan(args: argparse.Namespace) -> int:
    from leasehold import storage

    specs = _load_all(args.paths)
    if specs is None:
        return 1
    p = storage.plan(specs, args.env)
    print(f"# environment: {p.env}")
    print("\n# buckets")
    for b in p.buckets:
        rules = ", ".join(f"{r.prefix or '*'} {r.days}d" for r in b.rules) or "kept"
        print(f"{b.name}  ({b.service}.{b.bucket}; expiry: {rules}"
              f"{'; versioning' if b.versioning else ''})")  # fmt: skip
    print("\n# users")
    for u in p.users:
        print(f"{u.user}  policy {u.policy}  → {u.namespace}/{u.variable}")
        for b in sorted(u.write):
            print(f"    write {b}")
        for b in sorted(u.read):
            print(f"    read  {b}")
    return 0


def _cmd_storage_apply(args: argparse.Namespace) -> int:
    specs = _load_all(args.paths)
    if specs is None:
        return 1
    secret = os.environ.get(args.secret_key_env)
    if not secret:
        print(f"set the storage admin secret in ${args.secret_key_env}", file=sys.stderr)
        return 1
    return _run_step(
        steps.storage, specs, args.env, endpoint=args.endpoint, access_key=args.access_key,
        secret_key=secret, region=args.region, nomad_url=args.url,
        nomad_token=os.environ.get(args.token_env), rotate=args.rotate, yes=args.yes,
        prune=args.prune,
    )  # fmt: skip


def _cmd_archive_run(args: argparse.Namespace) -> int:
    from leasehold.archive import sink

    return sink.run()


def _cmd_snapshot_load(args: argparse.Namespace) -> int:
    from leasehold.snapshots import loader

    return loader.main(force=args.now, snapshot=args.snapshot)


def _snapshot_operator(args: argparse.Namespace):
    """(ClickHouse as the environment's admin, the dataset's settings) or None."""
    from leasehold import environment
    from leasehold.clickhouse.apply import ClickHouse
    from leasehold.snapshots.loader import Settings

    try:
        e = environment.load(args.environment)
    except environment.EnvironmentFileError as err:
        print(err, file=sys.stderr)
        return None
    if e.clickhouse is None:
        print("the environment file has no clickhouse section", file=sys.stderr)
        return None
    password = os.environ.get(e.clickhouse.password_env)
    if password is None:
        print(f"set ${e.clickhouse.password_env}", file=sys.stderr)
        return None
    specs = _load_all(args.paths)
    if specs is None:
        return None
    settings = _loader_settings(specs, args.paths, e.env, e.snapshots)
    job = naming.nomad_job(args.service, naming.snapshot_loader_component(args.dataset))
    if job not in settings:
        print(f"no snapshot dataset {args.service}.{args.dataset}", file=sys.stderr)
        return None
    ch = ClickHouse(e.clickhouse.url, e.clickhouse.user, password)
    return ch, Settings.from_json(json.dumps(settings[job]))


def _cmd_snapshot_status(args: argparse.Namespace) -> int:
    from leasehold.snapshots import loader

    got = _snapshot_operator(args)
    if got is None:
        return 1
    ch, s = got
    try:
        st = loader.status(ch, s)
    finally:
        ch.close()
    print(f"current  {st['current'] or '(none)'}")
    for t, kept in sorted(st["kept"].items()):
        print(f"kept     {t}: {', '.join(kept) or '(none)'}")
    for snapshot, status, at, error in st["recent"]:
        print(f"{at}  {snapshot}  {status}" + (f"  {error[:200]}" if error else ""))
    return 0


def _cmd_snapshot_rollback(args: argparse.Namespace) -> int:
    from leasehold.snapshots import loader

    got = _snapshot_operator(args)
    if got is None:
        return 1
    ch, s = got
    try:
        loader.rollback(ch, s, args.to, loader="leasehold snapshot rollback")
    except loader.LoadError as e:
        print(e, file=sys.stderr)
        return 1
    finally:
        ch.close()
    print(
        f"{args.service}.{args.dataset}: {args.to} is current; the loader holds until "
        "`leasehold snapshot release`"
    )
    return 0


def _cmd_snapshot_release(args: argparse.Namespace) -> int:
    from leasehold.snapshots import loader

    got = _snapshot_operator(args)
    if got is None:
        return 1
    ch, s = got
    try:
        held = loader.release(ch, s, loader="leasehold snapshot release")
    except loader.LoadError as e:
        print(e, file=sys.stderr)
        return 1
    finally:
        ch.close()
    print(f"{args.service}.{args.dataset}: released ({held} stays current until a newer load)")
    return 0


def _cmd_snapshot_retry(args: argparse.Namespace) -> int:
    from leasehold.snapshots import loader

    got = _snapshot_operator(args)
    if got is None:
        return 1
    ch, s = got
    try:
        loader.retry(ch, s, args.snapshot, loader="leasehold snapshot retry")
    finally:
        ch.close()
    print(f"{args.service}.{args.dataset}: the loader tries {args.snapshot} again")
    return 0


def _with_dirs(specs: list[ServiceSpec], paths: list[str]):
    """Each spec with the directory of its service.yml."""
    from pathlib import Path

    by_name = {s.name: s for s in specs}
    out = []
    for p in find_specs(paths):
        name = load_spec(p).name
        if name in by_name:  # not when the environment leaves the service out
            out.append((by_name[name], Path(p).parent))
    return out


def _loader_settings(specs, paths, env: str, snapshots=None) -> dict[str, dict]:
    """Loader job ID → settings, with the environment's window and busy query."""
    from leasehold.snapshots.plan import loader_settings

    window = snapshots.window.model_dump() if snapshots else None
    busy = snapshots.busy_query if snapshots else None
    return loader_settings(_with_dirs(specs, paths), env, window, busy)


def _clickhouse_plan(args: argparse.Namespace):
    from leasehold import clickhouse

    specs = _load_all(args.paths)
    if specs is None:
        return None
    return clickhouse.plan(_with_dirs(specs, args.paths), args.env)


def _cmd_clickhouse_plan(args: argparse.Namespace) -> int:
    p = _clickhouse_plan(args)
    if p is None:
        return 1
    print(f"# environment: {p.env}")
    for db in p.databases:
        print(f"\n# database {db.name} ({db.service})")
        for s in db.sinks:
            print(f"{s.table}  ← {s.topic}  group {s.group}  as {s.principal}")
            if args.sql:
                print(f"\n{s.create_table_sql()};\n\n{s.create_mv_sql('…')};\n")
    return 0


def _cmd_clickhouse_apply(args: argparse.Namespace) -> int:
    specs = _load_all(args.paths)
    if specs is None:
        return 1
    ch_password = os.environ.get(args.password_env)
    if ch_password is None:
        print(f"set the ClickHouse password in ${args.password_env}", file=sys.stderr)
        return 1
    return _run_step(
        steps.clickhouse, _with_dirs(specs, args.paths), args.env, url=args.url,
        user=args.user, password=ch_password, kafka_bootstrap=args.kafka_bootstrap,
        nomad_url=args.nomad_url, nomad_token=os.environ.get(args.nomad_token_env),
        accept_tables=set(args.accept_table or []), yes=args.yes, prune=args.prune,
    )  # fmt: skip


def _run_step(step, *a, yes: bool, **kw) -> int:
    """Run one step on its own: print its changes and how it ended."""
    try:
        r = step(print, *a, yes=yes, **kw)
    except Exception as e:  # noqa: BLE001 - shown to the operator, exit 1
        print(_error(e), file=sys.stderr)
        return 1
    print(_ending(r, yes))
    if not yes and r.changes:
        print("\ndry run; pass --yes to apply")
    return 1 if r.skipped else 0


def _error(e: Exception) -> str:
    text = str(e)
    if type(e).__module__.startswith("leasehold"):
        return text
    return f"{type(e).__name__}: {text}"


def _ending(r: steps.Result, yes: bool) -> str:
    skipped = f" (skipped: {', '.join(r.skipped)})" if r.skipped else ""
    if not r.changes:
        return "no changes" + skipped
    if r.applied:
        return "applied" + skipped
    return f"{r.changes} change{'s' if r.changes != 1 else ''}" + skipped


def _cmd_apply(args: argparse.Namespace) -> int:
    from leasehold import environment
    from leasehold.storage import plan as storage_plan

    try:
        e = environment.load(args.environment)
    except environment.EnvironmentFileError as err:
        print(err, file=sys.stderr)
        return 1
    chosen = [s for s in steps.ORDER if s in (args.only or steps.ORDER) and s not in args.skip]
    # An environment without object storage leaves the storage step out, unless asked
    # for; a service that declares buckets then fails below.
    no_storage = e.storage is None and "storage" in chosen and not args.only
    if no_storage:
        chosen.remove("storage")
    problems = environment.missing_sections(e, chosen)
    if "nomad" in chosen and not args.sha:
        problems.append("step nomad needs --sha (or --skip nomad)")
    secrets, missing = environment.secrets(e, chosen)
    if missing:
        problems.append("set " + ", ".join(missing))
    if problems:
        for p in problems:
            print(p, file=sys.stderr)
        return 1
    if args.service and args.prune:
        print("--prune needs every service; leave out --service", file=sys.stderr)
        return 1
    specs = _load_all(args.paths)
    if specs is None:
        return 1
    if e.services is not None:
        unknown = sorted(set(e.services) - {s.name for s in specs})
        if unknown:
            print(f"{args.environment}: services not found: {', '.join(unknown)}", file=sys.stderr)
            return 1
        left_out = sorted(s.name for s in specs if s.name not in e.services)
        specs = [s for s in specs if s.name in e.services]
        if left_out:
            print(f"# not in this environment: {', '.join(left_out)}")
    # With --service the steps plan the named services only, and look up what those use of
    # other services (databases, topics, buckets) in ``known``.
    known, partial = specs, bool(args.service)
    if partial:
        unknown = sorted(set(args.service) - {s.name for s in specs})
        if unknown:
            print(f"--service: not in this environment: {', '.join(unknown)}", file=sys.stderr)
            return 1
        specs = [s for s in specs if s.name in args.service]
        print(f"# only: {', '.join(sorted(s.name for s in specs))}")
    if no_storage:
        p = storage_plan(specs, e.env, known)
        users = sorted({b.service for b in p.buckets} | {u.service for u in p.users})
        if users:
            print(f"step storage needs the 'storage' section ({', '.join(users)} use buckets)",
                  file=sys.stderr)  # fmt: skip
            return 1

    def dashboards():
        loaded = _load_with_dashboards(args.paths)
        names = {s.name for s in specs}
        return None if loaded is None else [(s, d) for s, d in loaded if s.name in names]

    kw = {"yes": args.yes, "prune": args.prune}
    calls = {
        "kafka": lambda: steps.kafka(
            print, specs, e.env, bootstrap=e.kafka.bootstrap, username=e.kafka.username,
            password=secrets["kafka"], **kw,
        ),
        "frontier": lambda: steps.frontier(
            print, specs, e.env, dsn=secrets["dsn"], yes=args.yes, partial=partial,
        ),
        "credentials": lambda: steps.credentials(
            print, specs, e.env, bootstrap=e.kafka.bootstrap, kafka_username=e.kafka.username,
            kafka_password=secrets["kafka"], nomad_url=e.nomad.url,
            nomad_token=secrets["nomad"], **kw,
        ),
        "storage": lambda: steps.storage(
            print, specs, e.env, endpoint=e.storage.endpoint, access_key=e.storage.access_key,
            secret_key=secrets["storage"], region=e.storage.region, nomad_url=e.nomad.url,
            nomad_token=secrets["nomad"], known=known, **kw,
        ),
        "clickhouse": lambda: steps.clickhouse(
            print, _with_dirs(specs, args.paths), e.env, url=e.clickhouse.url,
            user=e.clickhouse.user, password=secrets["clickhouse"],
            kafka_bootstrap=e.kafka.clients, nomad_url=e.nomad.url,
            nomad_token=secrets["nomad"], accept_tables=set(args.accept_table or []),
            assume_passwords=new_passwords, reads_from=e.reads_from,
            clickhouse_endpoint=e.storage.for_clickhouse if e.storage else None,
            busy_tables=tuple(e.snapshots.busy_tables), known=known, **kw,
        ),
        "grafana": lambda: steps.grafana(
            print, dashboards(), e.env, url=e.grafana.url,
            token=secrets.get("grafana_token"), user=e.grafana.user,
            password=secrets.get("grafana_password"), prometheus_uid=e.grafana.prometheus_uid,
            clickhouse_uid=e.grafana.clickhouse_uid, partial=partial, **kw,
        ),
        "nomad": lambda: steps.nomad(
            print, specs, e.env, url=e.nomad.url, token=secrets["nomad"], sha=args.sha,
            registry=e.jobs.registry, api_url=e.jobs.api_url,
            kafka_bootstrap=e.kafka.clients, node_pool=e.jobs.node_pool,
            host_network=e.jobs.host_network, node_classes=e.jobs.node_classes,
            clickhouse_url=e.jobs.clickhouse_url or (e.clickhouse.url if e.clickhouse else None),
            reads_from=e.reads_from, agent_volume=e.jobs.agent_volume,
            s3_endpoint=e.storage.clients if e.storage else None,
            s3_region=e.storage.region if e.storage else "",
            archive_image=e.jobs.archive_image, snapshot_image=e.jobs.snapshot_image,
            snapshot_settings=_loader_settings(specs, args.paths, e.env, e.snapshots),
            gpu_node_pool=e.jobs.gpu_node_pool,
            only=set(args.job) if args.job else None, known=known, **kw,
        ),
    }  # fmt: skip

    print(f"# environment {e.env} ({args.environment})" + ("" if args.yes else ", dry run"))
    new_passwords: set[str] = set()
    summary: list[tuple[str, str]] = []
    failed = incomplete = False
    for name in chosen:
        print(f"\n== {name}")
        if failed and args.yes:
            summary.append((name, "not run"))
            print("not run: an earlier step failed")
            continue
        try:
            r = calls[name]()
        except Exception as err:  # noqa: BLE001 - shown to the operator, exit 1
            failed = True
            print(f"failed: {_error(err)}")
            summary.append((name, "failed"))
            continue
        new_passwords |= r.new_passwords
        ending = _ending(r, args.yes)
        print(ending)
        summary.append((name, ending))
        # Skipped parts need a hand; later steps don't depend on them, so they still run.
        incomplete = incomplete or bool(r.skipped)

    print("\n== summary")
    width = max(len(n) for n, _ in summary)
    for name, ending in summary:
        print(f"{name:<{width}}  {ending}")
    if not args.yes and any(e not in ("no changes", "failed") for _, e in summary):
        print("\ndry run; pass --yes to apply")
    return 1 if failed or incomplete else 0


def _ct_log_arg(value: str):
    from leasehold.mocks import ctlog

    return ctlog.parse_log(value)


def _cmd_mock_ctlog(args: argparse.Namespace) -> int:
    from leasehold.mocks import ctlog

    return ctlog.main(args)


def _cmd_suffix_list(args: argparse.Namespace) -> int:
    from leasehold.keys import clickhouse_suffix_list

    text = clickhouse_suffix_list()
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(text)
    else:
        sys.stdout.write(text)
    return 0


def _cmd_schema(args: argparse.Namespace) -> int:
    schema = ServiceSpec.model_json_schema(by_alias=True)
    schema["$schema"] = "https://json-schema.org/draft/2020-12/schema"
    schema["title"] = "leasehold service.yml"
    print(json.dumps(schema, indent=2))
    return 0


# --- gpu ---------------------------------------------------------------------------------------


def _gpu_env(args: argparse.Namespace):
    """(environment, Nomad client, GPU node pool) or None after printing the problem."""
    from leasehold import environment
    from leasehold.nomad.apply import Nomad

    try:
        e = environment.load(args.environment)
    except environment.EnvironmentFileError as err:
        print(err, file=sys.stderr)
        return None
    if e.nomad is None or e.jobs is None or not e.jobs.gpu_node_pool:
        print(f"{args.environment}: needs nomad, and jobs.gpu_node_pool", file=sys.stderr)
        return None
    token = os.environ.get(e.nomad.token_env)
    if not token:
        print(f"set ${e.nomad.token_env} (Nomad ACL token)", file=sys.stderr)
        return None
    return e, Nomad(e.nomad.url, token=token), e.jobs.gpu_node_pool


def _cmd_gpu_hold(args: argparse.Namespace) -> int:
    import getpass
    import time

    from leasehold.nomad import gpu
    from leasehold.nomad.apply import NomadError
    from leasehold.types import parse_duration

    loaded = _gpu_env(args)
    if loaded is None:
        return 1
    e, client, pool = loaded
    image = e.jobs.hold_image or e.jobs.snapshot_image
    if not image:
        print(f"{args.environment}: set jobs.hold_image (or jobs.snapshot_image)", file=sys.stderr)
        return 1
    try:
        ttl = parse_duration(args.ttl)
        wait = parse_duration(args.wait)
        job = gpu.hold_job(
            e.env, owner=args.owner or getpass.getuser(), count=args.count, ttl=ttl,
            pool=pool, image=image, model=args.model, gpu_id=args.gpu_id,
            purpose=args.purpose or "",
        )  # fmt: skip
    except ValueError as err:
        print(err, file=sys.stderr)
        return 1
    job_id, ns = job["ID"], job["Namespace"]
    try:
        client.submit(job)
        print(f"hold {ns}/{job_id}: {args.count} GPU(s) until {job['Meta']['expires_at']}")
        deadline = time.monotonic() + wait.total_seconds()
        told = False
        while True:
            allocs = [a for a in client.job_allocations(job_id, ns)
                      if a.get("ClientStatus") in ("pending", "running")]  # fmt: skip
            if allocs:
                alloc = client.allocation(allocs[0]["ID"]) or {}
                node = client.node(alloc.get("NodeID", "")) or {}
                gpus = gpu.node_gpus(node)
                ids = gpu.alloc_gpu_ids(alloc)
                print(f"held on {node.get('Name', '?')}:")
                for i in ids:
                    print(f"  {gpus.get(i, i)}")
                print(f"CUDA_VISIBLE_DEVICES={','.join(ids)}")
                print(f"release: leasehold gpu release {job_id} -e {args.environment}")
                return 0
            if time.monotonic() > deadline:
                break
            if not told:
                print("waiting for free GPUs; in use now:")
                for line in gpu.format_allocations(gpu.gpu_allocations(client, pool)):
                    print(f"  {line}")
                told = True
            time.sleep(2)
        print(f"no GPU free within {args.wait}; hold withdrawn", file=sys.stderr)
        client.purge(job_id, ns)
        return 1
    except NomadError as err:
        print(err, file=sys.stderr)
        return 1
    finally:
        client.close()


def _cmd_gpu_ls(args: argparse.Namespace) -> int:
    from leasehold.nomad import gpu
    from leasehold.nomad.apply import NomadError

    loaded = _gpu_env(args)
    if loaded is None:
        return 1
    _, client, pool = loaded
    try:
        rows = gpu.gpu_allocations(client, pool)
        for line in gpu.format_allocations(rows):
            print(line)
        if not rows:
            print(f"nothing runs in node pool {pool}")
        return 0
    except NomadError as err:
        print(err, file=sys.stderr)
        return 1
    finally:
        client.close()


def _cmd_gpu_release(args: argparse.Namespace) -> int:
    from leasehold import naming as nm
    from leasehold.nomad import gpu
    from leasehold.nomad.apply import NomadError

    loaded = _gpu_env(args)
    if loaded is None:
        return 1
    e, client, _ = loaded
    ns = nm.nomad_namespace(e.env)
    try:
        if not gpu.is_hold(client.job(args.hold_id, ns)):
            print(f"{ns}/{args.hold_id}: not a GPU hold", file=sys.stderr)
            return 1
        client.purge(args.hold_id, ns)
        print(f"released {ns}/{args.hold_id}")
        return 0
    except NomadError as err:
        print(err, file=sys.stderr)
        return 1
    finally:
        client.close()


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="leasehold", description="leasehold platform tooling")
    p.add_argument("--version", action="version", version=f"leasehold {__version__}")
    sub = p.add_subparsers(dest="command", required=True)

    v = sub.add_parser("validate", help="validate service.yml files and how they fit together")
    v.add_argument("paths", nargs="+", help="service.yml files or directories to search")
    v.add_argument(
        "--partial",
        action="store_true",
        help="accept references to services that aren't among the given files",
    )
    v.set_defaults(func=_cmd_validate)

    n = sub.add_parser("names", help="show the resource names a service gets in an environment")
    n.add_argument("path", help="a service.yml file")
    n.add_argument("--env", default=naming.PROD, help="environment (default: prod)")
    n.set_defaults(func=_cmd_names)

    s = sub.add_parser("schema", help="print the JSON Schema of service.yml (for editors)")
    s.set_defaults(func=_cmd_schema)

    k = sub.add_parser("kafka", help="Kafka topics and ACLs derived from service.yml")
    ksub = k.add_subparsers(dest="kafka_command", required=True)

    kp = ksub.add_parser("plan", help="show the topics, principals and ACLs for an environment")
    kp.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
    kp.add_argument("--env", default=naming.PROD)
    kp.set_defaults(func=_cmd_kafka_plan)

    ka = ksub.add_parser("apply", help="compare with a cluster and apply (dry run by default)")
    ka.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
    ka.add_argument("--env", default=naming.PROD)
    ka.add_argument("--bootstrap", required=True, help="e.g. localhost:19092")
    ka.add_argument("--username", default="admin")
    ka.add_argument(
        "--password-env",
        default="LEASEHOLD_KAFKA_PASSWORD",
        help="environment variable holding the admin password",
    )
    ka.add_argument("--yes", action="store_true", help="apply the changes")
    ka.add_argument(
        "--prune",
        action="store_true",
        help="also delete ACLs of managed principals not in the plan",
    )
    ka.add_argument(
        "--allow-cleanup-change",
        action="store_true",
        help="also change cleanup.policy on existing topics (compaction drops events)",
    )
    ka.set_defaults(func=_cmd_kafka_apply)

    f = sub.add_parser("frontier", help="the frontier schema and task types in Postgres")
    fsub = f.add_subparsers(dest="frontier_command", required=True)
    dsn_help = "environment variable holding the Postgres connection string"

    fm = fsub.add_parser("migrate", help="create or upgrade the schema (dry run by default)")
    fm.add_argument("--env", default=naming.PROD)
    fm.add_argument("--dsn-env", default="LEASEHOLD_DSN", help=dsn_help)
    fm.add_argument("--yes", action="store_true", help="apply the migrations")
    fm.set_defaults(func=_cmd_frontier_migrate)

    fa = fsub.add_parser("apply", help="sync task types from service.yml (dry run by default)")
    fa.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
    fa.add_argument("--env", default=naming.PROD)
    fa.add_argument("--dsn-env", default="LEASEHOLD_DSN", help=dsn_help)
    fa.add_argument("--yes", action="store_true", help="apply the changes")
    fa.set_defaults(func=_cmd_frontier_apply)

    eg = sub.add_parser(
        "egress", help="egress addresses, providers and budgets in Postgres (all environments)"
    )
    egsub = eg.add_subparsers(dest="egress_command", required=True)

    em = egsub.add_parser("migrate", help="create or upgrade the schema (dry run by default)")
    em.add_argument("--schema", default="egress")
    em.add_argument("--dsn-env", default="LEASEHOLD_DSN", help=dsn_help)
    em.add_argument(
        "--writer",
        action="append",
        default=[],
        metavar="ROLE",
        help="another environment's Postgres role: may read the schema and write the "
        "dispatch tables (target leases, cooldowns, pair usage); repeatable",
    )
    em.add_argument(
        "--reader",
        action="append",
        default=[],
        metavar="ROLE",
        help="a read-only role (dashboards): may read the schema except the proxy "
        "credential columns; repeatable",
    )
    em.add_argument("--yes", action="store_true", help="apply the migrations")
    em.set_defaults(func=_cmd_egress_migrate)

    ea = egsub.add_parser(
        "apply",
        help="write registry.yml, providers.yml and budgets.yml into Postgres (dry run by default)",
    )
    ea.add_argument("directory", help="directory with the three files")
    ea.add_argument("--schema", default="egress")
    ea.add_argument("--dsn-env", default="LEASEHOLD_DSN", help=dsn_help)
    ea.add_argument("--yes", action="store_true", help="apply the changes")
    ea.set_defaults(func=_cmd_egress_apply)

    ag = sub.add_parser("agent", help="the egress agent of a machine (one per environment)")
    agsub = ag.add_subparsers(dest="agent_command", required=True)
    ags = agsub.add_parser(
        "serve",
        help="serve on LEASEHOLD_AGENT_SOCKET (settings from the environment, see "
        "leasehold.agent.server)",
    )
    ags.set_defaults(func=_cmd_agent_serve)

    ex = sub.add_parser("exit", help="the CONNECT exit of a VPS for routed target leases")
    exsub = ex.add_subparsers(dest="exit_command", required=True)
    exs = exsub.add_parser(
        "serve",
        help="serve on LEASEHOLD_EXIT_LISTEN (settings from the environment, see "
        "leasehold.exit.server)",
    )
    exs.set_defaults(func=_cmd_exit_serve)
    exk = exsub.add_parser(
        "key",
        help="print the keys of one exit, derived from the master keys in LEASEHOLD_EXIT_KEYS "
        "(same order: current first)",
    )
    exk.add_argument("--egress", required=True, help="the exit's registry address")
    exk.set_defaults(func=_cmd_exit_key)

    gw = sub.add_parser(
        "gateway", help="the local CONNECT proxy between a sandboxed browser and the exits"
    )
    gwsub = gw.add_subparsers(dest="gateway_command", required=True)
    gws = gwsub.add_parser(
        "serve",
        help="serve on LEASEHOLD_GATEWAY_LISTEN with the control socket on "
        "LEASEHOLD_GATEWAY_CONTROL (settings from the environment, see leasehold.gateway.server)",
    )
    gws.set_defaults(func=_cmd_gateway_serve)

    gr = sub.add_parser("grafana", help="dashboards derived from service.yml")
    grsub = gr.add_subparsers(dest="grafana_command", required=True)

    def grafana_common(x: argparse.ArgumentParser) -> None:
        x.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
        x.add_argument("--env", default=naming.PROD)
        x.add_argument("--prometheus-uid", default="prometheus", help="data source UID")
        x.add_argument("--clickhouse-uid", default="clickhouse", help="data source UID")

    gp = grsub.add_parser("plan", help="show the folders and dashboards for an environment")
    grafana_common(gp)
    gp.add_argument("--out", help="also write each dashboard's JSON to this directory")
    gp.set_defaults(func=_cmd_grafana_plan)

    ga = grsub.add_parser("apply", help="compare with Grafana and apply (dry run by default)")
    grafana_common(ga)
    ga.add_argument("--url", required=True, help="e.g. http://localhost:13000")
    ga.add_argument(
        "--token-env",
        default="LEASEHOLD_GRAFANA_TOKEN",
        help="environment variable holding a service-account token",
    )
    ga.add_argument("--user", help="basic auth instead of a token")
    ga.add_argument("--password-env", default="LEASEHOLD_GRAFANA_PASSWORD")
    ga.add_argument("--yes", action="store_true", help="apply the changes")
    ga.add_argument("--prune", action="store_true", help="also delete stale leasehold dashboards")
    ga.add_argument(
        "--only",
        action="append",
        metavar="UID",
        help="apply only this dashboard (and its folder); repeatable; no stale report",
    )
    ga.set_defaults(func=_cmd_grafana_apply)

    nm = sub.add_parser("nomad", help="Nomad jobs derived from service.yml")
    nmsub = nm.add_subparsers(dest="nomad_command", required=True)

    def nomad_common(x: argparse.ArgumentParser) -> None:
        x.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
        x.add_argument("--env", default=naming.PROD)
        x.add_argument("--sha", required=True, help="git SHA the component images are tagged with")
        x.add_argument("--registry", default="ghcr.io/open-data-collection")
        x.add_argument("--api-url", required=True, help="control API, e.g. http://...:8400")
        x.add_argument("--kafka-bootstrap", help="needed when a component uses Kafka")
        x.add_argument("--node-pool", help="Nomad node pool for these jobs (default pool)")
        x.add_argument("--host-network", help="Nomad host network for the http port")
        x.add_argument("--clickhouse-url", help="ClickHouse HTTP interface, for planners")
        x.add_argument("--snapshot-image", help="image of the snapshot loaders (with its tag)")
        x.add_argument("--gpu-node-pool", help="Nomad node pool of the GPU machines; without "
                       "it, components with `gpu` are left out")  # fmt: skip

    nmp = nmsub.add_parser("plan", help="show the jobs for an environment")
    nomad_common(nmp)
    nmp.add_argument("--out", help="also write each job's JSON to this directory")
    nmp.set_defaults(func=_cmd_nomad_plan)

    nma = nmsub.add_parser("apply", help="compare with Nomad and apply (dry run by default)")
    nomad_common(nma)
    nma.add_argument("--url", required=True, help="e.g. http://<nomad>:4646")
    nma.add_argument(
        "--token-env", default="NOMAD_TOKEN", help="environment variable holding the ACL token"
    )
    nma.add_argument("--yes", action="store_true", help="apply the changes")
    nma.add_argument("--prune", action="store_true", help="also stop stale jobs of these services")
    nma.add_argument(
        "--only", action="append", metavar="JOB", help="apply only this job; repeatable"
    )
    nma.set_defaults(func=_cmd_nomad_apply)

    gp = sub.add_parser("gpu", help="GPU holds: reserve GPUs for work outside Nomad")
    gpsub = gp.add_subparsers(dest="gpu_command", required=True)

    def gpu_env(x: argparse.ArgumentParser) -> None:
        x.add_argument("--environment", "-e", required=True, metavar="FILE",
                       help="environment file (nomad, jobs.gpu_node_pool)")  # fmt: skip

    gph = gpsub.add_parser("hold", help="hold GPUs until released or the TTL ends")
    gph.add_argument("count", type=int, nargs="?", default=1, help="number of GPUs (default 1)")
    gpu_env(gph)
    gph.add_argument("--ttl", default="8h", help="how long (default 8h, at most 7d)")
    gph.add_argument("--model", help="only GPUs of this model, e.g. 'NVIDIA GeForce RTX 3060'")
    gph.add_argument("--gpu-id", help="this GPU (UUID)")
    gph.add_argument("--owner", help="who holds it (default: the login name)")
    gph.add_argument("--purpose", help="what it's for, shown by `gpu ls`")
    gph.add_argument("--wait", default="10m", help="how long to wait for free GPUs (default 10m)")
    gph.set_defaults(func=_cmd_gpu_hold)

    gpl = gpsub.add_parser("ls", help="what runs on the GPU nodes, with class, owner and GPUs")
    gpu_env(gpl)
    gpl.set_defaults(func=_cmd_gpu_ls)

    gpr = gpsub.add_parser("release", help="end a hold now")
    gpr.add_argument("hold_id", help="the hold's job ID (gpu-hold-...)")
    gpu_env(gpr)
    gpr.set_defaults(func=_cmd_gpu_release)

    cr = sub.add_parser("credentials", help="per-component credentials (Kafka SCRAM users)")
    crsub = cr.add_subparsers(dest="credentials_command", required=True)
    cra = crsub.add_parser(
        "apply", help="create missing credentials in Kafka and Nomad Variables (dry run by default)"
    )
    cra.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
    cra.add_argument("--env", default=naming.PROD)
    cra.add_argument("--bootstrap", required=True, help="Kafka, e.g. localhost:19092")
    cra.add_argument("--kafka-username", default="admin")
    cra.add_argument("--kafka-password-env", default="LEASEHOLD_KAFKA_PASSWORD")
    cra.add_argument("--url", required=True, help="Nomad, e.g. http://<nomad>:4646")
    cra.add_argument("--token-env", default="NOMAD_TOKEN")
    cra.add_argument("--rotate", action="store_true", help="new passwords for all credentials")
    cra.add_argument("--yes", action="store_true", help="apply the changes")
    cra.add_argument(
        "--prune", action="store_true", help="also delete stale users and their variable keys"
    )
    cra.set_defaults(func=_cmd_credentials_apply)

    so = sub.add_parser("storage", help="buckets and storage users derived from service.yml")
    sosub = so.add_subparsers(dest="storage_command", required=True)
    sop = sosub.add_parser("plan", help="show the buckets, users and grants for an environment")
    sop.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
    sop.add_argument("--env", default=naming.PROD)
    sop.set_defaults(func=_cmd_storage_plan)
    soa = sosub.add_parser("apply", help="compare with MinIO and apply (dry run by default)")
    soa.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
    soa.add_argument("--env", default=naming.PROD)
    soa.add_argument("--endpoint", required=True, help="MinIO, e.g. http://localhost:19000")
    soa.add_argument("--access-key", default="admin")
    soa.add_argument("--secret-key-env", default="LEASEHOLD_S3_SECRET_KEY")
    soa.add_argument("--region", default="")
    soa.add_argument("--url", required=True, help="Nomad, e.g. http://<nomad>:4646")
    soa.add_argument("--token-env", default="NOMAD_TOKEN")
    soa.add_argument("--rotate", action="store_true", help="new secrets for all storage users")
    soa.add_argument("--yes", action="store_true", help="apply the changes")
    soa.add_argument(
        "--prune",
        action="store_true",
        help="also delete stale users and policies and their variable keys (never buckets)",
    )
    soa.set_defaults(func=_cmd_storage_apply)

    ar = sub.add_parser("archive", help="archive sinks: a topic to Parquet files in a bucket")
    arsub = ar.add_subparsers(dest="archive_command", required=True)
    arr = arsub.add_parser(
        "run", help="run an archive sink (settings from LEASEHOLD_ARCHIVE, set by its job)"
    )
    arr.set_defaults(func=_cmd_archive_run)

    sn = sub.add_parser(
        "snapshot", help="snapshot datasets: files in a bucket loaded by ClickHouse"
    )
    snsub = sn.add_subparsers(dest="snapshot_command", required=True)
    snl = snsub.add_parser(
        "load", help="one loader run (settings from LEASEHOLD_SNAPSHOT, set by its job)"
    )
    snl.add_argument("--now", action="store_true", help="ignore the load window and busy check")
    snl.add_argument("--snapshot", help="load this snapshot (again), not the newest pending one")
    snl.set_defaults(func=_cmd_snapshot_load)

    def snapshot_common(x: argparse.ArgumentParser) -> None:
        x.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
        x.add_argument("-e", "--environment", required=True, help="environment file")
        x.add_argument("--service", required=True)
        x.add_argument("--dataset", required=True)

    sns = snsub.add_parser("status", help="current snapshot, kept snapshots, recent loads")
    snapshot_common(sns)
    sns.set_defaults(func=_cmd_snapshot_status)
    snr = snsub.add_parser("rollback", help="make an earlier, still kept snapshot current again")
    snapshot_common(snr)
    snr.add_argument("--to", required=True, help="snapshot id")
    snr.set_defaults(func=_cmd_snapshot_rollback)
    snl = snsub.add_parser(
        "release", help="after a rollback: let the loader load new snapshots again"
    )
    snapshot_common(snl)
    snl.set_defaults(func=_cmd_snapshot_release)
    snt = snsub.add_parser(
        "retry", help="let the loader try a snapshot again that failed max_attempts times"
    )
    snapshot_common(snt)
    snt.add_argument("--snapshot", required=True, help="snapshot id")
    snt.set_defaults(func=_cmd_snapshot_retry)

    ch = sub.add_parser("clickhouse", help="ClickHouse sinks derived from service.yml")
    chsub = ch.add_subparsers(dest="clickhouse_command", required=True)
    chp = chsub.add_parser("plan", help="show the databases and sinks for an environment")
    chp.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
    chp.add_argument("--env", default=naming.PROD)
    chp.add_argument("--sql", action="store_true", help="also print each table and view")
    chp.set_defaults(func=_cmd_clickhouse_plan)
    cha = chsub.add_parser("apply", help="compare with ClickHouse and apply (dry run by default)")
    cha.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
    cha.add_argument("--env", default=naming.PROD)
    cha.add_argument("--url", required=True, help="ClickHouse HTTP, e.g. http://<clickhouse>:8123")
    cha.add_argument("--user", default="default")
    cha.add_argument("--password-env", default="LEASEHOLD_CLICKHOUSE_PASSWORD")
    cha.add_argument(
        "--kafka-bootstrap", required=True, help="Kafka as ClickHouse reaches it, e.g. kafka:9092"
    )
    cha.add_argument("--nomad-url", required=True, help="where the sink passwords are stored")
    cha.add_argument("--nomad-token-env", default="NOMAD_TOKEN")
    cha.add_argument(
        "--accept-table",
        action="append",
        metavar="DB.TABLE",
        help="the table was altered by hand to match its schema file; record that",
    )
    cha.add_argument("--yes", action="store_true", help="apply the changes")
    cha.add_argument(
        "--prune", action="store_true", help="drop Kafka tables and views of removed sinks"
    )
    cha.set_defaults(func=_cmd_clickhouse_apply)

    ap = sub.add_parser(
        "apply",
        help="run every apply step for an environment, in order (dry run by default)",
        description="Steps, in order: " + ", ".join(steps.ORDER) + ". Addresses come from "
        "the environment file, secrets from the environment variables it names. With "
        "--yes, a failed step stops the steps after it.",
    )
    ap.add_argument("paths", nargs="+", help="service.yml files or directories (all services)")
    ap.add_argument("--environment", "-e", required=True, metavar="FILE",
                    help="environment file (see leasehold.environment)")  # fmt: skip
    ap.add_argument("--sha", help="git SHA the component images are tagged with (nomad step)")
    ap.add_argument("--only", action="append", choices=steps.ORDER, metavar="STEP",
                    help="run only this step; repeatable")  # fmt: skip
    ap.add_argument("--skip", action="append", default=[], choices=steps.ORDER, metavar="STEP",
                    help="leave out this step; repeatable")  # fmt: skip
    ap.add_argument("--service", action="append", metavar="SERVICE",
                    help="apply only this service; repeatable. PATHS still names every "
                         "service, to look up what it reads from others. Leaves alone what "
                         "belongs to all services (frontier migrations, the cockpit and "
                         "platform alerts). Not with --prune")  # fmt: skip
    ap.add_argument("--job", action="append", metavar="JOB",
                    help="nomad step: apply only this job; repeatable")  # fmt: skip
    ap.add_argument("--accept-table", action="append", metavar="DATABASE.TABLE",
                    help="clickhouse: record a table changed by hand; repeatable")  # fmt: skip
    ap.add_argument("--yes", action="store_true", help="apply the changes")
    ap.add_argument(
        "--prune",
        action="store_true",
        help="also remove what these services no longer declare (every step)",
    )
    ap.set_defaults(func=_cmd_apply)

    mk = sub.add_parser("mock", help="fake outside services for tests and the dev stack")
    mksub = mk.add_subparsers(dest="mock_command", required=True)
    mct = mksub.add_parser("ctlog", help="a Certificate Transparency log server (RFC 6962)")
    mct.add_argument("--host", default="127.0.0.1")
    mct.add_argument("--port", type=int, default=8500)
    mct.add_argument(
        "--log",
        action="append",
        type=_ct_log_arg,
        metavar="NAME:OPERATOR:SIZE[:GROWTH]",
        help="a log to serve; repeatable (default: three logs of two operators)",
    )
    mct.add_argument("--rps", type=float, default=5.0,
                     help="requests per second per client and operator; 0 = no limit")  # fmt: skip
    mct.add_argument("--max-entries", type=int, default=1000, help="entries per get-entries")
    mct.set_defaults(func=_cmd_mock_ctlog)

    sl = sub.add_parser(
        "suffix-list",
        help="write the public suffix list normalize_domain uses, in ClickHouse's format",
    )
    sl.add_argument("out", nargs="?", help="file to write (default: stdout)")
    sl.set_defaults(func=_cmd_suffix_list)

    from leasehold.proxy_cli import add_parser as add_proxy_parser

    add_proxy_parser(sub)

    a = sub.add_parser("api", help="the control API")
    asub = a.add_subparsers(dest="api_command", required=True)
    aserve = asub.add_parser("serve", help="run the control API (settings from LEASEHOLD_*)")
    aserve.add_argument("--host", default="127.0.0.1")
    aserve.add_argument("--port", type=int, default=8400)
    aserve.set_defaults(func=_cmd_api_serve)
    atok = asub.add_parser("token", help="create a static token; prints its tokens-file entry")
    atok.add_argument("--admin", metavar="NAME")
    atok.add_argument("--component", metavar="SERVICE.COMPONENT")
    atok.set_defaults(func=_cmd_api_token)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
