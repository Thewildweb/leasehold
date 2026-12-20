"""The apply steps: compare one part of the platform with ``service.yml`` and apply.

Each step prints what it finds through ``out`` and returns a ``Result``. The
``<part> apply`` commands run one step; ``leasehold apply`` runs them all, in
``ORDER``.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path

from leasehold.spec import ServiceSpec

Out = Callable[[str], None]

ORDER = ("kafka", "frontier", "credentials", "storage", "clickhouse", "grafana", "nomad")


@dataclass
class Result:
    changes: int = 0
    applied: bool = False
    # Parts left as they are on purpose (see the warnings); the step still succeeded.
    skipped: list[str] = field(default_factory=list)
    # credentials: principals that get a new password when applied. In a dry run, the
    # clickhouse step treats these as present.
    new_passwords: set[str] = field(default_factory=set)


def _stale(out: Out, what: str, prune: bool, kept: str) -> None:
    out(f"stale    {what}" + ("" if prune else f"  (kept; --prune {kept})"))


def kafka(
    out: Out,
    specs: list[ServiceSpec],
    env: str,
    *,
    bootstrap: str,
    username: str,
    password: str,
    yes: bool,
    prune: bool,
    allow_cleanup_change: bool = False,
) -> Result:
    from leasehold import kafka as lh_kafka
    from leasehold.kafka import apply as ka

    p = lh_kafka.plan(specs, env)
    admin = ka.admin_client(bootstrap, username, password)
    d = ka.diff(admin, p, [s.name for s in specs], allow_cleanup_change=allow_cleanup_change)
    for w in d.warnings:
        out(f"warning  {w}")
    for c in d.changes:
        out(str(c))
    r = Result(changes=len(d.changes))
    if yes and not d.empty:
        ka.apply(admin, d, prune=prune)
        r.applied = True
    return r


def frontier(
    out: Out,
    specs: list[ServiceSpec],
    env: str,
    *,
    dsn: str,
    yes: bool,
    partial: bool = False,
) -> Result:
    """Schema migrations, then the task types. ``partial``: ``specs`` aren't all services;
    other services' task types are left alone and the schema isn't migrated."""
    import psycopg

    from leasehold.frontier import schema

    with psycopg.connect(dsn, autocommit=True) as conn:
        version = schema.current_version(conn, env)
        pending = [v for v, _ in schema.MIGRATIONS if v > version]
        if pending and partial:
            raise ValueError(
                f"{schema.schema_name(env)} needs migrating (version {version} → "
                f"{pending[-1]}); apply the frontier step for all services first"
            )
        r = Result(changes=len(pending))
        if pending:
            out(f"migrate  {schema.schema_name(env)}: version {version} → {pending[-1]}")
            if not yes:
                out("task types are compared once the schema is migrated")
                return r
            schema.migrate(conn, env)
            r.applied = True
        d = schema.diff_task_types(conn, env, specs, partial=partial)
        for w in d.warnings:
            out(f"warning  {w}")
        for c in d.changes:
            out(str(c))
        r.changes += len(d.changes)
        if yes and not d.empty:
            schema.apply_task_types(conn, env, d)
            r.applied = True
    return r


def credentials(
    out: Out,
    specs: list[ServiceSpec],
    env: str,
    *,
    bootstrap: str,
    kafka_username: str,
    kafka_password: str,
    nomad_url: str,
    nomad_token: str | None,
    rotate: bool = False,
    yes: bool,
    prune: bool,
) -> Result:
    from leasehold import credentials as lh_credentials
    from leasehold.kafka.apply import admin_client
    from leasehold.nomad.apply import Nomad

    creds = lh_credentials.plan(specs, env)
    admin = admin_client(bootstrap, kafka_username, kafka_password)
    nomad = Nomad(nomad_url, token=nomad_token)
    try:
        d = lh_credentials.diff(
            admin, nomad, creds, env, sorted(s.name for s in specs), rotate=rotate
        )
        for u in d.stale_users:
            _stale(out, f"kafka user {u}", prune, "deletes")
        for ns, path in d.stale_variables:
            _stale(out, f"{ns}/{path}", prune, "clears")
        for c in d.changes:
            out(str(c))
        stale = bool(d.stale_users or d.stale_variables)
        r = Result(
            changes=len(d.changes) + (int(stale) if prune else 0),
            new_passwords={c.credential.principal for c in d.changes},
        )
        if d.empty:
            out(f"{len(creds)} credentials in place")
        if yes and (not d.empty or (prune and stale)):
            lh_credentials.apply(admin, nomad, d, prune=prune)
            r.applied = True
    finally:
        nomad.close()
    return r


def storage(
    out: Out,
    specs: list[ServiceSpec],
    env: str,
    *,
    endpoint: str,
    access_key: str,
    secret_key: str,
    region: str = "",
    nomad_url: str,
    nomad_token: str | None,
    rotate: bool = False,
    known: list[ServiceSpec] | None = None,
    yes: bool,
    prune: bool,
) -> Result:
    """Buckets (lifecycle, versioning), a user and policy per component, its keys in Nomad.
    ``known``: every service, when ``specs`` are only some of them."""
    from leasehold import storage as lh_storage
    from leasehold.nomad.apply import Nomad
    from leasehold.storage import apply as sa

    p = lh_storage.plan(specs, env, known)
    st = sa.Storage.connect(endpoint, access_key, secret_key, region)
    nomad = Nomad(nomad_url, token=nomad_token)
    try:
        d = sa.diff(st, nomad, p, sorted(s.name for s in specs), rotate=rotate)
        for b in d.stale_buckets:
            out(f"stale    {b}  (kept; buckets are never deleted by apply)")
        for u in d.stale_users:
            _stale(out, f"storage user {u}", prune, "deletes")
        for name in d.stale_policies:
            _stale(out, f"storage policy {name}", prune, "deletes")
        for ns, path in d.stale_variables:
            _stale(out, f"{ns}/{path} (storage keys)", prune, "clears")
        for c in d.buckets:
            out(str(c))
        for c in d.users:
            out(str(c))
        r = Result(changes=d.changes + (d.prunable if prune else 0))
        if not d.changes:
            out(f"{len(p.buckets)} buckets and {len(p.users)} users in place")
        if yes and r.changes:
            sa.apply(st, nomad, d, prune=prune)
            r.applied = True
    finally:
        nomad.close()
    return r


def clickhouse(
    out: Out,
    services: list[tuple[ServiceSpec, Path]],
    env: str,
    *,
    url: str,
    user: str,
    password: str,
    kafka_bootstrap: str,
    nomad_url: str,
    nomad_token: str | None,
    accept_tables: set[str] = frozenset(),  # type: ignore[assignment]
    assume_passwords: set[str] = frozenset(),  # type: ignore[assignment]
    reads_from: dict[str, str] | None = None,
    clickhouse_endpoint: str | None = None,
    busy_tables: tuple[str, ...] = (),
    known: list[ServiceSpec] | None = None,
    yes: bool,
    prune: bool,
) -> Result:
    """``services``: each spec with the directory of its ``service.yml``.

    ``clickhouse_endpoint``: object storage as ClickHouse reaches it (snapshot datasets'
    named collections). ``busy_tables``: what the environment's busy query reads,
    granted to snapshot loaders. ``known``: every service, when ``services`` are only some.

    ``assume_passwords``: sink principals the credentials step will give a password;
    only used in a dry run, so the plan shows what the real run will do.
    """
    from leasehold import clickhouse as lh_clickhouse
    from leasehold.clickhouse import users as lh_users
    from leasehold.clickhouse.apply import ClickHouse, apply, apply_derived, diff
    from leasehold.nomad.apply import Nomad
    from leasehold.snapshots import apply as lh_snapshots_apply
    from leasehold.snapshots import plan as lh_snapshots_plan

    p = lh_clickhouse.plan(services, env)
    ch = ClickHouse(url, user, password)
    nomad = Nomad(nomad_url, token=nomad_token)
    try:
        versions, passwords = {}, {}
        for s in p.sinks():
            if s.principal in versions:
                continue
            var = nomad.var_get(s.credential_path, s.namespace)
            pw = ((var or {}).get("Items") or {}).get("password")
            if pw:
                versions[s.principal] = str(var["ModifyIndex"])
                passwords[s.principal] = pw
        if not yes:
            for principal in assume_passwords:
                versions[principal] = "(new password)"
        d = diff(ch, p, kafka_bootstrap, versions, accept_tables)
        for w in d.warnings:
            out(f"warning  {w}")
        for name, engine in d.stale:
            if engine in ("MaterializedView", "Kafka"):
                _stale(out, f"{name} [{engine}]", prune, "drops")
            else:
                out(f"stale    {name} [{engine}]  (data table: kept, drop by hand)")
        for db in d.new_databases:
            out(f"create   database {db.name}")
        for db in d.errors_tables:
            out(f"create   table {db.name}.sink_errors")
        for c in d.changes:
            out(f"sink     {c}")
        for c in d.derived:
            out(f"derived  {c}")
        prunable = [n for n, e in d.stale if e in ("MaterializedView", "Kafka")]

        planner_users = lh_users.plan([s for s, _ in services], env, reads_from, known)
        ud = lh_users.diff(ch, nomad, planner_users, env, sorted(s.name for s, _ in services))
        if ud.profile_missing:
            out(f"create   settings profile {lh_users.PROFILE}")
        for c in ud.changes:
            out(str(c))
        for name in ud.stale:
            _stale(out, f"clickhouse user {name}", prune, "drops")

        snapshot_plans = lh_snapshots_plan.plan(services, env)
        sd, loader_profile_missing = lh_snapshots_apply.diff(
            ch, nomad, snapshot_plans, env=env, services=sorted(s.name for s, _ in services),
            clickhouse_endpoint=clickhouse_endpoint, busy_tables=tuple(busy_tables),
            accept_tables=accept_tables,
        )  # fmt: skip
        for w in sd.warnings:
            out(f"warning  {w}")
        if loader_profile_missing and snapshot_plans:
            out(f"create   settings profile {lh_snapshots_plan.LOADER_PROFILE}")
        for c in sd.changes:
            for line in c.lines():
                out(line)
        for name in sd.stale_users:
            _stale(out, f"clickhouse user {name}", prune, "drops")
        snapshot_changes = (
            sd.count
            + int(loader_profile_missing and bool(snapshot_plans))
            + (len(sd.stale_users) if prune else 0)
        )

        r = Result(
            changes=len(d.new_databases)
            + len(d.errors_tables)
            + len(d.changes)
            + len(d.derived)
            + (len(prunable) if prune else 0)
            + int(ud.profile_missing)
            + len(ud.changes)
            + (len(ud.stale) if prune else 0)
            + snapshot_changes,  # fmt: skip
            skipped=list(d.skipped) + list(sd.skipped),
        )
        if yes and r.changes:
            apply(ch, d, kafka_bootstrap, passwords, prune=prune)
            # After the sinks: the planners' own databases exist by now.
            lh_users.apply(ch, nomad, ud, prune=prune)
            lh_snapshots_apply.apply(
                ch, nomad, sd, loader_profile_missing and bool(snapshot_plans),
                clickhouse_endpoint=clickhouse_endpoint, prune=prune,
            )  # fmt: skip
            apply_derived(ch, d)
            r.applied = True
    finally:
        ch.close()
        nomad.close()
    return r


def grafana(
    out: Out,
    services: list,
    env: str,
    *,
    url: str,
    token: str | None,
    user: str | None,
    password: str | None,
    prometheus_uid: str,
    clickhouse_uid: str,
    only: set[str] | None = None,
    partial: bool = False,
    yes: bool,
    prune: bool,
) -> Result:
    """``services``: each spec with its dashboard files. ``only``: dashboard UIDs. ``partial``:
    ``services`` aren't all services; what belongs to the whole environment is left alone."""
    from leasehold import grafana as lh_grafana
    from leasehold.grafana import apply as ga

    ds = lh_grafana.Datasources(prometheus=prometheus_uid, clickhouse=clickhouse_uid)
    p = lh_grafana.plan(services, env, ds)
    if partial:
        p = ga.without_shared(p)
    if only:
        unknown = sorted(only - {d.uid for d in p.dashboards})
        if unknown:
            raise ValueError(f"not in the plan: {', '.join(unknown)}")
        p = ga.only(p, only)
    g = ga.Grafana(url, token=token, user=user, password=password)
    d = ga.diff(g, p)
    for w in d.warnings:
        out(f"warning  {w}")
    for c in [] if only or partial else d.stale:
        _stale(out, str(c), prune, "deletes")
    for c in d.changes:
        out(str(c))
    r = Result(changes=len(d.changes) + (len(d.stale) if prune and not (only or partial) else 0))
    if yes and r.changes:
        ga.apply(g, d, prune=prune and not (only or partial))
        r.applied = True
    return r


def nomad(
    out: Out,
    specs: list[ServiceSpec],
    env: str,
    *,
    url: str,
    token: str | None,
    sha: str,
    registry: str,
    api_url: str,
    kafka_bootstrap: str | None,
    node_pool: str | None = None,
    host_network: str | None = None,
    node_classes: dict[str, str] | None = None,
    clickhouse_url: str | None = None,
    reads_from: dict[str, str] | None = None,
    agent_volume: str | None = None,
    s3_endpoint: str | None = None,
    s3_region: str = "",
    archive_image: str | None = None,
    snapshot_image: str | None = None,
    snapshot_settings: dict[str, dict] | None = None,
    gpu_node_pool: str | None = None,
    only: set[str] | None = None,
    known: list[ServiceSpec] | None = None,
    yes: bool,
    prune: bool,
) -> Result:
    """``snapshot_settings``: loader job ID → its settings
    (``leasehold.snapshots.plan.loader_settings``). ``known``: every service, when ``specs``
    are only some of them."""
    from leasehold import naming
    from leasehold import nomad as lh_nomad
    from leasehold.nomad import apply as na

    platform = lh_nomad.Platform(
        registry=registry,
        api_url=api_url,
        kafka_bootstrap=kafka_bootstrap,
        node_pool=node_pool,
        host_network=host_network,
        node_classes=node_classes or {},
        clickhouse_url=clickhouse_url,
        reads_from=reads_from or {},
        agent_volume=agent_volume,
        s3_endpoint=s3_endpoint,
        s3_region=s3_region,
        archive_image=archive_image,
        snapshot_image=snapshot_image,
        snapshot_settings=snapshot_settings or {},
        gpu_node_pool=gpu_node_pool,
    )
    naming.image_ref(registry, "x", "x", sha)  # checks the SHA and registry
    p = lh_nomad.plan(specs, env, sha, platform, known)
    if p.skipped_gpu:
        out(f"skipped  {', '.join(p.skipped_gpu)}: uses GPUs, no GPU node pool in {env}")
    if only:
        unknown = sorted(only - {j.job_id for j in p.jobs})
        if unknown:
            raise ValueError(f"not in the plan: {', '.join(unknown)}")
        p = type(p)(env=p.env, namespace=p.namespace, jobs=[j for j in p.jobs if j.job_id in only],
                    skipped_gpu=p.skipped_gpu)  # fmt: skip
    client = na.Nomad(url, token=token)
    try:
        d = na.diff(client, p, sorted({j.service for j in p.jobs} | {s.name for s in specs}))
        for w in d.warnings:
            out(f"warning  {w}")
        for ns, job_id in [] if only else d.stale:
            _stale(out, f"{ns}/{job_id}", prune, "stops it")
        for c in d.changes:
            out(str(c))
        r = Result(changes=len(d.changes) + (len(d.stale) if prune and not only else 0))
        if yes and r.changes:
            evals = na.apply(client, d, prune=prune and not only)
            out(f"{len(evals)} evaluations")
            r.applied = True
    finally:
        client.close()
    return r
