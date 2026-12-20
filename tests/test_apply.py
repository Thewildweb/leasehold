"""`leasehold apply`: the environment file, step selection and how failures propagate."""

from __future__ import annotations

from pathlib import Path

import pytest

from leasehold import environment, steps
from leasehold.cli import main
from leasehold.clickhouse import users
from leasehold.grafana import apply as grafana_apply
from leasehold.grafana import plan as grafana_plan
from leasehold.nomad import Platform
from leasehold.nomad import plan as nomad_plan
from leasehold.spec import ServiceSpec, load_spec
from leasehold.storage import plan as storage_plan

FIXTURES = Path(__file__).parent / "fixtures"
SECRETS = {
    "LEASEHOLD_KAFKA_PASSWORD": "k",
    "LEASEHOLD_DSN": "postgresql://x",
    "LEASEHOLD_CLICKHOUSE_PASSWORD": "c",
    "LEASEHOLD_GRAFANA_TOKEN": "g",
    "LEASEHOLD_S3_SECRET_KEY": "s",
}
FULL = """
env: dev
kafka: {bootstrap: "localhost:19092", client_bootstrap: "kafka:9092"}
postgres: {}
nomad: {url: "http://nomad:4646"}
clickhouse: {url: "http://ch:8123"}
storage: {endpoint: "http://localhost:19000", client_endpoint: "http://minio:9000"}
grafana: {url: "http://grafana:3000"}
jobs: {registry: "registry.example", api_url: "http://api:8400"}
"""


@pytest.fixture
def envfile(tmp_path):
    p = tmp_path / "dev.yml"
    p.write_text(FULL)
    return p


@pytest.fixture
def secrets(monkeypatch):
    for k, v in SECRETS.items():
        monkeypatch.setenv(k, v)
    monkeypatch.delenv("NOMAD_TOKEN", raising=False)


@pytest.fixture
def fake_steps(monkeypatch):
    """Replace every step; record calls. Set ``results[name]`` to a Result or exception."""
    calls: list[tuple[str, dict]] = []
    results: dict[str, object] = {}

    def make(name):
        def step(out, *args, **kw):
            calls.append((name, kw))
            r = results.get(name, steps.Result())
            if isinstance(r, Exception):
                raise r
            return r

        return step

    for name in steps.ORDER:
        monkeypatch.setattr(steps, name, make(name))
    return calls, results


def _run(envfile, *extra):
    return main(["apply", str(FIXTURES), "-e", str(envfile), "--sha", "abc1234", *extra])


def test_load_rejects_unknown_keys_and_bad_env(tmp_path):
    p = tmp_path / "e.yml"
    p.write_text("env: dev\nkafka: {bootstrap: x, pasword_env: Y}\n")
    with pytest.raises(environment.EnvironmentFileError, match="pasword_env"):
        environment.load(p)
    p.write_text("env: Staging\n")
    with pytest.raises(environment.EnvironmentFileError):
        environment.load(p)


def test_runs_all_steps_in_order_with_environment_values(envfile, secrets, fake_steps, capsys):
    calls, _ = fake_steps
    assert _run(envfile) == 0
    assert [n for n, _ in calls] == list(steps.ORDER)
    kw = dict(calls)
    assert kw["kafka"]["bootstrap"] == "localhost:19092"
    assert kw["clickhouse"]["kafka_bootstrap"] == "kafka:9092"  # client address
    assert kw["nomad"]["kafka_bootstrap"] == "kafka:9092"
    assert kw["nomad"]["sha"] == "abc1234" and kw["nomad"]["token"] is None
    assert kw["storage"]["endpoint"] == "http://localhost:19000"
    assert kw["storage"]["secret_key"] == "s"
    assert kw["nomad"]["s3_endpoint"] == "http://minio:9000"  # client address
    assert all(not k.get("yes") for k in kw.values())
    assert "no changes" in capsys.readouterr().out


def test_storage_step_left_out_without_storage_section(tmp_path, secrets, fake_steps):
    calls, _ = fake_steps
    p = tmp_path / "e.yml"
    p.write_text("\n".join(x for x in FULL.splitlines() if not x.startswith("storage")))
    assert _run(p) == 0
    assert [n for n, _ in calls] == [s for s in steps.ORDER if s != "storage"]
    assert calls[-1][1]["s3_endpoint"] is None
    assert main(["apply", str(FIXTURES), "-e", str(p), "--only", "storage"]) == 1


def test_missing_secrets_sections_and_sha_stop_before_any_step(
    tmp_path, secrets, fake_steps, monkeypatch, capsys
):
    calls, _ = fake_steps
    monkeypatch.delenv("LEASEHOLD_CLICKHOUSE_PASSWORD")
    p = tmp_path / "e.yml"
    p.write_text("env: dev\nkafka: {bootstrap: x}\nnomad: {url: y}\nclickhouse: {url: z}\n")
    assert main(["apply", str(FIXTURES), "-e", str(p)]) == 1
    err = capsys.readouterr().err
    assert "step frontier needs the 'postgres' section" in err
    assert "step nomad needs --sha" in err
    assert "$LEASEHOLD_CLICKHOUSE_PASSWORD" in err
    assert calls == []


def test_only_and_skip(envfile, secrets, fake_steps):
    calls, _ = fake_steps
    assert _run(envfile, "--only", "nomad", "--only", "kafka") == 0
    assert [n for n, _ in calls] == ["kafka", "nomad"]
    calls.clear()
    assert main(["apply", str(FIXTURES), "-e", str(envfile), "--skip", "nomad"]) == 0  # no --sha
    assert "nomad" not in [n for n, _ in calls]


def test_only_needs_only_its_secrets(tmp_path, fake_steps, monkeypatch):
    calls, _ = fake_steps
    for k in SECRETS:
        monkeypatch.delenv(k, raising=False)
    monkeypatch.setenv("LEASEHOLD_GRAFANA_TOKEN", "g")
    p = tmp_path / "e.yml"
    p.write_text("env: dev\ngrafana: {url: http://g}\n")
    assert main(["apply", str(FIXTURES), "-e", str(p), "--only", "grafana"]) == 0
    assert [n for n, _ in calls] == ["grafana"]


def test_dry_run_passes_new_passwords_to_clickhouse(envfile, secrets, fake_steps):
    calls, results = fake_steps
    results["credentials"] = steps.Result(changes=1, new_passwords={"dev.certwatch.clickhouse"})
    _run(envfile)
    assert dict(calls)["clickhouse"]["assume_passwords"] == {"dev.certwatch.clickhouse"}


def test_failure_stops_later_steps_when_applying(envfile, secrets, fake_steps, capsys):
    calls, results = fake_steps
    results["credentials"] = RuntimeError("nomad unreachable")
    assert _run(envfile, "--yes") == 1
    assert [n for n, _ in calls] == ["kafka", "frontier", "credentials"]
    out = capsys.readouterr().out
    assert "failed: RuntimeError: nomad unreachable" in out
    assert "clickhouse   not run" in out


def test_failure_in_dry_run_continues(envfile, secrets, fake_steps, capsys):
    calls, results = fake_steps
    results["kafka"] = RuntimeError("broker down")
    assert _run(envfile) == 1
    assert [n for n, _ in calls] == list(steps.ORDER)


def test_skipped_sinks_fail_the_run_but_later_steps_still_apply(envfile, secrets, fake_steps):
    calls, results = fake_steps
    results["clickhouse"] = steps.Result(changes=1, applied=True, skipped=["dev_x.t"])
    assert _run(envfile, "--yes") == 1
    assert [n for n, _ in calls][-2:] == ["grafana", "nomad"]


def test_single_step_command_reports_dry_run(secrets, fake_steps, capsys, monkeypatch):
    _, results = fake_steps
    results["kafka"] = steps.Result(changes=3)
    assert main(["kafka", "apply", str(FIXTURES), "--env", "dev", "--bootstrap", "x"]) == 0
    out = capsys.readouterr().out
    assert "3 changes" in out and "dry run; pass --yes" in out


def test_environment_services_limits_what_is_applied(tmp_path, secrets, monkeypatch, capsys):
    seen: dict[str, list[str]] = {}

    def make(name):
        def step(out, specs, *args, **kw):
            if name in ("grafana", "clickhouse"):  # (spec, extra) pairs
                seen[name] = [s.name for s, _ in specs]
            else:
                seen[name] = [s.name for s in specs]
            return steps.Result()

        return step

    for name in steps.ORDER:
        monkeypatch.setattr(steps, name, make(name))
    p = tmp_path / "e.yml"
    p.write_text(FULL + "services: [resolver]\n")
    assert main(["apply", str(FIXTURES), "-e", str(p), "--sha", "abc1234"]) == 0
    assert set(seen) == set(steps.ORDER)
    assert all(names == ["resolver"] for names in seen.values()), seen
    assert "not in this environment: certwatch" in capsys.readouterr().out

    p.write_text(FULL + "services: [resolver, nope]\n")
    seen.clear()
    assert main(["apply", str(FIXTURES), "-e", str(p), "--sha", "abc1234"]) == 1
    assert "services not found: nope" in capsys.readouterr().err
    assert seen == {}


def test_environment_reads_from_reaches_clickhouse_and_nomad(tmp_path, secrets, monkeypatch):
    seen: dict[str, object] = {}

    def make(name):
        def step(out, specs, *args, **kw):
            seen[name] = kw.get("reads_from")
            return steps.Result()

        return step

    for name in steps.ORDER:
        monkeypatch.setattr(steps, name, make(name))
    p = tmp_path / "e.yml"
    p.write_text(FULL + "reads_from: {certwatch: prod}\n")
    assert main(["apply", str(FIXTURES), "-e", str(p), "--sha", "abc1234"]) == 0
    assert seen["clickhouse"] == {"certwatch": "prod"}
    assert seen["nomad"] == {"certwatch": "prod"}

    p.write_text(FULL + "reads_from: {certwatch: Prod!}\n")
    assert main(["apply", str(FIXTURES), "-e", str(p), "--sha", "abc1234"]) != 0


# --- --service --------------------------------------------------------------------------------


@pytest.fixture
def seen(monkeypatch):
    """Replace every step; record the names of the services it plans, and its keywords."""
    calls: dict[str, tuple[list[str], dict]] = {}

    def make(name):
        def step(out, specs, *args, **kw):
            pairs = name in ("grafana", "clickhouse")  # (spec, extra)
            calls[name] = ([(s[0] if pairs else s).name for s in specs], kw)
            return steps.Result()

        return step

    for name in steps.ORDER:
        monkeypatch.setattr(steps, name, make(name))
    return calls


def test_service_plans_only_the_named_services(envfile, secrets, seen, capsys):
    assert _run(envfile, "--service", "resolver") == 0
    assert {n: names for n, (names, _) in seen.items()} == {n: ["resolver"] for n in steps.ORDER}
    for name in ("storage", "clickhouse", "nomad"):  # they look things up in every service
        assert {s.name for s in seen[name][1]["known"]} == {"certwatch", "resolver"}
    assert seen["frontier"][1]["partial"] is True and seen["grafana"][1]["partial"] is True
    assert "# only: resolver" in capsys.readouterr().out
    assert _run(envfile) == 0
    assert seen["frontier"][1]["partial"] is False and seen["grafana"][1]["partial"] is False
    assert len(seen["nomad"][0]) == 2


def test_service_refuses_prune_and_unknown_names(tmp_path, envfile, secrets, seen, capsys):
    assert _run(envfile, "--service", "resolver", "--prune") == 1
    assert "--prune needs every service" in capsys.readouterr().err
    assert _run(envfile, "--service", "resolver", "--service", "nope") == 1
    assert "--service: not in this environment: nope" in capsys.readouterr().err
    p = tmp_path / "e.yml"
    p.write_text(FULL + "services: [certwatch]\n")
    assert _run(p, "--service", "resolver") == 1
    assert seen == {}


def _claims_and_reads() -> list[ServiceSpec]:
    """certwatch keeps large payloads in a bucket; resolver reads its table and archives its
    topic."""
    certwatch = load_spec(FIXTURES / "certwatch/service.yml").model_dump(
        by_alias=True, exclude_unset=True
    )
    certwatch["buckets"] = {"claims": {}}
    certwatch["kafka"]["produces"]["entries"]["large_payloads"] = "claims"
    certwatch["components"]["worker"]["writes_buckets"] = ["claims"]
    resolver = load_spec(FIXTURES / "resolver/service.yml").model_dump(
        by_alias=True, exclude_unset=True
    )
    resolver["clickhouse"] = {"database": "resolver"}
    resolver["buckets"] = {"archive": {}}
    resolver["archives"] = {
        "entries": {"topic": "certwatch.entries.v1", "bucket": "archive", "node_class": "storage"}
    }
    resolver["components"]["report"] = {
        "kind": "scheduled",
        "schedule": "0 5 * * *",
        "node_class": "services",
        "resources": {"cpu": 100, "memory": 128},
        "reads": ["certwatch.domains"],
    }
    return [ServiceSpec.model_validate(s) for s in (certwatch, resolver)]


def test_the_plan_of_one_service_is_its_part_of_the_full_plan():
    specs = _claims_and_reads()
    one = [s for s in specs if s.name == "resolver"]

    def mine(items):
        return [x for x in items if x.service == "resolver"]

    full = storage_plan(specs, "dev")
    part = storage_plan(one, "dev", specs)
    assert part.users == mine(full.users) and part.buckets == mine(full.buckets)
    assert any("dev-certwatch-claims" in u.read for u in part.users)

    assert users.plan(one, "dev", None, specs) == mine(users.plan(specs, "dev"))
    with pytest.raises(ValueError, match="isn't in the set"):
        users.plan(one, "dev")

    platform = Platform(
        "registry.example", "http://api:8400", kafka_bootstrap="kafka:9092",
        clickhouse_url="http://ch:8123", s3_endpoint="http://minio:9000",
        archive_image="registry.example/archive:1",
    )  # fmt: skip
    jobs = mine(nomad_plan(specs, "dev", "abc1234", platform).jobs)
    assert nomad_plan(one, "dev", "abc1234", platform, specs).jobs == jobs
    report = next(j for j in jobs if j.component == "report")
    env = report.job["TaskGroups"][0]["Tasks"][0]["Env"]
    assert env["LEASEHOLD_PLANNER_DATABASES"] == '{"certwatch":"certwatch"}'


def test_grafana_without_shared_keeps_the_services_own():
    services = [(load_spec(FIXTURES / "resolver/service.yml"), {})]
    p = grafana_plan(services, "prod")
    part = grafana_apply.without_shared(p)
    assert {d.service for d in part.dashboards} == {"resolver"}
    assert [f.title for f in part.folders] == ["resolver"]
    assert part.rules and {r.folder_uid for r in part.rules} == {part.folders[0].uid}
    assert len(p.rules) > len(part.rules) and len(p.folders) == 2
