"""What Kafka should contain for a set of services in one environment.

``plan()`` is a pure function from ``service.yml`` specs to topics, principals
and ACLs. ``leasehold.kafka.apply`` compares the plan with a live cluster.

ACL rules, per environment:

- A component that produces a topic gets WRITE and DESCRIBE on it.
- A processor gets READ and DESCRIBE on each topic it consumes, and READ on its
  consumer group.
- An archive sink (component ``archive-<sink>``) is granted like a processor.
- ClickHouse reads each sink's topic as the service's ``<service>.clickhouse``
  principal, with one consumer group per sink.
- A service with a processor has a dead-letter topic, which its processors may write.
- The control API's user (``naming.monitor_principal``) gets DESCRIBE on every topic
  and every consumer group, to measure lag. It can't read messages or commit offsets.

Everything is a LITERAL resource pattern: no prefix or wildcard ACLs, so each
grant can be traced to one line in one ``service.yml``.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import timedelta

from leasehold import naming
from leasehold.spec.models import ArchiveComponent, Processor, ServiceSpec


@dataclass(frozen=True, order=True)
class TopicPlan:
    name: str
    partitions: int
    configs: tuple[tuple[str, str], ...]

    def config_dict(self) -> dict[str, str]:
        return dict(self.configs)


@dataclass(frozen=True, order=True)
class AclPlan:
    principal: str  # e.g. "User:dev.certlog.worker"
    resource_type: str  # TOPIC | GROUP
    resource_name: str
    operation: str  # READ | WRITE | DESCRIBE

    def __str__(self) -> str:
        return f"{self.principal} {self.operation} {self.resource_type}:{self.resource_name}"


@dataclass
class KafkaPlan:
    env: str
    topics: list[TopicPlan] = field(default_factory=list)
    principals: list[str] = field(default_factory=list)  # SCRAM user names, without "User:"
    acls: list[AclPlan] = field(default_factory=list)


DEAD_LETTER_RETENTION = timedelta(days=30)


def _topic_configs(spec: ServiceSpec, topic_name: str) -> tuple[tuple[str, str], ...]:
    t = spec.topics()[topic_name]
    configs = {
        "cleanup.policy": t.cleanup,
        "retention.ms": str(int(t.retention.total_seconds() * 1000)),
    }
    if t.retention_bytes is not None:
        configs["retention.bytes"] = str(t.retention_bytes)
    return tuple(sorted(configs.items()))


def plan(specs: Iterable[ServiceSpec], env: str) -> KafkaPlan:
    naming.check_env(env)
    result = KafkaPlan(env=env)
    principals: set[str] = set()
    acls: set[AclPlan] = set()

    def grant(user: str, resource_type: str, resource: str, *operations: str) -> None:
        principals.add(user)
        for op in operations:
            acls.add(AclPlan(f"User:{user}", resource_type, resource, op))

    for spec in specs:
        for tname, t in spec.topics().items():
            result.topics.append(
                TopicPlan(
                    name=naming.topic_for(env, spec.topic_ref(tname)),
                    partitions=t.partitions,
                    configs=_topic_configs(spec, tname),
                )
            )

        for cname, c in spec.all_components().items():
            user = naming.kafka_principal(env, spec.name, cname)
            for tname in sorted(c.topics_produced()):
                topic = naming.topic_for(env, spec.topic_ref(tname))
                grant(user, "TOPIC", topic, "WRITE", "DESCRIBE")
            if isinstance(c, Processor | ArchiveComponent):
                for ref_str in c.consumes:
                    topic = naming.topic_for(env, naming.TopicRef.parse(ref_str))
                    grant(user, "TOPIC", topic, "READ", "DESCRIBE")
                group = naming.consumer_group(env, spec.name, cname)
                grant(user, "GROUP", group, "READ")
            if isinstance(c, Processor):
                grant(user, "TOPIC", naming.dead_letter_topic(env, spec.name), "WRITE", "DESCRIBE")

        if any(isinstance(c, Processor) for c in spec.components.values()):
            result.topics.append(
                TopicPlan(
                    name=naming.dead_letter_topic(env, spec.name),
                    partitions=1,
                    configs=(
                        ("cleanup.policy", "delete"),
                        ("retention.ms", str(int(DEAD_LETTER_RETENTION.total_seconds() * 1000))),
                    ),
                )
            )

        if spec.clickhouse:
            user = naming.clickhouse_sink_principal(env, spec.name)
            for sname, sink in spec.sinks().items():
                ref = spec.sink_topic_ref(sink.topic)
                grant(user, "TOPIC", naming.topic_for(env, ref), "READ", "DESCRIBE")
                grant(user, "GROUP", naming.clickhouse_sink_group(env, spec.name, sname), "READ")

    monitor = naming.monitor_principal(env)
    topics = {t.name for t in result.topics}
    topics |= {a.resource_name for a in acls if a.resource_type == "TOPIC"}
    for topic in sorted(topics):
        grant(monitor, "TOPIC", topic, "DESCRIBE")
    for group in sorted({a.resource_name for a in acls if a.resource_type == "GROUP"}):
        grant(monitor, "GROUP", group, "DESCRIBE")

    result.topics.sort()
    result.principals = sorted(principals)
    result.acls = sorted(acls)
    return result
