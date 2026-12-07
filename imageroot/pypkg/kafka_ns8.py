#
# Copyright (C) 2026 Genius Dynamics
# SPDX-License-Identifier: GPL-3.0-or-later
#

"""Shared helpers of the ns8-kafka actions, events and commands.

Layout (rootless pod "kafka"):

- kafka-app: Apache Kafka, KRaft broker and controller in one process.
  Listeners: CLIENT (SASL_PLAINTEXT, SCRAM-SHA-512) on the allocated port,
  published on the node cluster VPN address; INTERNAL (SASL_PLAINTEXT,
  SCRAM-SHA-512) on the pod loopback for the in-pod tools, the dashboard
  and the pipelines; CONTROLLER (SASL_PLAINTEXT, PLAIN with a static JAAS
  user, because KRaft controllers cannot use SCRAM) on the pod loopback.
  StandardAuthorizer; the module admin "ns8admin" is the only super user.
- kafbat-app: optional Kafbat UI, behind Traefik, native OIDC login.
- bridge-app, archive-app: optional Redpanda Connect pipelines.

Secrets live in the 0600 file state/secrets.env. They reach the containers
through 0600 env files (podman reads them as the module user) and, inside
the broker container, through 0600 files under /tmp/ns8. They are never
written to the module environment, the cluster Redis, argv or logs.
"""

import hashlib
import ipaddress
import json
import os
import re
import secrets
import subprocess
import sys
import time

ADMIN_USER = "ns8admin"
CLIENT_PREFIX = "ns8c-"
BRIDGE_USER = "ns8-bridge"
ARCHIVE_USER = "ns8-archive"
SERVICE = "kafka"
EVENT_CHANGED = "service-kafka-changed"
POD = "kafka"
BROKER_CONTAINER = "kafka-app"
INTERNAL_PORT = 9092
CONTROLLER_PORT = 9093
UI_CONTAINER_PORT = 8080
BRIDGE_HTTP_PORT = 4195
ARCHIVE_HTTP_PORT = 4196
SCRAM_MECHANISM = "SCRAM-SHA-512"
# The client listener also accepts PLAIN, for clients whose librdkafka has
# no SCRAM support (the KumoMTA build): same users and passwords
CLIENT_MECHANISMS = ["SCRAM-SHA-512", "PLAIN"]
SCRAM_ITERATIONS = 8192
SECURITY_PROTOCOL = "SASL_PLAINTEXT"
OIDC_REGISTRATION = "ns8"

UNITS = {
    "pod": "kafka.service",
    "broker": "kafka-app.service",
    "kafbat": "kafbat-app.service",
    "bridge": "bridge-app.service",
    "archive": "archive-app.service",
}
OPTIONAL = ("kafbat", "bridge", "archive")

CLIENT_ID_RE = re.compile(r"^[a-z][a-z0-9_.-]{0,62}$")
TOPIC_RE = re.compile(r"^[A-Za-z0-9._-]{1,249}$")
GROUP_PREFIX_RE = re.compile(r"^[A-Za-z0-9._-]{0,200}$")
MODULE_ID_RE = re.compile(r"^[a-z][a-z0-9_-]*[0-9]+$")
# Values written to YAML and env files: no quotes, backslashes, dollar
# signs, spaces or control characters
SAFE_VALUE_RE = re.compile(r"^[A-Za-z0-9._~+/=:@%!*>,;?&#\[\]-]*$")

DEFAULTS = {
    "KAFKA_RETENTION_HOURS": "168",
    "KAFKA_HEAP_MB": "512",
    "KAFBAT_HEAP_MB": "256",
    "ARCHIVE_BATCH_COUNT": "50000",
    "ARCHIVE_BATCH_PERIOD_MINUTES": "5",
}


def log(*args):
    print(*args, file=sys.stderr)


def _agent():
    import agent
    return agent


def warning(msg):
    log(_agent().SD_WARNING + msg)


def error(msg):
    log(_agent().SD_ERR + msg)


# ---------------------------------------------------------------------------
# Environment, state files and secrets
# ---------------------------------------------------------------------------

def env(name, default=None):
    if default is None:
        default = DEFAULTS.get(name, "")
    value = os.environ.get(name)
    return default if value is None or value == "" else value


def env_int(name):
    try:
        return int(env(name))
    except ValueError:
        return int(DEFAULTS.get(name, "0") or 0)


def env_bool(name):
    return env(name, "0") in ("1", "true", "True")


def env_list(name):
    return [item for item in env(name, "").split(",") if item]


def reload_environment():
    """Actions see the environment written by earlier steps only after a
    reload"""
    os.environ.update(_agent().read_envfile("environment"))


def configured():
    return env("KAFKA_CONFIGURED") == "1"


def state_dir():
    return os.environ.get("AGENT_STATE_DIR") or os.getcwd()


def state_path(*parts):
    return os.path.join(state_dir(), *parts)


SECRETS_FILE = "secrets.env"


def write_file(path, text, mode=0o644):
    """Atomic write of a file that is created with the given mode. The
    directories created under state/ are mounted in containers that run
    as other users: they are world-readable."""
    parent = os.path.dirname(path) or "."
    os.makedirs(parent, exist_ok=True)
    if os.path.abspath(parent) != os.path.abspath(state_dir()):
        os.chmod(parent, 0o755)
    tmp = f"{path}.{os.getpid()}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode)
    try:
        with os.fdopen(fd, "w") as fp:
            fp.write(text)
        os.chmod(tmp, mode)
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


def write_private(path, text):
    write_file(path, text, 0o600)


def read_text(path):
    try:
        with open(path) as fp:
            return fp.read()
    except FileNotFoundError:
        return None


def read_envfile(path):
    values = {}
    for line in (read_text(path) or "").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key] = value
    return values


def envfile_text(values):
    return "".join(f"{k}={v}\n" for k, v in sorted(values.items()))


def read_secrets():
    return read_envfile(state_path(SECRETS_FILE))


def update_secrets(**values):
    """Set (or, with None, remove) secrets"""
    current = read_secrets()
    for key, value in values.items():
        if value is None:
            current.pop(key, None)
        else:
            current[key] = value
    write_private(state_path(SECRETS_FILE), envfile_text(current))
    return current


def new_password():
    # Hexadecimal: safe in URLs, JAAS strings, YAML and properties files
    return secrets.token_hex(32)


def ensure_secrets():
    values = read_secrets()
    if not values.get("KAFKA_ADMIN_PASSWORD"):
        values = update_secrets(KAFKA_ADMIN_PASSWORD=new_password())
    return values


def check_safe(value, what):
    """Refuse values that would break the YAML or env files they go to"""
    if not SAFE_VALUE_RE.match(value or ""):
        raise ValueError(f"Unsupported characters in {what}")
    return value


def sha256(text):
    return hashlib.sha256(text.encode()).hexdigest()


# ---------------------------------------------------------------------------
# Endpoints
# ---------------------------------------------------------------------------

def ports():
    """{"client": port, "ui": port} from the module TCP ports"""
    values = [int(p) for p in env("TCP_PORTS").split(",") if p.strip().isdigit()]
    if not values and env("TCP_PORT").isdigit():
        values = [int(env("TCP_PORT"))]
    while len(values) < 2:
        values.append(0)
    return {"client": values[0], "ui": values[1]}


_vpn_cache = {}


def vpn_ip(node_id=None, rdb=None):
    """VPN address of a node (the local one by default), "" if unknown"""
    node_id = str(node_id or env("NODE_ID"))
    if node_id in _vpn_cache:
        return _vpn_cache[node_id]
    value = ""
    try:
        rdb = rdb or _agent().redis_connect(use_replica=True)
        value = rdb.hget(f"node/{node_id}/vpn", "ip_address") or ""
        ipaddress.ip_address(value)
    except Exception as ex:
        if value:
            warning(f"Invalid VPN address of node {node_id}: {ex}")
        value = ""
    _vpn_cache[node_id] = value
    return value


def local_host():
    return vpn_ip() or "127.0.0.1"


def bootstrap():
    return f"{local_host()}:{ports()['client']}"


def image_tag(var):
    image = env(var)
    last = image.rsplit("/", 1)[-1]
    return last.rsplit(":", 1)[-1] if ":" in last else ""


def kafka_version():
    return image_tag("KAFKA_IMAGE")


# ---------------------------------------------------------------------------
# Rendering of the container configuration
# ---------------------------------------------------------------------------

BROKER_START = r"""#!/bin/sh
#
# Entrypoint of kafka-app, rendered by kafka-prepare. Secrets come from the
# environment (podman --env-file, 0600 on the host) and go to 0600 files
# under /tmp/ns8, never to the command line of a process.
#
set -eu
umask 077
mkdir -p /tmp/ns8
pw="${KAFKA_ADMIN_PASSWORD:?}"
unset KAFKA_ADMIN_PASSWORD

cp /etc/ns8kafka/server.properties /tmp/ns8/server.properties
cat >>/tmp/ns8/server.properties <<EOF
listener.name.controller.plain.sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="ns8admin" password="${pw}" user_ns8admin="${pw}";
listener.name.internal.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="ns8admin" password="${pw}";
listener.name.client.plain.sasl.jaas.config=${KAFKA_PLAIN_JAAS:-org.apache.kafka.common.security.plain.PlainLoginModule required;}
EOF
unset KAFKA_PLAIN_JAAS

# Client configuration of the admin, for the CLI tools run by the module
# actions with podman exec
cat >/tmp/ns8/admin.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="ns8admin" password="${pw}";
EOF

# First start: format the storage with the SCRAM credential of the admin.
# The arguments of the storage tool are passed in a Java argument file, so
# the password never appears in the process list.
if [ ! -f /var/lib/kafka/data/meta.properties ]; then
    cls=$(sed -n 's/.*kafka-run-class.sh \([A-Za-z0-9_.]*\).*/\1/p' /opt/kafka/bin/kafka-storage.sh)
    printf '%s\n' "${cls:-kafka.tools.StorageTool}" format \
        --config /tmp/ns8/server.properties \
        --cluster-id "${KAFKA_CLUSTER_ID:?}" \
        --add-scram "SCRAM-SHA-512=[name=ns8admin,iterations=8192,password=${pw}]" \
        >/tmp/ns8/format.args
    echo "Formatting the Kafka storage, cluster ID ${KAFKA_CLUSTER_ID}"
    # The tool prints the bootstrap records, SCRAM keys included: keep
    # them out of the journal
    rc=0
    java -Xmx256m -Dlog4j2.configurationFile=/etc/ns8kafka/log4j2.yaml \
        -cp '/opt/kafka/libs/*' @/tmp/ns8/format.args >/tmp/ns8/format.log 2>&1 || rc=$?
    rm -f /tmp/ns8/format.args
    grep -v -e '^Bootstrap metadata' -e 'UserScramCredentialRecord' /tmp/ns8/format.log || :
    rm -f /tmp/ns8/format.log
    [ "${rc}" -eq 0 ] || exit 1
fi
unset pw

export KAFKA_LOG4J_OPTS="-Dlog4j2.configurationFile=/etc/ns8kafka/log4j2.yaml"
export LOG_DIR=/tmp/kafka-logs
# No GC log files: the container logs go to the journal
export EXTRA_ARGS="-name kafkaServer"
exec /opt/kafka/bin/kafka-server-start.sh /tmp/ns8/server.properties
"""

LOG4J2 = """Configuration:
  Appenders:
    Console:
      name: STDOUT
      PatternLayout:
        pattern: "%p %m (%c)%n"
  Loggers:
    Root:
      level: INFO
      AppenderRef:
        - ref: STDOUT
    Logger:
      - name: kafka.request.logger
        level: WARN
      - name: kafka.authorizer.logger
        level: WARN
      - name: org.apache.kafka.controller
        level: INFO
"""


def roll_hours(retention_hours):
    """Segments roll at least daily, faster with a shorter retention:
    retention removes whole segments only"""
    return max(1, min(24, retention_hours))


def broker_files():
    """{path relative to state/: (content, mode)} of kafka-app"""
    p = ports()
    retention = env_int("KAFKA_RETENTION_HOURS")
    props = [
        "# Rendered by kafka-prepare: do not edit",
        "process.roles=broker,controller",
        "node.id=1",
        f"controller.quorum.voters=1@127.0.0.1:{CONTROLLER_PORT}",
        f"listeners=CLIENT://0.0.0.0:{p['client']},INTERNAL://127.0.0.1:{INTERNAL_PORT},"
        f"CONTROLLER://127.0.0.1:{CONTROLLER_PORT}",
        f"advertised.listeners=CLIENT://{local_host()}:{p['client']},INTERNAL://localhost:{INTERNAL_PORT}",
        "listener.security.protocol.map=CLIENT:SASL_PLAINTEXT,INTERNAL:SASL_PLAINTEXT,CONTROLLER:SASL_PLAINTEXT",
        "controller.listener.names=CONTROLLER",
        "inter.broker.listener.name=INTERNAL",
        "sasl.enabled.mechanisms=SCRAM-SHA-512",
        "sasl.mechanism.inter.broker.protocol=SCRAM-SHA-512",
        "sasl.mechanism.controller.protocol=PLAIN",
        "listener.name.controller.sasl.enabled.mechanisms=PLAIN",
        "listener.name.internal.sasl.enabled.mechanisms=SCRAM-SHA-512",
        "listener.name.client.sasl.enabled.mechanisms=" + ",".join(CLIENT_MECHANISMS),
        "listener.name.client.scram-sha-512.sasl.jaas.config="
        "org.apache.kafka.common.security.scram.ScramLoginModule required;",
        "authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer",
        f"super.users=User:{ADMIN_USER}",
        "allow.everyone.if.no.acl.found=false",
        "log.dirs=/var/lib/kafka/data",
        "auto.create.topics.enable=false",
        "num.partitions=1",
        "default.replication.factor=1",
        "min.insync.replicas=1",
        "offsets.topic.replication.factor=1",
        "transaction.state.log.replication.factor=1",
        "transaction.state.log.min.isr=1",
        "share.coordinator.state.topic.replication.factor=1",
        "share.coordinator.state.topic.min.isr=1",
        "group.initial.rebalance.delay.ms=0",
        f"log.retention.hours={retention}",
        f"log.roll.hours={roll_hours(retention)}",
        "log.retention.check.interval.ms=300000",
        "",
    ]
    heap = env_int("KAFKA_HEAP_MB")
    envfile = {
        "KAFKA_ADMIN_PASSWORD": read_secrets().get("KAFKA_ADMIN_PASSWORD", ""),
        "KAFKA_CLUSTER_ID": env("KAFKA_CLUSTER_ID"),
        "KAFKA_HEAP_OPTS": f"-Xms{heap}m -Xmx{heap}m",
        "KAFKA_PLAIN_JAAS": plain_jaas(),
    }
    return {
        "kafka/server.properties": ("\n".join(props), 0o644),
        "kafka/start.sh": (BROKER_START, 0o755),
        "kafka/log4j2.yaml": (LOG4J2, 0o644),
        "kafka.env": (envfile_text(envfile), 0o600),
    }


PLAIN_FILE = "plain-users.env"


def read_plain_users():
    """{username: password} of the PLAIN mechanism of the client listener.
    PLAIN checks the clear password, so the broker needs it: it is kept in
    this 0600 file and in the 0600 env file of the broker only."""
    return read_envfile(state_path(PLAIN_FILE))


def set_plain_user(username, password):
    """Add, change or (password None) remove a PLAIN user. Returns True if
    the file changed."""
    users = read_plain_users()
    if password is None:
        if username not in users:
            return False
        users.pop(username)
    else:
        if users.get(username) == password:
            return False
        users[username] = password
    write_private(state_path(PLAIN_FILE), envfile_text(users))
    return True


def plain_jaas():
    users = read_plain_users()
    entries = "".join(f' user_{u}="{p}"' for u, p in sorted(users.items()))
    return f"org.apache.kafka.common.security.plain.PlainLoginModule required{entries};"


def apply_plain_users():
    """The PLAIN users are read by the broker at start only: restart it
    when they changed. Clients reconnect by themselves."""
    if not render_changed("broker") or not unit_active("broker"):
        return False
    log("PLAIN users changed: restarting the Kafka broker")
    systemctl("restart", UNITS["broker"], check=True)
    if not wait_ready(timeout=300):
        raise ToolError("The Kafka broker did not restart")
    return True


def oidc_settings():
    """Effective OIDC settings of the dashboard: {issuer, client_id}"""
    return {"issuer": env("KAFBAT_OIDC_ISSUER"), "client_id": env("KAFBAT_OIDC_CLIENT_ID")}


def kafbat_files():
    oidc = oidc_settings()
    groups = env_list("KAFBAT_OIDC_ALLOWED_GROUPS")
    lines = [
        "# Rendered by kafka-prepare: do not edit. Secrets come from the",
        "# environment (kafbat.env)",
        "server:",
        f"  port: {UI_CONTAINER_PORT}",
        "  forward-headers-strategy: native",
        "dynamic:",
        "  config:",
        "    enabled: false",
        "auth:",
        "  type: OAUTH2",
        "  oauth2:",
        "    client:",
        f"      {OIDC_REGISTRATION}:",
        f"        provider: {OIDC_REGISTRATION}",
        f"        client-id: \"{check_safe(oidc['client_id'], 'the OIDC client ID')}\"",
        f"        issuer-uri: \"{check_safe(oidc['issuer'], 'the OIDC issuer')}\"",
        "        scope: openid,profile,email",
        "        user-name-attribute: preferred_username",
        "        client-name: NethServer",
        "        custom-params:",
        "          type: oauth",
        "          roles-field: groups",
    ]
    if groups:
        lines += [
            "rbac:",
            "  roles:",
            "    - name: ns8-allowed-groups",
            "      clusters:",
            f"        - {env('MODULE_ID')}",
            "      subjects:",
        ]
        for group in groups:
            lines += [
                "        - provider: oauth",
                "          type: role",
                f"          value: \"{check_safe(group, 'a group name')}\"",
            ]
        lines += ["      permissions:"]
        for resource in ("applicationconfig", "clusterconfig", "acl", "ksql"):
            lines += [f"        - resource: {resource}", "          actions: all"]
        for resource in ("topic", "consumer", "schema", "connect"):
            lines += [f"        - resource: {resource}", "          value: \".*\"", "          actions: all"]
    heap = env_int("KAFBAT_HEAP_MB")
    sec = read_secrets()
    envfile = {
        "SPRING_CONFIG_ADDITIONALLOCATION": "/etc/kafkaui/ns8/ns8.yaml",
        "JAVA_OPTS": f"-Xms64m -Xmx{heap}m -XX:+UseSerialGC",
        "KAFKA_CLUSTERS_0_NAME": env("MODULE_ID"),
        "KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS": f"localhost:{INTERNAL_PORT}",
        "KAFKA_CLUSTERS_0_PROPERTIES_SECURITY_PROTOCOL": SECURITY_PROTOCOL,
        "KAFKA_CLUSTERS_0_PROPERTIES_SASL_MECHANISM": SCRAM_MECHANISM,
        "KAFKA_CLUSTERS_0_PROPERTIES_SASL_JAAS_CONFIG": jaas(ADMIN_USER, sec.get("KAFKA_ADMIN_PASSWORD", "")),
        "AUTH_OAUTH2_CLIENT_NS8_CLIENTSECRET": sec.get("KAFBAT_OIDC_CLIENT_SECRET", ""),
    }
    return {
        "kafbat/ns8.yaml": ("\n".join(lines) + "\n", 0o644),
        "kafbat.env": (envfile_text(envfile), 0o600),
    }


def jaas(username, password):
    return ("org.apache.kafka.common.security.scram.ScramLoginModule required "
            f"username=\"{username}\" password=\"{password}\";")


def sasl_yaml(username, indent):
    pad = " " * indent
    return [
        f"{pad}sasl:",
        f"{pad}  - mechanism: {SCRAM_MECHANISM}",
        f"{pad}    username: {username}",
        f"{pad}    password: \"${{KAFKA_PASSWORD}}\"",
    ]


def connect_common(http_port):
    return [
        "# Rendered by kafka-prepare: do not edit. Secrets come from the",
        "# environment variables of the env file",
        "http:",
        f"  address: 127.0.0.1:{http_port}",
        "logger:",
        "  level: INFO",
        "  format: logfmt",
        "  add_timestamp: false",
    ]


def durable_name(subject):
    return f"{env('MODULE_ID')}-bridge-{sha256(subject)[:8]}"


def bridge_files():
    sec = read_secrets()
    subjects = env_list("BRIDGE_SUBJECTS")
    stream = env("BRIDGE_STREAM")
    lines = connect_common(BRIDGE_HTTP_PORT)

    def nats_input(subject, indent):
        pad = " " * indent
        out = [
            f"{pad}nats_jetstream:",
            f"{pad}  urls: [\"${{NATS_URLS}}\"]",
            f"{pad}  subject: \"{check_safe(subject, 'a NATS subject')}\"",
            f"{pad}  durable: \"{durable_name(subject)}\"",
        ]
        if stream:
            out.append(f"{pad}  stream: \"{check_safe(stream, 'the stream name')}\"")
        out += [
            f"{pad}  deliver: all",
            f"{pad}  ack_wait: 30s",
            f"{pad}  max_ack_pending: 1024",
            f"{pad}  auth:",
            f"{pad}    user: \"${{NATS_USER}}\"",
            f"{pad}    password: \"${{NATS_PASSWORD}}\"",
        ]
        return out

    lines.append("input:")
    if len(subjects) == 1:
        lines += nats_input(subjects[0], 2)
    else:
        lines += ["  broker:", "    inputs:"]
        for subject in subjects:
            entry = nats_input(subject, 8)
            entry[0] = "      - " + entry[0].lstrip()
            lines += entry
    lines += [
        "output:",
        "  kafka_franz:",
        f"    seed_brokers: [\"localhost:{INTERNAL_PORT}\"]",
        f"    topic: \"{check_safe(env('BRIDGE_TOPIC'), 'the topic name')}\"",
        # The record ID of KumoMTA log records keeps the events of a
        # message in one partition
        "    key: '${! json(\"id\").or(uuid_v4()) }'",
        "    compression: zstd",
        "    allow_auto_topic_creation: false",
        "    metadata:",
        "      include_patterns: [\"^nats_subject$\"]",
        "    max_in_flight: 10",
    ]
    lines += sasl_yaml(BRIDGE_USER, 4)
    nats_urls = ",".join(check_safe(u, "the NATS URL") for u in sec.get("BRIDGE_NATS_URLS", "").split(",") if u)
    envfile = {
        "NATS_URLS": nats_urls,
        "NATS_USER": check_safe(sec.get("BRIDGE_NATS_USER", ""), "the NATS user name"),
        "NATS_PASSWORD": check_safe(sec.get("BRIDGE_NATS_PASSWORD", ""), "the NATS password"),
        "KAFKA_PASSWORD": sec.get("BRIDGE_KAFKA_PASSWORD", ""),
    }
    return {
        "connect/bridge.yaml": ("\n".join(lines) + "\n", 0o644),
        "bridge.env": (envfile_text(envfile), 0o600),
    }


ARCHIVE_PATH_MAPPING = (
    'let ts = (@kafka_timestamp_ms.number().catch(timestamp_unix_milli()) / 1000)\n'
    '        meta ns8_path = "%s/year=%s/month=%s/day=%s/hour=%s/%s.jsonl.zst".format('
    '@kafka_topic, $ts.ts_format("2006", "UTC"), $ts.ts_format("01", "UTC"), '
    '$ts.ts_format("02", "UTC"), $ts.ts_format("15", "UTC"), uuid_v4())'
)


def archive_group():
    return f"{env('MODULE_ID')}-archive"


def archive_files():
    sec = read_secrets()
    topics = env_list("ARCHIVE_TOPICS")
    count = env_int("ARCHIVE_BATCH_COUNT")
    lines = connect_common(ARCHIVE_HTTP_PORT)
    lines += [
        "input:",
        "  kafka_franz:",
        f"    seed_brokers: [\"localhost:{INTERNAL_PORT}\"]",
        "    topics:",
    ]
    lines += [f"      - \"{check_safe(t, 'a topic name')}\"" for t in topics]
    lines += [
        f"    consumer_group: \"{archive_group()}\"",
        "    start_from_oldest: true",
        # A whole batch is in flight until its object is written
        f"    checkpoint_limit: {max(1024, count * 2)}",
        "    commit_period: 5s",
        # Batches are formed per topic partition: an object holds the
        # records of one partition
        "    batching:",
        f"      count: {count}",
        f"      period: {env_int('ARCHIVE_BATCH_PERIOD_MINUTES')}m",
    ]
    lines += sasl_yaml(ARCHIVE_USER, 4)
    lines += [
        "pipeline:",
        "  processors:",
        "    - mutation: |",
        f"        {ARCHIVE_PATH_MAPPING}",
        "    - archive:",
        "        format: lines",
        "    - compress:",
        "        algorithm: zstd",
        "output:",
        "  aws_s3:",
        "    bucket: \"${S3_BUCKET}\"",
        "    path: '${! @ns8_path }'",
        "    content_type: application/zstd",
        "    force_path_style_urls: true",
        "    region: \"${S3_REGION}\"",
        "    endpoint: \"${S3_ENDPOINT}\"",
        "    max_in_flight: 4",
        "    timeout: 60s",
        "    credentials:",
        "      id: \"${S3_ACCESS_KEY}\"",
        "      secret: \"${S3_SECRET_KEY}\"",
    ]
    envfile = {
        "KAFKA_PASSWORD": sec.get("ARCHIVE_KAFKA_PASSWORD", ""),
        "S3_BUCKET": check_safe(sec.get("ARCHIVE_S3_BUCKET", ""), "the bucket name"),
        "S3_REGION": check_safe(sec.get("ARCHIVE_S3_REGION", "") or "us-east-1", "the S3 region"),
        "S3_ENDPOINT": check_safe(sec.get("ARCHIVE_S3_ENDPOINT", ""), "the S3 endpoint"),
        "S3_ACCESS_KEY": check_safe(sec.get("ARCHIVE_S3_ACCESS_KEY", ""), "the S3 access key"),
        "S3_SECRET_KEY": check_safe(sec.get("ARCHIVE_S3_SECRET_KEY", ""), "the S3 secret key"),
    }
    return {
        "connect/archive.yaml": ("\n".join(lines) + "\n", 0o644),
        "archive.env": (envfile_text(envfile), 0o600),
    }


RENDERERS = {
    "broker": broker_files,
    "kafbat": kafbat_files,
    "bridge": bridge_files,
    "archive": archive_files,
}


def render(component):
    """Write the files of a component. Returns True if any changed."""
    changed = False
    for rel, (content, mode) in RENDERERS[component]().items():
        path = state_path(rel)
        if read_text(path) != content:
            changed = True
        write_file(path, content, mode)
    return changed


def render_changed(component):
    """True if rendering would change the files of a component"""
    try:
        files = RENDERERS[component]()
    except ValueError as ex:
        warning(str(ex))
        return True
    return any(read_text(state_path(rel)) != content for rel, (content, _) in files.items())


def component_enabled(component):
    if component in ("pod", "broker"):
        return configured()
    return configured() and env_bool({"kafbat": "KAFBAT_ENABLED", "bridge": "BRIDGE_ENABLED",
                                      "archive": "ARCHIVE_ENABLED"}[component])


# ---------------------------------------------------------------------------
# Units
# ---------------------------------------------------------------------------

def systemctl(*args, check=False):
    proc = subprocess.run(["systemctl", "--user", *args], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                          text=True)
    if check and proc.returncode != 0:
        raise RuntimeError(f"systemctl {' '.join(args)} failed: {proc.stderr.strip()}")
    return proc.returncode == 0


def unit_active(component):
    return systemctl("-q", "is-active", UNITS[component])


def unit_state(component):
    proc = subprocess.run(["systemctl", "--user", "is-active", UNITS[component]], capture_output=True, text=True)
    return proc.stdout.strip() or "unknown"


# ---------------------------------------------------------------------------
# Kafka CLI tools, run in the broker container
# ---------------------------------------------------------------------------

TOOL_ENV = [
    "-e", "KAFKA_HEAP_OPTS=-Xmx256m",
    "-e", "KAFKA_JVM_PERFORMANCE_OPTS=-XX:+UseSerialGC -XX:TieredStopAtLevel=1",
    "-e", "KAFKA_OPTS=",
]
ADMIN_CONFIG = "/tmp/ns8/admin.properties"


class ToolError(RuntimeError):
    pass


def podman_exec(argv, stdin=None, timeout=120, interactive=False):
    cmd = ["podman", "exec"] + (["-i"] if interactive else []) + TOOL_ENV + [BROKER_CONTAINER] + argv
    return subprocess.run(cmd, input=stdin, capture_output=True, text=True, timeout=timeout)


def tool(name, *args, timeout=120, check=True):
    """Run a Kafka CLI tool as the admin. Returns stdout."""
    argv = [f"/opt/kafka/bin/{name}.sh", "--bootstrap-server", f"localhost:{INTERNAL_PORT}",
            "--command-config", ADMIN_CONFIG, *args]
    try:
        proc = podman_exec(argv, timeout=timeout)
    except subprocess.TimeoutExpired:
        raise ToolError(f"{name} timed out")
    if check and proc.returncode != 0:
        lines = [line for line in proc.stderr.splitlines() + proc.stdout.splitlines() if line.strip()]
        raise ToolError(f"{name} failed: " + " / ".join(lines[-3:]))
    return proc.stdout


class SecretFile:
    """A 0600 file in the broker container, written through stdin and
    removed on exit"""

    def __init__(self, content):
        self.content = content
        self.path = f"/tmp/ns8/{secrets.token_hex(8)}.properties"

    def __enter__(self):
        proc = podman_exec(["sh", "-c", 'umask 077 && cat > "$1"', "sh", self.path],
                           stdin=self.content, interactive=True, timeout=30)
        if proc.returncode != 0:
            raise ToolError("Cannot write a temporary file in the broker container")
        return self.path

    def __exit__(self, *exc):
        try:
            podman_exec(["rm", "-f", self.path], timeout=30)
        except Exception:
            pass
        return False


def broker_ready():
    try:
        tool("kafka-topics", "--list", timeout=60)
        return True
    except Exception:
        return False


def wait_ready(timeout=300):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if broker_ready():
            return True
        time.sleep(3)
    return False


def require_broker(timeout=240):
    """True when the broker answers. A broker that is (re)starting, for
    example right after a restart of the pod, is waited for."""
    if broker_ready():
        return True
    if unit_state("broker") in ("activating", "active", "reloading"):
        log("Waiting for the Kafka broker to start")
        return wait_ready(timeout)
    return False


# Topics

TOPIC_LINE_RE = re.compile(r"^Topic:\s*(\S+)\s.*PartitionCount:\s*(\d+)\s.*ReplicationFactor:\s*(\d+)(?:\s.*Configs:\s*(.*))?$")


def describe_topics(names=None):
    """{name: {name, partitions, replication_factor, configs}} of the user
    topics (not the internal ones starting with "__")"""
    args = ["--describe", "--exclude-internal"]
    for name in names or []:
        args += ["--topic", name]
    try:
        out = tool("kafka-topics", *args)
    except ToolError:
        if names:
            # A missing topic makes --describe fail: describe them all
            return {k: v for k, v in describe_topics().items() if k in names}
        raise
    topics = {}
    for line in out.splitlines():
        m = TOPIC_LINE_RE.match(line.strip())
        if not m:
            continue
        configs = {}
        for item in (m.group(4) or "").split(","):
            if "=" in item:
                key, value = item.split("=", 1)
                configs[key.strip()] = value.strip()
        topics[m.group(1)] = {
            "name": m.group(1),
            "partitions": int(m.group(2)),
            "replication_factor": int(m.group(3)),
            "configs": configs,
        }
    return topics


def retention_hours_of(topic):
    value = topic.get("configs", {}).get("retention.ms")
    try:
        ms = int(value)
    except (TypeError, ValueError):
        return env_int("KAFKA_RETENTION_HOURS")
    return -1 if ms < 0 else ms // 3600000


def ensure_topic(name, partitions=None, retention_hours=None, existing=None):
    """Create a topic if missing; increase its partitions and set its
    retention if requested. Partitions never decrease."""
    existing = existing if existing is not None else describe_topics([name])
    current = existing.get(name)
    configs = []
    if retention_hours:
        ms = int(retention_hours) * 3600000
        configs = [f"retention.ms={ms}", f"segment.ms={roll_hours(int(retention_hours)) * 3600000}"]
    if not current:
        args = ["--create", "--if-not-exists", "--topic", name, "--partitions", str(partitions or 1),
                "--replication-factor", "1"]
        for config in configs:
            args += ["--config", config]
        tool("kafka-topics", *args)
        log(f"Topic {name} created")
        return
    if partitions and int(partitions) > current["partitions"]:
        tool("kafka-topics", "--alter", "--topic", name, "--partitions", str(partitions))
        log(f"Topic {name}: partitions increased to {partitions}")
    if configs:
        tool("kafka-configs", "--alter", "--entity-type", "topics", "--entity-name", name,
             "--add-config", ",".join(configs))


# SCRAM users

def set_scram(username, password):
    content = f"{SCRAM_MECHANISM}=iterations={SCRAM_ITERATIONS},password={password}\n"
    with SecretFile(content) as path:
        tool("kafka-configs", "--alter", "--entity-type", "users", "--entity-name", username,
             "--add-config-file", path)


def scram_users():
    out = tool("kafka-configs", "--describe", "--entity-type", "users")
    return set(re.findall(r"SCRAM credential configs for user-principal '([^']+)'", out))


def disable_scram(username):
    """Revoke the SCRAM credential of a user by replacing it with a random
    password nobody knows. It is never deleted: Kafka 4.4.0 can drop every
    SCRAM credential when it replays a credential removal at start
    (ScramDelta.apply detaches the user map of a mechanism that becomes
    empty while the changes are applied in hash order). Returns True if
    the user existed."""
    if username not in scram_users():
        return False
    set_scram(username, new_password())
    return True


# ACLs

ACL_RESOURCE_RE = re.compile(r"ResourcePattern\(resourceType=(\w+), name=(.*), patternType=(\w+)\)")
ACL_ENTRY_RE = re.compile(r"\(principal=(\S+), host=(\S+), operation=(\w+), permissionType=(\w+)\)")
RESOURCE_OPTS = {"TOPIC": "--topic", "GROUP": "--group", "TRANSACTIONAL_ID": "--transactional-id"}


def camel(name):
    return "".join(part.capitalize() for part in name.split("_"))


def list_acls(username):
    """Set of (resource_type, name, pattern_type, operation, permission)"""
    out = tool("kafka-acls", "--list", "--principal", f"User:{username}")
    result = set()
    resource = None
    for line in out.splitlines():
        m = ACL_RESOURCE_RE.search(line)
        if m:
            resource = m.groups()
            continue
        m = ACL_ENTRY_RE.search(line)
        if m and resource and m.group(1) == f"User:{username}":
            result.add((resource[0], resource[1], resource[2], m.group(3), m.group(4)))
    return result


def desired_acls(produce, consume, group_prefix):
    acls = set()
    for topic in produce:
        acls |= {("TOPIC", topic, "LITERAL", "WRITE", "ALLOW"), ("TOPIC", topic, "LITERAL", "DESCRIBE", "ALLOW")}
    for topic in consume:
        acls |= {("TOPIC", topic, "LITERAL", "READ", "ALLOW"), ("TOPIC", topic, "LITERAL", "DESCRIBE", "ALLOW")}
    if consume and group_prefix:
        acls.add(("GROUP", group_prefix, "PREFIXED", "READ", "ALLOW"))
    return acls


def acl_change(action, username, acls):
    """Add or remove ACLs, one tool run per resource pattern and permission"""
    groups = {}
    for rtype, name, ptype, op, perm in acls:
        groups.setdefault((rtype, name, ptype, perm), []).append(op)
    for (rtype, name, ptype, perm), ops in sorted(groups.items()):
        if rtype == "CLUSTER":
            target = ["--cluster"]
        elif rtype in RESOURCE_OPTS:
            target = [RESOURCE_OPTS[rtype], name]
        else:
            warning(f"Skipping an ACL on an unsupported resource type {rtype}")
            continue
        who = "--allow-principal" if perm == "ALLOW" else "--deny-principal"
        args = [f"--{action}", who, f"User:{username}", "--resource-pattern-type", ptype.lower(), *target]
        for op in sorted(ops):
            args += ["--operation", camel(op)]
        if action == "remove":
            args.append("--force")
        tool("kafka-acls", *args)


def apply_acls(username, wanted):
    current = list_acls(username)
    stale = current - wanted
    missing = wanted - current
    if stale:
        acl_change("remove", username, stale)
    if missing:
        acl_change("add", username, missing)
    return {"added": len(missing), "removed": len(stale)}


def grant_user(username, password, topics, produce, consume, group_prefix):
    """Create the topics, set the SCRAM credential and the ACLs of a user.
    topics: [{name, partitions, retention_hours}]"""
    existing = describe_topics()
    for topic in topics:
        ensure_topic(topic["name"], topic.get("partitions"), topic.get("retention_hours"), existing)
    set_scram(username, password)
    return apply_acls(username, desired_acls(produce, consume, group_prefix))


def revoke_user(username):
    acls = list_acls(username)
    if acls:
        acl_change("remove", username, acls)
    disabled = disable_scram(username)
    return disabled or bool(acls)


# ---------------------------------------------------------------------------
# Client registry (no secrets): state/clients.json
# ---------------------------------------------------------------------------

CLIENTS_FILE = "clients.json"


def load_clients():
    try:
        with open(state_path(CLIENTS_FILE)) as fp:
            return json.load(fp)
    except (FileNotFoundError, ValueError):
        return {}


def save_clients(clients):
    write_file(state_path(CLIENTS_FILE), json.dumps(clients, indent=2, sort_keys=True) + "\n", 0o644)


def client_username(client_id):
    return CLIENT_PREFIX + client_id


# ---------------------------------------------------------------------------
# Service record
# ---------------------------------------------------------------------------

def publish_record(rdb=None, fire_event=True):
    """Publish the kafka service record. Returns True if it changed."""
    agent = _agent()
    rdb = rdb or agent.redis_connect(privileged=True)
    module_id = env("MODULE_ID")
    key = f"module/{module_id}/srv/tcp/{SERVICE}"
    current = rdb.hgetall(key)
    if not configured():
        rdb.delete(key)
        return bool(current)
    host = local_host()
    port = ports()["client"]
    record = {
        "host": host,
        "port": str(port),
        "bootstrap": f"{host}:{port}",
        "security_protocol": SECURITY_PROTOCOL,
        "sasl_mechanism": ",".join(CLIENT_MECHANISMS),
        "module_id": module_id,
        "node_id": env("NODE_ID"),
        "version": kafka_version(),
    }
    if current == record:
        return False
    trx = rdb.pipeline()
    trx.delete(key)
    trx.hset(key, mapping=record)
    trx.execute()
    if fire_event:
        rdb.publish(f"{env('AGENT_ID')}/event/{EVENT_CHANGED}", json.dumps({
            "key": key,
            "module_id": module_id,
            "module_uuid": env("MODULE_UUID"),
            "node": env("NODE_ID"),
            "host": host,
            "port": str(port),
            "bootstrap": record["bootstrap"],
        }))
    return True


# ---------------------------------------------------------------------------
# Other modules: providers of the pipelines and of the dashboard login
# ---------------------------------------------------------------------------

def providers(service, transport):
    """{module_id: record}"""
    rdb = _agent().redis_connect(use_replica=True)
    return {rec["module_id"]: rec for rec in _agent().list_service_providers(rdb, service, transport)}


def call_module(module_id, action, data):
    import agent.tasks
    ret = agent.tasks.run(agent_id=f"module/{module_id}", action=action, data=data,
                          extra={"isNotificationHidden": True})
    if ret["exit_code"] != 0:
        raise RuntimeError(f"{action} on {module_id} failed (exit code {ret['exit_code']})")
    return ret["output"]


def try_revoke(module_id, what):
    """Best effort revoke-client on a provider module"""
    if not module_id:
        return
    try:
        call_module(module_id, "revoke-client", {})
        log(f"Credentials of the {what} revoked on {module_id}")
    except Exception as ex:
        warning(f"Cannot revoke the {what} credentials on {module_id}: {ex}")


def grant_bridge_credentials():
    """Ask the ns8-nats instance for a NATS user (grant-client) and store
    it. The bridge consumes from its stream with durable consumers."""
    nats = env("BRIDGE_NATS")
    subjects = env_list("BRIDGE_SUBJECTS")
    data = {"subscribe": subjects, "consumer": True}
    if env("BRIDGE_STREAM"):
        data["stream"] = {"name": env("BRIDGE_STREAM"), "subjects": subjects}
    out = call_module(nats, "grant-client", data)
    servers = out.get("servers") or []
    if not servers:
        raise RuntimeError(f"grant-client on {nats} returned no server")
    update_secrets(
        BRIDGE_NATS_USER=check_safe(out["username"], "the NATS user name"),
        BRIDGE_NATS_PASSWORD=check_safe(out["password"], "the NATS password"),
        BRIDGE_NATS_URLS=",".join(check_safe(s, "the NATS URL") for s in servers),
    )
    return grant_marker("bridge")


def grant_archive_credentials():
    """Ask the ns8-seaweedfs instance for S3 credentials on the bucket"""
    s3 = env("ARCHIVE_S3")
    bucket = env("ARCHIVE_BUCKET")
    out = call_module(s3, "grant-client", {"bucket": bucket, "access": "readwrite"})
    update_secrets(
        ARCHIVE_S3_ACCESS_KEY=check_safe(out["access_key"], "the S3 access key"),
        ARCHIVE_S3_SECRET_KEY=check_safe(out["secret_key"], "the S3 secret key"),
        ARCHIVE_S3_ENDPOINT=check_safe(out["endpoint"], "the S3 endpoint"),
        ARCHIVE_S3_REGION=check_safe(out.get("region") or "us-east-1", "the S3 region"),
        ARCHIVE_S3_BUCKET=check_safe(out.get("bucket") or bucket, "the bucket name"),
    )
    return grant_marker("archive")


def grant_marker(component):
    """What the provider credentials were granted for: a change asks for
    new credentials"""
    if component == "bridge":
        parts = [env("MODULE_ID"), env("BRIDGE_NATS"), env("BRIDGE_STREAM"), env("BRIDGE_SUBJECTS")]
    else:
        parts = [env("MODULE_ID"), env("ARCHIVE_S3"), env("ARCHIVE_BUCKET")]
    return sha256("|".join(parts))[:16]


def register_oidc_client():
    """Create or update the OIDC client of the dashboard in the ns8-idp
    realm of the user domain (register-client). Returns {issuer, client_id}."""
    agent = _agent()
    idp = env("KAFBAT_OIDC_PROVIDER")
    domain = env("KAFBAT_OIDC_DOMAIN")
    host = env("KAFBAT_HOST")
    # register-client accepts only a domain bound to the calling module
    rdb = agent.redis_connect(use_replica=True)
    bound = (rdb.hget("cluster/module_domains", env("MODULE_ID")) or "").split()
    if bound != [domain]:
        agent.bind_user_domains([domain], check=True)
    out = call_module(idp, "register-client", {
        "domain": domain,
        "redirect_uris": [f"https://{host}/login/oauth2/code/{OIDC_REGISTRATION}"],
        "post_logout_redirect_uris": [f"https://{host}/"],
        "web_origins": [f"https://{host}"],
    })
    update_secrets(KAFBAT_OIDC_CLIENT_SECRET=out["client_secret"])
    return {"issuer": out["issuer"], "client_id": out["client_id"]}


# ---------------------------------------------------------------------------
# Action helpers
# ---------------------------------------------------------------------------

def validation_error(field, value, err, exit_code=3):
    agent = _agent()
    agent.set_status("validation-failed")
    json.dump([{"field": field, "parameter": field, "value": value, "error": err}], fp=sys.stdout)
    sys.exit(exit_code)


def caller_module():
    """Module ID of the caller, "" for administrators"""
    user = env("AGENT_TASK_USER")
    return user.removeprefix("module/") if user.startswith("module/") else ""


def resolve_client_id(data):
    caller = caller_module()
    requested = (data.get("client_id") or "").strip()
    if caller:
        if requested and requested != caller:
            validation_error("client_id", requested, "client_id_mismatch")
        return caller
    if not requested:
        validation_error("client_id", "", "required")
    if not CLIENT_ID_RE.match(requested):
        validation_error("client_id", requested, "invalid")
    return requested


# ---------------------------------------------------------------------------
# Settings (configure-module, get-configuration): non-secret values in the
# module environment
# ---------------------------------------------------------------------------

BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
SUBJECT_RE = re.compile(r"^[A-Za-z0-9_.*>-]{1,255}$")
STREAM_RE = re.compile(r"^[A-Za-z0-9_-]{0,64}$")
OIDC_MANUAL = "manual"


def current_settings():
    return {
        "retention_hours": env_int("KAFKA_RETENTION_HOURS"),
        "heap_mb": env_int("KAFKA_HEAP_MB"),
        "ui_enabled": env_bool("KAFBAT_ENABLED"),
        "ui_host": env("KAFBAT_HOST"),
        "ui_http2https": env("KAFBAT_HTTP2HTTPS", "1") in ("1", "true", "True"),
        "ui_lets_encrypt": env_bool("KAFBAT_LETS_ENCRYPT"),
        "ui_heap_mb": env_int("KAFBAT_HEAP_MB"),
        "oidc_provider": env("KAFBAT_OIDC_PROVIDER"),
        "oidc_domain": env("KAFBAT_OIDC_DOMAIN"),
        "oidc_issuer": env("KAFBAT_OIDC_ISSUER"),
        "oidc_client_id": env("KAFBAT_OIDC_CLIENT_ID"),
        "oidc_allowed_groups": env_list("KAFBAT_OIDC_ALLOWED_GROUPS"),
        "bridge": {
            "enabled": env_bool("BRIDGE_ENABLED"),
            "nats_module": env("BRIDGE_NATS"),
            "subjects": env_list("BRIDGE_SUBJECTS"),
            "stream": env("BRIDGE_STREAM"),
            "topic": env("BRIDGE_TOPIC", "kumomta.logs"),
            "partitions": int(env("BRIDGE_PARTITIONS", "3")),
            "retention_hours": int(env("BRIDGE_RETENTION_HOURS", "720")),
        },
        "archive": {
            "enabled": env_bool("ARCHIVE_ENABLED"),
            "s3_module": env("ARCHIVE_S3"),
            "bucket": env("ARCHIVE_BUCKET", "kumomta-logs"),
            "topics": env_list("ARCHIVE_TOPICS") or ["kumomta.logs"],
            "batch_count": env_int("ARCHIVE_BATCH_COUNT"),
            "batch_period_minutes": env_int("ARCHIVE_BATCH_PERIOD_MINUTES"),
        },
    }


def merge_settings(data):
    """The settings after configure-module: attributes missing from the
    input keep their current value"""
    settings = current_settings()
    for key, value in data.items():
        if key in ("bridge", "archive"):
            settings[key].update(value)
        elif key in settings:
            settings[key] = value
    return settings


def settings_env(s):
    """Module environment of the settings"""
    b, a = s["bridge"], s["archive"]
    flag = lambda v: "1" if v else "0"  # noqa: E731
    return {
        "KAFKA_RETENTION_HOURS": str(s["retention_hours"]),
        "KAFKA_HEAP_MB": str(s["heap_mb"]),
        "KAFBAT_ENABLED": flag(s["ui_enabled"]),
        "KAFBAT_HOST": s["ui_host"],
        "KAFBAT_HTTP2HTTPS": flag(s["ui_http2https"]),
        "KAFBAT_LETS_ENCRYPT": flag(s["ui_lets_encrypt"]),
        "KAFBAT_HEAP_MB": str(s["ui_heap_mb"]),
        "KAFBAT_OIDC_PROVIDER": s["oidc_provider"],
        "KAFBAT_OIDC_DOMAIN": s["oidc_domain"] if s["oidc_provider"] != OIDC_MANUAL else "",
        "KAFBAT_OIDC_ISSUER": s["oidc_issuer"],
        "KAFBAT_OIDC_CLIENT_ID": s["oidc_client_id"],
        "KAFBAT_OIDC_ALLOWED_GROUPS": ",".join(s["oidc_allowed_groups"]),
        "BRIDGE_ENABLED": flag(b["enabled"]),
        "BRIDGE_NATS": b["nats_module"],
        "BRIDGE_SUBJECTS": ",".join(b["subjects"]),
        "BRIDGE_STREAM": b["stream"],
        "BRIDGE_TOPIC": b["topic"],
        "BRIDGE_PARTITIONS": str(b["partitions"]),
        "BRIDGE_RETENTION_HOURS": str(b["retention_hours"]),
        "ARCHIVE_ENABLED": flag(a["enabled"]),
        "ARCHIVE_S3": a["s3_module"],
        "ARCHIVE_BUCKET": a["bucket"],
        "ARCHIVE_TOPICS": ",".join(a["topics"]),
        "ARCHIVE_BATCH_COUNT": str(a["batch_count"]),
        "ARCHIVE_BATCH_PERIOD_MINUTES": str(a["batch_period_minutes"]),
    }


def user_domains():
    try:
        from agent.ldapproxy import Ldapproxy
        return sorted(Ldapproxy().get_domains_list())
    except Exception as ex:
        warning(f"Cannot list the user domains: {type(ex).__name__}")
        return []


def provider_ids(service, transport):
    try:
        return sorted(providers(service, transport).keys())
    except Exception as ex:
        warning(f"Cannot list the {service} providers: {type(ex).__name__}")
        return []
