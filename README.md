# ns8-kafka

[Apache Kafka](https://kafka.apache.org/) 4.4 event streaming for other
[NethServer 8](https://github.com/NethServer/ns8-core) modules: a single
KRaft node (broker and controller in one process), with SCRAM-SHA-512 (or
PLAIN) client authentication and ACLs, and three optional components:

- **bridge**: copies the messages of NATS JetStream subjects of an
  [ns8-nats](https://github.com/geniusdynamics/ns8-nats) instance into a
  Kafka topic ([Redpanda Connect](https://github.com/redpanda-data/connect));
- **archive**: writes the records of Kafka topics to an S3 bucket of an
  [ns8-seaweedfs](https://github.com/geniusdynamics/ns8-seaweedfs)
  instance, as zstd-compressed JSON lines objects (Redpanda Connect);
- **dashboard**: [Kafbat UI](https://github.com/kafbat/kafka-ui) behind
  Traefik, with OpenID Connect login.

Version 1 runs one broker per instance: there is no multi-broker
clustering and every topic has replication factor 1.

## Architecture

ns8-kafka is the "ultimate" stage of the KumoMTA event pipeline:

```
                         real-time events (JetStream, user/password)
ns8-kumomta ───────────────────────────────────────────▶ ns8-nats
     │                                                      │
     │ full log firehose                                    │ bridge (Redpanda Connect,
     │ (SASL/PLAIN, "direct" mode)                          │ runs in ns8-kafka,
     ▼                                                      ▼ "bridged" mode)
 ns8-kafka ◀────────────────────────────────────────────────┘
     │
     │ archive (Redpanda Connect, runs in ns8-kafka):
     │ batches of ~50000 records or 5 minutes per partition
     ▼
 ns8-seaweedfs S3   <topic>/year=YYYY/month=MM/day=DD/hour=HH/<uuid>.jsonl.zst
```

- In **direct** mode ns8-kumomta produces every log record to Kafka
  itself, with credentials from the `grant-client` action of this module.
- In **bridged** mode ns8-kumomta sends every record to NATS only and holds
  no Kafka credentials; the bridge of this module consumes the KumoMTA
  stream (`KUMOMTA_<MODULE_ID>`, subjects `kumomta.<module_id>.>`) with
  durable JetStream consumers and produces to the topic, keyed by the
  record `id`, so all events of a message land in one partition.
- SeaweedFS never talks to KumoMTA: the archive reads Kafka and writes
  objects to a bucket. The objects can be queried in place by any engine
  that reads Hive-partitioned JSON lines (DuckDB, Trino, Spark...).

Inside the module, everything runs in one rootless pod `kafka`:

| Unit | Container | Role |
|---|---|---|
| `kafka.service` | pod | publishes the client port on the node cluster VPN address and the dashboard port on loopback |
| `kafka-app.service` | `docker.io/apache/kafka:4.4.0` | broker and controller |
| `kafbat-app.service` | `ghcr.io/kafbat/kafka-ui:v1.5.1` | optional dashboard |
| `bridge-app.service` | `docker.io/redpandadata/connect:4.121.0` | optional bridge |
| `archive-app.service` | `docker.io/redpandadata/connect:4.121.0` | optional archive |

Kafka listeners:

| Listener | Address | Security | Users |
|---|---|---|---|
| `CLIENT` | allocated port, published on the cluster VPN address | SASL_PLAINTEXT, SCRAM-SHA-512 or PLAIN | client modules |
| `INTERNAL` | `localhost:9092` inside the pod | SASL_PLAINTEXT, SCRAM-SHA-512 | CLI tools, dashboard, pipelines, inter-broker |
| `CONTROLLER` | `127.0.0.1:9093` inside the pod | SASL_PLAINTEXT, PLAIN | the broker itself (KRaft controllers cannot use SCRAM) |

The `StandardAuthorizer` is on with `allow.everyone.if.no.acl.found=false`:
the module admin `ns8admin` is the only super user, every other user has
only the ACLs this module gives it. The module formats the storage itself
before the first start (`kafka-storage.sh format --add-scram`), because the
image entrypoint does not add SCRAM credentials. Topics are never created
automatically by producers (`auto.create.topics.enable=false`).

The client port is reachable from the cluster VPN only: the cluster network
is in the trusted firewall zone and no public port is opened. The traffic
is not encrypted by Kafka; it travels in the WireGuard tunnel between
nodes.

### SASL/PLAIN on the client listener

The client listener accepts SCRAM-SHA-512 and PLAIN with the same users and
passwords. PLAIN exists because some clients cannot do SCRAM: the
librdkafka bundled with KumoMTA is built without OpenSSL and libsasl2, so it
supports PLAIN only (and no zstd compression: KumoMTA uses lz4).

Trade-offs, accepted because the listener is reachable from the WireGuard
cluster VPN only:

- PLAIN sends the password in clear inside the SASL_PLAINTEXT connection
  (the VPN encrypts it between nodes).
- The broker checks PLAIN passwords in clear, so it must know them: the
  passwords of the clients are kept in the 0600 file
  `state/plain-users.env` and in the 0600 env file of the broker, never in
  reader output. SCRAM alone would need only the salted keys.
- Kafka reads the PLAIN users (listener JAAS configuration) only at start:
  per-listener JAAS settings are not dynamically reconfigurable. Every
  `grant-client` and `revoke-client` therefore restarts the broker (about
  15 seconds); clients reconnect by themselves. Grants happen when a client
  module is configured, not in normal operation.

Only Apache-2.0 components of Redpanda Connect are used: `nats_jetstream`
input, `kafka_franz` input and output, `aws_s3` output.

## Install

    add-module ghcr.io/geniusdynamics/kafka:latest 1

## Configure

    api-cli run module/kafka1/configure-module --data '{"retention_hours": 168, "heap_mb": 512}'

All attributes are optional: an attribute missing from the input keeps its
current value, so `{}` starts the broker with the defaults.

| Attribute | Default | Meaning |
|---|---|---|
| `retention_hours` | 168 | default retention of the topics (`log.retention.hours`) |
| `heap_mb` | 512 | JVM heap of the broker. Kafka also uses the free memory of the node as page cache: 512 MiB fits small nodes, raise it for heavy traffic |
| `ui_enabled` | false | run the Kafbat UI dashboard |
| `ui_host`, `ui_http2https`, `ui_lets_encrypt` | | Traefik route of the dashboard |
| `ui_heap_mb` | 256 | JVM heap of the dashboard |
| `oidc_provider` | | module ID of an ns8-idp instance, or `manual` |
| `oidc_domain` | | with ns8-idp: user domain of the realm |
| `oidc_issuer`, `oidc_client_id`, `oidc_client_secret` | | with `manual` (the secret is write-only) |
| `oidc_allowed_groups` | [] | groups allowed to use the dashboard |
| `bridge` | disabled | see below |
| `archive` | disabled | see below |

Read the configuration (no secrets) and the state:

    api-cli run module/kafka1/get-configuration
    api-cli run module/kafka1/get-kafka-status
    api-cli run module/kafka1/list-topics
    api-cli run module/kafka1/list-clients

### Dashboard

The dashboard is off by default and is never exposed without
authentication: turning it on needs `ui_host` and an OIDC provider.

- **ns8-idp** (`oidc_provider` = its module ID, for example `idp1`): the
  module binds the user domain `oidc_domain` and registers its OIDC client
  in the realm of that domain with the `register-client` action of
  ns8-idp (role `clientadm`). The client ID is the module ID. When ns8-idp
  raises `service-oidc-changed`, the client is registered again.

      api-cli run module/kafka1/configure-module --data '{"ui_enabled": true, "ui_host": "kafka.example.org", "oidc_provider": "idp1", "oidc_domain": "ad.example.org", "oidc_allowed_groups": ["kafka-admins"]}'

- **manual** (ns8-keycloak, goauthentik, zitadel, any OIDC provider):
  create a confidential client with the redirect URI
  `https://<ui_host>/login/oauth2/code/ns8` and pass `oidc_issuer`,
  `oidc_client_id` and `oidc_client_secret`.

Without `oidc_allowed_groups` every user who can log in to the provider
has full access to the dashboard (it connects to Kafka as the module
admin). With it, only users whose token carries one of the groups in the
`groups` claim are allowed: configure the provider to send that claim.

### Bridge

```
api-cli run module/kafka1/configure-module --data '{
  "bridge": {
    "enabled": true,
    "nats_module": "nats1",
    "subjects": ["kumomta.kumomta1.>"],
    "stream": "KUMOMTA_KUMOMTA1",
    "topic": "kumomta.logs",
    "partitions": 3,
    "retention_hours": 720
  }
}'
```

The module calls `grant-client` of `nats1` (role `natsclient`) with
`{"subscribe": subjects, "stream": {"name": stream, "subjects": subjects},
"consumer": true}` and stores the returned user in a 0600 file. Each
subject is consumed by a durable consumer named
`<module_id>-bridge-<hash of the subject>` from the beginning of the
stream. The topic is created if missing and the bridge produces to it with
its own SCRAM user `ns8-bridge` (WRITE and DESCRIBE on the topic only),
zstd compression, the record `id` as message key and the NATS subject in
the `nats_subject` header. On `service-nats-changed` of that instance the
credentials are requested again; when the instance is removed the bridge
is turned off.

### Archive

```
api-cli run module/kafka1/configure-module --data '{
  "archive": {
    "enabled": true,
    "s3_module": "seaweedfs1",
    "bucket": "kumomta-logs",
    "topics": ["kumomta.logs"]
  }
}'
```

The module calls `grant-client` of `seaweedfs1` (role `s3client`) with
`{"bucket": bucket, "access": "readwrite"}`. The archive consumes the
topics in the consumer group `<module_id>-archive` as the SCRAM user
`ns8-archive` (READ and DESCRIBE on the topics, READ on the group), batches
the records of each partition (`batch_count`, default 50000, or
`batch_period_minutes`, default 5), joins them as JSON lines, compresses
them with zstd and writes one object per batch:

    <topic>/year=YYYY/month=MM/day=DD/hour=HH/<uuid>.jsonl.zst

The date is the Kafka timestamp of the first record of the batch, in UTC.
S3 requests use path-style URLs. Offsets are committed after the object is
written: delivery is at least once. On `service-s3-changed` of that
instance the credentials are requested again; when the instance is removed
the archive is turned off.

## Client contract

Service discovery: `module/<module_id>/srv/tcp/kafka` (no secrets)

| Field | Example |
|---|---|
| `host` | `10.5.4.1` (cluster VPN address of the node) |
| `port` | `20001` |
| `bootstrap` | `10.5.4.1:20001` |
| `security_protocol` | `SASL_PLAINTEXT` |
| `sasl_mechanism` | `SCRAM-SHA-512,PLAIN` (accepted mechanisms, SCRAM preferred) |
| `module_id`, `node_id`, `version` | `kafka1`, `1`, `4.4.0` |

When the record changes (configuration, VPN address change) the module
raises `service-kafka-changed` with `{key, module_id, module_uuid, node,
host, port, bootstrap}`.

```python
rdb = agent.redis_connect(use_replica=True)
kafka = agent.list_service_providers(rdb, "kafka", "tcp")
```

A client module declares `kafka@any:kafkaclient` in its
`org.nethserver.authorizations` label and calls `grant-client`. Its client
ID is always its own module ID (an administrator can pass `client_id`):

```python
response = agent.tasks.run(agent_id="module/kafka1", action="grant-client", data={
    "topics": [{"name": "kumomta.logs", "partitions": 3, "retention_hours": 720}],
    "produce": ["kumomta.logs"],
    "consume": [],
    "group_prefix": "",
})
agent.assert_exp(response["exit_code"] == 0)
# {"client_id": "kumomta1", "username": "ns8c-kumomta1", "password": "...",
#  "mechanism": "SCRAM-SHA-512", "mechanisms": ["SCRAM-SHA-512", "PLAIN"],
#  "security_protocol": "SASL_PLAINTEXT",
#  "bootstrap_servers": ["10.5.4.1:20001"],
#  "topics": [{"name": "kumomta.logs", "partitions": 3, "retention_hours": 720}],
#  "produce": ["kumomta.logs"], "consume": [], "group_prefix": ""}
```

- `topics`: created if missing. `partitions` only increases an existing
  topic, `retention_hours` sets its retention.
- `produce`: WRITE and DESCRIBE on each topic.
- `consume`: READ and DESCRIBE on each topic, and READ on the consumer
  groups whose name starts with `group_prefix` (default: the client ID).
- Topics in `produce` or `consume` must exist or be listed in `topics`.
- The user can authenticate with SCRAM-SHA-512 (`mechanism`, preferred) or
  PLAIN, with the same password (`mechanisms`).
- Every call rotates the password; the previous one stops working. The
  password appears only in this output: store it in a 0600 file. Kafka
  keeps the salted SCRAM keys; the PLAIN copy stays in 0600 files of this
  module (see above). The call restarts the broker to load the PLAIN user.
- Transactional producers are not covered by the ACLs of v1 (no
  TRANSACTIONAL_ID permissions).

`revoke-client` removes the PLAIN user and the ACLs, and replaces the SCRAM
credential with a random password nobody knows (the topics and their data
are kept). The SCRAM credential is not deleted on purpose: Kafka 4.4.0 can
lose every SCRAM credential, the admin's included, when it replays a
credential removal at the next start (`ScramDelta.apply` detaches the user
map of a mechanism that becomes empty while it applies the changes in hash
order). The module also revokes a client when it receives the
`module-removed` event of that module. `list-clients` (readers) lists
client IDs, users, topics and group prefixes, never passwords.

librdkafka with SCRAM support:

```
bootstrap.servers = 10.5.4.1:20001
security.protocol = SASL_PLAINTEXT
sasl.mechanism    = SCRAM-SHA-512
sasl.username     = ns8c-kumomta1
sasl.password     = <password>
compression.type  = zstd
```

KumoMTA (librdkafka without OpenSSL and libsasl2): `sasl.mechanism = PLAIN`
and `compression.type = lz4`, the rest unchanged.

Java clients:

```
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="ns8c-kumomta1" password="<password>";
```

## Secrets

- The admin password, the SCRAM passwords of the pipelines and the
  credentials obtained from ns8-nats, ns8-seaweedfs and ns8-idp live in
  `state/secrets.env` (0600); the PLAIN passwords of the clients in
  `state/plain-users.env` (0600). They reach the containers through 0600 env
  files rendered at each start and, in the broker container, 0600 files
  under `/tmp/ns8`.
- No secret goes to the module environment, Redis, a command line or the
  logs. The Kafka CLI tools use `--command-config` and
  `--add-config-file`; the storage format passes its arguments in a Java
  argument file; its output, which contains the SCRAM keys, is filtered.
- Reader actions (`get-*`, `list-*`) never return secrets: only
  `oidc_client_secret_set`.

## Backup, restore and clone

The backup holds `state/secrets.env`, `state/plain-users.env`, the client
registry `state/clients.json`, the module environment and, from the `kafka-data`
volume, only the **KRaft metadata log** (`__cluster_metadata-0`) and
`meta.properties`. The message data is **not** backed up:

- Kafka is a stream buffer with a limited retention: its segments can be
  large and change all the time, so a file-level copy is big and of
  little value;
- the archive pipeline keeps a long-term copy of the records in S3, which
  has its own backup.

The metadata log holds the topics and their settings, the SCRAM users and
the ACLs. A restored instance therefore has the same topics, clients and
credentials: clients keep working with their passwords, the partitions
start empty and the committed consumer offsets are gone (the archive
starts again from the beginning of the new data). The pipelines and the
dashboard ask their providers for new credentials, since the restored
instance has a new module ID. Let's Encrypt is turned off after a restore
or a clone: turn it on again once the DNS points to the new node.

A clone copies everything, message data included.

## Uninstall

    remove-module --no-preserve kafka1

The pipeline credentials are given back to ns8-nats and ns8-seaweedfs, and
client modules lose their Kafka users with the module.

## Debug

    runagent -m kafka1 systemctl --user status kafka.service kafka-app.service
    runagent -m kafka1 podman logs --tail 100 kafka-app

Run the Kafka tools as the admin inside the broker container:

    runagent -m kafka1 podman exec kafka-app /opt/kafka/bin/kafka-topics.sh \
        --bootstrap-server localhost:9092 --command-config /tmp/ns8/admin.properties --describe

    runagent -m kafka1 podman exec kafka-app /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server localhost:9092 --command-config /tmp/ns8/admin.properties --describe --all-groups

## Testing

    ./test-module.sh <NODE_ADDR> ghcr.io/geniusdynamics/kafka:latest

The [Robot Framework](https://robotframework.org/) suite installs the
module, configures it, grants a client, produces and consumes records with
the Kafka console tools of the module image from a container on the host
network (like a client on another node), with SCRAM-SHA-512 and with
SASL/PLAIN, checks the ACLs, where the clear password is stored, the
revocation, and removes the module.

## UI translation

Translated with [Weblate](https://hosted.weblate.org/projects/ns8/).
