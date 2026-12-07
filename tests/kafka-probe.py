#!/usr/bin/env python3

#
# Copyright (C) 2026 Genius Dynamics
# SPDX-License-Identifier: GPL-3.0-or-later
#

#
# Test client: run as the module (runagent -m kafkaN), with the output of
# grant-client on stdin. It starts a throwaway container of the module
# Kafka image on the host network, like a client on another node, and uses
# the Kafka console tools against the advertised bootstrap server
# (SASL_PLAINTEXT, SCRAM-SHA-512). The client configuration reaches the
# container through stdin, never through the command line.
#
# Usage: kafka-probe.py produce|produce-plain|consume|denied TOPIC [COUNT]
# produce-plain authenticates with SASL/PLAIN instead of SCRAM-SHA-512.
# Output: {"ok": bool, ...}
#

import json
import os
import subprocess
import sys
import uuid

op, topic = sys.argv[1], sys.argv[2]
count = int(sys.argv[3]) if len(sys.argv) > 3 else 10
grant = json.load(sys.stdin)
if op == "produce-plain":
    mechanism, module = "PLAIN", "org.apache.kafka.common.security.plain.PlainLoginModule"
else:
    mechanism, module = grant["mechanism"], "org.apache.kafka.common.security.scram.ScramLoginModule"
config = (
    f"security.protocol={grant['security_protocol']}\n"
    f"sasl.mechanism={mechanism}\n"
    f"sasl.jaas.config={module} required "
    f"username=\"{grant['username']}\" password=\"{grant['password']}\";\n"
)
bootstrap = grant["bootstrap_servers"][0]
# A new consumer group every run: it reads the topic from the beginning
group = (grant.get("group_prefix") or grant["client_id"]) + "-probe-" + uuid.uuid4().hex[:8]

if op in ("produce", "produce-plain"):
    records = "".join(json.dumps({"id": f"probe-{i}", "type": "Delivery"}) + "\n" for i in range(count))
    tool = (f"/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server {bootstrap} "
            f"--command-config /tmp/c.properties --topic {topic} --producer-property acks=all")
elif op in ("consume", "denied"):
    records = ""
    tool = (f"/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server {bootstrap} "
            f"--command-config /tmp/c.properties --topic {topic} --group {group} --from-beginning "
            f"--max-messages {count} --timeout-ms 30000")
else:
    sys.exit(2)

# The first three lines of stdin are the client configuration, then the
# records. The read builtin does not read past a line.
script = ("umask 077; for i in 1 2 3; do IFS= read -r line; printf '%s\\n' \"$line\"; done > /tmp/c.properties; "
          + tool)
proc = subprocess.run(
    ["podman", "run", "--rm", "-i", "--network=host", "--entrypoint=/bin/sh",
     "-e", "KAFKA_HEAP_OPTS=-Xmx256m", os.environ["KAFKA_IMAGE"], "-c", script],
    input=config + records, capture_output=True, text=True, timeout=180)
received = [line for line in proc.stdout.splitlines() if line.startswith("{")]
result = {"op": op, "rc": proc.returncode, "received": len(received),
          "stderr": proc.stderr.strip().splitlines()[-3:]}
if op in ("produce", "produce-plain"):
    result["ok"] = proc.returncode == 0 and "ERROR" not in proc.stderr
elif op == "consume":
    result["ok"] = len(received) >= count
else:
    result["ok"] = len(received) == 0 and ("uthoriz" in proc.stderr or "uthentication" in proc.stderr)
print(json.dumps(result))
