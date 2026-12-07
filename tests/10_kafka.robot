*** Settings ***
Documentation    Single node broker: install, configure, client credentials,
...              produce and consume with the Kafka console tools,
...              revocation, removal.
Library    SSHLibrary
Library    String
Library    Collections
Resource    kafka.resource

*** Variables ***
${module_id}    ${EMPTY}
${topic}        robot.events

*** Test Cases ***
Install kafka
    ${mid} =    Install Kafka
    Set Suite Variable    ${module_id}    ${mid}
    Copy Probe

Grant is refused before configuration
    Action Should Fail    ${module_id}    grant-client    {"client_id": "robot"}

Configure the broker
    Run Action    ${module_id}    configure-module    {"retention_hours": 24, "heap_mb": 384}
    ${config} =    Run Action    ${module_id}    get-configuration
    Should Be True    ${config}[configured]
    Should Be Equal As Integers    ${config}[retention_hours]    24
    Should Be Equal As Integers    ${config}[heap_mb]    384
    Should Not Be True    ${config}[ui_enabled]
    Should Not Be True    ${config}[bridge][enabled]
    Should Not Be True    ${config}[archive][enabled]
    Should Not Contain    ${config}    password

Status reports a ready broker
    ${status} =    Run Action    ${module_id}    get-kafka-status
    Should Be True    ${status}[configured]
    Should Be True    ${status}[broker][ready]
    Should Be Equal    ${status}[broker][state]    active

Service record is published without secrets
    ${output} =    Execute Command    redis-cli hgetall module/${module_id}/srv/tcp/kafka
    Should Contain    ${output}    SCRAM-SHA-512,PLAIN
    Should Contain    ${output}    SASL_PLAINTEXT
    Should Not Contain    ${output}    password

Client listener is published on the VPN address only
    ${config} =    Run Action    ${module_id}    get-configuration
    ${output} =    Execute Command    ss -Htln 'sport = :${config}[port]' | awk '{print $4}' | sort -u
    @{addresses} =    Split To Lines    ${output}
    Should Contain    ${addresses}    ${config}[host]:${config}[port]
    Length Should Be    ${addresses}    1

Grant client credentials
    ${grant} =    Grant Client    ${module_id}    {"client_id": "robot", "topics": [{"name": "${topic}", "partitions": 3, "retention_hours": 48}], "produce": ["${topic}"], "consume": ["${topic}"]}
    Should Be Equal    ${grant}[username]    ns8c-robot
    Should Be Equal    ${grant}[mechanism]    SCRAM-SHA-512
    Should Contain    ${grant}[mechanisms]    PLAIN
    Should Be Equal    ${grant}[security_protocol]    SASL_PLAINTEXT
    Should Be Equal As Integers    ${grant}[password_length]    64
    Should Be Equal As Integers    ${grant}[topics][0][partitions]    3
    Should Be Equal As Integers    ${grant}[topics][0][retention_hours]    48
    ${clients} =    Run Action    ${module_id}    list-clients
    Should Be Equal    ${clients}[clients][0][client_id]    robot
    ${topics} =    Run Action    ${module_id}    list-topics
    Should Be Equal    ${topics}[topics][0][name]    ${topic}

Client can produce and consume
    ${result} =    Probe    ${module_id}    produce    ${topic}    10
    Should Be True    ${result}[ok]    ${result}
    ${result} =    Probe    ${module_id}    consume    ${topic}    10
    Should Be True    ${result}[ok]    ${result}

Client can produce with SASL/PLAIN
    # librdkafka builds without SCRAM (KumoMTA) use PLAIN, same credentials
    ${result} =    Probe    ${module_id}    produce-plain    ${topic}    5
    Should Be True    ${result}[ok]    ${result}
    ${result} =    Probe    ${module_id}    consume    ${topic}    15
    Should Be True    ${result}[ok]    ${result}

Client cannot read other topics
    Run Action    ${module_id}    grant-client    {"client_id": "other", "topics": [{"name": "robot.private"}], "produce": ["robot.private"]}
    ${result} =    Probe    ${module_id}    denied    robot.private    1
    Should Be True    ${result}[ok]    ${result}
    Run Action    ${module_id}    revoke-client    {"client_id": "other"}

Password is stored in clear only in the 0600 PLAIN files
    # SASL/PLAIN needs the clear password on the broker side: only the
    # PLAIN users file and the env file of the broker hold it, both 0600.
    # The data volume holds the salted SCRAM keys only.
    Execute Command    python3 -c 'import json; print(json.load(open("/root/kafka-grant.json"))["password"])' > /root/kafka-pw
    ${output} =    Execute Command    grep -rlsF -f /root/kafka-pw /home/${module_id}/.config/state /home/${module_id}/.local/share/containers/storage/volumes | sort
    @{files} =    Split To Lines    ${output}
    @{expected} =    Create List    /home/${module_id}/.config/state/kafka.env    /home/${module_id}/.config/state/plain-users.env
    Lists Should Be Equal    ${files}    ${expected}
    FOR    ${file}    IN    @{files}
        ${mode} =    Execute Command    stat -c %a ${file}
        Should Be Equal    ${mode}    600
    END
    Execute Command    rm -f /root/kafka-pw

Data survives a restart
    Execute Command    runagent -m ${module_id} systemctl --user restart kafka.service
    # The pod is up before the broker: kafka-app is still starting
    Wait Until Keyword Succeeds    180s    5s    Broker Should Be Ready    ${module_id}
    ${result} =    Probe    ${module_id}    consume    ${topic}    10
    Should Be True    ${result}[ok]    ${result}

Revoke client credentials
    ${result} =    Run Action    ${module_id}    revoke-client    {"client_id": "robot"}
    Should Be True    ${result}[revoked]
    ${clients} =    Run Action    ${module_id}    list-clients
    Length Should Be    ${clients}[clients]    0
    ${result} =    Probe    ${module_id}    denied    ${topic}    1
    Should Be True    ${result}[ok]    ${result}

Remove kafka
    ${rc} =    Execute Command    remove-module --no-preserve ${module_id}
    ...    return_rc=True  return_stdout=False
    Should Be Equal As Integers    ${rc}  0
    Execute Command    rm -f /root/kafka-grant.json
