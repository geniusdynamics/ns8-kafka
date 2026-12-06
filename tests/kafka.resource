*** Settings ***
Library    SSHLibrary

*** Keywords ***
Install Kafka
    ${output}  ${rc} =    Execute Command    add-module ${IMAGE_URL} 1
    ...    return_rc=True
    Should Be Equal As Integers    ${rc}  0
    &{output} =    Evaluate    ${output}
    RETURN    ${output.module_id}

Run Action
    [Arguments]    ${module_id}    ${action}    ${data}={}
    ${output}  ${rc} =    Execute Command    api-cli run module/${module_id}/${action} --data '${data}'
    ...    return_rc=True
    Should Be Equal As Integers    ${rc}  0    ${action} on ${module_id} failed
    IF    $output.strip() == '' or $output.strip() == 'null'
        RETURN    ${NONE}
    END
    ${result} =    Evaluate    json.loads($output)    modules=json
    RETURN    ${result}

Action Should Fail
    [Arguments]    ${module_id}    ${action}    ${data}={}
    ${rc} =    Execute Command    api-cli run module/${module_id}/${action} --data '${data}'
    ...    return_rc=True  return_stdout=False
    Should Not Be Equal As Integers    ${rc}  0

Copy Probe
    Put File    ${CURDIR}/kafka-probe.py    /tmp/kafka-probe.py    mode=0644

Grant Client
    [Documentation]    Run grant-client and keep its output (password included) in a
    ...                0600 file of the test node. Returns the output without the password.
    [Arguments]    ${module_id}    ${data}    ${file}=/root/kafka-grant.json
    ${rc} =    Execute Command    umask 077; api-cli run module/${module_id}/grant-client --data '${data}' > ${file}
    ...    return_rc=True  return_stdout=False
    Should Be Equal As Integers    ${rc}  0    grant-client on ${module_id} failed
    ${output} =    Execute Command    python3 -c 'import json,sys; g=json.load(open(sys.argv[1])); g["password_length"]=len(g.pop("password")); print(json.dumps(g))' ${file}
    ${result} =    Evaluate    json.loads($output)    modules=json
    RETURN    ${result}

Probe
    [Documentation]    Run the test client as the module, with the saved grant on stdin
    [Arguments]    ${module_id}    ${op}    ${topic}    ${count}=10    ${file}=/root/kafka-grant.json
    ${output}  ${rc} =    Execute Command    runagent -m ${module_id} python3 /tmp/kafka-probe.py ${op} ${topic} ${count} < ${file}
    ...    return_rc=True
    Should Be Equal As Integers    ${rc}  0    ${output}
    ${result} =    Evaluate    json.loads($output)    modules=json
    RETURN    ${result}

Broker Should Be Ready
    [Arguments]    ${module_id}
    ${status} =    Run Action    ${module_id}    get-kafka-status
    Should Be True    ${status}[broker][ready]    ${status}
