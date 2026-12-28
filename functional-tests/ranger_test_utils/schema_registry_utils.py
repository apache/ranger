# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
Schema Registry helpers for Ranger functional-tests.

There is no Schema Registry container, so access is authorized through the Ranger PDP
(``POST /authz/v1/authorize``), which downloads the policies and the service-def of a service
from Ranger Admin and evaluates them with the same policy engine a plugin uses.
"""

import copy
import json
import os
import time

import pytest
import requests

from ranger_test_utils.hive_utils import ADMIN_CONTAINER, get_docker_client
from ranger_test_utils.utils import (
    PUBLIC_V2_BASE,
    SERVICE_URL,
    assert_http_ok,
    get_test_logger,
)

logger = get_test_logger(__name__)

SERVICE_DEF_NAME = "schema-registry"
SERVICE_DEF_URL = PUBLIC_V2_BASE + "/servicedef/name/" + SERVICE_DEF_NAME

# "create", "update" and "delete" imply "read"
IMPLYING_ACCESS_TYPES = ["create", "update", "delete"]
IMPLIED_ACCESS_TYPE = "read"

# Ranger PDP (published by docker-compose.ranger-pdp.yml). The docker PDP trusts the
# x-awc-username header; the "ranger" caller is a delegation user for every service.
PDP_URL = os.environ.get("PDP_URL", "http://localhost:6500")
PDP_AUTHORIZE_URL = PDP_URL + "/authz/v1/authorize"
PDP_CALLER_HEADER = "x-awc-username"
PDP_CALLER = os.environ.get("PDP_CALLER", "ranger")

# The PDP polls Ranger Admin for policy changes (30s by default).
PDP_POLICY_PROPAGATION_TIMEOUT_SEC = 150
PDP_POLL_INTERVAL_SEC = 5

# Java patch that adds the implied grants to the stored service-def (run by setup on upgrade).
PATCH_CLASS = "org.apache.ranger.patch.PatchForSchemaRegistryServiceDefUpdate_J10075"
ADMIN_WEBAPP_DIR = "/opt/ranger/admin/ews/webapp"
ADMIN_HOME_DIR = "/opt/ranger/admin"

ALLOW = "ALLOW"
DENY = "DENY"


def _container_running(name):
    try:
        container = get_docker_client().containers.get(name)
    except Exception:
        return False
    container.reload()
    return container.status == "running"


def preflight_schema_registry_stack(session):
    """Skip tests when Ranger Admin, the PDP or the schema-registry service-def is unavailable."""
    if not _container_running(ADMIN_CONTAINER):
        pytest.skip(
            "Schema Registry functional-tests need the running container "
            + ADMIN_CONTAINER
            + ". Run ./run-tests.sh postgres schemaregistry from functional-tests/."
        )
    try:
        health = requests.get(PDP_URL + "/health/ready", timeout=10)
        reason = "HTTP " + str(health.status_code)
        pdp_ready = health.status_code == 200
    except requests.RequestException as exc:
        reason = str(exc)
        pdp_ready = False
    if not pdp_ready:
        pytest.skip(
            "Ranger PDP is not ready at " + PDP_URL + " (" + reason + "). "
            "Run ./run-tests.sh postgres schemaregistry from functional-tests/."
        )
    response = session.get(SERVICE_DEF_URL)
    if response.status_code != 200:
        pytest.skip(
            "Service-def "
            + SERVICE_DEF_NAME
            + " not found in Ranger Admin (HTTP "
            + str(response.status_code)
            + ")."
        )


# --- service-def ---


def get_service_def(session):
    response = session.get(SERVICE_DEF_URL)
    assert_http_ok(response, 200, "GET service-def " + SERVICE_DEF_NAME, SERVICE_DEF_URL)
    return response.json()


def put_service_def(session, service_def):
    response = session.put(SERVICE_DEF_URL, json=service_def)
    assert_http_ok(response, 200, "PUT service-def " + SERVICE_DEF_NAME, SERVICE_DEF_URL)
    return response.json()


def implied_grants_by_access_type(service_def):
    """{access type name: sorted implied grants} of a service-def."""
    return {
        access_type["name"]: sorted(access_type.get("impliedGrants") or [])
        for access_type in service_def["accessTypes"]
    }


def without_implied_grants(service_def):
    """Copy of the service-def as an installation that predates the implied grants has it stored."""
    ret = copy.deepcopy(service_def)
    for access_type in ret["accessTypes"]:
        access_type["impliedGrants"] = []
    return ret


def has_implied_grants(service_def):
    grants = implied_grants_by_access_type(service_def)
    return all(grants.get(name) == [IMPLIED_ACCESS_TYPE] for name in IMPLYING_ACCESS_TYPES)


def run_schema_registry_patch():
    """
    Run the service-def patch inside the Ranger Admin container, the way setup runs a Java patch
    on upgrade. Returns (exit_code, output).
    """
    webapp = ADMIN_WEBAPP_DIR
    classpath = ":".join(
        [
            webapp + "/WEB-INF/classes/conf",
            webapp + "/WEB-INF/classes/lib/*",
            webapp + "/WEB-INF",
            webapp + "/META-INF",
            webapp + "/WEB-INF/lib/*",
            webapp + "/WEB-INF/classes",
            webapp + "/WEB-INF/classes/META-INF",
            "/usr/share/java/*",
        ]
    )
    command = (
        "cd "
        + ADMIN_HOME_DIR
        + " && java -Xmx512m -Dlogdir=/tmp -Dlog4j.configurationFile=file:"
        + webapp
        + "/WEB-INF/log4j2.properties -cp '"
        + classpath
        + "' "
        + PATCH_CLASS
    )
    logger.info("Running %s in container %s", PATCH_CLASS, ADMIN_CONTAINER)
    container = get_docker_client().containers.get(ADMIN_CONTAINER)
    exit_code, output = container.exec_run(["bash", "-c", command])
    output = output.decode(errors="replace") if output else ""
    logger.info("Patch exit code=%s", exit_code)
    return exit_code, output


def ensure_implied_grants_applied(session):
    """Run the patch if the stored service-def does not have the implied grants yet."""
    if not has_implied_grants(get_service_def(session)):
        exit_code, output = run_schema_registry_patch()
        assert exit_code == 0, "Patch failed with exit code " + str(exit_code) + ": " + output
    assert has_implied_grants(get_service_def(session)), (
        "Implied grants are not present in the stored " + SERVICE_DEF_NAME + " service-def"
    )


# --- service and policies ---


def build_service_payload(name):
    return {
        "name": name,
        "type": SERVICE_DEF_NAME,
        "isEnabled": True,
        "description": "schema registry functional test service",
        "configs": {
            "schema.registry.url": "http://localhost:9090/api/v1",
            "schema-registry.authentication": "NONE",
        },
    }


def create_service(session, name):
    payload = build_service_payload(name)
    response = session.post(SERVICE_URL, json=payload)
    assert_http_ok(response, (200, 201), "Create schema-registry service " + name, SERVICE_URL)
    return response.json()["id"]


def get_service(session, name):
    url = SERVICE_URL + "name/" + name
    response = session.get(url)
    assert_http_ok(response, 200, "GET service " + name, url)
    return response.json()


def _policy_items(entries):
    """[(user, [access types])] -> policy items."""
    return [
        {
            "accesses": [{"type": access_type, "isAllowed": True} for access_type in access_types],
            "users": [user],
            "delegateAdmin": False,
        }
        for user, access_types in (entries or [])
    ]


def build_policy_payload(service_name, policy_name, group, schema, allow=None, deny=None):
    """
    Policy on schema-group=<group>, schema-metadata=<schema>.
    allow and deny are lists of (user, [access types]).
    """
    return {
        "service": service_name,
        "name": policy_name,
        "isEnabled": True,
        "isAuditEnabled": True,
        "resources": {
            "schema-group": {"values": [group], "isExcludes": False, "isRecursive": False},
            "schema-metadata": {"values": [schema], "isExcludes": False, "isRecursive": False},
        },
        "policyItems": _policy_items(allow),
        "denyPolicyItems": _policy_items(deny),
    }


def create_policy(session, payload):
    url = PUBLIC_V2_BASE + "/policy"
    response = session.post(url, json=payload)
    assert_http_ok(response, (200, 201), "Create policy " + payload["name"], url)
    return response.json()["id"]


def policy_signature(policy):
    """What a policy grants: used to prove that a service-def update leaves policies as they are."""
    keys = ["name", "service", "isEnabled", "resources", "policyItems", "denyPolicyItems", "allowExceptions", "denyExceptions"]
    return json.dumps({key: policy.get(key) for key in keys}, sort_keys=True)


def policy_signatures(policies):
    return sorted(policy_signature(policy) for policy in policies)


# --- authorization through the PDP ---


def pdp_decision(user, access_type, service_name, group, schema):
    """ALLOW or DENY for one access on schema-group/schema-metadata, evaluated by the Ranger PDP."""
    body = {
        "requestId": "sr-" + user + "-" + access_type,
        "user": {"name": user},
        "access": {
            "resource": {"name": "schema-metadata:" + group + "/" + schema},
            "permissions": [access_type],
        },
        "context": {"serviceType": SERVICE_DEF_NAME, "serviceName": service_name},
    }
    response = requests.post(
        PDP_AUTHORIZE_URL,
        json=body,
        headers={PDP_CALLER_HEADER: PDP_CALLER, "Content-Type": "application/json"},
        timeout=30,
    )
    assert_http_ok(response, 200, "PDP authorize " + user + " " + access_type, PDP_AUTHORIZE_URL)
    return response.json()["decision"]


def wait_for_pdp_decision(user, access_type, service_name, group, schema, expected):
    """
    Poll the PDP until it returns the expected decision, which means it has downloaded the latest
    policies and service-def from Ranger Admin. Fails if that does not happen in time.
    """
    deadline = time.time() + PDP_POLICY_PROPAGATION_TIMEOUT_SEC
    decision = None
    while True:
        decision = pdp_decision(user, access_type, service_name, group, schema)
        if decision == expected:
            logger.info("PDP decision for %s %s is %s", user, access_type, decision)
            return
        if time.time() >= deadline:
            break
        time.sleep(PDP_POLL_INTERVAL_SEC)
    raise AssertionError(
        "PDP did not return "
        + expected
        + " for "
        + user
        + " "
        + access_type
        + " on "
        + group
        + "/"
        + schema
        + " within "
        + str(PDP_POLICY_PROPAGATION_TIMEOUT_SEC)
        + "s; last decision="
        + str(decision)
    )
