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
Schema Registry implied grants: "create", "update" and "delete" imply "read".

The tests follow what happens to an installation that is upgraded. Its stored schema-registry
service-def has no implied grants, and the existing policies are not touched by the upgrade:

  test_01_01  upgrade: the Java patch adds the implied grants to the stored service-def, the policies
              of the service are refreshed with the new service-def, and the policies do not change
  test_02_01  a policy that allows only "create" also allows "read"
  test_03_01  delete: an allow gives "read"; a deny on "delete" also denies "read"

Access is authorized by the Ranger PDP (/authz/v1/authorize), which evaluates the policies and the
service-def that it downloads from Ranger Admin; there is no Schema Registry container.
"""

import time

import pytest

from ranger_test_utils.hive_utils import list_policies_for_service
from ranger_test_utils.utils import delete_policies_by_id
from ranger_test_utils.schema_registry_utils import (
    ALLOW,
    DENY,
    IMPLIED_ACCESS_TYPE,
    IMPLYING_ACCESS_TYPES,
    build_policy_payload,
    create_policy,
    create_service,
    ensure_implied_grants_applied,
    get_service,
    get_service_def,
    has_implied_grants,
    implied_grants_by_access_type,
    pdp_decision,
    policy_signatures,
    preflight_schema_registry_stack,
    put_service_def,
    run_schema_registry_patch,
    wait_for_pdp_decision,
    without_implied_grants,
)
from ranger_test_utils.utils import (
    SERVICE_URL,
    configure_test_logging,
    create_ranger_admin_session,
    ensure_user_exists,
    get_test_logger,
    log_testcase_begin_for_pytest,
    unique_suffix,
)

pytestmark = pytest.mark.schemaregistry

logger = get_test_logger(__name__)

SUITE = "SCHEMAREGISTRY"

# one user per scenario; USER_WITHOUT_POLICY is not in any policy
USER_CREATE = "sr_user_create"
USER_DELETE = "sr_user_delete"
USER_DENY_DELETE = "sr_user_deny_delete"
USER_READ_ONLY = "sr_user_read_only"
USER_WITHOUT_POLICY = "sr_user_without_policy"

SCHEMA_CREATE = "schema_create_only"
SCHEMA_DELETE = "schema_delete_only"
SCHEMA_DENY_DELETE = "schema_deny_delete"

_admin_session = None
_service_name = None
_service_id = None
_group = None
_policy_ids = []


def _decision(user, access_type, schema):
    return pdp_decision(user, access_type, _service_name, _group, schema)


def _wait(user, access_type, schema, expected):
    wait_for_pdp_decision(user, access_type, _service_name, _group, schema, expected)


def _settled_service_policy_version(min_exclusive=None, timeout_sec=30):
    """
    Policy version of the service once it has stopped changing. Ranger Admin moves the policy
    version after the service-def update has committed, so a read right after the update can still
    see the old value. If min_exclusive is given, wait until the version is above it.
    """
    deadline = time.time() + timeout_sec
    previous = None

    while True:
        current = get_service(_admin_session, _service_name)["policyVersion"]

        if (min_exclusive is None or current > min_exclusive) and current == previous:
            return current

        if time.time() >= deadline:
            return current

        previous = current
        time.sleep(2)


def _own_policy_signatures():
    """Signatures of the policies created by this module (the service may also have default policies)."""
    policies = list_policies_for_service(_admin_session, _service_name)

    return policy_signatures([policy for policy in policies if policy["id"] in _policy_ids])


def setup_module():
    global _admin_session, _service_name, _service_id, _group

    configure_test_logging(module_name=__name__)
    logger.info("=== setup_module: start ===")

    _admin_session = create_ranger_admin_session()
    preflight_schema_registry_stack(_admin_session)

    run_id = unique_suffix(8)
    _service_name = "test_schema_registry_" + run_id
    _group = "group_" + run_id

    for user in (USER_CREATE, USER_DELETE, USER_DENY_DELETE, USER_READ_ONLY):
        ensure_user_exists(_admin_session, user)

    _service_id = create_service(_admin_session, _service_name)
    logger.info("Created service %s id=%s", _service_name, _service_id)

    # policies as they exist before the upgrade; none of them is changed by any test
    _policy_ids.append(
        create_policy(
            _admin_session,
            build_policy_payload(
                _service_name,
                "create only " + run_id,
                _group,
                SCHEMA_CREATE,
                allow=[(USER_CREATE, ["create"])],
            ),
        )
    )
    _policy_ids.append(
        create_policy(
            _admin_session,
            build_policy_payload(
                _service_name,
                "delete only " + run_id,
                _group,
                SCHEMA_DELETE,
                allow=[(USER_DELETE, ["delete"])],
            ),
        )
    )
    # allowed to read and delete, but denied delete; a second user is only allowed to read
    _policy_ids.append(
        create_policy(
            _admin_session,
            build_policy_payload(
                _service_name,
                "deny delete " + run_id,
                _group,
                SCHEMA_DENY_DELETE,
                allow=[(USER_DENY_DELETE, ["read", "delete"]), (USER_READ_ONLY, ["read"])],
                deny=[(USER_DENY_DELETE, ["delete"])],
            ),
        )
    )
    logger.info("=== setup_module: done ===")


def teardown_module():
    if _admin_session is None:
        return
    logger.info("=== teardown_module: start ===")
    try:
        delete_policies_by_id(_admin_session, _policy_ids)
        if _service_id is not None:
            _admin_session.delete(SERVICE_URL + str(_service_id))
    finally:
        # leave Ranger Admin with the implied grants even if a test failed half way through the upgrade
        ensure_implied_grants_applied(_admin_session)
    logger.info("=== teardown_module: done ===")


def test_01_01_upgrade_patch_adds_implied_grants_and_refreshes_policies(request):
    """
    An upgraded installation keeps its stored service-def. The patch adds the implied grants to it,
    the service's policy version moves so that plugins download the new service-def, the policies
    stay exactly as they were, and the patch can run again without changing anything.
    """
    log_testcase_begin_for_pytest(logger, request.node.name, suite=SUITE)

    # an installation that predates the implied grants: stored service-def without them
    stored_before = put_service_def(_admin_session, without_implied_grants(get_service_def(_admin_session)))
    assert not has_implied_grants(stored_before), "service-def should have no implied grants before the upgrade"
    assert all(grants == [] for grants in implied_grants_by_access_type(stored_before).values())

    policies_before = _own_policy_signatures()
    assert len(policies_before) == len(_policy_ids)
    service_version_before = _settled_service_policy_version()
    def_version_before = get_service_def(_admin_session)["version"]

    # before the patch: "create" does not give "read"
    _wait(USER_CREATE, "create", SCHEMA_CREATE, ALLOW)
    assert _decision(USER_CREATE, "read", SCHEMA_CREATE) == DENY, "before the patch, create must not give read"

    # the upgrade
    exit_code, output = run_schema_registry_patch()
    assert exit_code == 0, "Patch process failed with exit code " + str(exit_code) + ": " + output

    # the stored service-def now has the implied grants
    stored_after = get_service_def(_admin_session)
    grants = implied_grants_by_access_type(stored_after)
    for access_type in IMPLYING_ACCESS_TYPES:
        assert grants[access_type] == [IMPLIED_ACCESS_TYPE], access_type + " must imply " + IMPLIED_ACCESS_TYPE
    assert grants[IMPLIED_ACCESS_TYPE] == [], IMPLIED_ACCESS_TYPE + " must not imply anything"
    assert stored_after["version"] > def_version_before, "service-def version must move"

    # the service's policy version moves, so plugins download the new service-def; policies are not changed
    service_version_after = _settled_service_policy_version(min_exclusive=service_version_before)
    assert service_version_after > service_version_before, "policy version of the service must move"
    assert _own_policy_signatures() == policies_before, "the patch must not change any policy"

    # after the refresh: the same policy now allows "read" along with "create"
    _wait(USER_CREATE, "read", SCHEMA_CREATE, ALLOW)
    assert _decision(USER_CREATE, "create", SCHEMA_CREATE) == ALLOW

    # running the patch again (e.g. on the next upgrade) finds nothing to do
    service_version_before_rerun = _settled_service_policy_version()
    logger.info(
        "Service policy version: before upgrade=%s, after upgrade=%s, before second patch run=%s",
        service_version_before, service_version_after, service_version_before_rerun,
    )
    exit_code, output = run_schema_registry_patch()
    assert exit_code == 0, "Second patch run failed with exit code " + str(exit_code) + ": " + output
    assert get_service_def(_admin_session)["version"] == stored_after["version"], "second run must not update the service-def"
    assert implied_grants_by_access_type(get_service_def(_admin_session)) == grants

    # Every start of the Ranger Admin application context, which includes a patch process, also moves
    # the policy version of all services. So the second run moves it by that start alone, and the
    # upgrade run must have moved it by more than that: the service-def update itself refreshes policies.
    service_version_after_rerun = _settled_service_policy_version()
    logger.info("Service policy version after second patch run=%s", service_version_after_rerun)
    upgrade_increase = service_version_after - service_version_before
    start_only_increase = service_version_after_rerun - service_version_before_rerun
    assert upgrade_increase > start_only_increase, (
        "the service-def update must move the policy version by more than a patch process start alone: "
        "upgrade run +" + str(upgrade_increase) + ", second run +" + str(start_only_increase)
    )


def test_02_01_create_allow_implies_read(request):
    """A policy that allows only create also allows read, and nothing else."""
    log_testcase_begin_for_pytest(logger, request.node.name, suite=SUITE)
    ensure_implied_grants_applied(_admin_session)

    _wait(USER_CREATE, "read", SCHEMA_CREATE, ALLOW)

    assert _decision(USER_CREATE, "create", SCHEMA_CREATE) == ALLOW
    assert _decision(USER_CREATE, "read", SCHEMA_CREATE) == ALLOW, "create must imply read"
    assert _decision(USER_CREATE, "update", SCHEMA_CREATE) == DENY, "create must not imply update"
    assert _decision(USER_CREATE, "delete", SCHEMA_CREATE) == DENY, "create must not imply delete"
    assert _decision(USER_WITHOUT_POLICY, "read", SCHEMA_CREATE) == DENY, "a user without a policy must not get read"
    assert _decision(USER_WITHOUT_POLICY, "create", SCHEMA_CREATE) == DENY


def test_03_01_delete_allow_implies_read_and_delete_deny_denies_read(request):
    """
    allow: delete gives read.
    deny: implied grants apply to deny items too, so a deny on delete also denies read, even for a
    user who is also allowed read. Another user, who is only allowed read, is not affected.
    """
    log_testcase_begin_for_pytest(logger, request.node.name, suite=SUITE)
    ensure_implied_grants_applied(_admin_session)

    # allow on delete
    _wait(USER_DELETE, "read", SCHEMA_DELETE, ALLOW)

    assert _decision(USER_DELETE, "delete", SCHEMA_DELETE) == ALLOW
    assert _decision(USER_DELETE, "read", SCHEMA_DELETE) == ALLOW, "delete must imply read"
    assert _decision(USER_DELETE, "create", SCHEMA_DELETE) == DENY, "delete must not imply create"
    assert _decision(USER_DELETE, "update", SCHEMA_DELETE) == DENY, "delete must not imply update"

    # deny on delete
    _wait(USER_READ_ONLY, "read", SCHEMA_DENY_DELETE, ALLOW)

    assert _decision(USER_DENY_DELETE, "delete", SCHEMA_DENY_DELETE) == DENY
    assert _decision(USER_DENY_DELETE, "read", SCHEMA_DENY_DELETE) == DENY, (
        "a deny on delete must also deny read"
    )
    assert _decision(USER_READ_ONLY, "read", SCHEMA_DENY_DELETE) == ALLOW, "the deny must not affect other users"
    assert _decision(USER_READ_ONLY, "delete", SCHEMA_DENY_DELETE) == DENY, "read must not imply delete"
