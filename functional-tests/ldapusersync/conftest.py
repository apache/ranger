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

# import uuid

# import pytest

# from ranger_test_utils.utils import create_ranger_admin_session

# from usersync.utility.utils import (
#     LDAP_CONTAINER, USERSYNC_CONTAINER, container_running, delete_xuser, get_xuser,
#     ldap_add, ldap_connect, ldap_delete, wait_until,
# )


# @pytest.fixture(scope="session")
# def admin_session():
#     return create_ranger_admin_session()


# @pytest.fixture(scope="package", autouse=True)
# def ldap_source(admin_session):
#     """Point usersync at local-ldap for the usersync tests; restore its config afterwards."""
#     for c in ("ranger", USERSYNC_CONTAINER, LDAP_CONTAINER):
#         if not container_running(c):
#             pytest.skip(f"container '{c}' is not running; see usersync/readme.md")
#     ldap_connect("apply")
#     try:
#         wait_until(lambda: get_xuser(admin_session, "ldapuser1"), desc="ldapuser1 synced from LDAP")
#         yield
#     finally:
#         ldap_connect("revert")


# @pytest.fixture
# def ldap_user(admin_session):
#     """Factory: adds a uniquely named LDAP entry; removes it from LDAP and Ranger afterwards."""
#     created = []

#     def _make(prefix="ugsynctest", object_class="inetOrgPerson"):
#         cn = f"{prefix}_{uuid.uuid4().hex[:8]}"
#         ldap_add(cn, object_class)
#         created.append(cn)
#         return cn

#     yield _make

#     for cn in created:
#         ldap_delete(cn)
#         user = get_xuser(admin_session, cn.lower())
#         if user:
#             delete_xuser(admin_session, user["id"])

import uuid
import pytest
from ranger_test_utils.utils import create_ranger_admin_session
from ldapusersync.utility.utils import (
    LDAP_CONTAINER, USERSYNC_CONTAINER, container_running, delete_xgroup, delete_xuser,
    get_xgroup, get_xuser, ldap_add, ldap_add_group, ldap_connect, ldap_delete, wait_until,
)

@pytest.fixture(scope="session")
def keyadmin_session():
    """Key-admin users are not visible to the admin role, so look them up as keyadmin."""
    return create_ranger_admin_session(auth=("keyadmin", "rangerR0cks!"))
    
@pytest.fixture(scope="module")
def auditors_group(admin_session):
    """LDAP group matched by the rule '&ROLE_ADMIN_AUDITOR:g:ugsync_auditors' that ldap-connect.sh sets."""
    group, anchor = "ugsync_auditors", "ugsync_anchor"
    ldap_add(anchor)                               # groupOfNames needs one member; keep it separate from ldapuser1-5
    ldap_add_group(group, [anchor])
    wait_until(lambda: get_xgroup(admin_session, group), desc=f"{group} synced")
    yield group
    ldap_delete(group)
    ldap_delete(anchor)
    for getter, deleter, name in ((get_xgroup, delete_xgroup, group), (get_xuser, delete_xuser, anchor)):
        obj = getter(admin_session, name)
        if obj:
            deleter(admin_session, obj["id"])

@pytest.fixture(scope="session")
def admin_session():
    return create_ranger_admin_session()

@pytest.fixture(scope="package", autouse=True)
def ldap_source(admin_session):
    """Point usersync at local-ldap for this package; restore its config afterwards."""
    for c in ("ranger", USERSYNC_CONTAINER, LDAP_CONTAINER):
        if not container_running(c):
            pytest.skip(f"container '{c}' is not running; start the ranger stack and local-ldap first")
    ldap_connect("apply")
    try:
        wait_until(lambda: get_xuser(admin_session, "ldapuser1"), desc="ldapuser1 synced from LDAP")
        yield
    finally:
        ldap_connect("revert")

@pytest.fixture
def ldap_user(admin_session):
    """Factory: adds a uniquely named LDAP entry; removes it from LDAP and Ranger afterwards."""
    created = []
    def _make(prefix="ugsynctest", object_class="inetOrgPerson"):
        cn = f"{prefix}_{uuid.uuid4().hex[:8]}"
        ldap_add(cn, object_class)
        created.append(cn)
        return cn
    yield _make
    for cn in created:
        ldap_delete(cn)
        user = get_xuser(admin_session, cn.lower())
        if user:
            delete_xuser(admin_session, user["id"])

@pytest.fixture
def sync_barrier(ldap_user, admin_session):
    """Call it to wait for a full sync cycle: a control user added now shows up in Ranger,
    which proves everything added before it has already been processed."""
    def _wait():
        name = ldap_user(prefix="ugsyncbarrier")
        wait_until(lambda: get_xuser(admin_session, name), desc="sync cycle completed")
    return _wait
