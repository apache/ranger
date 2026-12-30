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

import os
import subprocess
import time
from ranger_test_utils.utils import FUNCTIONAL_TESTS_DIR, XUSERS_BASE
LDAP_CONTAINER = "local-ldap"
USERSYNC_CONTAINER = "ranger-usersync"
LDAP_BIND_DN = "cn=admin,dc=example,dc=com"
LDAP_ADMIN_PASSWORD = os.getenv("LDAP_ADMIN_PASSWORD", "p@ssw0rd")
LDAP_USER_BASE = "ou=People,dc=example,dc=com"
LDAP_CONNECT_SH = FUNCTIONAL_TESTS_DIR.parent / "dev-support/ranger-docker/scripts/ldap/ldap-connect.sh"
SYNC_SOURCE_LDAP = "LDAP/AD"
SYNC_TIMEOUT_SEC = int(os.getenv("UGSYNC_WAIT_SEC", "120"))

def run(cmd, stdin=None, timeout=60):
    return subprocess.run(cmd, input=stdin, capture_output=True, text=True, timeout=timeout)
    
def container_running(name):
    return run(["docker", "inspect", "-f", "{{.State.Running}}", name]).stdout.strip() == "true"

def wait_until(fn, timeout=SYNC_TIMEOUT_SEC, interval=2, desc="condition"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        value = fn()
        if value:
            return value
        time.sleep(interval)
    raise AssertionError(f"Timed out after {timeout}s waiting for {desc}")

def ldap_connect(mode):
    """mode: 'apply' points usersync at local-ldap, 'revert' restores the saved config."""
    r = run(["bash", str(LDAP_CONNECT_SH), mode], timeout=180)
    assert r.returncode == 0, f"ldap-connect.sh {mode} failed:\n{r.stdout}\n{r.stderr}"

def ldap_add(cn, object_class="inetOrgPerson"):
    ldif = f"dn: cn={cn},{LDAP_USER_BASE}\nobjectClass: {object_class}\ncn: {cn}\n"
    if object_class == "inetOrgPerson":
        ldif += f"sn: user\nuid: {cn}\nuserPassword: password123\n"
    r = run(["docker", "exec", "-i", LDAP_CONTAINER, "ldapadd", "-x",
             "-D", LDAP_BIND_DN, "-w", LDAP_ADMIN_PASSWORD], stdin=ldif)
    assert r.returncode == 0, f"ldapadd failed: {r.stderr}"

def ldap_delete(cn):
    run(["docker", "exec", LDAP_CONTAINER, "ldapdelete", "-x",
         "-D", LDAP_BIND_DN, "-w", LDAP_ADMIN_PASSWORD, f"cn={cn},{LDAP_USER_BASE}"])

def get_xuser(session, name):
    try:
        r = session.get(f"{XUSERS_BASE}/users/userName/{name}")
    except Exception:
        return None
    if r.status_code == 200 and r.json().get("id"):
        return r.json()
    return None
    
def create_rest_user(session, name):
    payload = {"name": name, "firstName": name, "lastName": "user", "password": "Test@123",
               "emailAddress": f"{name}@test.com", "status": 1, "isVisible": 1,
               "userSource": 1, "userRoleList": ["ROLE_USER"]}
    r = session.post(f"{XUSERS_BASE}/secure/users", json=payload)
    assert r.status_code == 200, f"create user failed: {r.text}"
    return r.json()

def delete_xuser(session, user_id):
    session.delete(f"{XUSERS_BASE}/users/{user_id}",
                   params={"forceDelete": "true"},
                   headers={"X-Requested-By": "ranger"})

# LDAP groups live under the same ou=People tree (see LDAP_GROUP_BASE in ldap-connect.sh).
LDAP_GROUP_BASE = LDAP_USER_BASE


def ldap_modify(ldif):
    r = run(["docker", "exec", "-i", LDAP_CONTAINER, "ldapmodify", "-x",
             "-D", LDAP_BIND_DN, "-w", LDAP_ADMIN_PASSWORD], stdin=ldif)
    assert r.returncode == 0, f"ldapmodify failed: {r.stderr}"


def ldap_set_attr(cn, attr, value):
    ldap_modify(f"dn: cn={cn},{LDAP_USER_BASE}\nchangetype: modify\n"
                f"replace: {attr}\n{attr}: {value}\n")


def ldap_add_group(cn, members):
    """groupOfNames needs at least one member."""
    member_lines = "".join(f"member: cn={m},{LDAP_USER_BASE}\n" for m in members)
    ldif = f"dn: cn={cn},{LDAP_GROUP_BASE}\nobjectClass: groupOfNames\ncn: {cn}\n{member_lines}"
    r = run(["docker", "exec", "-i", LDAP_CONTAINER, "ldapadd", "-x",
             "-D", LDAP_BIND_DN, "-w", LDAP_ADMIN_PASSWORD], stdin=ldif)
    assert r.returncode == 0, f"ldapadd group failed: {r.stderr}"


def ldap_add_member(group, user):
    ldap_modify(f"dn: cn={group},{LDAP_GROUP_BASE}\nchangetype: modify\n"
                f"add: member\nmember: cn={user},{LDAP_USER_BASE}\n")


def ldap_remove_member(group, user):
    ldap_modify(f"dn: cn={group},{LDAP_GROUP_BASE}\nchangetype: modify\n"
                f"delete: member\nmember: cn={user},{LDAP_USER_BASE}\n")


def get_xgroup(session, name):
    try:
        r = session.get(f"{XUSERS_BASE}/groups/groupName/{name}")
    except Exception:
        return None
    if r.status_code == 200 and r.json().get("id"):
        return r.json()
    return None


def delete_xgroup(session, group_id):
    session.delete(f"{XUSERS_BASE}/groups/{group_id}",
                   params={"forceDelete": "true"},
                   headers={"X-Requested-By": "ranger"})