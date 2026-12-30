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



# (license header)

import uuid

import pytest

from ldapusersync.utility.utils import (
    LDAP_USER_BASE, SYNC_SOURCE_LDAP, create_rest_user, delete_xuser, get_xuser,
    ldap_add, ldap_add_member, ldap_delete, ldap_remove_member, ldap_set_attr, wait_until,
)

pytestmark = [pytest.mark.usersync, pytest.mark.ldap]


class TestLdapUserSyncPolicyMgrUser:

    # ---- buildUserList / initial sync: users seeded before the tests started ----
    @pytest.mark.positive
    @pytest.mark.parametrize("name", [f"ldapuser{n}" for n in range(1, 6)])
    def test_seeded_user_synced(self, admin_session, name):
        user = get_xuser(admin_session, name)
        assert user, f"{name} was not synced"
        assert user["syncSource"] == SYNC_SOURCE_LDAP

    # ---- addXUserInfo + computeUserDelta (new user) + addOrUpdateDeltaUsers ----
    @pytest.mark.positive
    def test_new_user_has_expected_fields(self, admin_session, ldap_user):
        name = ldap_user()
        user = wait_until(lambda: get_xuser(admin_session, name), desc=f"{name} synced")
        assert user["name"] == name
        assert user["firstName"] == name
        assert user["description"] == f"{name} - add from Unix box"
        assert user["userSource"] == 1                         # external
        assert user["status"] == 1
        assert user["isVisible"] == 1
        assert user["userRoleList"] == ["ROLE_USER"]
        assert user["syncSource"] == SYNC_SOURCE_LDAP
        assert f"cn={name},{LDAP_USER_BASE}" in user["otherAttributes"]   # DN recorded

    # ---- userNameTransform (ranger.usersync.ldap.username.caseconversion=lower) ----
    @pytest.mark.positive
    def test_username_is_lowercased(self, admin_session, ldap_user):
        name = ldap_user(prefix="UgSyncCase")
        user = wait_until(lambda: get_xuser(admin_session, name.lower()), desc="lowercased user")
        assert user["name"] == name.lower()

    # ---- getUsers: paged upload ----
    @pytest.mark.positive
    def test_bulk_users_all_synced(self, admin_session, ldap_user):
        names = [ldap_user(prefix="ugsyncbulk") for _ in range(25)]
        for name in names:
            wait_until(lambda n=name: get_xuser(admin_session, n), desc=f"{name} synced")

    # ---- computeUserDelta: unchanged user is not rewritten ----
    @pytest.mark.positive
    def test_unchanged_user_is_not_rewritten(self, admin_session, ldap_user, sync_barrier):
        name = ldap_user()
        wait_until(lambda: get_xuser(admin_session, name), desc=f"{name} synced")
        sync_barrier()                         # let the first cycle (incl. role update) finish
        before = get_xuser(admin_session, name)
        sync_barrier()
        sync_barrier()
        assert get_xuser(admin_session, name) == before    # whole record, including the update timestamp

    # ---- computeUserDelta: admin / rangerusersync are never updated ----
    @pytest.mark.negative
    def test_ldap_entry_named_admin_does_not_modify_ranger_admin(self, admin_session, sync_barrier):
        before = get_xuser(admin_session, "admin")
        ldap_add("admin")
        try:
            sync_barrier()
            after = get_xuser(admin_session, "admin")
            for key in ("syncSource", "userSource", "userRoleList", "otherAttributes"):
                assert after.get(key) == before.get(key), f"{key} changed on admin"
            assert LDAP_USER_BASE not in (after.get("otherAttributes") or "")
        finally:
            ldap_delete("admin")

    # ---- init() whitelist rules + updateUserRoles / updateRoles ----
    @pytest.mark.positive
    @pytest.mark.parametrize("name,role", [("rangerusersync", "ROLE_SYS_ADMIN"),
                                           ("admin", "ROLE_SYS_ADMIN")])
    def test_whitelisted_user_keeps_role(self, admin_session, name, role):
        user = get_xuser(admin_session, name)
        assert user, f"{name} missing in Ranger"
        assert role in user["userRoleList"]

    @pytest.mark.positive
    def test_whitelisted_keyadmin_keeps_role(self, keyadmin_session):
        user = get_xuser(keyadmin_session, "keyadmin")
        assert user, "keyadmin not visible to the keyadmin session"
        assert "ROLE_KEY_ADMIN" in user["userRoleList"]

    # ---- computeDeletedUsers / updateDeletedUsers ----
    @pytest.mark.positive
    def test_user_removed_from_ldap_is_hidden(self, admin_session, ldap_user):
        name = ldap_user()
        wait_until(lambda: get_xuser(admin_session, name), desc=f"{name} synced")
        ldap_delete(name)
        wait_until(lambda: (get_xuser(admin_session, name) or {}).get("isVisible") == 0,
                   desc=f"{name} hidden after LDAP delete")

    @pytest.mark.negative
    def test_rest_created_user_is_never_hidden(self, admin_session, ldap_user):
        name = f"ugsyncrest_{uuid.uuid4().hex[:8]}"
        rest_user = create_rest_user(admin_session, name)
        try:
            gone = ldap_user()
            wait_until(lambda: get_xuser(admin_session, gone), desc=f"{gone} synced")
            ldap_delete(gone)
            wait_until(lambda: (get_xuser(admin_session, gone) or {}).get("isVisible") == 0,
                       desc="a delete-computing cycle ran")
            assert get_xuser(admin_session, name)["isVisible"] == 1
        finally:
            delete_xuser(admin_session, rest_user["id"])

    # ---- usersync only picks up the configured user object class ----
    @pytest.mark.negative
    def test_non_matching_objectclass_not_synced(self, admin_session, ldap_user, sync_barrier):
        role = ldap_user(prefix="ugsyncrole", object_class="organizationalRole")
        sync_barrier()                                          # the role entry was seen by this cycle
        assert get_xuser(admin_session, role) is None

    # ---- characterization: hidden user re-added with the same DN ----
    @pytest.mark.xfail(reason="computeUserDelta compares attributes only, so a hidden user may not "
                              "become visible again; confirm, then fix the code or the test",
                       strict=False)
    def test_readded_user_becomes_visible_again(self, admin_session, ldap_user):
        name = ldap_user()
        wait_until(lambda: get_xuser(admin_session, name), desc=f"{name} synced")
        ldap_delete(name)
        wait_until(lambda: (get_xuser(admin_session, name) or {}).get("isVisible") == 0, desc="hidden")
        ldap_add(name)
        wait_until(lambda: (get_xuser(admin_session, name) or {}).get("isVisible") == 1,
                   timeout=30, desc="visible again")
    
    @pytest.mark.positive
    def test_user_mail_change_updates_other_attributes(self, admin_session, ldap_user):
        name = ldap_user()
        wait_until(lambda: get_xuser(admin_session, name), desc=f"{name} synced")
        ldap_set_attr(name, "mail", f"{name}@changed.example.com")
        def updated():
            user = get_xuser(admin_session, name)
            return user if user and "changed.example.com" in (user.get("otherAttributes") or "") else None
        user = wait_until(updated, desc="mail change reflected in otherAttributes")
        assert user["syncSource"] == SYNC_SOURCE_LDAP
        assert user["isVisible"] == 1

#class TestLdapGroupSyncPolicyMgrUser: