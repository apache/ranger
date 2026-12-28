/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.ranger.rest;

import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItem;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemAccess;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemCondition;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyResource;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerAccessTypeDef;
import org.apache.ranger.plugin.util.GrantRevokeRequest;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Grant/revoke semantics for requests shaped like those sent by RangerHiveAuthorizer (createGrantRevokeData):
 * resource has database/table/column (missing values as "*"), grantOption is sent as delegateAdmin and
 * replaceExistingPermissions is false.
 */
public class TestServiceRESTUtilGrantRevoke {
    private static final RangerPolicyItemCondition IP_CONDITION = new RangerPolicyItemCondition("ip-range", Collections.singletonList("10.0.0.0/8"));

    // ---------- GRANT ----------

    @Test
    public void testGrantAddsAccessToPrincipal() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("update"), false)));
        assertEquals(entries("user:u [select, update] da=false"), allowEntries(policy));
    }

    @Test
    public void testRegrantOfHeldAccessIsNoOp() {
        RangerPolicy policy = policy(item(users("u"), accesses("select", "update"), false));

        assertFalse(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("select"), false)));
        assertEquals(entries("user:u [select, update] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantWithoutGrantOptionKeepsExistingGrantOption() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), true));

        assertFalse(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("select"), false)));
        assertEquals(entries("user:u [select] da=true"), allowEntries(policy));
    }

    @Test
    public void testGrantWithGrantOptionAppliesOnlyToGrantedAccesses() {
        // GRANT UPDATE ON db.t TO USER u WITH GRANT OPTION
        RangerPolicy policy = policy(item(users("u"), accesses("select"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("update"), true)));
        assertEquals(entries("user:u [select] da=false", "user:u [update] da=true"), allowEntries(policy));
    }

    @Test
    public void testGrantDoesNotSpreadGrantOptionAcrossItems() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), false), item(users("u"), accesses("update"), true));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("alter"), false)));
        assertEquals(entries("user:u [alter, select] da=false", "user:u [update] da=true"), allowEntries(policy));
    }

    @Test
    public void testGrantToPrincipalInSharedItemLeavesOthersUnchanged() {
        RangerPolicy policy = policy(item(users("u", "v"), accesses("select"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("update"), false)));
        assertEquals(entries("user:u [select, update] da=false", "user:v [select] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantMergesPrincipalsWithSameAccesses() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), false), item(users("v"), accesses("select", "update"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("update"), false)));
        assertEquals(1, policy.getPolicyItems().size());
        assertEquals(entries("user:u [select, update] da=false", "user:v [select, update] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantToGroupAndRole() {
        RangerPolicy       policy  = policy(item(users("u"), accesses("select"), false));
        GrantRevokeRequest request = grant(users(), accesses("select"), false);

        request.setGroups(new HashSet<>(Collections.singletonList("g")));
        request.setRoles(new HashSet<>(Collections.singletonList("r")));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, request));
        assertEquals(entries("group:g [select] da=false", "role:r [select] da=false", "user:u [select] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantDoesNotPromoteDisallowedAccess() {
        RangerPolicyItem item = item(users("u"), accesses("select"), false);

        item.addAccess(new RangerPolicyItemAccess("drop", Boolean.FALSE));

        RangerPolicy policy = policy(item);

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("update"), false)));
        assertEquals(entries("user:u [select, update] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantOnPolicyWithConditionsKeepsConditionalItem() {
        RangerPolicy policy = policy(conditionalItem(users("u"), accesses("select"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("update"), false)));
        assertEquals(entries("user:u [select] da=false cond=1", "user:u [update] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantOverridesPrincipalDenyItem() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), false));

        policy.addDenyPolicyItem(item(users("u"), accesses("drop"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("drop"), false)));
        assertEquals(entries("user:u [drop, select] da=false"), allowEntries(policy));
        assertTrue(policy.getDenyPolicyItems().isEmpty());
        assertEquals(entries("user:u [drop] da=false"), entries(policy.getDenyExceptions()));
    }

    @Test
    public void testGrantWithReplaceExistingPermissions() {
        RangerPolicy       policy  = policy(item(users("u"), accesses("select", "update"), false));
        GrantRevokeRequest request = grant(users("u"), accesses("select"), false);

        request.setReplaceExistingPermissions(true);

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, request));
        assertEquals(entries("user:u [select] da=false"), allowEntries(policy));
    }

    // ---------- REVOKE ----------

    @Test
    public void testRevokeKeepsGrantOptionOnRemainingAccesses() {
        // REVOKE SELECT ON db.t FROM USER u
        RangerPolicy policy = policy(item(users("u"), accesses("select", "update"), true));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), false)));
        assertEquals(entries("user:u [update] da=true"), allowEntries(policy));
    }

    @Test
    public void testRevokeOfLastAccessRemovesPrincipal() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), true));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), false)));
        assertTrue(policy.getPolicyItems().isEmpty());
    }

    @Test
    public void testRevokeFromNonMemberIsNoOp() {
        RangerPolicy policy = policy(item(users("v"), accesses("select"), false));

        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), false)));
        assertEquals(entries("user:v [select] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeOfAccessNotHeldIsNoOp() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), false));

        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("update"), false)));
        assertEquals(entries("user:u [select] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeFromPrincipalInSharedItemLeavesOthersUnchanged() {
        RangerPolicy policy = policy(item(users("u", "v"), accesses("select", "update"), false));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("update"), false)));
        assertEquals(entries("user:u [select] da=false", "user:v [select, update] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeKeepsItemConditions() {
        RangerPolicy policy = policy(conditionalItem(users("u"), accesses("select", "update"), false));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("update"), false)));
        assertEquals(entries("user:u [select] da=false cond=1"), allowEntries(policy));
    }

    @Test
    public void testRevokeFromSharedConditionalItemKeepsConditionsForAll() {
        RangerPolicy policy = policy(conditionalItem(users("u", "v"), accesses("select", "update"), false));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("update"), false)));
        assertEquals(entries("user:u [select] da=false cond=1", "user:v [select, update] da=false cond=1"), allowEntries(policy));
    }

    @Test
    public void testCompactionDoesNotMergeConditionalItems() {
        RangerPolicy policy = policy(conditionalItem(users("v"), accesses("select"), false), item(users("w"), accesses("select"), false), item(users("u"), accesses("select", "update"), false));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("update"), false)));
        assertEquals(entries("user:u [select] da=false", "user:v [select] da=false cond=1", "user:w [select] da=false"), allowEntries(policy));
    }

    @Test
    public void testCompactionDoesNotMergeItemsThatDifferInIsAllowed() {
        // u's select is not allowed, v's is: a grant to w compacts the policy but must not give v u's isAllowed, or the reverse
        RangerPolicyItem notAllowed = item(users("u"), accesses(), false);

        notAllowed.addAccess(new RangerPolicyItemAccess("select", Boolean.FALSE));

        RangerPolicy policy = policy(notAllowed, item(users("v"), accesses("select"), false));

        ServiceRESTUtil.processGrantRequest(policy, grant(users("w"), accesses("update"), false));

        assertEquals(Boolean.FALSE, isAllowed(policy, "u", "select"));
        assertEquals(Boolean.TRUE, isAllowed(policy, "v", "select"));
    }

    @Test
    public void testCompactionStillMergesItemsThatAgreeOnIsAllowed() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), false), item(users("v"), accesses("select"), false));

        ServiceRESTUtil.processGrantRequest(policy, grant(users("w"), accesses("update"), false));

        assertEquals(entries("user:u [select] da=false", "user:v [select] da=false", "user:w [update] da=false"), allowEntries(policy));
        assertEquals(2, policy.getPolicyItems().size());
    }

    @Test
    public void testGrantOfImpliedAccessToHolderOfAllIsNoOpEvenIfAnotherPrincipalHasConditionalItem() {
        // v's condition does not take u out of the Hive handling of all
        RangerPolicy policy = policy(conditionalItem(users("v"), accesses("select"), false), item(users("u"), accesses("all"), false));

        assertFalse(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("select"), false), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=false", "user:v [select] da=false cond=1"), allowEntries(policy));
    }

    @Test
    public void testGrantAllClearsAllowExceptionEvenIfAnotherPrincipalHasConditionalItem() {
        RangerPolicy policy = policy(conditionalItem(users("v"), accesses("select"), false), item(users("u"), accesses("update"), false));

        policy.addAllowException(item(users("u"), accesses("select"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("all"), false), hiveServiceDef()));
        assertTrue(policy.getAllowExceptions().isEmpty());
        assertEquals(entries("user:u [all] da=false", "user:v [select] da=false cond=1"), allowEntries(policy));
    }

    @Test
    public void testGrantToPrincipalInConditionalItemAppendsSeparateItemAndKeepsCondition() {
        // v's select is held under a condition: an unconditional grant is a new, wider permission and must not drop the condition
        RangerPolicy policy = policy(conditionalItem(users("v"), accesses("select"), false), item(users("u"), accesses("all"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u", "v"), accesses("select"), false), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=false", "user:v [select] da=false", "user:v [select] da=false cond=1"), allowEntries(policy));
    }

    @Test
    public void testRevokeRemovesAccessFromDenyException() {
        RangerPolicy policy = policy(item(users("u"), accesses("select", "drop"), false));

        policy.addDenyException(item(users("u"), accesses("drop", "alter"), false));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("drop"), false)));
        assertEquals(entries("user:u [select] da=false"), allowEntries(policy));
        assertEquals(entries("user:u [alter] da=false"), entries(policy.getDenyExceptions()));
    }

    @Test
    public void testRevokeFromGroupAndRole() {
        RangerPolicyItem item = item(users(), accesses("select", "update"), false);

        item.setGroups(new ArrayList<>(Collections.singletonList("g")));
        item.setRoles(new ArrayList<>(Collections.singletonList("r")));

        RangerPolicy       policy  = policy(item);
        GrantRevokeRequest request = revoke(users(), accesses("update"), false);

        request.setGroups(new HashSet<>(Collections.singletonList("g")));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, request));
        assertEquals(entries("group:g [select] da=false", "role:r [select, update] da=false"), allowEntries(policy));
    }

    // ---------- REVOKE GRANT OPTION FOR ----------

    @Test
    public void testRevokeGrantOptionKeepsAccesses() {
        // REVOKE GRANT OPTION FOR SELECT ON db.t FROM USER u
        RangerPolicy policy = policy(item(users("u"), accesses("select", "update"), true));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), true)));
        assertEquals(entries("user:u [select] da=false", "user:u [update] da=true"), allowEntries(policy));
    }

    @Test
    public void testRevokeGrantOptionForAllHeldAccesses() {
        RangerPolicy policy = policy(item(users("u"), accesses("select", "update"), true));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select", "update"), true)));
        assertEquals(entries("user:u [select, update] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeGrantOptionWhenNotHeldIsNoOp() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), false));

        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), true)));
        assertEquals(entries("user:u [select] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeGrantOptionKeepsItemConditions() {
        RangerPolicy policy = policy(conditionalItem(users("u"), accesses("select", "update"), true));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), true)));
        assertEquals(entries("user:u [select] da=false cond=1", "user:u [update] da=true cond=1"), allowEntries(policy));
    }

    // ---------- implied grants ("all" in Hive) ----------

    @Test
    public void testRevokeOfImpliedAccessFromHolderOfAll() {
        // REVOKE SELECT ON db.t FROM USER u, where u holds ALL
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), false), hiveServiceDef()));
        assertEquals(entries("user:u [alter, create, drop, index, lock, read, refresh, repladmin, serviceadmin, update, write] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeOfImpliedAccessFromHolderOfAllKeepsGrantOptionAndConditions() {
        RangerPolicy policy = policy(conditionalItem(users("u"), accesses("all"), true));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), false), hiveServiceDef()));
        assertEquals(entries("user:u [alter, create, drop, index, lock, read, refresh, repladmin, serviceadmin, update, write] da=true cond=1"), allowEntries(policy));
    }

    @Test
    public void testRevokeOfImpliedAccessLeavesOtherPrincipalsSharingAllItem() {
        RangerPolicy policy = policy(item(users("u", "v"), accesses("all"), false));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), false), hiveServiceDef()));
        assertEquals(entries("user:u [alter, create, drop, index, lock, read, refresh, repladmin, serviceadmin, update, write] da=false", "user:v [all] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeAllRemovesIndividuallyGrantedAccesses() {
        // REVOKE ALL ON db.t FROM USER u, where u holds select and update individually
        RangerPolicy policy = policy(item(users("u"), accesses("select", "update"), false));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("all"), false), hiveServiceDef()));
        assertTrue(policy.getPolicyItems().isEmpty());
    }

    @Test
    public void testRevokeAllRemovesAllAndIndividualAccesses() {
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false), item(users("u"), accesses("tempudfadmin"), false));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("all"), false), hiveServiceDef()));
        assertEquals(entries("user:u [tempudfadmin] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeGrantOptionOfImpliedAccessFromHolderOfAll() {
        // REVOKE GRANT OPTION FOR SELECT ON db.t FROM USER u, where u holds ALL WITH GRANT OPTION
        RangerPolicy policy = policy(item(users("u"), accesses("all"), true));

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), true), hiveServiceDef()));
        assertEquals(entries("user:u [select] da=false", "user:u [alter, create, drop, index, lock, read, refresh, repladmin, serviceadmin, update, write] da=true"), allowEntries(policy));
    }

    @Test
    public void testRevokeOfImpliedAccessWithoutServiceDefIsNoOp() {
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false));

        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), false)));
        assertEquals(entries("user:u [all] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeOfUnrelatedAccessFromHolderOfAllIsNoOp() {
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false));

        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("tempudfadmin"), false), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantOfImpliedAccessToHolderOfAllIsNoOp() {
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false));

        assertFalse(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("select"), false), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantOfImpliedAccessToHolderOfAllWithGrantOptionIsNoOp() {
        RangerPolicy policy = policy(item(users("u"), accesses("all"), true));

        assertFalse(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("select"), false), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=true"), allowEntries(policy));
    }

    @Test
    public void testGrantOfImpliedAccessToHolderOfAllAndRedundantEntryIsNoOp() {
        // u holds ALL and, redundantly, SELECT; compacting the redundant entry away does not change what u may do
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false), item(users("u"), accesses("select"), false));

        assertFalse(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("select"), false), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantOfImpliedAccessToHolderOfAllWithGrantOptionAndRedundantEntryIsNoOp() {
        RangerPolicy policy = policy(item(users("u"), accesses("all"), true), item(users("u"), accesses("select"), false));

        assertFalse(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("select"), false), hiveServiceDef()));
    }

    @Test
    public void testRevokeOfAccessNotHeldFromHolderOfAllAndRedundantEntryIsNoOp() {
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false), item(users("u"), accesses("select"), false));

        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("tempudfadmin"), false), hiveServiceDef()));
    }

    @Test
    public void testGrantAllWithGrantOptionToHolderOfEveryImpliedAccessWithGrantOptionIsPersisted() {
        // holding every access type that all implies is not holding all: all is what authorizes granting or revoking all,
        // so GRANT ALL WITH GRANT OPTION must be recorded as such rather than treated as unchanged
        RangerPolicy policy = policy(item(users("u"), accesses("select", "update", "create", "drop", "alter", "index", "lock", "read", "write", "repladmin", "serviceadmin", "refresh"), true));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("all"), true), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=true"), allowEntries(policy));
    }

    @Test
    public void testGrantAllRemovesImpliedAccessFromAllowException() {
        // an allow-exception on select would keep blocking select after GRANT ALL
        RangerPolicy policy = policy(item(users("u"), accesses("update"), false));

        policy.addAllowException(item(users("u"), accesses("select"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("all"), false), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=false"), allowEntries(policy));
        assertTrue(policy.getAllowExceptions().isEmpty());
    }

    @Test
    public void testGrantImpliedAccessRemovesItFromAllowExceptionOfAll() {
        // GRANT SELECT overrides select in an allow-exception on all; the other access types stay excepted
        RangerPolicy policy = policy();

        policy.addAllowException(item(users("u"), accesses("all"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("select"), false), hiveServiceDef()));
        assertEquals(entries("user:u [alter, create, drop, index, lock, read, refresh, repladmin, serviceadmin, update, write] da=false"), entries(policy.getAllowExceptions()));
        assertEquals(entries("user:u [select] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantImpliedAccessDoesNotTouchAllowExceptionsOfNonHiveService() {
        RangerServiceDef serviceDef = serviceDef("kafka", "publish", "describe");
        RangerPolicy     policy     = policy();

        policy.addAllowException(item(users("u"), accesses("publish"), false));

        ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("describe"), false), serviceDef);

        assertEquals(entries("user:u [publish] da=false"), entries(policy.getAllowExceptions()));
    }

    @Test
    public void testGrantOfImpliedAccessWithGrantOptionToHolderOfAllWithoutIt() {
        // GRANT SELECT ... WITH GRANT OPTION, where u holds ALL without grant option
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("select"), true), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=false", "user:u [select] da=true"), allowEntries(policy));
    }

    @Test
    public void testGrantAllSupersedesIndividuallyGrantedAccesses() {
        RangerPolicy policy = policy(item(users("u"), accesses("select", "update", "tempudfadmin"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("all"), false), hiveServiceDef()));
        assertEquals(entries("user:u [all, tempudfadmin] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantAllDoesNotSupersedeAccessesWithGrantOption() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), true));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("all"), false), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=false", "user:u [select] da=true"), allowEntries(policy));
    }

    @Test
    public void testGrantAllWithGrantOptionSupersedesAccessesWithoutIt() {
        RangerPolicy policy = policy(item(users("u"), accesses("select"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("all"), true), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=true"), allowEntries(policy));
    }

    @Test
    public void testGrantDoesNotCompactUnrelatedRedundantAccesses() {
        RangerPolicy policy = policy(item(users("u"), accesses("all", "select"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("tempudfadmin"), false), hiveServiceDef()));
        assertEquals(entries("user:u [all, select, tempudfadmin] da=false"), allowEntries(policy));
    }

    @Test
    public void testGrantOfImpliedAccessWithoutServiceDefAddsAccess() {
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false));

        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("select"), false)));
        assertEquals(entries("user:u [all, select] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeFromHolderOfAllKeepsImpliedAccessThatIsMarkedNotAllowed() {
        // a not-allowed select entry next to ALL does not take select away from the holder of ALL
        RangerPolicyItem allItem = item(users("u", "v"), accesses("all"), false);

        allItem.addAccess(new RangerPolicyItemAccess("select", Boolean.FALSE));

        RangerPolicy policy = policy(allItem);

        // REVOKE UPDATE ON db.t FROM USER u
        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("update"), false), hiveServiceDef()));

        assertEquals(new TreeSet<>(Arrays.asList("alter", "create", "drop", "index", "lock", "read", "refresh", "repladmin", "select", "serviceadmin", "write")), allowedAccessTypes(policy, "u"));
        assertEquals(entries("user:u [alter, create, drop, index, lock, read, refresh, repladmin, select, serviceadmin, write] da=false", "user:v [all, select] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeGrantOptionOnAllItemWithoutGrantOptionIsNoOp() {
        // REVOKE GRANT OPTION FOR SELECT ON db.t FROM USER u, where u holds ALL without grant option
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false));

        policy.addDenyException(item(users("u"), accesses("all"), false));

        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), true), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=false"), allowEntries(policy));
        assertEquals(entries("user:u [all] da=false"), entries(policy.getDenyExceptions()));
    }

    @Test
    public void testRevokeGrantOptionExpandsOnlyItemsWithGrantOption() {
        RangerPolicy policy = policy(item(users("u"), accesses("all"), false), item(users("u"), accesses("tempudfadmin"), true));

        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("select"), true), hiveServiceDef()));
        assertEquals(entries("user:u [all] da=false", "user:u [tempudfadmin] da=true"), allowEntries(policy));
    }

    // ---------- access types that imply others are handled for Hive only ----------

    @Test
    public void testImpliedAccessIsNotDecomposedForNonHiveService() {
        // Kafka-like: publish implies describe, but is an independent action
        RangerServiceDef serviceDef = serviceDef("kafka", "publish", "describe");
        RangerPolicy     policy     = policy(item(users("u"), accesses("publish"), false));

        // revoking describe from a publisher neither removes publish nor reports a change
        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("describe"), false), serviceDef));
        assertEquals(entries("user:u [publish] da=false"), allowEntries(policy));

        // revoking publish leaves an individually granted describe
        RangerPolicy withDescribe = policy(item(users("u"), accesses("publish", "describe"), false));

        assertTrue(ServiceRESTUtil.processRevokeRequest(withDescribe, revoke(users("u"), accesses("publish"), false), serviceDef));
        assertEquals(entries("user:u [describe] da=false"), allowEntries(withDescribe));

        // describe granted to a publisher is not dropped as redundant
        assertTrue(ServiceRESTUtil.processGrantRequest(policy, grant(users("u"), accesses("describe"), false), serviceDef));
        assertEquals(entries("user:u [describe, publish] da=false"), allowEntries(policy));
    }

    @Test
    public void testNestedImpliedAccessesAreNotDecomposedForNonHiveService() {
        // Polaris-like: table-data-read implies table-properties-read, which implies table-list
        RangerServiceDef serviceDef = new RangerServiceDef();
        List<RangerAccessTypeDef> accessTypeDefs = new ArrayList<>();

        serviceDef.setName("polaris");
        accessTypeDefs.add(new RangerAccessTypeDef(null, "table-data-read", "table-data-read", null, Collections.singletonList("table-properties-read")));
        accessTypeDefs.add(new RangerAccessTypeDef(null, "table-properties-read", "table-properties-read", null, Collections.singletonList("table-list")));
        accessTypeDefs.add(new RangerAccessTypeDef(null, "table-list", "table-list", null, null));
        serviceDef.setAccessTypes(accessTypeDefs);

        RangerPolicy policy = policy(item(users("u"), accesses("table-data-read"), false));

        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, revoke(users("u"), accesses("table-list"), false), serviceDef));
        assertEquals(entries("user:u [table-data-read] da=false"), allowEntries(policy));
    }

    // ---------- replaceExistingPermissions (used by HBase revoke) ----------

    @Test
    public void testRevokeWithReplaceExistingRemovesPrincipal() {
        RangerPolicy       policy  = policy(item(users("u", "v"), accesses("select"), false));
        GrantRevokeRequest request = revoke(users("u"), accesses("select"), true);

        request.setReplaceExistingPermissions(true);

        assertTrue(ServiceRESTUtil.processRevokeRequest(policy, request));
        assertEquals(entries("user:v [select] da=false"), allowEntries(policy));
    }

    @Test
    public void testRevokeWithReplaceExistingFromNonMemberIsNoOp() {
        RangerPolicy       policy  = policy(item(users("v"), accesses("select"), false));
        GrantRevokeRequest request = revoke(users("u"), accesses("select"), true);

        request.setReplaceExistingPermissions(true);

        assertFalse(ServiceRESTUtil.processRevokeRequest(policy, request));
    }

    // ---------- helpers ----------

    /**
     * Service-def with the given access types, where the first one implies the others.
     */
    private static RangerServiceDef serviceDef(String name, String implyingAccessType, String... impliedAccessTypes) {
        RangerServiceDef          ret            = new RangerServiceDef();
        List<RangerAccessTypeDef> accessTypeDefs = new ArrayList<>();

        ret.setName(name);

        accessTypeDefs.add(new RangerAccessTypeDef(null, implyingAccessType, implyingAccessType, null, Arrays.asList(impliedAccessTypes)));

        for (String impliedAccessType : impliedAccessTypes) {
            accessTypeDefs.add(new RangerAccessTypeDef(null, impliedAccessType, impliedAccessType, null, null));
        }

        ret.setAccessTypes(accessTypeDefs);

        return ret;
    }

    private static TreeSet<String> allowedAccessTypes(RangerPolicy policy, String user) {
        TreeSet<String> ret = new TreeSet<>();

        for (RangerPolicyItem item : policy.getPolicyItems()) {
            if (item.getUsers().contains(user)) {
                for (RangerPolicyItemAccess access : item.getAccesses()) {
                    if (!Boolean.FALSE.equals(access.getIsAllowed())) {
                        ret.add(access.getType());
                    }
                }
            }
        }

        return ret;
    }

    private static RangerServiceDef hiveServiceDef() {
        RangerServiceDef          ret             = new RangerServiceDef();
        List<RangerAccessTypeDef> accessTypeDefs = new ArrayList<>();

        ret.setName("hive");

        for (String accessType : Arrays.asList("select", "update", "create", "drop", "alter", "index", "lock", "read", "write", "repladmin", "serviceadmin", "tempudfadmin", "refresh")) {
            accessTypeDefs.add(new RangerAccessTypeDef(null, accessType, accessType, null, null));
        }

        accessTypeDefs.add(new RangerAccessTypeDef(null, "all", "All", null, Arrays.asList("select", "update", "create", "drop", "alter", "index", "lock", "read", "write", "repladmin", "serviceadmin", "refresh")));

        ret.setAccessTypes(accessTypeDefs);

        return ret;
    }

    private static List<String> users(String... users) {
        return new ArrayList<>(Arrays.asList(users));
    }

    private static List<String> accesses(String... accesses) {
        return new ArrayList<>(Arrays.asList(accesses));
    }

    private static RangerPolicyItem item(List<String> users, List<String> accessTypes, boolean delegateAdmin) {
        RangerPolicyItem ret = new RangerPolicyItem();

        ret.setUsers(users);
        ret.setDelegateAdmin(delegateAdmin);

        for (String accessType : accessTypes) {
            ret.addAccess(new RangerPolicyItemAccess(accessType, Boolean.TRUE));
        }

        return ret;
    }

    private static RangerPolicyItem conditionalItem(List<String> users, List<String> accessTypes, boolean delegateAdmin) {
        RangerPolicyItem ret = item(users, accessTypes, delegateAdmin);

        ret.setConditions(new ArrayList<>(Collections.singletonList(IP_CONDITION)));

        return ret;
    }

    private static RangerPolicy policy(RangerPolicyItem... items) {
        RangerPolicy                      ret       = new RangerPolicy();
        Map<String, RangerPolicyResource> resources = new HashMap<>();

        resources.put("database", new RangerPolicyResource("db"));
        resources.put("table", new RangerPolicyResource("t"));
        resources.put("column", new RangerPolicyResource("*"));

        ret.setService("cm_hive");
        ret.setResources(resources);
        ret.setPolicyItems(new ArrayList<>(Arrays.asList(items)));

        return ret;
    }

    private static GrantRevokeRequest grant(List<String> users, List<String> accessTypes, boolean grantOption) {
        GrantRevokeRequest  ret      = new GrantRevokeRequest();
        Map<String, String> resource = new HashMap<>();

        resource.put("database", "db");
        resource.put("table", "t");
        resource.put("column", "*");

        ret.setGrantor("hive");
        ret.setResource(resource);
        ret.setUsers(new HashSet<>(users));
        ret.setAccessTypes(new HashSet<>(accessTypes));
        ret.setDelegateAdmin(grantOption);
        ret.setEnableAudit(true);
        ret.setReplaceExistingPermissions(false);

        return ret;
    }

    private static GrantRevokeRequest revoke(List<String> users, List<String> accessTypes, boolean grantOption) {
        return grant(users, accessTypes, grantOption);
    }

    /**
     * isAllowed of the access type in the first allow item that has the user; null if there is none.
     */
    private static Boolean isAllowed(RangerPolicy policy, String user, String accessType) {
        for (RangerPolicyItem item : policy.getPolicyItems()) {
            if (item.getUsers().contains(user)) {
                for (RangerPolicyItemAccess access : item.getAccesses()) {
                    if (accessType.equals(access.getType())) {
                        return access.getIsAllowed();
                    }
                }
            }
        }

        return null;
    }

    private static List<String> allowEntries(RangerPolicy policy) {
        return entries(policy.getPolicyItems());
    }

    private static List<String> entries(String... entries) {
        List<String> ret = new ArrayList<>(Arrays.asList(entries));

        Collections.sort(ret);

        return ret;
    }

    /**
     * One entry per (item, principal): "user:u [select, update] da=true cond=1"; cond is omitted when the item has no conditions.
     */
    private static List<String> entries(List<RangerPolicyItem> items) {
        List<String> ret = new ArrayList<>();

        for (RangerPolicyItem item : items) {
            TreeSet<String> accessTypes = new TreeSet<>();

            for (RangerPolicyItemAccess access : item.getAccesses()) {
                accessTypes.add(access.getType());
            }

            String suffix = " " + accessTypes + " da=" + item.getDelegateAdmin() + (item.getConditions().isEmpty() ? "" : " cond=" + item.getConditions().size());

            item.getUsers().forEach(user -> ret.add("user:" + user + suffix));
            item.getGroups().forEach(group -> ret.add("group:" + group + suffix));
            item.getRoles().forEach(role -> ret.add("role:" + role + suffix));
        }

        Collections.sort(ret);

        return ret;
    }
}
