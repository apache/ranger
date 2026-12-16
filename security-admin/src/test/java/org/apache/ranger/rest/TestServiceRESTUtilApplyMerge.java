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
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Semantics of ServiceRESTUtil.processApplyPolicy (applyPolicy REST API) and
 * ServiceRESTUtil.mergeExactMatchPolicyForResource (policy import with mergeIfExists).
 */
public class TestServiceRESTUtilApplyMerge {
    private static final RangerPolicyItemCondition IP_CONDITION = new RangerPolicyItemCondition("ip-range", Collections.singletonList("10.0.0.0/8"));

    // ---------- apply: interplay between allow, deny and exceptions ----------

    @Test
    public void testApplyAllowAddsAccessToExistingPrincipal() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(item("u", false, "select"));
        applied.addPolicyItem(item("u", false, "update"));

        ServiceRESTUtil.processApplyPolicy(existing, applied);

        assertEquals(entries("u [select, update] da=false"), entries(existing.getPolicyItems()));
    }

    @Test
    public void testApplyAllowOverridesPrincipalDenyAndAddsDenyException() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addDenyPolicyItem(item("u", false, "select", "drop"));
        applied.addPolicyItem(item("u", false, "select"));

        ServiceRESTUtil.processApplyPolicy(existing, applied);

        assertEquals(entries("u [select] da=false"), entries(existing.getPolicyItems()));
        assertEquals(entries("u [drop] da=false"), entries(existing.getDenyPolicyItems()));
        assertEquals(entries("u [select] da=false"), entries(existing.getDenyExceptions()));
    }

    @Test
    public void testApplyAllowRemovesAccessFromAllowException() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addAllowException(item("u", false, "select", "drop"));
        applied.addPolicyItem(item("u", false, "select"));

        ServiceRESTUtil.processApplyPolicy(existing, applied);

        assertEquals(entries("u [select] da=false"), entries(existing.getPolicyItems()));
        assertEquals(entries("u [drop] da=false"), entries(existing.getAllowExceptions()));
    }

    @Test
    public void testApplyDenyOverridesPrincipalAllowAndAddsAllowException() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(item("u", false, "select", "update"));
        applied.addDenyPolicyItem(item("u", false, "select"));

        ServiceRESTUtil.processApplyPolicy(existing, applied);

        assertEquals(entries("u [update] da=false"), entries(existing.getPolicyItems()));
        assertEquals(entries("u [select] da=false"), entries(existing.getDenyPolicyItems()));
        assertEquals(entries("u [select] da=false"), entries(existing.getAllowExceptions()));
    }

    @Test
    public void testApplyDenyExceptionRemovesAccessFromDeny() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addDenyPolicyItem(item("u", false, "select", "drop"));
        applied.addDenyException(item("u", false, "select"));

        ServiceRESTUtil.processApplyPolicy(existing, applied);

        assertEquals(entries("u [drop] da=false"), entries(existing.getDenyPolicyItems()));
        assertEquals(entries("u [select] da=false"), entries(existing.getDenyExceptions()));
    }

    @Test
    public void testApplyToNewPrincipalAndGroup() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(item("u", false, "select"));

        RangerPolicyItem groupItem = item("u", false, "select");

        groupItem.setUsers(new ArrayList<>());
        groupItem.setGroups(new ArrayList<>(Collections.singletonList("g")));
        applied.addPolicyItem(groupItem);

        ServiceRESTUtil.processApplyPolicy(existing, applied);

        assertEquals(entries("group:g [select] da=false", "u [select] da=false"), entries(existing.getPolicyItems()));
    }

    @Test
    public void testApplyDoesNotChangeOtherPrincipalsSharingItem() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(item(new String[] {"u", "v"}, false, "select"));
        applied.addPolicyItem(item("u", false, "update"));

        ServiceRESTUtil.processApplyPolicy(existing, applied);

        assertEquals(entries("u [select, update] da=false", "v [select] da=false"), entries(existing.getPolicyItems()));
    }

    // ---------- apply and merge: grant option is tracked per access ----------

    @Test
    public void testApplyGrantOptionAppliesOnlyToAppliedAccesses() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(item("u", false, "select"));
        applied.addPolicyItem(item("u", true, "update"));

        ServiceRESTUtil.processApplyPolicy(existing, applied);

        assertEquals(entries("u [select] da=false", "u [update] da=true"), entries(existing.getPolicyItems()));
    }

    @Test
    public void testApplyDoesNotSpreadExistingGrantOption() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(item("u", false, "select"));
        existing.addPolicyItem(item("u", true, "update"));
        applied.addPolicyItem(item("u", false, "alter"));

        ServiceRESTUtil.processApplyPolicy(existing, applied);

        assertEquals(entries("u [alter, select] da=false", "u [update] da=true"), entries(existing.getPolicyItems()));
    }

    @Test
    public void testMergeGrantOptionAppliesOnlyToMergedAccesses() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(item("u", false, "select"));
        applied.addPolicyItem(item("u", true, "update"));

        ServiceRESTUtil.mergeExactMatchPolicyForResource(existing, applied);

        assertEquals(entries("u [select] da=false", "u [update] da=true"), entries(existing.getPolicyItems()));
    }

    @Test
    public void testMergeDoesNotSpreadExistingGrantOption() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(item("u", true, "select"));
        applied.addPolicyItem(item("u", false, "update"));

        ServiceRESTUtil.mergeExactMatchPolicyForResource(existing, applied);

        assertEquals(entries("u [select] da=true", "u [update] da=false"), entries(existing.getPolicyItems()));
    }

    // ---------- merge ----------

    @Test
    public void testMergeAddsAccessesAndLeavesDenyUntouched() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(item("u", false, "select"));
        existing.addDenyPolicyItem(item("u", false, "drop"));
        applied.addPolicyItem(item("u", false, "update", "drop"));

        ServiceRESTUtil.mergeExactMatchPolicyForResource(existing, applied);

        assertEquals(entries("u [drop, select, update] da=false"), entries(existing.getPolicyItems()));
        assertEquals(entries("u [drop] da=false"), entries(existing.getDenyPolicyItems()));
        assertTrue(existing.getDenyExceptions().isEmpty());
    }

    @Test
    public void testMergeKeepsConditionsOfExistingItems() {
        // import with mergeIfExists: the incoming policy has no conditions, the existing one does
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(conditionalItem("u", false, "select"));
        applied.addPolicyItem(item("u", false, "update"));

        ServiceRESTUtil.mergeExactMatchPolicyForResource(existing, applied);

        assertEquals(entries("u [select] da=false cond=1", "u [update] da=false"), entries(existing.getPolicyItems()));
    }

    @Test
    public void testApplyKeepsConditionsOfExistingItems() {
        RangerPolicy existing = policy();
        RangerPolicy applied  = policy();

        existing.addPolicyItem(conditionalItem("u", false, "select"));
        applied.addPolicyItem(item("u", false, "update"));

        ServiceRESTUtil.processApplyPolicy(existing, applied);

        assertEquals(entries("u [select] da=false cond=1", "u [update] da=false"), entries(existing.getPolicyItems()));
    }

    // ---------- helpers ----------

    private static RangerPolicy policy() {
        RangerPolicy                      ret       = new RangerPolicy();
        Map<String, RangerPolicyResource> resources = new HashMap<>();

        resources.put("database", new RangerPolicyResource("db"));
        resources.put("table", new RangerPolicyResource("t"));
        resources.put("column", new RangerPolicyResource("*"));

        ret.setService("cm_hive");
        ret.setResources(resources);

        return ret;
    }

    private static RangerPolicyItem item(String user, boolean delegateAdmin, String... accessTypes) {
        return item(new String[] {user}, delegateAdmin, accessTypes);
    }

    private static RangerPolicyItem item(String[] users, boolean delegateAdmin, String... accessTypes) {
        RangerPolicyItem ret = new RangerPolicyItem();

        ret.setUsers(new ArrayList<>(Arrays.asList(users)));
        ret.setDelegateAdmin(delegateAdmin);

        for (String accessType : accessTypes) {
            ret.addAccess(new RangerPolicyItemAccess(accessType, Boolean.TRUE));
        }

        return ret;
    }

    private static RangerPolicyItem conditionalItem(String user, boolean delegateAdmin, String... accessTypes) {
        RangerPolicyItem ret = item(user, delegateAdmin, accessTypes);

        ret.setConditions(new ArrayList<>(Collections.singletonList(IP_CONDITION)));

        return ret;
    }

    private static List<String> entries(String... entries) {
        List<String> ret = new ArrayList<>(Arrays.asList(entries));

        Collections.sort(ret);

        return ret;
    }

    /**
     * One entry per (item, user): "u [select, update] da=true cond=1"; cond is omitted when the item has no conditions.
     */
    private static List<String> entries(List<RangerPolicyItem> items) {
        List<String> ret = new ArrayList<>();

        for (RangerPolicyItem item : items) {
            TreeSet<String> accessTypes = new TreeSet<>();

            for (RangerPolicyItemAccess access : item.getAccesses()) {
                accessTypes.add(access.getType());
            }

            String suffix = " " + accessTypes + " da=" + item.getDelegateAdmin() + (item.getConditions().isEmpty() ? "" : " cond=" + item.getConditions().size());

            item.getUsers().forEach(user -> ret.add(user + suffix));
            item.getGroups().forEach(group -> ret.add("group:" + group + suffix));
        }

        Collections.sort(ret);

        return ret;
    }
}
