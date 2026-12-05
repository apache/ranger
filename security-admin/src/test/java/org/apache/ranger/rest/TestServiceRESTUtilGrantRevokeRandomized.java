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
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Applies random sequences of Hive-shaped grant/revoke requests to a policy and, after every step, compares the
 * policy with a simple reference model of the Hive (SQL standard) behavior:
 * <ul>
 *   <li>GRANT adds the access types to each principal; a grant option that is already held is kept, and
 *       WITH GRANT OPTION sets it only on the granted access types</li>
 *   <li>REVOKE removes the access types from each principal</li>
 *   <li>REVOKE GRANT OPTION FOR clears the grant option on the access types the principal holds and keeps the access</li>
 *   <li>"all" stands for the access types it implies; revoking one of them from an "all" holder leaves the rest</li>
 * </ul>
 * A failure message contains the seed and all operations so far, so a sequence can be replayed.
 */
public class TestServiceRESTUtilGrantRevokeRandomized {
    private static final int SEQUENCES = 25;
    private static final int STEPS     = 8;

    private static final List<String> IMPLIED_BY_ALL = Arrays.asList("select", "update", "create", "drop", "alter", "index", "lock", "read", "write", "repladmin", "serviceadmin", "refresh");
    private static final List<String> PRINCIPALS     = Arrays.asList("user:u1", "user:u2", "user:u3", "group:g1", "role:r1");
    private static final List<String> ACCESS_POOL    = Arrays.asList("select", "update", "create", "drop", "alter", "index", "lock", "read", "write", "tempudfadmin", "all");

    @Test
    public void testRandomGrantRevokeSequencesMatchReferenceModel() {
        RangerServiceDef serviceDef = hiveServiceDef();

        for (long seed = 1; seed <= SEQUENCES; seed++) {
            runSequence(seed, serviceDef);
        }
    }

    private void runSequence(long seed, RangerServiceDef serviceDef) {
        Random                            random = new Random(seed);
        RangerPolicy                      policy = newPolicy();
        Map<String, Map<String, Boolean>> model  = new TreeMap<>();
        StringBuilder                     log    = new StringBuilder();

        for (int step = 1; step <= STEPS; step++) {
            boolean      isGrant      = random.nextInt(100) < 55;
            boolean      grantOption  = random.nextInt(100) < 30;
            List<String> principals   = pick(random, PRINCIPALS, 1 + random.nextInt(3));
            List<String> accessTypes  = pick(random, ACCESS_POOL, 1 + random.nextInt(3));
            String       operation    = (isGrant ? "GRANT " : grantOption ? "REVOKE GRANT OPTION FOR " : "REVOKE ") + accessTypes + (isGrant && grantOption ? " WITH GRANT OPTION" : "") + (isGrant ? " TO " : " FROM ") + principals;

            log.append("\n  ").append(step).append(": ").append(operation);

            Map<String, Map<String, Boolean>> before = copy(model);

            if (isGrant) {
                modelGrant(model, principals, accessTypes, grantOption);
            } else {
                modelRevoke(model, principals, accessTypes, grantOption);
            }

            GrantRevokeRequest request = newRequest(principals, accessTypes, grantOption);
            boolean            changed = isGrant ? ServiceRESTUtil.processGrantRequest(policy, request, serviceDef) : ServiceRESTUtil.processRevokeRequest(policy, request, serviceDef);
            String             where   = "seed=" + seed + " step=" + step + " operations:" + log + "\n  policy items: " + describe(policy);

            assertEquals(!before.equals(model), changed, "changed flag. " + where);
            assertEquals(model, effectivePermissions(policy), "effective permissions. " + where);
            assertStructure(policy, where);
        }
    }

    // ---------- reference model ----------

    private static void modelGrant(Map<String, Map<String, Boolean>> model, List<String> principals, List<String> accessTypes, boolean grantOption) {
        for (String principal : principals) {
            Map<String, Boolean> held = model.computeIfAbsent(principal, k -> new TreeMap<>());

            for (String accessType : expand(accessTypes)) {
                held.merge(accessType, grantOption, (current, requested) -> current || requested);
            }
        }
    }

    private static void modelRevoke(Map<String, Map<String, Boolean>> model, List<String> principals, List<String> accessTypes, boolean grantOptionOnly) {
        for (String principal : principals) {
            Map<String, Boolean> held = model.get(principal);

            if (held != null) {
                for (String accessType : expand(accessTypes)) {
                    if (grantOptionOnly) {
                        if (held.containsKey(accessType)) {
                            held.put(accessType, Boolean.FALSE);
                        }
                    } else {
                        held.remove(accessType);
                    }
                }

                if (held.isEmpty()) {
                    model.remove(principal);
                }
            }
        }
    }

    private static Set<String> expand(List<String> accessTypes) {
        Set<String> ret = new TreeSet<>();

        for (String accessType : accessTypes) {
            if ("all".equals(accessType)) {
                ret.addAll(IMPLIED_BY_ALL);
            } else {
                ret.add(accessType);
            }
        }

        return ret;
    }

    private static Map<String, Map<String, Boolean>> copy(Map<String, Map<String, Boolean>> model) {
        Map<String, Map<String, Boolean>> ret = new TreeMap<>();

        model.forEach((principal, held) -> ret.put(principal, new TreeMap<>(held)));

        return ret;
    }

    // ---------- what the policy grants ----------

    /**
     * principal -> concrete access type -> grant option; "all" is expanded and a grant option on any item that gives the access counts.
     */
    private static Map<String, Map<String, Boolean>> effectivePermissions(RangerPolicy policy) {
        Map<String, Map<String, Boolean>> ret = new TreeMap<>();

        for (RangerPolicyItem item : policy.getPolicyItems()) {
            boolean         grantOption = Boolean.TRUE.equals(item.getDelegateAdmin());
            List<String>    accessTypes = new ArrayList<>();
            List<String>    principals  = principalsOf(item);

            for (RangerPolicyItemAccess access : item.getAccesses()) {
                if (Boolean.TRUE.equals(access.getIsAllowed())) {
                    accessTypes.add(access.getType());
                }
            }

            for (String principal : principals) {
                Map<String, Boolean> held = ret.computeIfAbsent(principal, k -> new TreeMap<>());

                for (String accessType : expand(accessTypes)) {
                    held.merge(accessType, grantOption, (current, requested) -> current || requested);
                }
            }
        }

        ret.values().removeIf(Map::isEmpty);

        return ret;
    }

    private static void assertStructure(RangerPolicy policy, String where) {
        for (RangerPolicyItem item : policy.getPolicyItems()) {
            assertFalse(item.getAccesses().isEmpty(), "item without accesses. " + where);
            assertFalse(principalsOf(item).isEmpty(), "item without principals. " + where);

            for (RangerPolicyItemAccess access : item.getAccesses()) {
                assertTrue(Boolean.TRUE.equals(access.getIsAllowed()), "access not allowed. " + where);
            }
        }

        assertTrue(policy.getDenyPolicyItems().isEmpty() && policy.getAllowExceptions().isEmpty() && policy.getDenyExceptions().isEmpty(), "unexpected deny/exception items. " + where);
    }

    private static List<String> principalsOf(RangerPolicyItem item) {
        List<String> ret = new ArrayList<>();

        item.getUsers().forEach(user -> ret.add("user:" + user));
        item.getGroups().forEach(group -> ret.add("group:" + group));
        item.getRoles().forEach(role -> ret.add("role:" + role));

        return ret;
    }

    private static String describe(RangerPolicy policy) {
        List<String> ret = new ArrayList<>();

        for (RangerPolicyItem item : policy.getPolicyItems()) {
            TreeSet<String> accessTypes = new TreeSet<>();

            item.getAccesses().forEach(access -> accessTypes.add(access.getType()));

            ret.add(principalsOf(item) + " " + accessTypes + " da=" + item.getDelegateAdmin());
        }

        return ret.toString();
    }

    // ---------- request/policy builders ----------

    private static List<String> pick(Random random, List<String> pool, int count) {
        List<String> shuffled = new ArrayList<>(pool);

        Collections.shuffle(shuffled, random);

        return new ArrayList<>(shuffled.subList(0, count));
    }

    private static GrantRevokeRequest newRequest(List<String> principals, List<String> accessTypes, boolean grantOption) {
        GrantRevokeRequest  ret      = new GrantRevokeRequest();
        Map<String, String> resource = new HashMap<>();
        Set<String>         users    = new HashSet<>();
        Set<String>         groups   = new HashSet<>();
        Set<String>         roles    = new HashSet<>();

        for (String principal : principals) {
            String name = principal.substring(principal.indexOf(':') + 1);

            if (principal.startsWith("user:")) {
                users.add(name);
            } else if (principal.startsWith("group:")) {
                groups.add(name);
            } else {
                roles.add(name);
            }
        }

        resource.put("database", "db");
        resource.put("table", "t");
        resource.put("column", "*");

        ret.setGrantor("hive");
        ret.setResource(resource);
        ret.setUsers(users);
        ret.setGroups(groups);
        ret.setRoles(roles);
        ret.setAccessTypes(new HashSet<>(accessTypes));
        ret.setDelegateAdmin(grantOption);
        ret.setEnableAudit(true);
        ret.setReplaceExistingPermissions(false);

        return ret;
    }

    private static RangerPolicy newPolicy() {
        RangerPolicy                      ret       = new RangerPolicy();
        Map<String, RangerPolicyResource> resources = new HashMap<>();

        resources.put("database", new RangerPolicyResource("db"));
        resources.put("table", new RangerPolicyResource("t"));
        resources.put("column", new RangerPolicyResource("*"));

        ret.setService("dev_hive");
        ret.setResources(resources);
        ret.setPolicyItems(new ArrayList<>());

        return ret;
    }

    private static RangerServiceDef hiveServiceDef() {
        RangerServiceDef          ret            = new RangerServiceDef();
        List<RangerAccessTypeDef> accessTypeDefs = new ArrayList<>();

        ret.setName("hive");

        for (String accessType : Arrays.asList("select", "update", "create", "drop", "alter", "index", "lock", "read", "write", "repladmin", "serviceadmin", "tempudfadmin", "refresh")) {
            accessTypeDefs.add(new RangerAccessTypeDef(null, accessType, accessType, null, null));
        }

        accessTypeDefs.add(new RangerAccessTypeDef(null, "all", "All", null, IMPLIED_BY_ALL));

        ret.setAccessTypes(accessTypeDefs);

        return ret;
    }
}
