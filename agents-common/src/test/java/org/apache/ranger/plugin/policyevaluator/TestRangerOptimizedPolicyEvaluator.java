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

package org.apache.ranger.plugin.policyevaluator;

import org.apache.ranger.authorization.hadoop.config.RangerPluginConfig;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerPolicy.RangerDataMaskPolicyItem;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItem;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemAccess;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemDataMaskInfo;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemRowFilterInfo;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyResource;
import org.apache.ranger.plugin.model.RangerPolicy.RangerRowFilterPolicyItem;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResourceImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessResult;
import org.apache.ranger.plugin.policyengine.RangerPluginContext;
import org.apache.ranger.plugin.policyengine.RangerPolicyEngineImpl;
import org.apache.ranger.plugin.policyengine.RangerPolicyEngineOptions;
import org.apache.ranger.plugin.store.EmbeddedServiceDefsUtil;
import org.apache.ranger.plugin.util.RangerAccessRequestUtil;
import org.apache.ranger.plugin.util.ServicePolicies;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestRangerOptimizedPolicyEvaluator {
    private static final String USER = "user1";
    private static final String[] ACCESS_TYPES = {"select", "SELECT", "Select", "\u017Felect"}; // last one: equalsIgnoreCase() matches, toLowerCase() doesn't

    private final RangerServiceDef serviceDef = getHiveServiceDef();

    @Test
    public void testAccessTypeCaseInDenyPolicy() {
        for (String accessType : ACCESS_TYPES) {
            RangerPolicyEngineImpl engine = createEngine(allowAllPolicy(), denyPolicy("select"));
            for (int i = 0; i < 4; i++) {
                RangerAccessResult result = engine.evaluatePolicies(createRequest(accessType), RangerPolicy.POLICY_TYPE_ACCESS, null);
                assertFalse(result.getIsAllowed(), accessType + ": evaluation #" + i);
                assertEquals(2, result.getPolicyId(), accessType + ": evaluation #" + i);
            }
        }
    }

    @Test
    public void testAccessTypeCaseWithImpliedGrants() {
        for (String accessType : ACCESS_TYPES) {
            RangerPolicyEngineImpl engine = createEngine(allowAllPolicy(), denyPolicy("all"));
            for (int i = 0; i < 4; i++) {
                assertFalse(engine.evaluatePolicies(createRequest(accessType), RangerPolicy.POLICY_TYPE_ACCESS, null).getIsAllowed(), accessType + ": evaluation #" + i);
            }
        }
    }

    @Test
    public void testAccessTypeCaseWithMultipleRequestedAccessTypes() {
        RangerPolicyEngineImpl engine = createEngine(allowAllPolicy(), denyPolicy("select"));
        for (int i = 0; i < 4; i++) {
            RangerAccessRequestImpl request = createRequest("UPDATE");
            RangerAccessRequestUtil.setAllRequestedAccessTypes(request.getContext(), new HashSet<>(Arrays.asList("SELECT", "UPDATE", "READ")));
            RangerAccessRequestUtil.setAllRequestedAccessTypeGroups(request, new HashSet<>(Arrays.asList(Collections.singleton("SELECT"), Collections.singleton("UPDATE"), Collections.singleton("READ"))));
            assertFalse(engine.evaluatePolicies(request, RangerPolicy.POLICY_TYPE_ACCESS, null).getIsAllowed(), "evaluation #" + i);
        }
    }

    @Test
    public void testAccessTypeCaseInDataMaskAndRowFilterPolicies() {
        RangerDataMaskPolicyItem maskItem = initItem(new RangerDataMaskPolicyItem(), "select");
        RangerRowFilterPolicyItem rowFilterItem = initItem(new RangerRowFilterPolicyItem(), "select");

        maskItem.setDataMaskInfo(new RangerPolicyItemDataMaskInfo("MASK_NULL", null, null));
        rowFilterItem.setRowFilterInfo(new RangerPolicyItemRowFilterInfo("id = 1"));

        RangerPolicy maskPolicy = createPolicy(3, RangerPolicy.POLICY_TYPE_DATAMASK, "database", "table", "column");
        RangerPolicy rowFilterPolicy = createPolicy(4, RangerPolicy.POLICY_TYPE_ROWFILTER, "database", "table");

        maskPolicy.getDataMaskPolicyItems().add(maskItem);
        rowFilterPolicy.getRowFilterPolicyItems().add(rowFilterItem);

        for (String accessType : ACCESS_TYPES) {
            RangerPolicyEngineImpl engine = createEngine(allowAllPolicy(), maskPolicy, rowFilterPolicy);
            for (int i = 0; i < 4; i++) {
                RangerAccessRequestImpl rowFilterRequest = createRequest(accessType);
                rowFilterRequest.setResource(createResource("database", "table"));
                assertTrue(engine.evaluatePolicies(createRequest(accessType), RangerPolicy.POLICY_TYPE_DATAMASK, null).isMaskEnabled(), accessType + ": evaluation #" + i);
                assertTrue(engine.evaluatePolicies(rowFilterRequest, RangerPolicy.POLICY_TYPE_ROWFILTER, null).isRowFilterEnabled(), accessType + ": evaluation #" + i);
            }
        }
    }

    @Test
    public void testAccessTypeCaseInAllowPolicy() {
        for (String accessType : ACCESS_TYPES) {
            RangerPolicy allowPolicy = createPolicy(5, RangerPolicy.POLICY_TYPE_ACCESS, "database", "table", "column");
            allowPolicy.getPolicyItems().add(initItem(new RangerPolicyItem(), "select"));
            RangerPolicyEngineImpl engine = createEngine(allowPolicy);
            for (int i = 0; i < 4; i++) {
                RangerAccessResult result = engine.evaluatePolicies(createRequest(accessType), RangerPolicy.POLICY_TYPE_ACCESS, null);
                assertTrue(result.getIsAllowed(), accessType + ": evaluation #" + i);
                assertEquals(5, result.getPolicyId(), accessType + ": evaluation #" + i);
            }
        }
    }

    @Test
    public void testNonMatchingAccessType() {
        RangerPolicyEngineImpl engine = createEngine(allowAllPolicy(), denyPolicy("select"));
        for (int i = 0; i < 4; i++) {
            assertTrue(engine.evaluatePolicies(createRequest("update"), RangerPolicy.POLICY_TYPE_ACCESS, null).getIsAllowed(), "evaluation #" + i);
        }
    }

    private static RangerServiceDef getHiveServiceDef() {
        try {
            return EmbeddedServiceDefsUtil.instance().getEmbeddedServiceDef(EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_HIVE_NAME);
        } catch (Exception excp) {
            throw new IllegalStateException("failed to load Hive service-def", excp);
        }
    }

    private RangerPolicyEngineImpl createEngine(RangerPolicy... policies) {
        ServicePolicies servicePolicies = new ServicePolicies();
        RangerPolicyEngineOptions options = new RangerPolicyEngineOptions();
        servicePolicies.setServiceName("hive");
        servicePolicies.setServiceDef(serviceDef);
        servicePolicies.setPolicyVersion(1L);
        servicePolicies.setPolicies(new ArrayList<>(Arrays.asList(policies)));
        return new RangerPolicyEngineImpl(servicePolicies, new RangerPluginContext(new RangerPluginConfig("hive", "hive", "test", "cl1", "on-prem", options)), null);
    }

    private RangerPolicy allowAllPolicy() {
        RangerPolicy ret = createPolicy(1, RangerPolicy.POLICY_TYPE_ACCESS, "database", "table", "column");
        ret.getPolicyItems().add(initItem(new RangerPolicyItem(), serviceDef.getAccessTypes().stream().map(RangerServiceDef.RangerAccessTypeDef::getName).toArray(String[]::new)));
        return ret;
    }

    private RangerPolicy denyPolicy(String accessType) {
        RangerPolicy ret = createPolicy(2, RangerPolicy.POLICY_TYPE_ACCESS, "database", "table", "column");
        ret.getDenyPolicyItems().add(initItem(new RangerPolicyItem(), accessType));
        return ret;
    }

    private static RangerPolicy createPolicy(long id, int policyType, String... resourceNames) {
        RangerPolicy ret = new RangerPolicy();
        Map<String, RangerPolicyResource> resources = new HashMap<>();
        for (String resourceName : resourceNames) {
            resources.put(resourceName, new RangerPolicyResource(resourceName + "1"));
        }
        ret.setId(id);
        ret.setName("policy-" + id);
        ret.setService("hive");
        ret.setPolicyType(policyType);
        ret.setResources(resources);
        return ret;
    }

    private static <T extends RangerPolicyItem> T initItem(T item, String... accessTypes) {
        List<RangerPolicyItemAccess> accesses = new ArrayList<>();
        for (String accessType : accessTypes) {
            accesses.add(new RangerPolicyItemAccess(accessType, true));
        }
        item.setAccesses(accesses);
        item.setUsers(new ArrayList<>(Collections.singletonList(USER)));
        return item;
    }

    private RangerAccessRequestImpl createRequest(String accessType) {
        Set<String> noGroups = Collections.emptySet();
        return new RangerAccessRequestImpl(createResource("database", "table", "column"), accessType, USER, noGroups, noGroups);
    }

    private RangerAccessResourceImpl createResource(String... resourceNames) {
        RangerAccessResourceImpl ret = new RangerAccessResourceImpl();
        for (String resourceName : resourceNames) {
            ret.setValue(resourceName, resourceName + "1");
        }
        ret.setServiceDef(serviceDef);
        return ret;
    }
}
