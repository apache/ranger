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
package org.apache.ranger.plugin.policyengine;

import org.apache.ranger.authorization.hadoop.config.RangerPluginConfig;
import org.apache.ranger.plugin.audit.RangerDefaultAuditHandler;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItem;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemAccess;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyResource;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerAccessTypeDef;
import org.apache.ranger.plugin.service.RangerBasePlugin;
import org.apache.ranger.plugin.store.EmbeddedServiceDefsUtil;
import org.apache.ranger.plugin.util.RangerRoles;
import org.apache.ranger.plugin.util.ServiceDefUtil;
import org.apache.ranger.plugin.util.ServicePolicies;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;

/**
 * Tests that "create", "update" and "delete" imply "read" in the schema-registry service-def that Ranger ships
 * (service-defs/ranger-servicedef-schema-registry.json), and that the policy engine honours it.
 * Unlike the json based policy engine tests, these use the shipped service-def and not an inline copy of it.
 */
@TestMethodOrder(MethodOrderer.MethodName.class)
class TestSchemaRegistryImpliedGrants {
    private static final String SERVICE_NAME = "dev_schema_registry";
    private static final String GROUP        = "test-group";
    private static final String SCHEMA       = "test-schema";

    private static RangerPluginContext pluginContext;

    @BeforeAll
    static void setUpBeforeClass() {
        RangerPluginConfig config = new RangerPluginConfig("hive", null, "hive", "cl1", "on-prem", null);

        pluginContext = new RangerPluginContext(config);

        // same as TestPolicyEngine: initializes the plugin config (super users/groups, audit exclusions)
        new RangerBasePlugin(config);
    }

    @Test
    void test01_shippedServiceDef_createUpdateDeleteImplyRead() throws Exception {
        RangerServiceDef serviceDef = shippedServiceDef();

        Assertions.assertEquals(Collections.singletonList("read"), new ArrayList<>(accessType(serviceDef, "create").getImpliedGrants()));
        Assertions.assertEquals(Collections.singletonList("read"), new ArrayList<>(accessType(serviceDef, "update").getImpliedGrants()));
        Assertions.assertEquals(Collections.singletonList("read"), new ArrayList<>(accessType(serviceDef, "delete").getImpliedGrants()));
        Assertions.assertTrue(accessType(serviceDef, "read").getImpliedGrants().isEmpty(), "read must not imply anything");
    }

    @Test
    void test02_shippedServiceDef_expandedGrants() throws Exception {
        Map<String, Collection<String>> expanded = ServiceDefUtil.getExpandedImpliedGrants(shippedServiceDef());

        Assertions.assertEquals(new HashSet<>(Arrays.asList("create", "read")), new HashSet<>(expanded.get("create")));
        Assertions.assertEquals(new HashSet<>(Arrays.asList("update", "read")), new HashSet<>(expanded.get("update")));
        Assertions.assertEquals(new HashSet<>(Arrays.asList("delete", "read")), new HashSet<>(expanded.get("delete")));
        Assertions.assertEquals(Collections.singleton("read"), new HashSet<>(expanded.get("read")));
    }

    @Test
    void test03_createOnlyPolicy_allowsCreateAndRead_butNotUpdateOrDelete() throws Exception {
        RangerPolicyEngineImpl engine = engine(shippedServiceDef(), allowPolicy(1L, "alice", "create"));

        Assertions.assertTrue(isAllowed(engine, "alice", "create"));
        Assertions.assertTrue(isAllowed(engine, "alice", "read"), "create must imply read");
        Assertions.assertFalse(isAllowed(engine, "alice", "update"), "create must not imply update");
        Assertions.assertFalse(isAllowed(engine, "alice", "delete"), "create must not imply delete");
    }

    @Test
    void test04_updateOnlyPolicy_allowsUpdateAndRead_butNotCreateOrDelete() throws Exception {
        RangerPolicyEngineImpl engine = engine(shippedServiceDef(), allowPolicy(1L, "bob", "update"));

        Assertions.assertTrue(isAllowed(engine, "bob", "update"));
        Assertions.assertTrue(isAllowed(engine, "bob", "read"), "update must imply read");
        Assertions.assertFalse(isAllowed(engine, "bob", "create"), "update must not imply create");
        Assertions.assertFalse(isAllowed(engine, "bob", "delete"), "update must not imply delete");
    }

    @Test
    void test05_deleteOnlyPolicy_allowsDeleteAndRead_butNotCreateOrUpdate() throws Exception {
        RangerPolicyEngineImpl engine = engine(shippedServiceDef(), allowPolicy(1L, "carol", "delete"));

        Assertions.assertTrue(isAllowed(engine, "carol", "delete"));
        Assertions.assertTrue(isAllowed(engine, "carol", "read"), "delete must imply read");
        Assertions.assertFalse(isAllowed(engine, "carol", "create"), "delete must not imply create");
        Assertions.assertFalse(isAllowed(engine, "carol", "update"), "delete must not imply update");
    }

    @Test
    void test06_readOnlyPolicy_allowsOnlyRead() throws Exception {
        RangerPolicyEngineImpl engine = engine(shippedServiceDef(), allowPolicy(1L, "dave", "read"));

        Assertions.assertTrue(isAllowed(engine, "dave", "read"));
        Assertions.assertFalse(isAllowed(engine, "dave", "create"), "read must not imply create");
        Assertions.assertFalse(isAllowed(engine, "dave", "update"), "read must not imply update");
        Assertions.assertFalse(isAllowed(engine, "dave", "delete"), "read must not imply delete");
    }

    @Test
    void test07_impliedRead_isNotGrantedToOtherUsers() throws Exception {
        RangerPolicyEngineImpl engine = engine(shippedServiceDef(), allowPolicy(1L, "alice", "create"));

        Assertions.assertFalse(isAllowed(engine, "mallory", "read"), "a user without a policy must not get read");
        Assertions.assertFalse(isAllowed(engine, "mallory", "create"));
    }

    @Test
    void test08_explicitCreateAndReadPolicy_stillWorks() throws Exception {
        // shape of the policies that exist today: read granted explicitly next to create
        RangerPolicyEngineImpl engine = engine(shippedServiceDef(), allowPolicy(1L, "alice", "create", "read"));

        Assertions.assertTrue(isAllowed(engine, "alice", "create"));
        Assertions.assertTrue(isAllowed(engine, "alice", "read"));
        Assertions.assertFalse(isAllowed(engine, "alice", "update"));
    }

    @Test
    void test09_existingCreateOnlyPolicy_gainsReadWhenServiceDefIsUpdated_withoutChangingThePolicy() throws Exception {
        // an existing create-only policy, identical in both engines; only the service-def differs:
        // the one stored before the patch (no implied grants) and the one stored after it
        RangerPolicyEngineImpl beforePatch = engine(withoutImpliedGrants(shippedServiceDef()), allowPolicy(1L, "alice", "create"));
        RangerPolicyEngineImpl afterPatch  = engine(shippedServiceDef(), allowPolicy(1L, "alice", "create"));

        Assertions.assertTrue(isAllowed(beforePatch, "alice", "create"));
        Assertions.assertFalse(isAllowed(beforePatch, "alice", "read"), "without implied grants, create does not give read");
        Assertions.assertTrue(isAllowed(afterPatch, "alice", "create"));
        Assertions.assertTrue(isAllowed(afterPatch, "alice", "read"), "with implied grants, the same policy gives read");
    }

    @Test
    void test10_denyOnDelete_alsoDeniesRead() throws Exception {
        // documents the behaviour change: implied grants apply to deny items too
        RangerPolicyEngineImpl beforePatch = engine(withoutImpliedGrants(shippedServiceDef()), allowReadDeleteDenyDeletePolicy());
        RangerPolicyEngineImpl afterPatch  = engine(shippedServiceDef(), allowReadDeleteDenyDeletePolicy());

        Assertions.assertFalse(isAllowed(beforePatch, "alice", "delete"));
        Assertions.assertTrue(isAllowed(beforePatch, "alice", "read"), "before: deny on delete leaves read allowed");
        Assertions.assertFalse(isAllowed(afterPatch, "alice", "delete"));
        Assertions.assertFalse(isAllowed(afterPatch, "alice", "read"), "after: deny on delete also denies read");
    }

    private static RangerServiceDef shippedServiceDef() throws Exception {
        RangerServiceDef ret = EmbeddedServiceDefsUtil.instance().getEmbeddedServiceDef(EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_SCHEMA_REGISTRY_NAME);

        Assertions.assertNotNull(ret, "schema-registry service-def not found");

        return ServiceDefUtil.normalize(ret);
    }

    private static RangerServiceDef withoutImpliedGrants(RangerServiceDef serviceDef) {
        for (RangerAccessTypeDef accessType : serviceDef.getAccessTypes()) {
            accessType.setImpliedGrants(new ArrayList<>());
        }

        return serviceDef;
    }

    private static RangerAccessTypeDef accessType(RangerServiceDef serviceDef, String name) {
        return serviceDef.getAccessTypes().stream().filter(accessType -> name.equals(accessType.getName())).findFirst().orElseThrow(() -> new AssertionError("access type not found: " + name));
    }

    private static RangerPolicyItem item(String user, String... accessTypes) {
        RangerPolicyItem ret = new RangerPolicyItem();

        for (String accessType : accessTypes) {
            ret.addAccess(new RangerPolicyItemAccess(accessType, true));
        }

        ret.setUsers(Collections.singletonList(user));

        return ret;
    }

    private static RangerPolicy allowReadDeleteDenyDeletePolicy() {
        RangerPolicy ret = allowPolicy(1L, "alice", "read", "delete");

        ret.setDenyPolicyItems(new ArrayList<>(Collections.singletonList(item("alice", "delete"))));

        return ret;
    }

    private static RangerPolicy allowPolicy(long id, String user, String... accessTypes) {
        RangerPolicy ret = new RangerPolicy();

        ret.setId(id);
        ret.setName("policy-" + id);
        ret.setService(SERVICE_NAME);
        ret.setServiceType(EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_SCHEMA_REGISTRY_NAME);
        ret.setIsEnabled(true);
        ret.setIsAuditEnabled(true);

        Map<String, RangerPolicyResource> resources = new HashMap<>();

        resources.put("schema-group", new RangerPolicyResource(GROUP));
        resources.put("schema-metadata", new RangerPolicyResource(SCHEMA));

        ret.setResources(resources);
        ret.setPolicyItems(new ArrayList<>(Collections.singletonList(item(user, accessTypes))));

        return ret;
    }

    private static RangerPolicyEngineImpl engine(RangerServiceDef serviceDef, RangerPolicy... policies) {
        ServicePolicies servicePolicies = new ServicePolicies();

        servicePolicies.setPolicyVersion(100L);
        servicePolicies.setServiceName(SERVICE_NAME);
        servicePolicies.setServiceDef(serviceDef);
        servicePolicies.setPolicies(new ArrayList<>(Arrays.asList(policies)));

        RangerRoles roles = new RangerRoles();

        roles.setServiceName(SERVICE_NAME);
        roles.setRoleVersion(-1L);
        roles.setRangerRoles(new HashSet<>());

        return new RangerPolicyEngineImpl(servicePolicies, pluginContext, roles);
    }

    private static boolean isAllowed(RangerPolicyEngineImpl engine, String user, String accessType) {
        RangerAccessResourceImpl resource = new RangerAccessResourceImpl();

        resource.setValue("schema-group", GROUP);
        resource.setValue("schema-metadata", SCHEMA);

        RangerAccessRequestImpl request = new RangerAccessRequestImpl(resource, accessType, user, Collections.emptySet(), null);
        RangerAccessResult      result  = engine.evaluatePolicies(request, RangerPolicy.POLICY_TYPE_ACCESS, new RangerDefaultAuditHandler());

        Assertions.assertNotNull(result, "no result for " + user + "/" + accessType);

        return result.getIsAllowed();
    }
}
