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
package org.apache.ranger.patch;

import org.apache.ranger.biz.ServiceDBStore;
import org.apache.ranger.common.RangerValidatorFactory;
import org.apache.ranger.db.RangerDaoManager;
import org.apache.ranger.db.XXPolicyConditionDefDao;
import org.apache.ranger.entity.XXPolicyConditionDef;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerAccessTypeDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerPolicyConditionDef;
import org.apache.ranger.plugin.model.validation.RangerServiceDefValidator;
import org.apache.ranger.plugin.model.validation.RangerValidator.Action;
import org.apache.ranger.plugin.store.EmbeddedServiceDefsUtil;
import org.apache.ranger.plugin.util.ServiceDefUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * @description Unit tests for PatchForSchemaRegistryServiceDefUpdate_J10075
 */
@ExtendWith(MockitoExtension.class)
@TestMethodOrder(MethodOrderer.MethodName.class)
class TestPatchForSchemaRegistryServiceDefUpdate_J10075 {
    private static final Long   SERVICE_DEF_ID = 360L;
    private static final String SVC_DEF_NAME   = EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_SCHEMA_REGISTRY_NAME;

    private static void setField(Object target, String fieldName, Object value) throws Exception {
        Field f = target.getClass().getDeclaredField(fieldName);

        f.setAccessible(true);
        f.set(target, value);
    }

    private static RangerAccessTypeDef accessType(long itemId, String name, String... impliedGrants) {
        RangerAccessTypeDef ret = new RangerAccessTypeDef();

        ret.setItemId(itemId);
        ret.setName(name);
        ret.setImpliedGrants(Arrays.asList(impliedGrants));

        return ret;
    }

    /** schema-registry service-def as stored by an installation that predates implied grants */
    private static RangerServiceDef storedServiceDef() {
        RangerServiceDef ret = new RangerServiceDef();

        ret.setId(SERVICE_DEF_ID);
        ret.setName(SVC_DEF_NAME);
        ret.setAccessTypes(new ArrayList<>(Arrays.asList(accessType(1, "create"), accessType(2, "read"), accessType(3, "update"), accessType(4, "delete"))));
        ret.setPolicyConditions(new ArrayList<>(Collections.singletonList(implicitExpressionCondition(1L))));

        return ret;
    }

    private static RangerPolicyConditionDef implicitExpressionCondition(long itemId) {
        RangerPolicyConditionDef condition = new RangerPolicyConditionDef();

        condition.setItemId(itemId);
        condition.setName(ServiceDefUtil.IMPLICIT_CONDITION_EXPRESSION_NAME);

        return condition;
    }

    private static PlatformTransactionManager txManager() {
        PlatformTransactionManager txManager = Mockito.mock(PlatformTransactionManager.class);

        Mockito.when(txManager.getTransaction(Mockito.any(TransactionDefinition.class))).thenReturn(Mockito.mock(TransactionStatus.class));

        return txManager;
    }

    private static PatchForSchemaRegistryServiceDefUpdate_J10075 patch(ServiceDBStore svcStore, List<XXPolicyConditionDef> storedConditions, RangerServiceDefValidator validator) throws Exception {
        RangerDaoManager        daoMgr  = Mockito.mock(RangerDaoManager.class);
        XXPolicyConditionDefDao condDao = Mockito.mock(XXPolicyConditionDefDao.class);

        Mockito.lenient().when(daoMgr.getXXPolicyConditionDef()).thenReturn(condDao);
        Mockito.lenient().when(condDao.findByServiceDefId(SERVICE_DEF_ID)).thenReturn(storedConditions);

        RangerValidatorFactory validatorFactory = Mockito.mock(RangerValidatorFactory.class);

        Mockito.lenient().when(validatorFactory.getServiceDefValidator(Mockito.any())).thenReturn(validator);

        PatchForSchemaRegistryServiceDefUpdate_J10075 patch = new PatchForSchemaRegistryServiceDefUpdate_J10075();

        setField(patch, "svcDBStore", svcStore);
        setField(patch, "daoMgr", daoMgr);
        setField(patch, "validatorFactory", validatorFactory);
        setField(patch, "txManager", txManager());

        return patch;
    }

    private static RangerAccessTypeDef find(RangerServiceDef serviceDef, String name) {
        return serviceDef.getAccessTypes().stream().filter(accessType -> name.equals(accessType.getName())).findFirst().orElseThrow(() -> new AssertionError("access type not found: " + name));
    }

    @Test
    void test01_execLoad_createUpdateDeleteImplyRead() throws Exception {
        RangerServiceDef dbSvcDef = storedServiceDef();

        ServiceDBStore svcStore = Mockito.mock(ServiceDBStore.class);

        Mockito.when(svcStore.getServiceDefByName(SVC_DEF_NAME)).thenReturn(dbSvcDef);
        Mockito.when(svcStore.updateServiceDef(Mockito.any())).thenAnswer(invocation -> invocation.getArgument(0));

        RangerServiceDefValidator validator = Mockito.mock(RangerServiceDefValidator.class);

        patch(svcStore, Collections.emptyList(), validator).execLoad();

        Assertions.assertEquals(Collections.singletonList("read"), new ArrayList<>(find(dbSvcDef, "create").getImpliedGrants()));
        Assertions.assertEquals(Collections.singletonList("read"), new ArrayList<>(find(dbSvcDef, "update").getImpliedGrants()));
        Assertions.assertEquals(Collections.singletonList("read"), new ArrayList<>(find(dbSvcDef, "delete").getImpliedGrants()));
        Assertions.assertTrue(find(dbSvcDef, "read").getImpliedGrants().isEmpty(), "read must not imply anything");
        Mockito.verify(validator).validate(Mockito.any(RangerServiceDef.class), Mockito.eq(Action.UPDATE));
        Mockito.verify(svcStore).updateServiceDef(dbSvcDef);
    }

    @Test
    void test02_execLoad_keepsExistingImpliedGrants() throws Exception {
        RangerServiceDef dbSvcDef = storedServiceDef();

        dbSvcDef.getAccessTypes().set(3, accessType(4, "delete", "custom"));

        ServiceDBStore svcStore = Mockito.mock(ServiceDBStore.class);

        Mockito.when(svcStore.getServiceDefByName(SVC_DEF_NAME)).thenReturn(dbSvcDef);
        Mockito.when(svcStore.updateServiceDef(Mockito.any())).thenAnswer(invocation -> invocation.getArgument(0));

        patch(svcStore, Collections.emptyList(), Mockito.mock(RangerServiceDefValidator.class)).execLoad();

        Assertions.assertEquals(Arrays.asList("custom", "read"), new ArrayList<>(find(dbSvcDef, "delete").getImpliedGrants()));
    }

    @Test
    void test03_execLoad_alreadyUpToDate_doesNothing() throws Exception {
        RangerServiceDef dbSvcDef = storedServiceDef();

        dbSvcDef.setAccessTypes(new ArrayList<>(Arrays.asList(accessType(1, "create", "read"), accessType(2, "read"), accessType(3, "update", "read"), accessType(4, "delete", "READ"))));

        ServiceDBStore svcStore = Mockito.mock(ServiceDBStore.class);

        Mockito.when(svcStore.getServiceDefByName(SVC_DEF_NAME)).thenReturn(dbSvcDef);

        RangerServiceDefValidator validator = Mockito.mock(RangerServiceDefValidator.class);

        patch(svcStore, Collections.emptyList(), validator).execLoad();

        Mockito.verify(svcStore, Mockito.never()).updateServiceDef(Mockito.any());
        Mockito.verify(validator, Mockito.never()).validate(Mockito.any(RangerServiceDef.class), Mockito.any(Action.class));
    }

    @Test
    void test04_execLoad_updatesOnlyAccessTypesMissingTheGrant() throws Exception {
        RangerServiceDef dbSvcDef = storedServiceDef();

        dbSvcDef.getAccessTypes().set(0, accessType(1, "create", "read"));

        ServiceDBStore svcStore = Mockito.mock(ServiceDBStore.class);

        Mockito.when(svcStore.getServiceDefByName(SVC_DEF_NAME)).thenReturn(dbSvcDef);
        Mockito.when(svcStore.updateServiceDef(Mockito.any())).thenAnswer(invocation -> invocation.getArgument(0));

        patch(svcStore, Collections.emptyList(), Mockito.mock(RangerServiceDefValidator.class)).execLoad();

        Assertions.assertEquals(Collections.singletonList("read"), new ArrayList<>(find(dbSvcDef, "create").getImpliedGrants()), "must not be duplicated");
        Assertions.assertEquals(Collections.singletonList("read"), new ArrayList<>(find(dbSvcDef, "update").getImpliedGrants()));
        Assertions.assertEquals(Collections.singletonList("read"), new ArrayList<>(find(dbSvcDef, "delete").getImpliedGrants()));
    }

    @Test
    void test05_execLoad_implicitExpressionConditionIsNotPersisted() throws Exception {
        RangerServiceDef dbSvcDef = storedServiceDef();

        ServiceDBStore svcStore = Mockito.mock(ServiceDBStore.class);

        Mockito.when(svcStore.getServiceDefByName(SVC_DEF_NAME)).thenReturn(dbSvcDef);
        Mockito.when(svcStore.updateServiceDef(Mockito.any())).thenAnswer(invocation -> invocation.getArgument(0));

        patch(svcStore, Collections.emptyList(), Mockito.mock(RangerServiceDefValidator.class)).execLoad();

        Assertions.assertTrue(dbSvcDef.getPolicyConditions().isEmpty(), "implicit _expression added by the db read must not be persisted");
    }

    @Test
    void test06_execLoad_keepsStoredExpressionCondition() throws Exception {
        RangerServiceDef dbSvcDef = storedServiceDef();

        dbSvcDef.setPolicyConditions(new ArrayList<>(Collections.singletonList(implicitExpressionCondition(5L))));

        XXPolicyConditionDef stored = new XXPolicyConditionDef();

        stored.setItemId(5L);
        stored.setName(ServiceDefUtil.IMPLICIT_CONDITION_EXPRESSION_NAME);

        ServiceDBStore svcStore = Mockito.mock(ServiceDBStore.class);

        Mockito.when(svcStore.getServiceDefByName(SVC_DEF_NAME)).thenReturn(dbSvcDef);
        Mockito.when(svcStore.updateServiceDef(Mockito.any())).thenAnswer(invocation -> invocation.getArgument(0));

        patch(svcStore, Collections.singletonList(stored), Mockito.mock(RangerServiceDefValidator.class)).execLoad();

        Assertions.assertEquals(1, dbSvcDef.getPolicyConditions().size(), "a stored _expression condition may be referenced by policies and must be kept");
    }

    @Test
    void test07_execLoad_serviceDefNotInDb_doesNothing() throws Exception {
        ServiceDBStore svcStore = Mockito.mock(ServiceDBStore.class);

        Mockito.when(svcStore.getServiceDefByName(SVC_DEF_NAME)).thenReturn(null);

        patch(svcStore, Collections.emptyList(), Mockito.mock(RangerServiceDefValidator.class)).execLoad();

        Mockito.verify(svcStore, Mockito.never()).updateServiceDef(Mockito.any());
    }

    @Test
    void test08_execLoad_readAccessTypeMissing_throws() throws Exception {
        RangerServiceDef dbSvcDef = storedServiceDef();

        dbSvcDef.setAccessTypes(new ArrayList<>(Arrays.asList(accessType(1, "create"), accessType(3, "update"), accessType(4, "delete"))));

        ServiceDBStore svcStore = Mockito.mock(ServiceDBStore.class);

        Mockito.when(svcStore.getServiceDefByName(SVC_DEF_NAME)).thenReturn(dbSvcDef);

        PatchForSchemaRegistryServiceDefUpdate_J10075 patch = patch(svcStore, Collections.emptyList(), Mockito.mock(RangerServiceDefValidator.class));

        Assertions.assertThrows(RuntimeException.class, patch::execLoad);
        Mockito.verify(svcStore, Mockito.never()).updateServiceDef(Mockito.any());
    }

    @Test
    void test09_execLoad_updateReturnsNull_throws() throws Exception {
        ServiceDBStore svcStore = Mockito.mock(ServiceDBStore.class);

        Mockito.when(svcStore.getServiceDefByName(SVC_DEF_NAME)).thenReturn(storedServiceDef());
        Mockito.when(svcStore.updateServiceDef(Mockito.any())).thenReturn(null);

        PatchForSchemaRegistryServiceDefUpdate_J10075 patch = patch(svcStore, Collections.emptyList(), Mockito.mock(RangerServiceDefValidator.class));

        Assertions.assertThrows(RuntimeException.class, patch::execLoad);
    }
}
