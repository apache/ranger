/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ranger.patch;

import org.apache.ranger.biz.ServiceDBStore;
import org.apache.ranger.common.JSONUtil;
import org.apache.ranger.common.RangerValidatorFactory;
import org.apache.ranger.db.RangerDaoManager;
import org.apache.ranger.db.XXPolicyConditionDefDao;
import org.apache.ranger.db.XXServiceDefDao;
import org.apache.ranger.entity.XXPolicyConditionDef;
import org.apache.ranger.entity.XXServiceDef;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerPolicyConditionDef;
import org.apache.ranger.plugin.model.validation.RangerServiceDefValidator;
import org.apache.ranger.plugin.model.validation.RangerValidator.Action;
import org.apache.ranger.plugin.store.EmbeddedServiceDefsUtil;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

class TestPatchForOzoneServiceDefPolicyConditionUpdate_J10073 {
    private static final String OZONE          = EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_OZONE_NAME;
    private static final String ACTION_MATCHES = "action-matches";
    private static final Long   SERVICE_DEF_ID = 201L;

    // differs from the item id in the embedded service-def: PatchForOzoneServiceDefPolicyConditionUpdate_J10066
    // gives action-matches the next free item id of the service-def in the DB
    private static final Long ACTION_MATCHES_ITEM_ID_IN_DB = 7L;

    // options as stored before the S3 Object Lock actions were added
    private static final String UI_HINT_IN_DB = "{ \"isMultiValue\":true, \"options\": [\"*\", \"GetObject\", \"PutObject\"], \"actionRequirementsFile\": \"ozone\" }";

    private XXServiceDefDao           xxServiceDefDao;
    private XXPolicyConditionDefDao   xxPolicyConditionDefDao;
    private ServiceDBStore            svcDBStore;
    private RangerServiceDefValidator validator;

    private PatchForOzoneServiceDefPolicyConditionUpdate_J10073 patch;

    @BeforeEach
    void setUp() throws Exception {
        RangerDaoManager       daoMgr           = Mockito.mock(RangerDaoManager.class);
        RangerValidatorFactory validatorFactory = Mockito.mock(RangerValidatorFactory.class);
        XXServiceDef           xxServiceDef     = new XXServiceDef();

        xxServiceDef.setId(SERVICE_DEF_ID);

        xxServiceDefDao         = Mockito.mock(XXServiceDefDao.class);
        xxPolicyConditionDefDao = Mockito.mock(XXPolicyConditionDefDao.class);
        svcDBStore              = Mockito.mock(ServiceDBStore.class);
        validator               = Mockito.mock(RangerServiceDefValidator.class);

        Mockito.when(daoMgr.getXXServiceDef()).thenReturn(xxServiceDefDao);
        Mockito.when(daoMgr.getXXPolicyConditionDef()).thenReturn(xxPolicyConditionDefDao);
        Mockito.when(xxServiceDefDao.findByName(OZONE)).thenReturn(xxServiceDef);
        Mockito.when(xxPolicyConditionDefDao.findByServiceDefIdAndName(SERVICE_DEF_ID, ACTION_MATCHES)).thenReturn(actionMatchesInDb(UI_HINT_IN_DB));
        Mockito.when(svcDBStore.getServiceDefByName(OZONE)).thenReturn(ozoneServiceDefInDb(false));
        Mockito.when(validatorFactory.getServiceDefValidator(svcDBStore)).thenReturn(validator);

        patch                  = new PatchForOzoneServiceDefPolicyConditionUpdate_J10073();
        patch.daoMgr           = daoMgr;
        patch.svcDBStore       = svcDBStore;
        patch.jsonUtil         = new JSONUtil();
        patch.validatorFactory = validatorFactory;
    }

    @Test
    void testExecLoad_updatesOptionsOfActionMatchesInDb() throws Exception {
        patch.execLoad();

        RangerServiceDef updated = updatedServiceDef();
        String           uiHint  = onlyActionMatches(updated).getUiHint();

        Assertions.assertEquals(embeddedActionMatchesUiHint(), uiHint);

        for (String action : new String[] {"GetBucketObjectLockConfiguration", "PutBucketObjectLockConfiguration", "GetObjectRetention", "PutObjectRetention", "GetObjectLegalHold", "PutObjectLegalHold", "BypassGovernanceRetention"}) {
            Assertions.assertTrue(uiHint.contains("\"" + action + "\""), action + " is missing from the options: " + uiHint);
        }

        Mockito.verify(validator).validate(updated, Action.UPDATE);
    }

    @Test
    void testExecLoad_keepsItemIdOfActionMatchesInDb() throws Exception {
        patch.execLoad();

        Assertions.assertEquals(ACTION_MATCHES_ITEM_ID_IN_DB, onlyActionMatches(updatedServiceDef()).getItemId());
    }

    @Test
    void testExecLoad_actionMatchesShownInServiceDef_isNotDuplicated() throws Exception {
        Mockito.when(svcDBStore.getServiceDefByName(OZONE)).thenReturn(ozoneServiceDefInDb(true));

        patch.execLoad();

        RangerServiceDef updated = updatedServiceDef();

        Assertions.assertEquals(2, updated.getPolicyConditions().size());
        Assertions.assertEquals(embeddedActionMatchesUiHint(), onlyActionMatches(updated).getUiHint());
    }

    @Test
    void testExecLoad_actionMatchesNotInDb_skipsUpdate() throws Exception {
        Mockito.when(xxPolicyConditionDefDao.findByServiceDefIdAndName(SERVICE_DEF_ID, ACTION_MATCHES)).thenReturn(null);

        patch.execLoad();

        Mockito.verify(svcDBStore, Mockito.never()).updateServiceDef(Mockito.any());
    }

    @Test
    void testExecLoad_optionsAlreadyUpToDate_skipsUpdate() throws Exception {
        Mockito.when(xxPolicyConditionDefDao.findByServiceDefIdAndName(SERVICE_DEF_ID, ACTION_MATCHES)).thenReturn(actionMatchesInDb(embeddedActionMatchesUiHint()));

        patch.execLoad();

        Mockito.verify(svcDBStore, Mockito.never()).updateServiceDef(Mockito.any());
    }

    @Test
    void testExecLoad_serviceDefNotInDb_skipsUpdate() throws Exception {
        Mockito.when(xxServiceDefDao.findByName(OZONE)).thenReturn(null);

        patch.execLoad();

        Mockito.verify(svcDBStore, Mockito.never()).updateServiceDef(Mockito.any());
    }

    @Test
    void testExecLoad_updateFails_throws() throws Exception {
        Mockito.when(svcDBStore.updateServiceDef(Mockito.any())).thenThrow(new IllegalStateException("update failed"));

        Assertions.assertThrows(RuntimeException.class, () -> patch.execLoad());
    }

    private RangerServiceDef updatedServiceDef() throws Exception {
        ArgumentCaptor<RangerServiceDef> updated = ArgumentCaptor.forClass(RangerServiceDef.class);

        Mockito.verify(svcDBStore).updateServiceDef(updated.capture());

        return updated.getValue();
    }

    private static RangerPolicyConditionDef onlyActionMatches(RangerServiceDef serviceDef) {
        List<RangerPolicyConditionDef> actionMatches = new ArrayList<>();

        for (RangerPolicyConditionDef policyCondition : serviceDef.getPolicyConditions()) {
            if (ACTION_MATCHES.equals(policyCondition.getName())) {
                actionMatches.add(policyCondition);
            }
        }

        Assertions.assertEquals(1, actionMatches.size(), ACTION_MATCHES + " policy conditions in the updated service-def");

        return actionMatches.get(0);
    }

    private static String embeddedActionMatchesUiHint() throws Exception {
        String ret = null;

        for (RangerPolicyConditionDef policyCondition : EmbeddedServiceDefsUtil.instance().getEmbeddedServiceDef(OZONE).getPolicyConditions()) {
            if (ACTION_MATCHES.equals(policyCondition.getName())) {
                ret = policyCondition.getUiHint();
            }
        }

        Assertions.assertNotNull(ret, ACTION_MATCHES + " in the embedded ozone service-def");

        return ret;
    }

    private static XXPolicyConditionDef actionMatchesInDb(String uiHint) {
        XXPolicyConditionDef ret = new XXPolicyConditionDef();

        ret.setItemId(ACTION_MATCHES_ITEM_ID_IN_DB);
        ret.setName(ACTION_MATCHES);
        ret.setUiHint(uiHint);

        return ret;
    }

    // Ranger Admin leaves action-matches out of the service-def it returns unless the action matcher is enabled
    private static RangerServiceDef ozoneServiceDefInDb(boolean actionMatchesShown) {
        List<RangerPolicyConditionDef> policyConditions = new ArrayList<>();
        RangerPolicyConditionDef       ipRange          = new RangerPolicyConditionDef();

        ipRange.setItemId(1L);
        ipRange.setName("ip-range");

        policyConditions.add(ipRange);

        if (actionMatchesShown) {
            RangerPolicyConditionDef actionMatches = new RangerPolicyConditionDef();

            actionMatches.setItemId(ACTION_MATCHES_ITEM_ID_IN_DB);
            actionMatches.setName(ACTION_MATCHES);
            actionMatches.setUiHint(UI_HINT_IN_DB);

            policyConditions.add(actionMatches);
        }

        RangerServiceDef ret = new RangerServiceDef();

        ret.setId(SERVICE_DEF_ID);
        ret.setName(OZONE);
        ret.setOptions(new HashMap<>());
        ret.setPolicyConditions(policyConditions);

        return ret;
    }
}
