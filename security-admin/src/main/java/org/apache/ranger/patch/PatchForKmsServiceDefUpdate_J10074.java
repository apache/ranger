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
import org.apache.ranger.entity.XXServiceDef;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.model.validation.RangerServiceDefValidator;
import org.apache.ranger.plugin.model.validation.RangerValidator.Action;
import org.apache.ranger.plugin.store.EmbeddedServiceDefsUtil;
import org.apache.ranger.util.CLIUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;

@Component
public class PatchForKmsServiceDefUpdate_J10074 extends BaseLoader {
    private static final Logger logger = LoggerFactory.getLogger(PatchForKmsServiceDefUpdate_J10074.class);

    private static final String KMS_RESOURCE_KEYNAME = "keyname";

    @Autowired
    RangerDaoManager daoMgr;

    @Autowired
    ServiceDBStore svcStore;

    @Autowired
    RangerValidatorFactory validatorFactory;

    public static void main(String[] args) {
        logger.info("main()");
        try {
            PatchForKmsServiceDefUpdate_J10074 loader = (PatchForKmsServiceDefUpdate_J10074) CLIUtil.getBean(PatchForKmsServiceDefUpdate_J10074.class);
            loader.init();

            while (loader.isMoreToProcess()) {
                loader.load();
            }

            logger.info("Load complete. Exiting!!!");
            System.exit(0);
        } catch (Exception e) {
            logger.error("Error loading", e);
            System.exit(1);
        }
    }

    @Override
    public void init() throws Exception {
        // Do Nothing
    }

    @Override
    public void printStats() {
        logger.info("PatchForKmsServiceDefUpdate_J10074 data");
    }

    @Override
    public void execLoad() {
        logger.info("==> PatchForKmsServiceDefUpdate_J10074.execLoad()");
        try {
            if (!updateKmsServiceDef()) {
                logger.error("Failed to apply the patch.");
                System.exit(1);
            }
        } catch (Exception e) {
            logger.error("Error while PatchForKmsServiceDefUpdate_J10074()", e);
            System.exit(1);
        }
        logger.info("<== PatchForKmsServiceDefUpdate_J10074.execLoad()");
    }

    private boolean updateKmsServiceDef() throws Exception {
        XXServiceDef xXServiceDefObj = daoMgr.getXXServiceDef()
                .findByName(EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_KMS_NAME);

        if (xXServiceDefObj == null) {
            logger.info("KMS service-def not found in DB. No patching needed.");
            return true;
        }

        RangerServiceDef dbKmsServiceDef = svcStore.getServiceDefByName(
                EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_KMS_NAME);

        if (dbKmsServiceDef == null) {
            logger.error("KMS service-definition does not exist in the db store.");
            return false;
        }

        updateKeyNameResourceIgnoreCase(dbKmsServiceDef.getResources());

        RangerServiceDefValidator validator = validatorFactory.getServiceDefValidator(svcStore);
        validator.validate(dbKmsServiceDef, Action.UPDATE);

        RangerServiceDef ret = svcStore.updateServiceDef(dbKmsServiceDef);

        if (ret == null) {
            throw new RuntimeException("Error while updating "
                    + EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_KMS_NAME + " service-def");
        }

        return true;
    }

    private void updateKeyNameResourceIgnoreCase(List<RangerServiceDef.RangerResourceDef> resourceDefs) {
        if (resourceDefs == null) {
            return;
        }
        for (RangerServiceDef.RangerResourceDef resourceDef : resourceDefs) {
            if (KMS_RESOURCE_KEYNAME.equals(resourceDef.getName())) {
                Map<String, String> matcherOptions = resourceDef.getMatcherOptions();

                if (matcherOptions != null) {
                    logger.info("Updating matcherOptions.ignoreCase → 'true' for resource '{}'",
                            KMS_RESOURCE_KEYNAME);
                    matcherOptions.put("ignoreCase", "true");
                }
                break; // KMS has only one resource
            }
        }
    }
}
