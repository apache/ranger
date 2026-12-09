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

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.ranger.biz.ServiceDBStore;
import org.apache.ranger.common.RangerValidatorFactory;
import org.apache.ranger.db.RangerDaoManager;
import org.apache.ranger.entity.XXPolicyConditionDef;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerAccessTypeDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerPolicyConditionDef;
import org.apache.ranger.plugin.model.validation.RangerServiceDefValidator;
import org.apache.ranger.plugin.model.validation.RangerValidator.Action;
import org.apache.ranger.plugin.store.EmbeddedServiceDefsUtil;
import org.apache.ranger.plugin.util.ServiceDefUtil;
import org.apache.ranger.util.CLIUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Makes the "create", "update" and "delete" access types of the schema-registry service-def imply "read".
 * Ranger Admin creates a service-def from the embedded definition only when the service-type does not exist
 * in its db, and never updates an existing one. An upgraded installation therefore keeps the stored
 * service-def, which has no impliedGrants for these access types, and every service of this type shares it.
 * <p>
 * Note: implied grants are applied to deny items and exceptions as well. After this patch, a deny on
 * "create", "update" or "delete" also denies "read", and an allow-exception on them also excludes "read".
 */
@Component
public class PatchForSchemaRegistryServiceDefUpdate_J10075 extends BaseLoader {
    private static final Logger       logger                     = LoggerFactory.getLogger(PatchForSchemaRegistryServiceDefUpdate_J10075.class);
    private static final String       SCHEMA_REGISTRY_SVC_DEF    = EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_SCHEMA_REGISTRY_NAME;
    private static final String       IMPLIED_ACCESS_TYPE        = "read";
    private static final List<String> IMPLYING_ACCESS_TYPES      = Arrays.asList("create", "update", "delete");
    private static final String       IMPLYING_ACCESS_TYPES_TEXT = String.join(", ", IMPLYING_ACCESS_TYPES);

    @Autowired
    ServiceDBStore svcDBStore;

    @Autowired
    RangerDaoManager daoMgr;

    @Autowired
    @Qualifier(value = "transactionManager")
    PlatformTransactionManager txManager;

    @Autowired
    private RangerValidatorFactory validatorFactory;

    public static void main(String[] args) {
        logger.info("main()");

        try {
            PatchForSchemaRegistryServiceDefUpdate_J10075 loader = (PatchForSchemaRegistryServiceDefUpdate_J10075) CLIUtil.getBean(PatchForSchemaRegistryServiceDefUpdate_J10075.class);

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
        // DO NOTHING
    }

    @Override
    public void printStats() {
        logger.info("PatchForSchemaRegistryServiceDefUpdate_J10075 logs");
    }

    @Override
    public void execLoad() {
        logger.info("==> PatchForSchemaRegistryServiceDefUpdate_J10075.execLoad()");

        try {
            TransactionTemplate txTemplate = new TransactionTemplate(txManager);

            txTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);

            txTemplate.execute(new TransactionCallback<Object>() {
                @Override
                public Object doInTransaction(TransactionStatus status) {
                    try {
                        updateSchemaRegistryServiceDef();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }

                    return null;
                }
            });
        } catch (Exception e) {
            logger.error("PatchForSchemaRegistryServiceDefUpdate_J10075 FAILED: the implied grants ({} -> {}) were NOT applied to the '{}' service-def. "
                    + "Until they are applied, a user who is granted only one of these access types ({}) does not get '{}' access implicitly. "
                    + "Ranger will not retry this patch automatically. "
                    + "After the cause is fixed, update the service-def manually: "
                    + "PUT /service/public/v2/api/servicedef/name/{}, adding '{}' to the impliedGrants of the access types: {}. "
                    + "Cause of the failure: {}",
                    IMPLYING_ACCESS_TYPES_TEXT, IMPLIED_ACCESS_TYPE, SCHEMA_REGISTRY_SVC_DEF,
                    IMPLYING_ACCESS_TYPES_TEXT, IMPLIED_ACCESS_TYPE,
                    SCHEMA_REGISTRY_SVC_DEF, IMPLIED_ACCESS_TYPE, IMPLYING_ACCESS_TYPES_TEXT,
                    e.getMessage());
            logger.error("Error while executing PatchForSchemaRegistryServiceDefUpdate_J10075", e);

            throw new RuntimeException(e.getMessage());
        }

        logger.info("<== PatchForSchemaRegistryServiceDefUpdate_J10075.execLoad()");
    }

    private void updateSchemaRegistryServiceDef() throws Exception {
        RangerServiceDef dbServiceDef = svcDBStore.getServiceDefByName(SCHEMA_REGISTRY_SVC_DEF);

        if (dbServiceDef == null) {
            // Ranger Admin creates it from the embedded service-def on startup, which already contains these changes.
            logger.info("The {} service-definition does not exist in ranger db; nothing to update.", SCHEMA_REGISTRY_SVC_DEF);
        } else {
            List<String> updatedAccessTypes = addImpliedGrants(dbServiceDef);

            if (updatedAccessTypes.isEmpty()) {
                logger.info("The {} service-definition already has the implied grants; nothing to update.", SCHEMA_REGISTRY_SVC_DEF);
            } else {
                dbServiceDef.setPolicyConditions(removeImplicitConditionExpression(dbServiceDef));

                RangerServiceDefValidator validator = validatorFactory.getServiceDefValidator(svcDBStore);

                validator.validate(dbServiceDef, Action.UPDATE);

                RangerServiceDef updated = svcDBStore.updateServiceDef(dbServiceDef);

                if (updated == null) {
                    throw new RuntimeException("Error while updating " + SCHEMA_REGISTRY_SVC_DEF + " service-def");
                }

                logger.info("{} service-def has been updated: access types {} now imply '{}'", SCHEMA_REGISTRY_SVC_DEF, updatedAccessTypes, IMPLIED_ACCESS_TYPE);
            }
        }
    }

    /**
     * Adds "read" to the implied grants of create, update and delete; existing implied grants are preserved.
     *
     * @return names of the access types that have been changed; empty if the service-def is already up to date
     */
    private List<String> addImpliedGrants(RangerServiceDef dbServiceDef) {
        List<String>              ret         = new ArrayList<>();
        List<RangerAccessTypeDef> accessTypes = dbServiceDef.getAccessTypes();

        if (!hasAccessType(accessTypes, IMPLIED_ACCESS_TYPE)) {
            throw new RuntimeException("Error while updating " + SCHEMA_REGISTRY_SVC_DEF + " service-def: '" + IMPLIED_ACCESS_TYPE + "' access type not found");
        }

        for (RangerAccessTypeDef accessType : accessTypes) {
            if (IMPLYING_ACCESS_TYPES.contains(accessType.getName()) && !hasImpliedGrant(accessType, IMPLIED_ACCESS_TYPE)) {
                Set<String> impliedGrants = new LinkedHashSet<>();

                if (accessType.getImpliedGrants() != null) {
                    impliedGrants.addAll(accessType.getImpliedGrants());
                }

                impliedGrants.add(IMPLIED_ACCESS_TYPE);

                accessType.setImpliedGrants(impliedGrants);

                ret.add(accessType.getName());
            }
        }

        return ret;
    }

    private boolean hasAccessType(List<RangerAccessTypeDef> accessTypes, String name) {
        boolean ret = false;

        if (accessTypes != null) {
            for (RangerAccessTypeDef accessType : accessTypes) {
                if (StringUtils.equals(accessType.getName(), name)) {
                    ret = true;

                    break;
                }
            }
        }

        return ret;
    }

    private boolean hasImpliedGrant(RangerAccessTypeDef accessType, String grant) {
        boolean ret = false;

        if (CollectionUtils.isNotEmpty(accessType.getImpliedGrants())) {
            for (String impliedGrant : accessType.getImpliedGrants()) {
                if (StringUtils.equalsIgnoreCase(impliedGrant, grant)) {
                    ret = true;

                    break;
                }
            }
        }

        return ret;
    }

    /**
     * The service-def read from the db carries an implicit "_expression" condition added for the view; it must not be
     * persisted by this patch. A stored "_expression" condition is kept, as policies may refer to it.
     */
    private List<RangerPolicyConditionDef> removeImplicitConditionExpression(RangerServiceDef dbServiceDef) {
        List<RangerPolicyConditionDef> ret        = null;
        List<RangerPolicyConditionDef> conditions = dbServiceDef.getPolicyConditions();

        if (conditions != null) {
            Set<Long> storedConditionItemIds = new HashSet<>();

            for (XXPolicyConditionDef xCondition : daoMgr.getXXPolicyConditionDef().findByServiceDefId(dbServiceDef.getId())) {
                storedConditionItemIds.add(xCondition.getItemId());
            }

            ret = conditions.stream()
                    .filter(condition -> !ServiceDefUtil.IMPLICIT_CONDITION_EXPRESSION_NAME.equals(condition.getName()) || storedConditionItemIds.contains(condition.getItemId()))
                    .collect(Collectors.toList());
        }

        return ret;
    }
}
