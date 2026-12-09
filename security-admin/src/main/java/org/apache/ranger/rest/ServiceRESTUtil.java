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

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.ranger.biz.ServiceDBStore;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItem;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemAccess;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerAccessTypeDef;
import org.apache.ranger.plugin.store.EmbeddedServiceDefsUtil;
import org.apache.ranger.plugin.util.GrantRevokeRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Consumer;

public class ServiceRESTUtil {
    private static final Logger LOG                              = LoggerFactory.getLogger(ServiceRESTUtil.class);
    private static final String X_POLICY_SERVICE_SIGNATURE_UK    = "x_policy_UK_service_signature";
    private static final String X_POLICY_NAME_SERVICE_ZONE_UK    = "x_policy_UK_name_service_zone";

    private ServiceRESTUtil() {
        //To block instantiation
    }

    /**
     * Applies a grant request to the given policy.
     *
     * @return true if the policy's effective permissions changed, false if the grant was a no-op
     */
    public static boolean processGrantRequest(RangerPolicy policy, GrantRevokeRequest grantRequest) {
        return processGrantRequest(policy, grantRequest, null);
    }

    /**
     * Same as {@link #processGrantRequest(RangerPolicy, GrantRevokeRequest)}, but honors Hive's "all", which implies
     * other access types: granting an access type that a principal already holds through "all" is a no-op, and
     * granting "all" replaces the principal's individually granted implied access types.
     *
     * @param serviceDef service-def of the policy's service; access types are matched by name only when it is null
     *                   or not Hive's
     */
    public static boolean processGrantRequest(RangerPolicy policy, GrantRevokeRequest grantRequest, RangerServiceDef serviceDef) {
        LOG.debug("==> ServiceRESTUtil.processGrantRequest()");

        Map<String, Set<String>> impliedGrants    = getImpliedGrants(serviceDef);
        Set<String>              permissionsBefore = getPermissionSet(policy, impliedGrants);

        // replace all existing privileges for users, groups, and roles
        if (grantRequest.getReplaceExistingPermissions()) {
            removeUsersGroupsAndRolesFromPolicy(policy, grantRequest.getUsers(), grantRequest.getGroups(), grantRequest.getRoles());
        }

        Set<String> accessTypes   = grantRequest.getAccessTypes();
        boolean     delegateAdmin = Boolean.TRUE.equals(grantRequest.getDelegateAdmin());

        for (PrincipalType principalType : PrincipalType.values()) {
            for (String principal : principalType.getPrincipals(grantRequest)) {
                if (isInConditionalItem(policy, principalType, principal)) {
                    // splitting the principal out of its conditional items could drop or widen their conditions; append the grant as a separate item instead
                    RangerPolicy appliedPolicy = new RangerPolicy();

                    appliedPolicy.addPolicyItem(createPolicyItem(principalType, principal, accessTypes, delegateAdmin));

                    combinePolicy(policy, appliedPolicy);
                } else {
                    grantToPrincipal(policy, principalType, principal, accessTypes, delegateAdmin, impliedGrants);
                }
            }
        }

        compactPolicy(policy);

        boolean policyUpdated = !permissionsBefore.equals(getPermissionSet(policy, impliedGrants));

        LOG.debug("<== ServiceRESTUtil.processGrantRequest() : {}", policyUpdated);

        return policyUpdated;
    }

    /**
     * Applies a revoke request to the given policy.
     * When the request has delegateAdmin=true (e.g. Hive REVOKE GRANT OPTION FOR), only the grant option on the
     * given access types is revoked; the access types themselves are retained.
     *
     * @return true if the policy's effective permissions changed, false if the revoke was a no-op
     */
    public static boolean processRevokeRequest(RangerPolicy existingRangerPolicy, GrantRevokeRequest revokeRequest) {
        return processRevokeRequest(existingRangerPolicy, revokeRequest, null);
    }

    /**
     * Same as {@link #processRevokeRequest(RangerPolicy, GrantRevokeRequest)}, but honors Hive's "all", which implies
     * other access types:
     * <ul>
     * <li>revoking an implied access type (select) from a principal holding "all" leaves the principal with the
     * remaining implied access types;</li>
     * <li>revoking "all" also revokes the access types it implies, even when they were granted individually.</li>
     * </ul>
     *
     * @param serviceDef service-def of the policy's service; access types are matched by name only when it is null
     *                   or not Hive's
     */
    public static boolean processRevokeRequest(RangerPolicy existingRangerPolicy, GrantRevokeRequest revokeRequest, RangerServiceDef serviceDef) {
        LOG.debug("==> ServiceRESTUtil.processRevokeRequest()");

        Map<String, Set<String>> impliedGrants    = getImpliedGrants(serviceDef);
        Set<String>              permissionsBefore = getPermissionSet(existingRangerPolicy, impliedGrants);

        // remove all existing privileges for users and groups
        if (revokeRequest.getReplaceExistingPermissions()) {
            removeUsersGroupsAndRolesFromPolicy(existingRangerPolicy, revokeRequest.getUsers(), revokeRequest.getGroups(), revokeRequest.getRoles());
        } else {
            Set<String>              accessTypes     = addImpliedAccessTypes(revokeRequest.getAccessTypes(), impliedGrants);
            boolean                  grantOptionOnly = Boolean.TRUE.equals(revokeRequest.getDelegateAdmin());

            for (PrincipalType principalType : PrincipalType.values()) {
                for (String principal : principalType.getPrincipals(revokeRequest)) {
                    expandImpliedAccesses(existingRangerPolicy.getPolicyItems(), existingRangerPolicy::addPolicyItem, principalType, principal, accessTypes, impliedGrants, grantOptionOnly);

                    if (grantOptionOnly) {
                        // only the grant option is revoked: items without a grant option and deny exceptions are not affected
                        revokeDelegateAdminFromPrincipal(existingRangerPolicy, principalType, principal, accessTypes);
                    } else {
                        expandImpliedAccesses(existingRangerPolicy.getDenyExceptions(), existingRangerPolicy::addDenyException, principalType, principal, accessTypes, impliedGrants, false);
                        removeAccessesFromPrincipal(existingRangerPolicy.getPolicyItems(), existingRangerPolicy::addPolicyItem, principalType, principal, accessTypes, null);
                        removeAccessesFromPrincipal(existingRangerPolicy.getDenyExceptions(), existingRangerPolicy::addDenyException, principalType, principal, accessTypes, Boolean.FALSE);
                    }
                }
            }

            compactPolicy(existingRangerPolicy);
        }

        boolean policyUpdated = !permissionsBefore.equals(getPermissionSet(existingRangerPolicy, impliedGrants));

        LOG.debug("<== ServiceRESTUtil.processRevokeRequest() : {}", policyUpdated);

        return policyUpdated;
    }

    public static boolean isXPolicyUniqueConstraintViolation(Throwable excp) {
        return isXPolicyServiceSignatureUniqueConstraintViolation(excp) || isXPolicyNameServiceZoneUniqueConstraintViolation(excp);
    }

    public static boolean isXPolicyServiceSignatureUniqueConstraintViolation(Throwable excp) {
        boolean   ret     = false;
        Throwable current = excp;

        // Supported DBs include the violated constraint name in unique-key errors.
        // Match only known x_policy constraints to avoid masking unrelated failures.
        while (current != null && !ret) {
            String message = current.getMessage();

            if (StringUtils.containsIgnoreCase(message, X_POLICY_SERVICE_SIGNATURE_UK)) {
                ret = true;
            }

            current = current.getCause();
        }

        return ret;
    }

    public static boolean isXPolicyNameServiceZoneUniqueConstraintViolation(Throwable excp) {
        boolean   ret     = false;
        Throwable current = excp;

        // Supported DBs include the violated constraint name in unique-key errors.
        // Match only known x_policy constraints to avoid masking unrelated failures.
        while (current != null && !ret) {
            String message = current.getMessage();

            if (StringUtils.containsIgnoreCase(message, X_POLICY_NAME_SERVICE_ZONE_UK)) {
                ret = true;
            }

            current = current.getCause();
        }

        return ret;
    }

    public static boolean isOptimisticLockException(Throwable excp) {
        boolean   ret     = false;
        Throwable current = excp;

        while (current != null && !ret) {
            String className = current.getClass().getName();
            String message   = current.getMessage();

            if (StringUtils.containsIgnoreCase(className, "OptimisticLockException")
                    || StringUtils.containsIgnoreCase(message, "OptimisticLockException")) {
                ret = true;
            }

            current = current.getCause();
        }

        return ret;
    }

    /**
     * Preserve persisted guid for GRANT update flow.
     * GRANT should update privileges on an existing policy, not change policy guid.
     */
    public static void preserveExistingPolicyGuidForGrantUpdate(ServiceDBStore svcStore, RangerPolicy policy) throws Exception {
        if (policy != null && StringUtils.isNotEmpty(policy.getGuid())) {
            return;
        }

        if (svcStore != null && policy != null && policy.getId() != null) {
            RangerPolicy existingPolicy = svcStore.getPolicy(policy.getId());

            if (existingPolicy != null
                    && StringUtils.isNotEmpty(existingPolicy.getGuid())) {
                policy.setGuid(existingPolicy.getGuid());
            }
        }
    }

    public static void processApplyPolicy(RangerPolicy existingPolicy, RangerPolicy appliedPolicy) {
        LOG.debug("==> ServiceRESTUtil.processApplyPolicy()");

        // Check if applied policy or existing policy contains any conditions
        if (ServiceRESTUtil.containsRangerCondition(existingPolicy) || ServiceRESTUtil.containsRangerCondition(appliedPolicy)) {
            LOG.info("Applied policy [{}] or existing policy [{}] contains condition(s). Combining two policies.", appliedPolicy, existingPolicy);

            combinePolicy(existingPolicy, appliedPolicy);
        } else {
            for (PolicyTermType termType : PolicyTermType.values()) {
                applyPolicyItems(existingPolicy, appliedPolicy, termType, true);
            }
        }

        LOG.debug("<== ServiceRESTUtil.processApplyPolicy()");
    }

    public static void mergeExactMatchPolicyForResource(RangerPolicy existingPolicy, RangerPolicy appliedPolicy) {
        LOG.debug("==> ServiceRESTUtil.mergeExactMatchPolicyForResource()");

        // merging principals out of conditional items could drop or widen their conditions; append the applied items instead
        if (ServiceRESTUtil.containsRangerCondition(existingPolicy) || ServiceRESTUtil.containsRangerCondition(appliedPolicy)) {
            combinePolicy(existingPolicy, appliedPolicy);
        } else {
            for (PolicyTermType termType : PolicyTermType.values()) {
                applyPolicyItems(existingPolicy, appliedPolicy, termType, false);
            }
        }

        LOG.debug("<== ServiceRESTUtil.mergeExactMatchPolicyForResource()");
    }

    /**
     * True if the principal is in an item, of any term, that has conditions.
     */
    private static boolean isInConditionalItem(RangerPolicy policy, PrincipalType principalType, String principal) {
        for (PolicyTermType termType : PolicyTermType.values()) {
            for (RangerPolicyItem policyItem : getPolicyItems(policy, termType)) {
                if (CollectionUtils.isNotEmpty(policyItem.getConditions()) && principalType.getPrincipals(policyItem).contains(principal)) {
                    return true;
                }
            }
        }

        return false;
    }

    static boolean containsRangerCondition(RangerPolicy policy) {
        boolean ret = false;

        LOG.debug("==> ServiceRESTUtil.containsRangerCondition({})", policy);

        if (policy != null) {
            if (CollectionUtils.isNotEmpty(policy.getConditions())) {
                ret = true;
            } else {
                List<RangerPolicyItem> allItems = new ArrayList<>();

                allItems.addAll(policy.getPolicyItems());
                allItems.addAll(policy.getDenyPolicyItems());
                allItems.addAll(policy.getAllowExceptions());
                allItems.addAll(policy.getDenyExceptions());

                for (RangerPolicyItem policyItem : allItems) {
                    if (!policyItem.getConditions().isEmpty()) {
                        ret = true;
                        break;
                    }
                }
            }
        }

        LOG.debug("<== ServiceRESTUtil.containsRangerCondition({}):{}", policy, ret);

        return ret;
    }

    private static void combinePolicy(RangerPolicy existingPolicy, RangerPolicy appliedPolicy) {
        combinePolicyItems(existingPolicy, appliedPolicy, PolicyTermType.ALLOW);
        combinePolicyItems(existingPolicy, appliedPolicy, PolicyTermType.DENY);
        combinePolicyItems(existingPolicy, appliedPolicy, PolicyTermType.ALLOW_EXCEPTIONS);
        combinePolicyItems(existingPolicy, appliedPolicy, PolicyTermType.DENY_EXCEPTIONS);
    }

    private static void combinePolicyItems(RangerPolicy existingPolicy, RangerPolicy appliedPolicy, PolicyTermType polityItemType) {
        List<RangerPolicyItem> existingPolicyItems;
        List<RangerPolicyItem> appliedPolicyItems;

        switch (polityItemType) {
            case ALLOW:
                existingPolicyItems = existingPolicy.getPolicyItems();
                appliedPolicyItems = appliedPolicy.getPolicyItems();
                break;
            case DENY:
                existingPolicyItems = existingPolicy.getDenyPolicyItems();
                appliedPolicyItems = appliedPolicy.getDenyPolicyItems();
                break;
            case ALLOW_EXCEPTIONS:
                existingPolicyItems = existingPolicy.getAllowExceptions();
                appliedPolicyItems = appliedPolicy.getAllowExceptions();
                break;
            case DENY_EXCEPTIONS:
                existingPolicyItems = existingPolicy.getDenyExceptions();
                appliedPolicyItems = appliedPolicy.getDenyExceptions();
                break;
            default:
                existingPolicyItems = null;
                appliedPolicyItems = null;
                break;
        }

        if (CollectionUtils.isNotEmpty(appliedPolicyItems)) {
            if (CollectionUtils.isNotEmpty(existingPolicyItems)) {
                List<RangerPolicyItem> itemsToAdd = new ArrayList<>();

                for (RangerPolicyItem appliedPolicyItem : appliedPolicyItems) {
                    if (!existingPolicyItems.contains(appliedPolicyItem)) {
                        itemsToAdd.add(appliedPolicyItem);
                    }
                }

                existingPolicyItems.addAll(itemsToAdd);
            } else {
                switch (polityItemType) {
                    case ALLOW:
                        existingPolicy.setPolicyItems(appliedPolicyItems);
                        break;
                    case DENY:
                        existingPolicy.setDenyPolicyItems(appliedPolicyItems);
                        break;
                    case ALLOW_EXCEPTIONS:
                        existingPolicy.setAllowExceptions(appliedPolicyItems);
                        break;
                    case DENY_EXCEPTIONS:
                        existingPolicy.setDenyExceptions(appliedPolicyItems);
                        break;
                }
            }
        }
    }

    private static void compactPolicy(RangerPolicy policy) {
        policy.setPolicyItems(mergePolicyItems(policy.getPolicyItems()));
        policy.setDenyPolicyItems(mergePolicyItems(policy.getDenyPolicyItems()));
        policy.setAllowExceptions(mergePolicyItems(policy.getAllowExceptions()));
        policy.setDenyExceptions(mergePolicyItems(policy.getDenyExceptions()));
    }

    private static List<RangerPolicyItem> mergePolicyItems(List<RangerPolicyItem> policyItems) {
        List<RangerPolicyItem> ret = new ArrayList<>();

        if (CollectionUtils.isNotEmpty(policyItems)) {
            Map<String, RangerPolicyItem> matchedPolicyItems = new HashMap<>();

            for (RangerPolicyItem policyItem : policyItems) {
                if ((CollectionUtils.isEmpty(policyItem.getUsers()) && CollectionUtils.isEmpty(policyItem.getGroups()) && CollectionUtils.isEmpty(policyItem.getRoles())) ||
                        (CollectionUtils.isEmpty(policyItem.getAccesses()) && !policyItem.getDelegateAdmin())) {
                    continue;
                }

                if (CollectionUtils.isNotEmpty(policyItem.getConditions())) {
                    ret.add(policyItem);
                    continue;
                }

                TreeSet<String> accesses = new TreeSet<>();

                for (RangerPolicyItemAccess access : policyItem.getAccesses()) {
                    // an access that is not allowed is not the same as one that is: items are merged only if they agree on it,
                    // or the principals of one would take on the isAllowed of the other
                    accesses.add(Boolean.FALSE.equals(access.getIsAllowed()) ? access.getType() + "|notAllowed" : access.getType());
                }

                if (policyItem.getDelegateAdmin()) {
                    accesses.add("delegateAdmin");
                }

                String           allAccessesString  = accesses.toString();
                RangerPolicyItem matchingPolicyItem = matchedPolicyItems.get(allAccessesString);

                if (matchingPolicyItem != null) {
                    addDistinctUsers(policyItem.getUsers(), matchingPolicyItem);
                    addDistinctGroups(policyItem.getGroups(), matchingPolicyItem);
                    addDistinctRoles(policyItem.getRoles(), matchingPolicyItem);
                } else {
                    matchedPolicyItems.put(allAccessesString, policyItem);
                }
            }

            for (Map.Entry<String, RangerPolicyItem> entry : matchedPolicyItems.entrySet()) {
                ret.add(entry.getValue());
            }
        }

        return ret;
    }

    private static void addDistinctUsers(List<String> users, RangerPolicyItem policyItem) {
        for (String user : users) {
            if (!policyItem.getUsers().contains(user)) {
                policyItem.addUser(user);
            }
        }
    }

    private static void addDistinctGroups(List<String> groups, RangerPolicyItem policyItem) {
        for (String group : groups) {
            if (!policyItem.getGroups().contains(group)) {
                policyItem.addGroup(group);
            }
        }
    }

    private static void addDistinctRoles(List<String> roles, RangerPolicyItem policyItem) {
        for (String role : roles) {
            if (!policyItem.getRoles().contains(role)) {
                policyItem.addRole(role);
            }
        }
    }

    private static boolean removeUsersGroupsAndRolesFromPolicy(RangerPolicy policy, Set<String> users, Set<String> groups, Set<String> roles) {
        boolean                policyUpdated = false;
        List<RangerPolicyItem> policyItems   = policy.getPolicyItems();
        int                    numOfItems    = policyItems.size();

        for (int i = 0; i < numOfItems; i++) {
            RangerPolicyItem policyItem = policyItems.get(i);

            if (CollectionUtils.containsAny(policyItem.getUsers(), users)) {
                policyItem.getUsers().removeAll(users);

                policyUpdated = true;
            }

            if (CollectionUtils.containsAny(policyItem.getGroups(), groups)) {
                policyItem.getGroups().removeAll(groups);

                policyUpdated = true;
            }

            if (CollectionUtils.containsAny(policyItem.getRoles(), roles)) {
                policyItem.getRoles().removeAll(roles);

                policyUpdated = true;
            }

            if (CollectionUtils.isEmpty(policyItem.getUsers()) && CollectionUtils.isEmpty(policyItem.getGroups()) && CollectionUtils.isEmpty(policyItem.getRoles())) {
                policyItems.remove(i);

                numOfItems--;
                i--;

                policyUpdated = true;
            }
        }

        return policyUpdated;
    }

    /**
     * Returns the effective permissions of the policy as a set of (term, principal, accessType, delegateAdmin, conditions)
     * entries; independent of how principals are grouped into policy items and compared by effective permission rather
     * than by stored access name: an access type that implies others (Hive's all) also stands for the access types it
     * implies, and the grant option of an access type is combined (logical or) over all items of the same term,
     * principal and conditions. An access type that is held both through "all" and individually is therefore a single
     * permission, while "all" and the access types it implies, held individually, are not the same permission.
     */
    static Set<String> getPermissionSet(RangerPolicy policy, Map<String, Set<String>> impliedGrants) {
        Map<String, Boolean> permissions = new HashMap<>();

        addPermissions(permissions, PolicyTermType.ALLOW, policy.getPolicyItems(), impliedGrants);
        addPermissions(permissions, PolicyTermType.DENY, policy.getDenyPolicyItems(), impliedGrants);
        addPermissions(permissions, PolicyTermType.ALLOW_EXCEPTIONS, policy.getAllowExceptions(), impliedGrants);
        addPermissions(permissions, PolicyTermType.DENY_EXCEPTIONS, policy.getDenyExceptions(), impliedGrants);

        Set<String> ret = new HashSet<>();

        for (Map.Entry<String, Boolean> entry : permissions.entrySet()) {
            ret.add(entry.getKey() + "|delegateAdmin=" + entry.getValue());
        }

        return ret;
    }

    private static void addPermissions(Map<String, Boolean> permissions, PolicyTermType termType, List<RangerPolicyItem> policyItems, Map<String, Set<String>> impliedGrants) {
        for (RangerPolicyItem policyItem : policyItems) {
            Set<String> accessTypes = new TreeSet<>();

            for (String accessType : getAllowedAccessTypes(policyItem)) {
                Set<String> implied = impliedGrants.get(accessType);

                // the implying access type itself is kept next to what it implies: holding all is not the same as holding
                // every access type it implies, since all is what authorizes granting or revoking all
                accessTypes.add(accessType);

                if (implied != null) {
                    accessTypes.addAll(implied);
                }
            }

            if (accessTypes.isEmpty() && policyItem.getDelegateAdmin()) {
                accessTypes = Collections.singleton("");
            }

            String suffix = "|conditions=" + policyItem.getConditions();

            for (PrincipalType principalType : PrincipalType.values()) {
                for (String principal : principalType.getPrincipals(policyItem)) {
                    for (String accessType : accessTypes) {
                        permissions.merge(termType + "|" + principalType + "|" + principal + "|" + accessType + suffix, policyItem.getDelegateAdmin(), Boolean::logicalOr);
                    }
                }
            }
        }
    }

    private static void grantToPrincipal(RangerPolicy policy, PrincipalType principalType, String principal, Set<String> accessTypes, boolean delegateAdmin, Map<String, Set<String>> impliedGrants) {
        applyToPrincipal(policy, PolicyTermType.ALLOW, principalType, principal, accessTypes, delegateAdmin, true, impliedGrants);
    }

    /**
     * Applies the given policy items of the given term type to the existing policy, principal by principal.
     *
     * @param enforceTermInterplay when true, applying an allow overrides the principal's deny (and vice versa) as done by applyPolicy;
     *                             when false, items are only merged in (policy import)
     */
    private static void applyPolicyItems(RangerPolicy existingPolicy, RangerPolicy appliedPolicy, PolicyTermType termType, boolean enforceTermInterplay) {
        List<RangerPolicyItem> appliedPolicyItems = getPolicyItems(appliedPolicy, termType);

        if (CollectionUtils.isNotEmpty(appliedPolicyItems)) {
            for (RangerPolicyItem appliedPolicyItem : appliedPolicyItems) {
                Set<String> accessTypes   = new TreeSet<>();
                boolean     delegateAdmin = Boolean.TRUE.equals(appliedPolicyItem.getDelegateAdmin());

                for (RangerPolicyItemAccess access : appliedPolicyItem.getAccesses()) {
                    accessTypes.add(access.getType());
                }

                for (PrincipalType principalType : PrincipalType.values()) {
                    for (String principal : new ArrayList<>(principalType.getPrincipals(appliedPolicyItem))) {
                        applyToPrincipal(existingPolicy, termType, principalType, principal, accessTypes, delegateAdmin, enforceTermInterplay, Collections.emptyMap());
                    }
                }
            }

            compactPolicy(existingPolicy);
        }
    }

    private static void applyToPrincipal(RangerPolicy policy, PolicyTermType termType, PrincipalType principalType, String principal, Set<String> accessTypes, boolean delegateAdmin, boolean enforceTermInterplay, Map<String, Set<String>> impliedGrants) {
        mergeIntoPrincipal(policy, termType, principalType, principal, accessTypes, delegateAdmin, impliedGrants);

        if (enforceTermInterplay) {
            switch (termType) {
                case ALLOW:
                    // allowed accesses override the principal's own deny and allow-exception entries; where an access
                    // type implies others (Hive's all) that covers what it implies, and an entry of an implying access
                    // type is decomposed so that granting one of the implied access types overrides it too
                    Set<String> overridden = addImpliedAccessTypes(accessTypes, impliedGrants);

                    expandImpliedAccesses(policy.getDenyPolicyItems(), policy::addDenyPolicyItem, principalType, principal, overridden, impliedGrants, false);

                    if (removeAccessesFromPrincipal(policy.getDenyPolicyItems(), policy::addDenyPolicyItem, principalType, principal, overridden, null)) {
                        mergeIntoPrincipal(policy, PolicyTermType.DENY_EXCEPTIONS, principalType, principal, accessTypes, delegateAdmin, Collections.emptyMap());
                    }

                    expandImpliedAccesses(policy.getAllowExceptions(), policy::addAllowException, principalType, principal, overridden, impliedGrants, false);
                    removeAccessesFromPrincipal(policy.getAllowExceptions(), policy::addAllowException, principalType, principal, overridden, null);
                    break;
                case DENY:
                    // denied accesses override the principal's own allow and deny-exception entries
                    if (removeAccessesFromPrincipal(policy.getPolicyItems(), policy::addPolicyItem, principalType, principal, accessTypes, null)) {
                        mergeIntoPrincipal(policy, PolicyTermType.ALLOW_EXCEPTIONS, principalType, principal, accessTypes, delegateAdmin, Collections.emptyMap());
                    }

                    removeAccessesFromPrincipal(policy.getDenyExceptions(), policy::addDenyException, principalType, principal, accessTypes, null);
                    break;
                case ALLOW_EXCEPTIONS:
                    removeAccessesFromPrincipal(policy.getPolicyItems(), policy::addPolicyItem, principalType, principal, accessTypes, null);
                    break;
                case DENY_EXCEPTIONS:
                    removeAccessesFromPrincipal(policy.getDenyPolicyItems(), policy::addDenyPolicyItem, principalType, principal, accessTypes, null);
                    break;
                default:
                    LOG.warn("applyToPrincipal(): invalid termType={}", termType);
                    break;
            }
        }
    }

    /**
     * Adds accessTypes to the principal's items of the given term type. The principal's existing items of the term
     * type are consolidated, with delegateAdmin tracked per access type so that delegateAdmin of one item doesn't
     * extend to accesses held through other items. Principals sharing an item with the principal are not affected.
     */
    private static void mergeIntoPrincipal(RangerPolicy policy, PolicyTermType termType, PrincipalType principalType, String principal, Set<String> accessTypes, boolean delegateAdmin, Map<String, Set<String>> impliedGrants) {
        Map<String, Boolean> accessTypeDelegateAdmin = new TreeMap<>();
        boolean              delegateAdminOnly       = accessTypes.isEmpty() && delegateAdmin;

        for (RangerPolicyItem policyItem : getPolicyItems(policy, termType)) {
            if (principalType.getPrincipals(policyItem).contains(principal)) {
                List<String> itemAccessTypes = getAllowedAccessTypes(policyItem);

                for (String accessType : itemAccessTypes) {
                    accessTypeDelegateAdmin.merge(accessType, policyItem.getDelegateAdmin(), Boolean::logicalOr);
                }

                if (itemAccessTypes.isEmpty() && policyItem.getDelegateAdmin()) {
                    delegateAdminOnly = true;
                }

                principalType.removePrincipal(policyItem, principal);
            }
        }

        for (String accessType : accessTypes) {
            accessTypeDelegateAdmin.merge(accessType, delegateAdmin, Boolean::logicalOr);
        }

        removeRedundantImpliedAccessTypes(accessTypeDelegateAdmin, accessTypes, impliedGrants);

        Set<String> delegatedAccessTypes    = new TreeSet<>();
        Set<String> nonDelegatedAccessTypes = new TreeSet<>();

        for (Map.Entry<String, Boolean> entry : accessTypeDelegateAdmin.entrySet()) {
            if (entry.getValue()) {
                delegatedAccessTypes.add(entry.getKey());
            } else {
                nonDelegatedAccessTypes.add(entry.getKey());
            }
        }

        if (!delegatedAccessTypes.isEmpty() || delegateAdminOnly) {
            addPolicyItem(policy, termType, createPolicyItem(principalType, principal, delegatedAccessTypes, true));
        }

        if (!nonDelegatedAccessTypes.isEmpty()) {
            addPolicyItem(policy, termType, createPolicyItem(principalType, principal, nonDelegatedAccessTypes, false));
        }
    }

    private static List<RangerPolicyItem> getPolicyItems(RangerPolicy policy, PolicyTermType termType) {
        final List<RangerPolicyItem> ret;

        switch (termType) {
            case ALLOW:
                ret = policy.getPolicyItems();
                break;
            case DENY:
                ret = policy.getDenyPolicyItems();
                break;
            case ALLOW_EXCEPTIONS:
                ret = policy.getAllowExceptions();
                break;
            case DENY_EXCEPTIONS:
                ret = policy.getDenyExceptions();
                break;
            default:
                LOG.warn("getPolicyItems(): invalid termType={}", termType);

                ret = Collections.emptyList();
                break;
        }

        return ret;
    }

    private static void addPolicyItem(RangerPolicy policy, PolicyTermType termType, RangerPolicyItem policyItem) {
        switch (termType) {
            case ALLOW:
                policy.addPolicyItem(policyItem);
                break;
            case DENY:
                policy.addDenyPolicyItem(policyItem);
                break;
            case ALLOW_EXCEPTIONS:
                policy.addAllowException(policyItem);
                break;
            case DENY_EXCEPTIONS:
                policy.addDenyException(policyItem);
                break;
            default:
                LOG.warn("addPolicyItem(): invalid termType={}", termType);
                break;
        }
    }

    /**
     * Removes access types that are already covered by an implying access type (e.g. select by all) held with at least
     * the same grant option. Only access types involved in the request are considered, so that unrelated pre-existing
     * entries are left untouched.
     */
    private static void removeRedundantImpliedAccessTypes(Map<String, Boolean> accessTypeDelegateAdmin, Set<String> requestedAccessTypes, Map<String, Set<String>> impliedGrants) {
        Set<String> redundant = new HashSet<>();

        for (Map.Entry<String, Boolean> implying : accessTypeDelegateAdmin.entrySet()) {
            Set<String> implied = impliedGrants.get(implying.getKey());

            if (implied != null) {
                for (String impliedAccessType : implied) {
                    Boolean impliedDelegateAdmin = accessTypeDelegateAdmin.get(impliedAccessType);

                    if (impliedDelegateAdmin != null && (implying.getValue() || !impliedDelegateAdmin) && (requestedAccessTypes.contains(impliedAccessType) || requestedAccessTypes.contains(implying.getKey()))) {
                        redundant.add(impliedAccessType);
                    }
                }
            }
        }

        accessTypeDelegateAdmin.keySet().removeAll(redundant);
    }

    /**
     * Removes accessTypes from the principal in the given items. The principal is split out of items it shares with
     * other principals, retaining the item's conditions.
     *
     * @param delegateAdmin value to set on the principal's remaining accesses; null to retain the item's value
     * @return true if the principal is present in any of the given items
     */
    private static boolean removeAccessesFromPrincipal(List<RangerPolicyItem> policyItems, Consumer<RangerPolicyItem> addPolicyItem, PrincipalType principalType, String principal, Set<String> accessTypes, Boolean delegateAdmin) {
        boolean                ret      = false;
        List<RangerPolicyItem> newItems = new ArrayList<>();

        for (RangerPolicyItem policyItem : policyItems) {
            if (principalType.getPrincipals(policyItem).contains(principal)) {
                ret = true;

                if (containsAnyAccessType(policyItem, accessTypes)) {
                    RangerPolicyItem principalItem = copyForPrincipal(policyItem, principalType, principal);

                    principalItem.getAccesses().removeIf(access -> accessTypes.contains(access.getType()));

                    if (delegateAdmin != null) {
                        principalItem.setDelegateAdmin(delegateAdmin);
                    }

                    if (!principalItem.getAccesses().isEmpty()) {
                        newItems.add(principalItem);
                    }

                    principalType.removePrincipal(policyItem, principal);
                }
            }
        }

        newItems.forEach(addPolicyItem);

        return ret;
    }

    /**
     * Revokes only the grant option (delegateAdmin) on accessTypes from the principal; the accesses are retained.
     * Other accesses in the same item keep their delegateAdmin.
     */
    private static void revokeDelegateAdminFromPrincipal(RangerPolicy policy, PrincipalType principalType, String principal, Set<String> accessTypes) {
        List<RangerPolicyItem> newItems = new ArrayList<>();

        for (RangerPolicyItem policyItem : policy.getPolicyItems()) {
            if (policyItem.getDelegateAdmin() && principalType.getPrincipals(policyItem).contains(principal) && containsAnyAccessType(policyItem, accessTypes)) {
                RangerPolicyItem revokedItem  = copyForPrincipal(policyItem, principalType, principal);
                RangerPolicyItem retainedItem = copyForPrincipal(policyItem, principalType, principal);

                revokedItem.getAccesses().removeIf(access -> !accessTypes.contains(access.getType()));
                revokedItem.setDelegateAdmin(Boolean.FALSE);

                retainedItem.getAccesses().removeIf(access -> accessTypes.contains(access.getType()));

                newItems.add(revokedItem);

                if (!retainedItem.getAccesses().isEmpty()) {
                    newItems.add(retainedItem);
                }

                principalType.removePrincipal(policyItem, principal);
            }
        }

        newItems.forEach(policy::addPolicyItem);
    }

    /**
     * Returns the access types that imply other access types, by name. Only Hive is supported: its composite "all"
     * stands for a flat set of access types, so granting or revoking them individually is well defined. In other
     * services an access type that implies another is an independent action (e.g. Kafka publish implies describe,
     * Polaris implications are nested), and decomposing it would silently change unrelated permissions; for those
     * services access types are matched by name only.
     */
    private static Map<String, Set<String>> getImpliedGrants(RangerServiceDef serviceDef) {
        Map<String, Set<String>> ret = new HashMap<>();

        if (serviceDef != null && serviceDef.getAccessTypes() != null && StringUtils.equalsIgnoreCase(serviceDef.getName(), EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_HIVE_NAME)) {
            for (RangerAccessTypeDef accessTypeDef : serviceDef.getAccessTypes()) {
                if (CollectionUtils.isNotEmpty(accessTypeDef.getImpliedGrants())) {
                    ret.put(accessTypeDef.getName(), new HashSet<>(accessTypeDef.getImpliedGrants()));
                }
            }
        }

        return ret;
    }

    /**
     * Returns accessTypes along with the access types they imply.
     */
    private static Set<String> addImpliedAccessTypes(Set<String> accessTypes, Map<String, Set<String>> impliedGrants) {
        Set<String> ret = new HashSet<>(accessTypes);

        for (String accessType : accessTypes) {
            Set<String> implied = impliedGrants.get(accessType);

            if (implied != null) {
                ret.addAll(implied);
            }
        }

        return ret;
    }

    /**
     * Replaces access types in the given items that imply a to-be-revoked access type (e.g. all) with the access types
     * they imply, so that revoking one of the implied access types leaves the others in place.
     * The principal is split out of items shared with other principals, so that only the principal's accesses are expanded.
     * An entry of the implying access type that is not allowed (isAllowed=false) is still granted through the implying
     * access type, so it is replaced with an allowed entry in the expanded list; the original item is not modified.
     *
     * @param delegatedItemsOnly expand only items with delegateAdmin set; used when only the grant option is revoked,
     *                           so that items without a grant option are left as they are
     */
    private static void expandImpliedAccesses(List<RangerPolicyItem> policyItems, Consumer<RangerPolicyItem> addPolicyItem, PrincipalType principalType, String principal, Set<String> accessTypesToRevoke, Map<String, Set<String>> impliedGrants, boolean delegatedItemsOnly) {
        if (!impliedGrants.isEmpty()) {
            List<RangerPolicyItem> newItems = new ArrayList<>();

            for (RangerPolicyItem policyItem : policyItems) {
                if (principalType.getPrincipals(policyItem).contains(principal) && (!delegatedItemsOnly || Boolean.TRUE.equals(policyItem.getDelegateAdmin()))) {
                    List<RangerPolicyItemAccess> expanded = null;

                    for (RangerPolicyItemAccess access : policyItem.getAccesses()) {
                        Set<String> implied = impliedGrants.get(access.getType());

                        if (implied != null && !Boolean.FALSE.equals(access.getIsAllowed()) && !accessTypesToRevoke.contains(access.getType()) && !Collections.disjoint(implied, accessTypesToRevoke)) {
                            if (expanded == null) {
                                expanded = new ArrayList<>(policyItem.getAccesses());
                            }

                            expanded.remove(access);

                            for (String impliedAccessType : new TreeSet<>(implied)) {
                                int index = indexOfAccessType(expanded, impliedAccessType);

                                if (index < 0) {
                                    expanded.add(new RangerPolicyItemAccess(impliedAccessType, Boolean.TRUE));
                                } else if (Boolean.FALSE.equals(expanded.get(index).getIsAllowed())) {
                                    expanded.set(index, new RangerPolicyItemAccess(impliedAccessType, Boolean.TRUE));
                                }
                            }
                        }
                    }

                    if (expanded != null) {
                        if (policyItem.getUsers().size() + policyItem.getGroups().size() + policyItem.getRoles().size() > 1) {
                            RangerPolicyItem principalItem = copyForPrincipal(policyItem, principalType, principal);

                            principalItem.setAccesses(expanded);
                            principalType.removePrincipal(policyItem, principal);

                            newItems.add(principalItem);
                        } else {
                            policyItem.setAccesses(expanded);
                        }
                    }
                }
            }

            newItems.forEach(addPolicyItem);
        }
    }

    private static int indexOfAccessType(List<RangerPolicyItemAccess> accesses, String accessType) {
        int ret = -1;

        for (int i = 0; i < accesses.size(); i++) {
            if (StringUtils.equals(accesses.get(i).getType(), accessType)) {
                ret = i;
                break;
            }
        }

        return ret;
    }

    private static boolean containsAnyAccessType(RangerPolicyItem policyItem, Set<String> accessTypes) {
        boolean ret = false;

        for (RangerPolicyItemAccess access : policyItem.getAccesses()) {
            if (accessTypes.contains(access.getType())) {
                ret = true;
                break;
            }
        }

        return ret;
    }

    private static List<String> getAllowedAccessTypes(RangerPolicyItem policyItem) {
        List<String> ret = new ArrayList<>();

        for (RangerPolicyItemAccess access : policyItem.getAccesses()) {
            if (!Boolean.FALSE.equals(access.getIsAllowed())) {
                ret.add(access.getType());
            }
        }

        return ret;
    }

    private static RangerPolicyItem copyForPrincipal(RangerPolicyItem policyItem, PrincipalType principalType, String principal) {
        RangerPolicyItem ret = new RangerPolicyItem(policyItem);

        ret.setUsers(new ArrayList<>());
        ret.setGroups(new ArrayList<>());
        ret.setRoles(new ArrayList<>());

        principalType.setPrincipals(ret, new ArrayList<>(Collections.singletonList(principal)));

        return ret;
    }

    private static RangerPolicyItem createPolicyItem(PrincipalType principalType, String principal, Set<String> accessTypes, boolean delegateAdmin) {
        RangerPolicyItem ret = new RangerPolicyItem();

        principalType.setPrincipals(ret, new ArrayList<>(Collections.singletonList(principal)));

        for (String accessType : accessTypes) {
            ret.addAccess(new RangerPolicyItemAccess(accessType, Boolean.TRUE));
        }

        ret.setDelegateAdmin(delegateAdmin);

        return ret;
    }

    private static RangerPolicyItem createPolicyItem(Set<String> users, Set<String> groups, Set<String> roles, Set<String> accessTypes, boolean delegateAdmin) {
        RangerPolicyItem ret = new RangerPolicyItem();

        ret.addUsers(users);
        ret.addGroups(groups);
        ret.addRoles(roles);

        for (String accessType : accessTypes) {
            ret.addAccess(new RangerPolicyItemAccess(accessType, Boolean.TRUE));
        }

        ret.setDelegateAdmin(delegateAdmin);

        return ret;
    }

    private enum PolicyTermType {
        ALLOW, DENY, ALLOW_EXCEPTIONS, DENY_EXCEPTIONS
    }

    private enum PrincipalType {
        USER {
            @Override
            List<String> getPrincipals(RangerPolicyItem policyItem) {
                return policyItem.getUsers();
            }

            @Override
            Set<String> getPrincipals(GrantRevokeRequest request) {
                return request.getUsers();
            }

            @Override
            void setPrincipals(RangerPolicyItem policyItem, List<String> principals) {
                policyItem.setUsers(principals);
            }
        },
        GROUP {
            @Override
            List<String> getPrincipals(RangerPolicyItem policyItem) {
                return policyItem.getGroups();
            }

            @Override
            Set<String> getPrincipals(GrantRevokeRequest request) {
                return request.getGroups();
            }

            @Override
            void setPrincipals(RangerPolicyItem policyItem, List<String> principals) {
                policyItem.setGroups(principals);
            }
        },
        ROLE {
            @Override
            List<String> getPrincipals(RangerPolicyItem policyItem) {
                return policyItem.getRoles();
            }

            @Override
            Set<String> getPrincipals(GrantRevokeRequest request) {
                return request.getRoles();
            }

            @Override
            void setPrincipals(RangerPolicyItem policyItem, List<String> principals) {
                policyItem.setRoles(principals);
            }
        };

        abstract List<String> getPrincipals(RangerPolicyItem policyItem);

        abstract Set<String> getPrincipals(GrantRevokeRequest request);

        abstract void setPrincipals(RangerPolicyItem policyItem, List<String> principals);

        void removePrincipal(RangerPolicyItem policyItem, String principal) {
            List<String> principals = new ArrayList<>(getPrincipals(policyItem));

            principals.removeIf(principal::equals);

            setPrincipals(policyItem, principals);
        }
    }
}
