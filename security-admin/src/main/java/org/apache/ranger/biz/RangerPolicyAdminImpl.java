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

package org.apache.ranger.biz;

import com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.ranger.authorization.utils.JsonUtils;
import org.apache.ranger.plugin.contextenricher.RangerTagForEval;
import org.apache.ranger.plugin.model.RangerPolicy;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyResource;
import org.apache.ranger.plugin.model.RangerPolicyResourceSignature;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.policyengine.PolicyEngine;
import org.apache.ranger.plugin.policyengine.RangerAccessRequest;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestImpl;
import org.apache.ranger.plugin.policyengine.RangerAccessRequestProcessor;
import org.apache.ranger.plugin.policyengine.RangerAccessResource;
import org.apache.ranger.plugin.policyengine.RangerPluginContext;
import org.apache.ranger.plugin.policyengine.RangerPolicyEngine;
import org.apache.ranger.plugin.policyengine.RangerPolicyRepository;
import org.apache.ranger.plugin.policyengine.RangerTagAccessRequest;
import org.apache.ranger.plugin.policyengine.RangerTagResource;
import org.apache.ranger.plugin.policyevaluator.RangerPolicyEvaluator;
import org.apache.ranger.plugin.policyevaluator.RangerPolicyEvaluator.RangerPolicyResourceEvaluator;
import org.apache.ranger.plugin.policyresourcematcher.RangerPolicyResourceMatcher;
import org.apache.ranger.plugin.resourcematcher.RangerAbstractResourceMatcher;
import org.apache.ranger.plugin.service.RangerDefaultRequestProcessor;
import org.apache.ranger.plugin.store.EmbeddedServiceDefsUtil;
import org.apache.ranger.plugin.store.ServiceStore;
import org.apache.ranger.plugin.util.GrantRevokeRequest;
import org.apache.ranger.plugin.util.RangerAccessRequestUtil;
import org.apache.ranger.plugin.util.RangerPerfTracer;
import org.apache.ranger.plugin.util.RangerReadWriteLock;
import org.apache.ranger.plugin.util.RangerRoles;
import org.apache.ranger.plugin.util.ServiceDefUtil;
import org.apache.ranger.plugin.util.ServicePolicies;
import org.apache.ranger.plugin.util.StringTokenReplacer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

public class RangerPolicyAdminImpl implements RangerPolicyAdmin {
    private static final Logger LOG                           = LoggerFactory.getLogger(RangerPolicyAdminImpl.class);
    private static final Logger PERF_POLICYENGINE_REQUEST_LOG = RangerPerfTracer.getPerfLogger("policyengine.request");

    private static final String ITEM_TYPE_ALLOW           = "allow";
    private static final String ITEM_TYPE_DENY            = "deny";
    private static final String ITEM_TYPE_ALLOW_EXCEPTION = "allowException";
    private static final String ITEM_TYPE_DENY_EXCEPTION  = "denyException";

    private static final Comparator<String> NULLS_FIRST = Comparator.nullsFirst(Comparator.naturalOrder());
    private static final Comparator<List<String>> STRING_LIST_COMPARATOR = (l1, l2) -> {
        for (int i = 0; i < Math.min(l1.size(), l2.size()); i++) {
            int ret = NULLS_FIRST.compare(l1.get(i), l2.get(i));
            if (ret != 0) {
                return ret;
            }
        }
        return Integer.compare(l1.size(), l2.size());
    };

    private static final Map<String, Object> wildcardEvalContext = new HashMap<String, Object>() {
        @Override
        public Object get(Object key) {
            return RangerAbstractResourceMatcher.WILDCARD_ASTERISK;
        }
    };

    private final PolicyEngine                 policyEngine;
    private final RangerAccessRequestProcessor requestProcessor;
    private       ServiceDBStore               serviceDBStore;

    RangerPolicyAdminImpl(ServicePolicies servicePolicies, RangerPluginContext pluginContext, RangerRoles roles) {
        this.policyEngine     = new PolicyEngine(servicePolicies, pluginContext, roles, ServiceDBStore.SUPPORTS_IN_PLACE_POLICY_UPDATES);
        this.requestProcessor = new RangerDefaultRequestProcessor(policyEngine);
    }

    private RangerPolicyAdminImpl(final PolicyEngine policyEngine) {
        this.policyEngine     = policyEngine;
        this.requestProcessor = new RangerDefaultRequestProcessor(policyEngine);
    }

    public static RangerPolicyAdmin getPolicyAdmin(final RangerPolicyAdminImpl other, final ServicePolicies servicePolicies) {
        RangerPolicyAdmin ret = null;

        if (other != null && servicePolicies != null) {
            PolicyEngine policyEngine = other.policyEngine.cloneWithDelta(servicePolicies);

            if (policyEngine != null) {
                if (policyEngine == other.policyEngine) {
                    ret = other;
                } else {
                    ret = new RangerPolicyAdminImpl(policyEngine);
                }
            }
        }

        return ret;
    }

    @Override
    public boolean isDelegatedAdminAccessAllowed(RangerAccessResource resource, String zoneName, String user, Set<String> userGroups, Set<String> accessTypes) {
        LOG.debug("==> RangerPolicyAdminImpl.isDelegatedAdminAccessAllowed({}, {}, {}, {}, {})", resource, zoneName, user, userGroups, accessTypes);

        boolean          ret  = false;
        RangerPerfTracer perf = null;

        if (RangerPerfTracer.isPerfTraceEnabled(PERF_POLICYENGINE_REQUEST_LOG)) {
            perf = RangerPerfTracer.getPerfTracer(PERF_POLICYENGINE_REQUEST_LOG, "RangerPolicyAdminImpl.isDelegatedAdminAccessAllowed(user=" + user + ",accessTypes=" + accessTypes + "resource=" + resource.getAsString() + ")");
        }

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            final RangerPolicyRepository matchedRepository = policyEngine.getRepositoryForZone(zoneName);

            if (matchedRepository != null) {
                Set<String>             roles             = getRolesFromUserAndGroups(user, userGroups);
                Set<String>             requestedAccesses = new HashSet<>(accessTypes);
                RangerAccessRequestImpl request           = new RangerAccessRequestImpl();

                request.setResource(resource);

                for (RangerPolicyEvaluator evaluator : matchedRepository.getLikelyMatchPolicyEvaluators(request, RangerPolicy.POLICY_TYPE_ACCESS)) {
                    Set<String> allowedAccesses = evaluator.getAllowedAccesses(resource, user, userGroups, roles, requestedAccesses);

                    if (CollectionUtils.isNotEmpty(allowedAccesses)) {
                        requestedAccesses.removeAll(allowedAccesses);

                        if (CollectionUtils.isEmpty(requestedAccesses)) {
                            LOG.debug("Access granted by policy:[{}]", evaluator.getPolicy());

                            ret = true;
                            break;
                        }
                    }
                }
            }
        }

        RangerPerfTracer.log(perf);

        LOG.debug("<== RangerPolicyAdminImpl.isDelegatedAdminAccessAllowed({}, {}, {}, {}, {}): {}", resource, zoneName, user, userGroups, accessTypes, ret);

        return ret;
    }

    @Override
    public boolean isDelegatedAdminAccessAllowedForRead(RangerPolicy policy, String user, Set<String> userGroups, Set<String> roles, Map<String, Object> evalContext) {
        return isDelegatedAdminAccessAllowed(policy, user, userGroups, roles, true, evalContext);
    }

    @Override
    public boolean isDelegatedAdminAccessAllowedForModify(RangerPolicy policy, String user, Set<String> userGroups, Set<String> roles, Map<String, Object> evalContext) {
        return isDelegatedAdminAccessAllowed(policy, user, userGroups, roles, false, evalContext);
    }

    @Override
    public List<RangerPolicy> getExactMatchPolicies(RangerAccessResource resource, String zoneName, Map<String, Object> evalContext) {
        LOG.debug("==> RangerPolicyAdminImpl.getExactMatchPolicies({}, {}, {})", resource, zoneName, evalContext);

        List<RangerPolicy> ret = null;

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            RangerPolicyRepository policyRepository = policyEngine.getRepositoryForZone(zoneName);

            if (policyRepository != null) {
                for (RangerPolicyEvaluator evaluator : policyRepository.getPolicyEvaluators()) {
                    if (evaluator.isCompleteMatch(resource, evalContext)) {
                        if (ret == null) {
                            ret = new ArrayList<>();
                        }

                        ret.add(evaluator.getPolicy());
                    }
                }
            }
        }

        LOG.debug("<==> RangerPolicyAdminImpl.getExactMatchPolicies({}, {}, {}): {}", resource, zoneName, evalContext, ret);

        return ret;
    }

    @Override
    public List<RangerPolicy> getExactMatchPolicies(RangerPolicy policy, Map<String, Object> evalContext) {
        LOG.debug("==> RangerPolicyAdminImpl.getExactMatchPolicies({}, {})", policy, evalContext);

        List<RangerPolicy> ret = null;

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            RangerPolicyRepository policyRepository = policyEngine.getRepositoryForMatchedZone(policy);

            if (policyRepository != null) {
                for (RangerPolicyEvaluator evaluator : policyRepository.getPolicyEvaluators()) {
                    if (evaluator.isCompleteMatch(policy.getResources(), policy.getAdditionalResources(), evalContext)) {
                        if (ret == null) {
                            ret = new ArrayList<>();
                        }

                        ret.add(evaluator.getPolicy());
                    }
                }
            }
        }

        LOG.debug("<== RangerPolicyAdminImpl.getExactMatchPolicies({}, {}): {}", policy, evalContext, ret);

        return ret;
    }

    @Override
    public List<RangerPolicy> getMatchingPolicies(RangerAccessResource resource) {
        LOG.debug("==> RangerPolicyAdminImpl.getMatchingPolicies({})", resource);

        List<RangerPolicy> ret;

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            ret = getMatchingPolicies(resource, RangerPolicyEngine.ANY_ACCESS);
        }

        LOG.debug("<== RangerPolicyAdminImpl.getMatchingPolicies({}) : {}", resource, ret.size());

        return ret;
    }

    @Override
    public long getPolicyVersion() {
        long ret;

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            ret = policyEngine.getPolicyVersion();
        }

        return ret;
    }

    @Override
    public long getRoleVersion() {
        long ret;

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            ret = policyEngine.getRoleVersion();
        }

        return ret;
    }

    @Override
    public void setRoles(RangerRoles roles) {
        try (RangerReadWriteLock.RangerLock writeLock = policyEngine.getWriteLock()) {
            if (LOG.isDebugEnabled()) {
                if (writeLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", writeLock);
                }
            }

            policyEngine.setRoles(roles);
        }
    }

    @Override
    public String getServiceName() {
        String ret;

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            ret = policyEngine.getServiceName();
        }

        return ret;
    }

    @Override
    public RangerServiceDef getServiceDef() {
        RangerServiceDef ret;

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            ret = policyEngine.getServiceDef();
        }

        return ret;
    }

    @Override
    public Set<String> getRolesFromUserAndGroups(String user, Set<String> groups) {
        Set<String> ret;

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            ret = policyEngine.getPluginContext().getAuthContext().getRolesForUserAndGroups(user, groups);
        }

        return ret;
    }

    @Override
    public Collection<String> getZoneNamesForResource(Map<String, ?> resource) {
        LOG.debug("==> RangerPolicyAdminImpl.getSecurityZonesForResource({})", resource);

        Collection<String> ret;

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            ret = policyEngine.getMatchedZonesForResourceAndChildren(resource);
        }

        LOG.debug("<== RangerPolicyAdminImpl.getSecurityZonesForResource({}) : {}", resource, ret);

        return ret;
    }

    @Override
    public String getUniquelyMatchedZoneName(GrantRevokeRequest grantRevokeRequest) {
        LOG.debug("==> RangerPolicyAdminImpl.getUniquelyMatchedZoneName({})", grantRevokeRequest);

        String ret;

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            ret = policyEngine.getUniquelyMatchedZoneName(grantRevokeRequest.getResource());
        }

        LOG.debug("<== RangerPolicyAdminImpl.getUniquelyMatchedZoneName({}) : {}", grantRevokeRequest, ret);

        return ret;
    }

    // This API is used only by test-code; checks only policies within default security-zone
    @Override
    public boolean isAccessAllowedByUnzonedPolicies(Map<String, RangerPolicyResource> resources, List<Map<String, RangerPolicyResource>> additionalResources, String user, Set<String> userGroups, String accessType) {
        LOG.debug("==> RangerPolicyAdminImpl.isAccessAllowedByUnzonedPolicies({}, {}, {}, {})", resources, user, userGroups, accessType);

        boolean          ret  = false;
        RangerPerfTracer perf = null;

        if (RangerPerfTracer.isPerfTraceEnabled(PERF_POLICYENGINE_REQUEST_LOG)) {
            perf = RangerPerfTracer.getPerfTracer(PERF_POLICYENGINE_REQUEST_LOG, "RangerPolicyEngine.isAccessAllowed(user=" + user + "," + userGroups + ",accessType=" + accessType + ")");
        }

        for (RangerPolicyEvaluator evaluator : policyEngine.getPolicyRepository().getPolicyEvaluators()) {
            ret = evaluator.isAccessAllowed(resources, additionalResources, user, userGroups, accessType);

            if (ret) {
                LOG.debug("Access granted by policy:[{}]", evaluator.getPolicy());

                break;
            }
        }

        RangerPerfTracer.log(perf);

        LOG.debug("<== RangerPolicyAdminImpl.isAccessAllowedByUnzonedPolicies({}, {}, {}, {}): {}", resources, user, userGroups, accessType, ret);

        return ret;
    }

    // This API is used only by test-code; checks only policies within default security-zone
    @Override
    public List<RangerPolicy> getAllowedUnzonedPolicies(String user, Set<String> userGroups, String accessType) {
        LOG.debug("==> RangerPolicyAdminImpl.getAllowedByUnzonedPolicies({}, {}, {})", user, userGroups, accessType);

        List<RangerPolicy> ret = new ArrayList<>();

        // TODO: run through evaluator in tagPolicyRepository as well
        for (RangerPolicyEvaluator evaluator : policyEngine.getPolicyRepository().getPolicyEvaluators()) {
            RangerPolicy policy          = evaluator.getPolicy();
            boolean      isAccessAllowed = isAccessAllowedByUnzonedPolicies(policy.getResources(), policy.getAdditionalResources(), user, userGroups, accessType);

            if (isAccessAllowed) {
                ret.add(policy);
            }
        }

        LOG.debug("<== RangerPolicyAdminImpl.getAllowedByUnzonedPolicies({}, {}, {}): policyCount={}", user, userGroups, accessType, ret.size());

        return ret;
    }

    @Override
    public void setServiceStore(ServiceStore svcStore) {
        if (svcStore instanceof ServiceDBStore) {
            this.serviceDBStore = (ServiceDBStore) svcStore;
        }
    }

    boolean isDelegatedAdminAccessAllowed(RangerPolicy policy, String user, Set<String> userGroups, Set<String> roles, boolean isRead, Map<String, Object> evalContext) {
        LOG.debug("==> RangerPolicyAdminImpl.isDelegatedAdminAccessAllowed({}, {}, {}, {}, {}, {})", policy.getId(), user, userGroups, roles, isRead, evalContext);

        boolean          ret  = false;
        RangerPerfTracer perf = null;

        if (RangerPerfTracer.isPerfTraceEnabled(PERF_POLICYENGINE_REQUEST_LOG)) {
            perf = RangerPerfTracer.getPerfTracer(PERF_POLICYENGINE_REQUEST_LOG, "RangerPolicyEngine.isDelegatedAdminAccessAllowed(user=" + user + "," + userGroups + ", roles=" + roles + ")");
        }

        try (RangerReadWriteLock.RangerLock readLock = policyEngine.getReadLock()) {
            if (LOG.isDebugEnabled()) {
                if (readLock.isLockingEnabled()) {
                    LOG.debug("Acquired lock - {}", readLock);
                }
            }

            final RangerPolicyRepository matchedRepository = policyEngine.getRepositoryForMatchedZone(policy);

            if (matchedRepository != null) {
                if (isRead) {
                    Set<String> accessTypes = getAllAccessTypes(policy, getServiceDef());

                    ret = isDelegatedAdminAccessAllowedForPolicy(matchedRepository, policy, user, userGroups, roles, accessTypes, true, evalContext);
                } else {
                    // Get old policy from policy-engine
                    RangerPolicy oldPolicy = null;

                    if (policy.getId() != null) {
                        try {
                            oldPolicy = serviceDBStore.getPolicy(policy.getId());
                        } catch (Exception e) {
                            LOG.error("Cannot get old policy from DB: policy-id:[{}]", policy.getId());
                        }
                    }

                    if (oldPolicy != null) {
                        String oldResourceSignature = getResourceSignature(oldPolicy);
                        String newResourceSignature = getResourceSignature(policy);

                        if (StringUtils.equals(oldResourceSignature, newResourceSignature) && !isPolicyScopeChanged(oldPolicy, policy)) {
                            Set<String> modifiedAccessTypes = getAllModifiedAccessTypes(oldPolicy, policy, getServiceDef());

                            ret = isDelegatedAdminAccessAllowedForPolicy(matchedRepository, policy, user, userGroups, roles, modifiedAccessTypes, false, evalContext);
                        } else {
                            Set<String> removedAccessTypes = getAllAccessTypes(oldPolicy, getServiceDef());
                            // Ensure that current policy-engine (without current policy) allows old-policy to be modified
                            final boolean isOldPolicyChangeAllowed = isDelegatedAdminAccessAllowedForPolicy(matchedRepository, oldPolicy, user, userGroups, roles, removedAccessTypes, false, evalContext);

                            if (isOldPolicyChangeAllowed) {
                                Set<String> addedAccessTypes = getAllAccessTypes(policy, getServiceDef());

                                ret = isDelegatedAdminAccessAllowedForPolicy(matchedRepository, policy, user, userGroups, roles, addedAccessTypes, false, evalContext);
                            }
                        }
                    } else {
                        LOG.warn("Cannot get unmodified policy with id:[{}]. Checking if thi", policy.getId());

                        Set<String> addedAccessTypes = getAllAccessTypes(policy, getServiceDef());

                        ret = isDelegatedAdminAccessAllowedForPolicy(matchedRepository, policy, user, userGroups, roles, addedAccessTypes, false, evalContext);
                    }
                }
            }
        }

        RangerPerfTracer.log(perf);

        LOG.debug("<== RangerPolicyAdminImpl.isDelegatedAdminAccessAllowed({}, {}, {}, {}, {}, {}): {}", policy.getId(), user, userGroups, roles, isRead, evalContext, ret);

        return ret;
    }

    void releaseResources(boolean isForced) {
        if (policyEngine != null) {
            policyEngine.preCleanup(isForced);
        }
    }

    private boolean isDelegatedAdminAccessAllowedForPolicy(RangerPolicyRepository matchedRepository, RangerPolicy policy, String user, Set<String> userGroups, Set<String> roles, Set<String> accessTypes, boolean isRead, Map<String, Object> evalContext) {
        LOG.debug("==> RangerPolicyAdminImpl.isDelegatedAdminAccessAllowedForPolicy({}, {}, {}, {}, accessTypes{}, {}, {})", policy.getId(), user, userGroups, roles, accessTypes, isRead, evalContext);

        boolean ret = false;

        if (CollectionUtils.isEmpty(accessTypes)) {
            LOG.error("Could not get access-types for policy-id:[{}]", policy.getId());
        } else {
            LOG.debug("Checking delegate-admin access for the access-types:[{}]", accessTypes);

            Set<String> allowedAccesses = getAllowedAccesses(matchedRepository, policy.getResources(), user, userGroups, roles, accessTypes, evalContext);

            if (CollectionUtils.isNotEmpty(allowedAccesses)) {
                ret = isRead ? CollectionUtils.containsAny(allowedAccesses, accessTypes) : allowedAccesses.containsAll(accessTypes);
            }

            if (ret && CollectionUtils.isNotEmpty(policy.getAdditionalResources())) {
                for (Map<String, RangerPolicyResource> additionalResource : policy.getAdditionalResources()) {
                    Set<String> additionalResourceAllowedActions = getAllowedAccesses(matchedRepository, additionalResource, user, userGroups, roles, accessTypes, evalContext);

                    if (CollectionUtils.isEmpty(additionalResourceAllowedActions)) {
                        allowedAccesses.clear();

                        ret = false;
                    } else {
                        allowedAccesses.retainAll(additionalResourceAllowedActions); // allowedAccesses to contain only access-types that are allowed on all resources in the policy

                        if (isRead) {
                            ret = !allowedAccesses.isEmpty();
                        } else {
                            ret = additionalResourceAllowedActions.containsAll(accessTypes);
                        }
                    }

                    if (!ret) {
                        break;
                    }
                }
            }

            if (!ret) {
                Collection<String> unauthorizedAccesses = CollectionUtils.isEmpty(allowedAccesses) ? accessTypes : CollectionUtils.subtract(accessTypes, allowedAccesses);

                LOG.info("Accesses : {} are not authorized for the policy:[{}] by any of delegated-admin policies", unauthorizedAccesses, policy.getId());
            }
        }

        LOG.debug("<== RangerPolicyAdminImpl.isDelegatedAdminAccessAllowedForPolicy({}, {}, {}, {}, accessTypes{}, {}, {}): {}", policy.getId(), user, userGroups, roles, accessTypes, isRead, evalContext, ret);

        return ret;
    }

    private Set<String> getAllowedAccesses(RangerPolicyRepository matchedRepository, Map<String, RangerPolicyResource> resource, String user, Set<String> userGroups, Set<String> roles, Set<String> accessTypes, Map<String, Object> evalContext) {
        // RANGER-3082
        // Convert policy resources to by substituting macros with ASTERISK
        Map<String, RangerPolicyResource> modifiedResource = getPolicyResourcesWithMacrosReplaced(resource, wildcardEvalContext);
        Set<String>                       ret              = null;

        for (RangerPolicyEvaluator evaluator : matchedRepository.getPolicyEvaluators()) {
            Set<String> allowedAccesses = evaluator.getAllowedAccesses(modifiedResource, user, userGroups, roles, accessTypes, evalContext);

            if (CollectionUtils.isNotEmpty(allowedAccesses)) {
                if (ret == null) {
                    ret = new HashSet<>(allowedAccesses);
                } else {
                    ret.addAll(allowedAccesses);
                }

                if (ret.containsAll(accessTypes)) {
                    break;
                }
            }
        }

        return ret;
    }

    private List<RangerPolicy> getMatchingPolicies(RangerAccessResource resource, String accessType) {
        LOG.debug("==> RangerPolicyAdminImpl.getMatchingPolicies({}, {})", resource, accessType);

        List<RangerPolicy>      ret     = new ArrayList<>();
        RangerAccessRequestImpl request = new RangerAccessRequestImpl(resource, accessType, null, null, null);

        requestProcessor.preProcess(request);

        Set<String> zoneNames = RangerAccessRequestUtil.getResourceZoneNamesFromContext(request.getContext());

        if (CollectionUtils.isEmpty(zoneNames)) {
            getMatchingPoliciesForZone(request, null, ret);
        } else {
            for (String zoneName : zoneNames) {
                getMatchingPoliciesForZone(request, zoneName, ret);
            }
        }

        LOG.debug("<== RangerPolicyAdminImpl.getMatchingPolicies({}, {}) : {}", resource, accessType, ret.size());

        return ret;
    }

    private void getMatchingPoliciesForZone(RangerAccessRequest request, String zoneName, List<RangerPolicy> ret) {
        final RangerPolicyRepository matchedRepository = policyEngine.getRepositoryForZone(zoneName);

        if (matchedRepository != null) {
            if (policyEngine.hasTagPolicies(policyEngine.getTagPolicyRepository())) {
                Set<RangerTagForEval> tags = RangerAccessRequestUtil.getRequestTagsFromContext(request.getContext());

                if (CollectionUtils.isNotEmpty(tags)) {
                    final boolean useTagPoliciesFromDefaultZone = !policyEngine.isResourceZoneAssociatedWithTagService(zoneName);

                    for (RangerTagForEval tag : tags) {
                        RangerAccessResource        tagResource      = new RangerTagResource(tag.getType(), policyEngine.getTagPolicyRepository().getServiceDef());
                        RangerAccessRequest         tagRequest       = new RangerTagAccessRequest(tag, policyEngine.getTagPolicyRepository().getServiceDef(), request);
                        List<RangerPolicyEvaluator> likelyEvaluators = policyEngine.getTagPolicyRepository().getLikelyMatchPolicyEvaluators(tagRequest);

                        for (RangerPolicyEvaluator evaluator : likelyEvaluators) {
                            String policyZoneName = evaluator.getPolicy().getZoneName();

                            if (useTagPoliciesFromDefaultZone) {
                                if (StringUtils.isNotEmpty(policyZoneName)) {
                                    LOG.debug("Tag policy [zone:{}] does not belong to default zone. Not evaluating this policy:[{}]", policyZoneName, evaluator.getPolicy());

                                    continue;
                                }
                            } else {
                                if (!StringUtils.equals(zoneName, policyZoneName)) {
                                    LOG.debug("Tag policy [zone:{}] does not belong to the zone:[{}] of the accessed resource. Not evaluating this policy:[{}]", policyZoneName, zoneName, evaluator.getPolicy());

                                    continue;
                                }
                            }

                            for (RangerPolicyResourceEvaluator resourceEvaluator : evaluator.getResourceEvaluators()) {
                                RangerPolicyResourceMatcher matcher = resourceEvaluator.getPolicyResourceMatcher();

                                if (matcher != null &&
                                        (request.isAccessTypeAny() ? matcher.isMatch(tagResource, RangerPolicyResourceMatcher.MatchScope.ANY, null) : matcher.isMatch(tagResource, null))) {
                                    ret.add(evaluator.getPolicy());

                                    break;
                                }
                            }
                        }
                    }
                }
            }

            if (policyEngine.hasResourcePolicies(matchedRepository)) {
                List<RangerPolicyEvaluator> likelyEvaluators = matchedRepository.getLikelyMatchPolicyEvaluators(request);

                for (RangerPolicyEvaluator evaluator : likelyEvaluators) {
                    for (RangerPolicyResourceEvaluator resourceEvaluator : evaluator.getResourceEvaluators()) {
                        RangerPolicyResourceMatcher matcher = resourceEvaluator.getPolicyResourceMatcher();

                        if (matcher != null &&
                                (request.isAccessTypeAny() ? matcher.isMatch(request.getResource(), RangerPolicyResourceMatcher.MatchScope.ANY, null) : matcher.isMatch(request.getResource(), null))) {
                            ret.add(evaluator.getPolicy());

                            break;
                        }
                    }
                }
            }
        }
    }

    private Map<String, RangerPolicyResource> getPolicyResourcesWithMacrosReplaced(Map<String, RangerPolicyResource> resources, Map<String, Object> evalContext) {
        LOG.debug("==> RangerPolicyAdminImpl.getPolicyResourcesWithMacrosReplaced({}, {})", resources, evalContext);

        final Map<String, RangerPolicyResource> ret;

        Collection<String> resourceKeys = resources == null ? null : resources.keySet();

        if (CollectionUtils.isNotEmpty(resourceKeys)) {
            ret = new HashMap<>();

            for (String resourceName : resourceKeys) {
                RangerPolicyResource resourceValues = resources.get(resourceName);
                List<String>         values         = resourceValues == null ? null : resourceValues.getValues();

                if (CollectionUtils.isNotEmpty(values)) {
                    StringTokenReplacer tokenReplacer = policyEngine.getStringTokenReplacer(resourceName);

                    if (tokenReplacer != null) {
                        List<String> modifiedValues = new ArrayList<>();

                        for (String value : values) {
                            // RANGER-3082 - replace macros in value with ASTERISK
                            String modifiedValue = tokenReplacer.replaceTokens(value, evalContext);

                            modifiedValues.add(modifiedValue);
                        }

                        RangerPolicyResource modifiedPolicyResource = new RangerPolicyResource(modifiedValues, resourceValues.getIsExcludes(), resourceValues.getIsRecursive());

                        ret.put(resourceName, modifiedPolicyResource);
                    } else {
                        ret.put(resourceName, resourceValues);
                    }
                } else {
                    ret.put(resourceName, resourceValues);
                }
            }
        } else {
            ret = resources;
        }

        LOG.debug("<== RangerPolicyEngineImpl.getPolicyResourcesWithMacrosReplaced({}, {}): {}", resources, evalContext, ret);

        return ret;
    }

    private Set<String> getAllAccessTypes(RangerPolicy policy, RangerServiceDef serviceDef) {
        Set<String> ret = new HashSet<>();

        boolean                         isValid          = true;
        Map<String, Collection<String>> expandedAccesses = ServiceDefUtil.getExpandedImpliedGrants(serviceDef);

        if (MapUtils.isNotEmpty(expandedAccesses)) {
            int policyType = policy.getPolicyType() == null ? RangerPolicy.POLICY_TYPE_ACCESS : policy.getPolicyType();

            if (policyType == RangerPolicy.POLICY_TYPE_ACCESS) {
                for (RangerPolicy.RangerPolicyItem item : policy.getPolicyItems()) {
                    for (RangerPolicy.RangerPolicyItemAccess access : item.getAccesses()) {
                        ret.addAll(expandedAccesses.get(access.getType()));
                    }
                }

                for (RangerPolicy.RangerPolicyItem item : policy.getDenyPolicyItems()) {
                    for (RangerPolicy.RangerPolicyItemAccess access : item.getAccesses()) {
                        ret.addAll(expandedAccesses.get(access.getType()));
                    }
                }

                for (RangerPolicy.RangerPolicyItem item : policy.getAllowExceptions()) {
                    for (RangerPolicy.RangerPolicyItemAccess access : item.getAccesses()) {
                        ret.addAll(expandedAccesses.get(access.getType()));
                    }
                }

                for (RangerPolicy.RangerPolicyItem item : policy.getDenyExceptions()) {
                    for (RangerPolicy.RangerPolicyItemAccess access : item.getAccesses()) {
                        ret.addAll(expandedAccesses.get(access.getType()));
                    }
                }
            } else if (policyType == RangerPolicy.POLICY_TYPE_DATAMASK) {
                for (RangerPolicy.RangerPolicyItem item : policy.getDataMaskPolicyItems()) {
                    for (RangerPolicy.RangerPolicyItemAccess access : item.getAccesses()) {
                        ret.addAll(expandedAccesses.get(access.getType()));
                    }
                }
            } else if (policyType == RangerPolicy.POLICY_TYPE_ROWFILTER) {
                for (RangerPolicy.RangerPolicyItem item : policy.getRowFilterPolicyItems()) {
                    for (RangerPolicy.RangerPolicyItemAccess access : item.getAccesses()) {
                        ret.addAll(expandedAccesses.get(access.getType()));
                    }
                }
            } else if (policyType == RangerPolicy.POLICY_TYPE_CONSTRAINTS) {
                for (RangerPolicy.RangerPolicyItem item : policy.getConstraintPolicyItems()) {
                    for (RangerPolicy.RangerPolicyItemAccess access : item.getAccesses()) {
                        ret.addAll(expandedAccesses.get(access.getType()));
                    }
                }
            } else {
                LOG.error("Unknown policy-type :[{}], returning empty access-type set", policyType);

                isValid = false;
            }

            if (isValid && ret.isEmpty()) {
                ret.add(RangerPolicyEngine.ADMIN_ACCESS);
            }
        }

        return ret;
    }

    private Set<String> getAllModifiedAccessTypes(RangerPolicy oldPolicy, RangerPolicy policy, RangerServiceDef serviceDef) {
        Set<String> ret = getModifiedAccessTypes(oldPolicy, policy, serviceDef);

        // a change of the grant option of an access-type modifies that access-type only
        ret.addAll(getDelegatedAccessTypesDiff(oldPolicy, policy, serviceDef));

        if (ret.isEmpty()) {
            // Empty access-type delta (delete, or updates that do not add/remove grants) must be authorized against
            // every access-type in the stored policy, not a generic _admin token.
            ret.addAll(getAllAccessTypes(oldPolicy, serviceDef));
        }

        return ret;
    }

    /**
     * Access-types granted or removed, per principal, item-type (allow, deny, ...), item-conditions and item-info.
     * Does not include a change of the grant option (delegateAdmin) alone.
     */
    private Set<String> getModifiedAccessTypes(RangerPolicy oldPolicy, RangerPolicy policy, RangerServiceDef serviceDef) {
        Set<String> ret = new HashSet<>();

        Map<List<Object>, Set<String>> oldUserAccesses  = new HashMap<>();
        Map<List<Object>, Set<String>> oldGroupAccesses = new HashMap<>();
        Map<List<Object>, Set<String>> oldRoleAccesses  = new HashMap<>();

        Map<List<Object>, Set<String>> newUserAccesses  = new HashMap<>();
        Map<List<Object>, Set<String>> newGroupAccesses = new HashMap<>();
        Map<List<Object>, Set<String>> newRoleAccesses  = new HashMap<>();

        collectAccessTypes(oldPolicy, serviceDef, oldUserAccesses, oldGroupAccesses, oldRoleAccesses);
        collectAccessTypes(policy, serviceDef, newUserAccesses, newGroupAccesses, newRoleAccesses);

        ret.addAll(getAccessTypesDiff(newUserAccesses, oldUserAccesses));
        ret.addAll(getAccessTypesDiff(newGroupAccesses, oldGroupAccesses));
        ret.addAll(getAccessTypesDiff(newRoleAccesses, oldRoleAccesses));

        return ret;
    }

    /**
     * Access types for which a principal's grant option (delegateAdmin) was added or removed. Such a change modifies
     * only these access types, so authorizing it must not require authority over the policy's other access types
     * (e.g. revoking the grant option on select from a principal that also holds update with grant option).
     */
    private Set<String> getDelegatedAccessTypesDiff(RangerPolicy oldPolicy, RangerPolicy policy, RangerServiceDef serviceDef) {
        return getModifiedAccessTypes(getDelegatedItemsView(oldPolicy), getDelegatedItemsView(policy), serviceDef);
    }

    /**
     * Returns a view of the policy that has only its access-policy items that have delegateAdmin set.
     */
    private static RangerPolicy getDelegatedItemsView(RangerPolicy policy) {
        RangerPolicy ret = new RangerPolicy();

        ret.setPolicyType(policy.getPolicyType());
        ret.setPolicyItems(getDelegatedItems(policy.getPolicyItems()));
        ret.setDenyPolicyItems(getDelegatedItems(policy.getDenyPolicyItems()));
        ret.setAllowExceptions(getDelegatedItems(policy.getAllowExceptions()));
        ret.setDenyExceptions(getDelegatedItems(policy.getDenyExceptions()));

        return ret;
    }

    private static List<RangerPolicy.RangerPolicyItem> getDelegatedItems(List<RangerPolicy.RangerPolicyItem> policyItems) {
        List<RangerPolicy.RangerPolicyItem> ret = new ArrayList<>();

        if (policyItems != null) {
            for (RangerPolicy.RangerPolicyItem item : policyItems) {
                if (Boolean.TRUE.equals(item.getDelegateAdmin())) {
                    ret.add(item);
                }
            }
        }

        return ret;
    }

    /**
     * Access types, per access type of the service-def, that authorizing a change of it must cover. Hive's all is a
     * composite of the access types it implies, so a change of all is a change of those access types and does not
     * require authority over all itself; in other services an access type that implies others is an access type of
     * its own and is included.
     */
    private static Map<String, Collection<String>> getAuthorizationAccessTypes(RangerServiceDef serviceDef) {
        Map<String, Collection<String>> ret = ServiceDefUtil.getExpandedImpliedGrants(serviceDef);

        if (serviceDef != null && StringUtils.equalsIgnoreCase(serviceDef.getName(), EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_HIVE_NAME)) {
            for (Map.Entry<String, Collection<String>> entry : ret.entrySet()) {
                if (entry.getValue().size() > 1) {
                    entry.getValue().remove(entry.getKey());
                }
            }
        }

        return ret;
    }

    private void collectAccessTypes(RangerPolicy policy, RangerServiceDef serviceDef, Map<List<Object>, Set<String>> userAccesses, Map<List<Object>, Set<String>> groupAccesses, Map<List<Object>, Set<String>> roleAccesses) {
        Map<String, Collection<String>> expandedAccesses = getAuthorizationAccessTypes(serviceDef);

        if (MapUtils.isNotEmpty(expandedAccesses)) {
            int policyType = policy.getPolicyType() == null ? RangerPolicy.POLICY_TYPE_ACCESS : policy.getPolicyType();

            if (policyType == RangerPolicy.POLICY_TYPE_ACCESS) {
                // keep allow/deny/exception items apart, so that moving an access-type between them is seen as a change
                collectAccessTypes(expandedAccesses, ITEM_TYPE_ALLOW, policy.getPolicyItems(), userAccesses, groupAccesses, roleAccesses);
                collectAccessTypes(expandedAccesses, ITEM_TYPE_DENY, policy.getDenyPolicyItems(), userAccesses, groupAccesses, roleAccesses);
                collectAccessTypes(expandedAccesses, ITEM_TYPE_ALLOW_EXCEPTION, policy.getAllowExceptions(), userAccesses, groupAccesses, roleAccesses);
                collectAccessTypes(expandedAccesses, ITEM_TYPE_DENY_EXCEPTION, policy.getDenyExceptions(), userAccesses, groupAccesses, roleAccesses);
            } else if (policyType == RangerPolicy.POLICY_TYPE_DATAMASK) {
                collectAccessTypes(expandedAccesses, policy.getDataMaskPolicyItems(), userAccesses, groupAccesses, roleAccesses);
            } else if (policyType == RangerPolicy.POLICY_TYPE_ROWFILTER) {
                collectAccessTypes(expandedAccesses, policy.getRowFilterPolicyItems(), userAccesses, groupAccesses, roleAccesses);
            } else if (policyType == RangerPolicy.POLICY_TYPE_CONSTRAINTS) {
                collectAccessTypes(expandedAccesses, policy.getConstraintPolicyItems(), userAccesses, groupAccesses, roleAccesses);
            } else {
                LOG.error("Unknown policy-type :[{}], returning empty access-type set", policyType);
            }
        }
    }

    private void collectAccessTypes(Map<String, Collection<String>> expandedAccesses, List<? extends RangerPolicy.RangerPolicyItem> policyItems, Map<List<Object>, Set<String>> userAccesses, Map<List<Object>, Set<String>> groupAccesses, Map<List<Object>, Set<String>> roleAccesses) {
        collectAccessTypes(expandedAccesses, null, policyItems, userAccesses, groupAccesses, roleAccesses);
    }

    private void collectAccessTypes(Map<String, Collection<String>> expandedAccesses, String itemType, List<? extends RangerPolicy.RangerPolicyItem> policyItems, Map<List<Object>, Set<String>> userAccesses, Map<List<Object>, Set<String>> groupAccesses, Map<List<Object>, Set<String>> roleAccesses) {
        for (RangerPolicy.RangerPolicyItem item : policyItems) {
            Set<String> accessTypes = new HashSet<>();

            for (RangerPolicy.RangerPolicyItemAccess access : item.getAccesses()) {
                // policy-engine ignores accesses with isAllowed=false; so should the diff
                if (Boolean.FALSE.equals(access.getIsAllowed())) {
                    continue;
                }

                Collection<String> expanded = expandedAccesses.get(access.getType());

                if (expanded != null) {
                    accessTypes.addAll(expanded);
                } else { // unknown access-type: keep it as is, so that it is not dropped from the delta
                    accessTypes.add(access.getType());
                }
            }

            // principals are keyed together with the item-type, item-conditions and item-info (mask/row-filter/constraint),
            // so that a change to any of these is reported as a change to the access-types of the item
            List<Object> conditionsKey = getItemConditionsKey(item);
            List<Object> itemInfoKey   = getItemInfoKey(item);

            // each principal must get its own copy: a shared instance would let a later addAll() for one principal
            // leak access-types into every other principal of this item and make the diff miss real changes
            for (String user : item.getUsers()) {
                userAccesses.computeIfAbsent(getItemKey(user, itemType, conditionsKey, itemInfoKey), k -> new HashSet<>()).addAll(accessTypes);
            }

            for (String group : item.getGroups()) {
                groupAccesses.computeIfAbsent(getItemKey(group, itemType, conditionsKey, itemInfoKey), k -> new HashSet<>()).addAll(accessTypes);
            }

            for (String role : item.getRoles()) {
                roleAccesses.computeIfAbsent(getItemKey(role, itemType, conditionsKey, itemInfoKey), k -> new HashSet<>()).addAll(accessTypes);
            }
        }
    }

    private static List<Object> getItemKey(String principal, String itemType, List<Object> conditionsKey, List<Object> itemInfoKey) {
        return Arrays.<Object>asList(principal, itemType, conditionsKey, itemInfoKey);
    }

    private static List<Object> getItemConditionsKey(RangerPolicy.RangerPolicyItem item) {
        List<RangerPolicy.RangerPolicyItemCondition> conditions = item.getConditions();

        if (CollectionUtils.isEmpty(conditions)) {
            return Collections.emptyList();
        }

        // Condition order is not significant: every condition must match.
        // Value order is significant: script conditions use values.get(0).
        List<List<String>> ret = new ArrayList<>(conditions.size());

        for (RangerPolicy.RangerPolicyItemCondition condition : conditions) {
            List<String> condKey = new ArrayList<>();

            condKey.add(condition.getType());

            if (condition.getValues() != null) {
                condKey.addAll(condition.getValues());
            }

            ret.add(condKey);
        }

        ret.sort(STRING_LIST_COMPARATOR);

        return new ArrayList<>(ret);
    }

    private static List<Object> getItemInfoKey(RangerPolicy.RangerPolicyItem item) {
        // compare field by field: the info classes' toString() is ambiguous, and their hashCode() is identity based
        if (item instanceof RangerPolicy.RangerDataMaskPolicyItem) {
            RangerPolicy.RangerPolicyItemDataMaskInfo info = ((RangerPolicy.RangerDataMaskPolicyItem) item).getDataMaskInfo();

            return info == null ? null : Arrays.<Object>asList("dataMask", info.getDataMaskType(), info.getConditionExpr(), info.getValueExpr());
        } else if (item instanceof RangerPolicy.RangerRowFilterPolicyItem) {
            RangerPolicy.RangerPolicyItemRowFilterInfo info = ((RangerPolicy.RangerRowFilterPolicyItem) item).getRowFilterInfo();

            return info == null ? null : Arrays.<Object>asList("rowFilter", info.getFilterExpr());
        } else if (item instanceof RangerPolicy.RangerConstraintPolicyItem) {
            RangerPolicy.RangerPolicyItemConstraintInfo info = ((RangerPolicy.RangerConstraintPolicyItem) item).getConstraintInfo();

            return info == null ? null : Arrays.<Object>asList("constraint", info.getConstraintName(), toCanonicalJson(info.getParameters()));
        }

        return null;
    }

    private static String toCanonicalJson(Map<String, Object> parameters) {
        if (MapUtils.isEmpty(parameters)) {
            return "";
        }
        try {
            return JsonUtils.getMapper().writer().with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).writeValueAsString(parameters);
        } catch (Exception exp) {
            LOG.warn("toCanonicalJson(): failed to serialize constraint parameters; treating them as changed", exp);
            // fail closed: a value that matches nothing else, so that the item's access-types end up in the delta
            return UUID.randomUUID().toString();
        }
    }

    private <K> Set<String> getAccessTypesDiff(Map<K, Set<String>> newAccessesMap, Map<K, Set<String>> oldAccessesMap) {
        Set<String> ret = new HashSet<>();

        for (Map.Entry<K, Set<String>> entry : newAccessesMap.entrySet()) {
            Set<String> oldAccesses = oldAccessesMap.get(entry.getKey());

            if (oldAccesses != null) {
                Collection<String> added = CollectionUtils.subtract(entry.getValue(), oldAccesses);

                ret.addAll(added);
            } else {
                ret.addAll(entry.getValue());
            }
        }

        for (Map.Entry<K, Set<String>> entry : oldAccessesMap.entrySet()) {
            Set<String> newAccesses = newAccessesMap.get(entry.getKey());

            if (newAccesses != null) {
                Collection<String> removed = CollectionUtils.subtract(entry.getValue(), newAccesses);

                ret.addAll(removed);
            } else {
                ret.addAll(entry.getValue());
            }
        }
        return ret;
    }

    /**
     * A policy-scope change is authorized against the whole policy rather than the access-types it modifies.
     * A principal gaining its first or losing its last grant option is not one when that is a change of the
     * access-types of its allow items, which getAllModifiedAccessTypes attributes to those access-types. It is one when
     * it cannot be attributed to access-types: a delegated-admin item that has no access-types, or a grant option
     * outside the allow items.
     */
    private boolean isPolicyScopeChanged(RangerPolicy oldPolicy, RangerPolicy policy) {
        return isPolicyScopeFieldsChanged(oldPolicy, policy)
                || !getDelegateOnlyItemKeys(oldPolicy).equals(getDelegateOnlyItemKeys(policy))
                || (isDelegateAdminPrincipalsChanged(oldPolicy, policy) && !isGrantOptionChangeAttributedToAccessTypes(oldPolicy, policy));
    }

    private boolean isGrantOptionChangeAttributedToAccessTypes(RangerPolicy oldPolicy, RangerPolicy policy) {
        return isAccessPolicy(oldPolicy) && isAccessPolicy(policy) && getNonAllowDelegateAdminPrincipals(oldPolicy).equals(getNonAllowDelegateAdminPrincipals(policy));
    }

    private static boolean isAccessPolicy(RangerPolicy policy) {
        return policy.getPolicyType() == null || policy.getPolicyType() == RangerPolicy.POLICY_TYPE_ACCESS;
    }

    /**
     * Keys of the delegated-admin items that have no access-type that is allowed. Such an item makes its principals
     * delegated administrators of the policy without being tied to any access-type.
     */
    private static Set<List<Object>> getDelegateOnlyItemKeys(RangerPolicy policy) {
        Set<List<Object>> ret = new HashSet<>();

        addDelegateOnlyItemKeys(ret, "allow", policy.getPolicyItems());
        addDelegateOnlyItemKeys(ret, ITEM_TYPE_DENY, policy.getDenyPolicyItems());
        addDelegateOnlyItemKeys(ret, ITEM_TYPE_ALLOW_EXCEPTION, policy.getAllowExceptions());
        addDelegateOnlyItemKeys(ret, ITEM_TYPE_DENY_EXCEPTION, policy.getDenyExceptions());
        addDelegateOnlyItemKeys(ret, "dataMask", policy.getDataMaskPolicyItems());
        addDelegateOnlyItemKeys(ret, "rowFilter", policy.getRowFilterPolicyItems());
        addDelegateOnlyItemKeys(ret, "constraint", policy.getConstraintPolicyItems());

        return ret;
    }

    private static void addDelegateOnlyItemKeys(Set<List<Object>> keys, String itemType, List<? extends RangerPolicy.RangerPolicyItem> policyItems) {
        if (policyItems != null) {
            for (RangerPolicy.RangerPolicyItem item : policyItems) {
                if (Boolean.TRUE.equals(item.getDelegateAdmin()) && !hasAllowedAccess(item)) {
                    List<Object> conditionsKey = getItemConditionsKey(item);
                    List<Object> itemInfoKey   = getItemInfoKey(item);

                    for (String user : nullToEmpty(item.getUsers())) {
                        keys.add(getItemKey("user:" + user, itemType, conditionsKey, itemInfoKey));
                    }

                    for (String group : nullToEmpty(item.getGroups())) {
                        keys.add(getItemKey("group:" + group, itemType, conditionsKey, itemInfoKey));
                    }

                    for (String role : nullToEmpty(item.getRoles())) {
                        keys.add(getItemKey("role:" + role, itemType, conditionsKey, itemInfoKey));
                    }
                }
            }
        }
    }

    private static boolean hasAllowedAccess(RangerPolicy.RangerPolicyItem item) {
        if (item.getAccesses() != null) {
            for (RangerPolicy.RangerPolicyItemAccess access : item.getAccesses()) {
                if (!Boolean.FALSE.equals(access.getIsAllowed())) {
                    return true;
                }
            }
        }

        return false;
    }

    private static Set<String> getNonAllowDelegateAdminPrincipals(RangerPolicy policy) {
        Set<String> ret = new HashSet<>();

        collectDelegateAdminPrincipals(policy.getDenyPolicyItems(), ret);
        collectDelegateAdminPrincipals(policy.getAllowExceptions(), ret);
        collectDelegateAdminPrincipals(policy.getDenyExceptions(), ret);
        collectDelegateAdminPrincipals(policy.getDataMaskPolicyItems(), ret);
        collectDelegateAdminPrincipals(policy.getRowFilterPolicyItems(), ret);
        collectDelegateAdminPrincipals(policy.getConstraintPolicyItems(), ret);

        return ret;
    }

    private boolean isPolicyScopeFieldsChanged(RangerPolicy oldPolicy, RangerPolicy policy) {
        boolean ret = !Objects.equals(oldPolicy.getIsEnabled() == null || oldPolicy.getIsEnabled(), policy.getIsEnabled() == null || policy.getIsEnabled())
                || !Objects.equals(oldPolicy.getPolicyPriority() == null ? RangerPolicy.POLICY_PRIORITY_NORMAL : oldPolicy.getPolicyPriority(), policy.getPolicyPriority() == null ? RangerPolicy.POLICY_PRIORITY_NORMAL : policy.getPolicyPriority())
                || !Objects.equals(Boolean.TRUE.equals(oldPolicy.getIsDenyAllElse()), Boolean.TRUE.equals(policy.getIsDenyAllElse()))
                || !Objects.equals(oldPolicy.getIsAuditEnabled() == null || oldPolicy.getIsAuditEnabled(), policy.getIsAuditEnabled() == null || policy.getIsAuditEnabled())
                || !Objects.equals(nullToEmpty(oldPolicy.getConditions()), nullToEmpty(policy.getConditions()))
                || !Objects.equals(toStrings(oldPolicy.getValiditySchedules()), toStrings(policy.getValiditySchedules()));
        if (ret) {
            LOG.debug("isPolicyScopeChanged(policy-id:[{}]): isEnabled/policyPriority/isDenyAllElse/isAuditEnabled/conditions/validitySchedules changed", policy.getId());
        }
        return ret;
    }

    private boolean isDelegateAdminPrincipalsChanged(RangerPolicy oldPolicy, RangerPolicy policy) {
        boolean ret = !Objects.equals(getDelegateAdminPrincipals(oldPolicy), getDelegateAdminPrincipals(policy));
        if (ret) {
            LOG.debug("isPolicyScopeChanged(policy-id:[{}]): delegateAdmin principals changed", policy.getId());
        }
        return ret;
    }

    private static <T> List<T> nullToEmpty(List<T> list) {
        return list == null ? Collections.emptyList() : list;
    }

    private static List<String> toStrings(List<?> list) {
        List<String> ret = new ArrayList<>();
        if (list != null) {
            for (Object obj : list) {
                ret.add(String.valueOf(obj));
            }
        }
        return ret;
    }

    private static Set<String> getDelegateAdminPrincipals(RangerPolicy policy) {
        Set<String> ret = new HashSet<>();
        collectDelegateAdminPrincipals(policy.getPolicyItems(), ret);
        collectDelegateAdminPrincipals(policy.getDenyPolicyItems(), ret);
        collectDelegateAdminPrincipals(policy.getAllowExceptions(), ret);
        collectDelegateAdminPrincipals(policy.getDenyExceptions(), ret);
        collectDelegateAdminPrincipals(policy.getDataMaskPolicyItems(), ret);
        collectDelegateAdminPrincipals(policy.getRowFilterPolicyItems(), ret);
        collectDelegateAdminPrincipals(policy.getConstraintPolicyItems(), ret);
        return ret;
    }

    private static void collectDelegateAdminPrincipals(List<? extends RangerPolicy.RangerPolicyItem> policyItems, Set<String> ret) {
        if (policyItems != null) {
            for (RangerPolicy.RangerPolicyItem item : policyItems) {
                if (Boolean.TRUE.equals(item.getDelegateAdmin())) {
                    for (String user : nullToEmpty(item.getUsers())) {
                        ret.add("user:" + user);
                    }
                    for (String group : nullToEmpty(item.getGroups())) {
                        ret.add("group:" + group);
                    }
                    for (String role : nullToEmpty(item.getRoles())) {
                        ret.add("role:" + role);
                    }
                }
            }
        }
    }

    private String getResourceSignature(final RangerPolicy policy) {
        return RangerPolicyResourceSignature.toSignatureString(policy.getResources(), policy.getAdditionalResources());
    }

    static {
        wildcardEvalContext.put(RangerAbstractResourceMatcher.WILDCARD_ASTERISK, RangerAbstractResourceMatcher.WILDCARD_ASTERISK);
    }
}
