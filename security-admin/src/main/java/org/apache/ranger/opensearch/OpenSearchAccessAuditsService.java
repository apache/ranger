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

package org.apache.ranger.opensearch;

import org.apache.ranger.AccessAuditsService;
import org.apache.ranger.audit.metrics.AccessAuditsMetricsService;
import org.apache.ranger.audit.provider.MiscUtil;
import org.apache.ranger.common.MessageEnums;
import org.apache.ranger.common.PropertiesUtil;
import org.apache.ranger.common.RESTErrorUtil;
import org.apache.ranger.common.SearchCriteria;
import org.apache.ranger.db.XXServiceDefDao;
import org.apache.ranger.entity.XXService;
import org.apache.ranger.entity.XXServiceDef;
import org.apache.ranger.opensearch.OpenSearchUtil.OpenSearchSearchResult;
import org.apache.ranger.plugin.model.RangerAuditMetrics;
import org.apache.ranger.plugin.model.RangerAuditMetricsByDays;
import org.apache.ranger.plugin.model.RangerAuditMetricsByHours;
import org.apache.ranger.plugin.util.JsonUtilsV2;
import org.apache.ranger.plugin.util.SearchFilter;
import org.apache.ranger.view.VXAccessAudit;
import org.apache.ranger.view.VXAccessAuditList;
import org.apache.ranger.view.VXLong;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Scope;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UnsupportedEncodingException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Service
@Scope("singleton")
public class OpenSearchAccessAuditsService extends AccessAuditsService implements AccessAuditsMetricsService {
    private static final Logger LOG = LoggerFactory.getLogger(OpenSearchAccessAuditsService.class);

    @Autowired
    OpenSearchMgr openSearchMgr;

    @Autowired
    OpenSearchUtil openSearchUtil;

    @Autowired
    OpenSearchAuditMetricsHelper auditMetricsHelper;

    public VXAccessAuditList searchXAccessAudits(SearchCriteria searchCriteria) {
        RestClient    client              = openSearchMgr.getClient();
        final boolean hiveQueryVisibility = PropertiesUtil.getBooleanProperty("ranger.audit.hive.query.visibility", true);

        if (client == null) {
            LOG.warn("OpenSearch client is null, so not running the query.");

            throw restErrorUtil.createRESTException("Error connecting to OpenSearch", MessageEnums.ERROR_SYSTEM);
        }

        Map<String, Object> paramList = searchCriteria.getParamList();

        updateUserExclusion(paramList);

        OpenSearchSearchResult result;

        try {
            result = openSearchUtil.searchResources(searchCriteria, searchFields, sortFields, client, openSearchMgr.getIndex());
        } catch (ResponseException e) {
            if (isResultWindowExceeded(e)) {
                long requestedUpTo = (long) searchCriteria.getStartIndex() + searchCriteria.getMaxRows();

                LOG.warn("OpenSearch rejected the query, requested records up to {} exceed index.max_result_window: {}", requestedUpTo, e.getMessage());

                throw restErrorUtil.createRESTException("Unable to load audit records up to position " + requestedUpTo + ": it exceeds the OpenSearch index.max_result_window limit. Narrow the search filters, or ask the administrator to increase index.max_result_window on the audit index.");
            }

            LOG.warn("OpenSearch query failed: {}", e.getMessage());

            throw restErrorUtil.createRESTException("Error querying OpenSearch", MessageEnums.ERROR_SYSTEM);
        } catch (IOException e) {
            LOG.warn("OpenSearch query failed: {}", e.getMessage());

            throw restErrorUtil.createRESTException("Error querying OpenSearch", MessageEnums.ERROR_SYSTEM);
        }

        List<VXAccessAudit> xAccessAuditList = new ArrayList<>();

        for (Map<String, Object> source : result.getSources()) {
            VXAccessAudit vXAccessAudit = populateViewBean(source);
            String        serviceType   = vXAccessAudit.getServiceType();
            boolean       isHive        = "hive".equalsIgnoreCase(serviceType);

            if (!hiveQueryVisibility && isHive) {
                vXAccessAudit.setRequestData(null);
            } else if (isHive) {
                String accessType = vXAccessAudit.getAccessType();

                if ("grant".equalsIgnoreCase(accessType) || "revoke".equalsIgnoreCase(accessType)) {
                    String requestData = vXAccessAudit.getRequestData();

                    if (requestData != null) {
                        try {
                            vXAccessAudit.setRequestData(java.net.URLDecoder.decode(requestData, "UTF-8"));
                        } catch (UnsupportedEncodingException e) {
                            LOG.warn("Error while encoding request data: {}", requestData, e);
                        }
                    }
                }
            }

            xAccessAuditList.add(vXAccessAudit);
        }

        if (!"eq".equals(result.getTotalRelation())) {
            LOG.warn("OpenSearch returned an approximate total count (relation={}, value={}), the audit total shown may be capped. Check that ranger.audit.opensearch.track.total.hits is true.", result.getTotalRelation(), result.getTotalHits());
        }

        VXAccessAuditList returnList = new VXAccessAuditList();

        returnList.setPageSize(searchCriteria.getMaxRows());
        returnList.setResultSize(result.getSources().size());
        returnList.setTotalCount(result.getTotalHits());
        returnList.setStartIndex(searchCriteria.getStartIndex());
        returnList.setVXAccessAudits(xAccessAuditList);

        return returnList;
    }

    private boolean isResultWindowExceeded(ResponseException e) {
        return e.getMessage() != null && e.getMessage().contains("max_result_window");
    }

    public void setRestErrorUtil(RESTErrorUtil restErrorUtil) {
        this.restErrorUtil = restErrorUtil;
    }

    public VXLong getXAccessAuditSearchCount(SearchCriteria searchCriteria) {
        long   count  = 100;
        VXLong vXLong = new VXLong();

        vXLong.setValue(count);

        return vXLong;
    }

    public RangerAuditMetrics getLatestAuditMetrics(String serviceType, String serviceName, String timezone) {
        return auditMetricsHelper.getLatestAuditMetrics(serviceType, serviceName, timezone);
    }

    public RangerAuditMetrics getAuditMetrics(Long serviceId, String timezone) {
        if (serviceId == null) {
            throw restErrorUtil.createRESTException("AuditMetrics id is required");
        }

        if (daoManager == null || daoManager.getXXService() == null) {
            throw restErrorUtil.createRESTException("Service lookup is not available");
        }

        XXService service = daoManager.getXXService().getById(serviceId);

        if (service == null) {
            throw restErrorUtil.createRESTException("AuditMetrics with Id: " + serviceId + " does not exist");
        }

        String serviceName = service.getName();
        String serviceType = auditMetricsHelper.resolveServiceType(service);

        RangerAuditMetrics metric = auditMetricsHelper.getLatestAuditMetrics(serviceType, serviceName, timezone);

        metric.setId(serviceId);

        return metric;
    }

    public List<RangerAuditMetrics> getLatestAuditMetricsList(SearchFilter filter, String timezone) {
        return auditMetricsHelper.getLatestAuditMetricsList(filter, timezone);
    }

    public List<RangerAuditMetricsByDays> getAuditMetricsByDays(int olderThanInDays, SearchFilter filter, String timezone) {
        return auditMetricsHelper.getAuditMetricsByDays(olderThanInDays, filter, timezone);
    }

    public List<RangerAuditMetricsByHours> getAuditMetricsByHours(SearchFilter filter, String timezone) {
        return auditMetricsHelper.getAuditMetricsByHours(filter, timezone);
    }

    @Override
    public List<Map<String, Object>> getAuditAccessMetricsByDays(int olderThanInDays, String timezone) {
        return auditMetricsHelper.getAuditAccessMetricsByDays(olderThanInDays, timezone);
    }

    private VXAccessAudit populateViewBean(Map<String, Object> source) {
        VXAccessAudit accessAudit = new VXAccessAudit();
        Object        value;

        value = source.get("id");
        if (value != null) {
            accessAudit.setId((long) value.hashCode());
        }

        value = source.get("cluster");
        if (value != null) {
            accessAudit.setClusterName(value.toString());
        }

        value = source.get("zoneName");
        if (value != null) {
            accessAudit.setZoneName(value.toString());
        }

        value = source.get("agentHost");
        if (value != null) {
            accessAudit.setAgentHost(value.toString());
        }

        value = source.get("policyVersion");
        if (value != null) {
            accessAudit.setPolicyVersion(MiscUtil.toLong(value));
        }

        value = source.get("access");
        if (value != null) {
            accessAudit.setAccessType(value.toString());
        }

        value = source.get("enforcer");
        if (value != null) {
            accessAudit.setAclEnforcer(value.toString());
        }

        value = source.get("agent");
        if (value != null) {
            accessAudit.setAgentId(value.toString());
        }

        value = source.get("repo");
        if (value != null) {
            accessAudit.setRepoName(value.toString());

            XXService xxService = daoManager.getXXService().findByName(accessAudit.getRepoName());

            if (xxService != null) {
                accessAudit.setRepoDisplayName(xxService.getDisplayName());
            }
        }

        value = source.get("sess");
        if (value != null) {
            accessAudit.setSessionId(value.toString());
        }

        value = source.get("reqUser");
        if (value != null) {
            accessAudit.setRequestUser(value.toString());
        }

        value = source.get("reqData");
        if (value != null) {
            accessAudit.setRequestData(value.toString());
        }

        value = source.get("resource");
        if (value != null) {
            accessAudit.setResourcePath(value.toString());
        }

        value = source.get("cliIP");
        if (value != null) {
            accessAudit.setClientIP(value.toString());
        }

        value = source.get("cliType");
        if (value != null) {
            accessAudit.setClientType(value.toString());
        }

        value = source.get("result");
        if (value != null) {
            accessAudit.setAccessResult(MiscUtil.toInt(value));
        }

        value = source.get("policy");
        if (value != null) {
            accessAudit.setPolicyId(MiscUtil.toLong(value));
        }

        value = source.get("repoType");
        if (value != null) {
            accessAudit.setRepoType(MiscUtil.toInt(value));

            if (null != daoManager) {
                XXServiceDefDao xxServiceDef = daoManager.getXXServiceDef();

                if (xxServiceDef != null) {
                    XXServiceDef xServiceDef = xxServiceDef.getById((long) accessAudit.getRepoType());

                    if (xServiceDef != null) {
                        accessAudit.setServiceType(xServiceDef.getName());
                        accessAudit.setServiceTypeDisplayName(xServiceDef.getDisplayName());
                    }
                }
            }
        }

        value = source.get("resType");
        if (value != null) {
            accessAudit.setResourceType(value.toString());
        }

        value = source.get("reason");
        if (value != null) {
            accessAudit.setResultReason(value.toString());
        }

        value = source.get("action");
        if (value != null) {
            accessAudit.setAction(value.toString());
        }

        value = source.get("evtTime");
        if (value != null) {
            accessAudit.setEventTime(MiscUtil.toLocalDate(value));
        }

        value = source.get("seq_num");
        if (value != null) {
            accessAudit.setSequenceNumber(MiscUtil.toLong(value));
        }

        value = source.get("event_count");
        if (value != null) {
            accessAudit.setEventCount(MiscUtil.toLong(value));
        }

        value = source.get("event_dur_ms");
        if (value != null) {
            accessAudit.setEventDuration(MiscUtil.toLong(value));
        }

        value = source.get("tags");
        if (value != null) {
            accessAudit.setTags(value.toString());
        }

        value = source.get("datasets");
        if (value != null) {
            try {
                accessAudit.setDatasets(JsonUtilsV2.nonSerializableObjToJson(value));
            } catch (Exception e) {
                LOG.warn("Failed to convert datasets to json", e);
            }
        }

        value = source.get("projects");
        if (value != null) {
            try {
                accessAudit.setProjects(JsonUtilsV2.nonSerializableObjToJson(value));
            } catch (Exception e) {
                LOG.warn("Failed to convert projects to json", e);
            }
        }

        value = source.get("datasetIds");
        if (value != null) {
            try {
                accessAudit.setDatasetIds(JsonUtilsV2.nonSerializableObjToJson(value));
            } catch (Exception e) {
                LOG.warn("Failed to convert datasetIds to json", e);
            }
        }

        return accessAudit;
    }
}
