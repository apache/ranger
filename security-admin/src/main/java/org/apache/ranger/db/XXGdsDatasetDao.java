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

package org.apache.ranger.db;

import org.apache.commons.lang3.StringUtils;
import org.apache.ranger.authorization.utils.JsonUtils;
import org.apache.ranger.common.db.BaseDao;
import org.apache.ranger.entity.XXGdsDataset;
import org.apache.ranger.plugin.model.RangerGds.GdsShareStatus;
import org.apache.ranger.plugin.model.RangerGds.RangerGdsObjectACL;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import javax.persistence.NoResultException;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

@Service
public class XXGdsDatasetDao extends BaseDao<XXGdsDataset> {
    private static final Logger LOG = LoggerFactory.getLogger(XXGdsDatasetDao.class);

    public XXGdsDatasetDao(RangerDaoManagerBase daoManager) {
        super(daoManager);
    }

    public XXGdsDataset findByGuid(String guid) {
        XXGdsDataset ret = null;

        if (StringUtils.isNotBlank(guid)) {
            try {
                ret = getEntityManager().createNamedQuery("XXGdsDataset.findByGuid", tClass)
                        .setParameter("guid", guid).getSingleResult();
            } catch (NoResultException e) {
                LOG.debug("findByGuid({}): ", guid, e);
            }
        }

        return ret;
    }

    public XXGdsDataset findByName(String name) {
        XXGdsDataset ret = null;

        if (StringUtils.isNotBlank(name)) {
            try {
                ret = getEntityManager().createNamedQuery("XXGdsDataset.findByName", tClass)
                        .setParameter("name", name).getSingleResult();
            } catch (NoResultException e) {
                LOG.debug("findByName({}): ", name, e);
            }
        }

        return ret;
    }

    public List<XXGdsDataset> findByDataShareId(Long dataShareId) {
        List<XXGdsDataset> ret = null;

        if (dataShareId != null) {
            try {
                ret = getEntityManager().createNamedQuery("XXGdsDataset.findByDataShareId", tClass)
                        .setParameter("dataShareId", dataShareId).getResultList();
            } catch (NoResultException e) {
                LOG.debug("findByDataShareId({}): ", dataShareId, e);
            }
        }

        return ret != null ? ret : Collections.emptyList();
    }

    public List<XXGdsDataset> findDatasetsWithDataShareInStatus(Long dataShareId, GdsShareStatus shareStatus) {
        List<XXGdsDataset> ret = null;

        if (dataShareId != null) {
            try {
                ret = getEntityManager().createNamedQuery("XXGdsDataset.findDatasetsWithDataShareInStatus", tClass)
                        .setParameter("dataShareId", dataShareId)
                        .setParameter("status", shareStatus.ordinal()).getResultList();
            } catch (NoResultException e) {
                LOG.debug("findDatasetsWithActiveDataShare({}): ", dataShareId, e);
            }
        }

        return ret != null ? ret : Collections.emptyList();
    }

    public List<XXGdsDataset> findByProjectId(Long projectId) {
        List<XXGdsDataset> ret = null;

        if (projectId != null) {
            try {
                ret = getEntityManager().createNamedQuery("XXGdsDataset.findByProjectId", tClass)
                        .setParameter("projectId", projectId).getResultList();
            } catch (NoResultException e) {
                LOG.debug("findByProjectId({}): ", projectId, e);
            }
        }

        return ret != null ? ret : Collections.emptyList();
    }

    public List<Long> findServiceIdsForDataset(Long datasetId) {
        List<Long> ret = null;

        if (datasetId != null) {
            try {
                ret = getEntityManager().createNamedQuery("XXGdsDataset.findServiceIds", Long.class)
                        .setParameter("datasetId", datasetId).getResultList();
            } catch (NoResultException e) {
                LOG.debug("findServiceIdsForDataset({}): ", datasetId, e);
            }
        }

        return ret != null ? ret : Collections.emptyList();
    }

    public Map<Long, RangerGdsObjectACL> getDatasetIdsAndACLs() {
        Map<Long, RangerGdsObjectACL> ret = new HashMap<>();

        try {
            List<Object[]> rows = getEntityManager().createNamedQuery("XXGdsDataset.getDatasetIdsAndACLs", Object[].class).getResultList();

            if (rows != null) {
                for (Object[] row : rows) {
                    Long               id  = (Long) row[0];
                    RangerGdsObjectACL acl = JsonUtils.jsonToObject((String) row[1], RangerGdsObjectACL.class);

                    if (acl != null) {
                        ret.put(id, acl);
                    }
                }
            }
        } catch (NoResultException e) {
            LOG.debug("getDatasetIdsAndACLs()", e);
        }

        return ret;
    }

    /**
     * Returns (id, acl, labels, keywords) of every dataset in ascending order of the given sort field, with
     * the id as tie-breaker. Only the columns needed to filter datasets are read, not the full entities.
     *
     * @param sortField one of "createTime", "updateTime", "datasetName"; anything else sorts by id
     */
    public List<Object[]> getDatasetRows(String sortField) {
        List<Object[]> ret       = Collections.emptyList();
        String         queryName = "XXGdsDataset.getDatasetRowsOrderById";

        if ("datasetName".equals(sortField)) {
            queryName = "XXGdsDataset.getDatasetRowsOrderByName";
        } else if ("createTime".equals(sortField)) {
            queryName = "XXGdsDataset.getDatasetRowsOrderByCreateTime";
        } else if ("updateTime".equals(sortField)) {
            queryName = "XXGdsDataset.getDatasetRowsOrderByUpdateTime";
        }

        try {
            List<Object[]> rows = getEntityManager().createNamedQuery(queryName, Object[].class).getResultList();

            if (rows != null) {
                ret = rows;
            }
        } catch (NoResultException e) {
            LOG.debug("getDatasetRows({})", sortField, e);
        }

        return ret;
    }

    /**
     * Returns the ids of the datasets whose lower-cased name matches the given SQL LIKE pattern. The pattern is
     * used as is, so the caller builds it the way the dataset search does ("%" + lower-cased value + "%").
     */
    public Set<Long> findIdsByNameLike(String namePattern) {
        Set<Long> ret = new HashSet<>();

        try {
            List<Long> ids = getEntityManager().createNamedQuery("XXGdsDataset.findIdsByNameLike", Long.class)
                    .setParameter("namePattern", namePattern).getResultList();

            if (ids != null) {
                ret.addAll(ids);
            }
        } catch (NoResultException e) {
            LOG.debug("findIdsByNameLike({})", namePattern, e);
        }

        return ret;
    }

    public List<Object[]> getLabelsAndKeywords() {
        List<Object[]> ret = Collections.emptyList();

        try {
            List<Object[]> rows = getEntityManager().createNamedQuery("XXGdsDataset.getLabelsAndKeywords", Object[].class).getResultList();

            if (rows != null) {
                ret = rows;
            }
        } catch (NoResultException e) {
            LOG.debug("getLabelsAndKeywords()", e);
        }

        return ret;
    }
}
