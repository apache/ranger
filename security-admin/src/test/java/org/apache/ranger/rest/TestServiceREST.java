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
package org.apache.ranger.rest;

import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.*;

import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.ws.rs.WebApplicationException;

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.ranger.admin.client.datatype.RESTResponse;
import org.apache.ranger.biz.AssetMgr;
import org.apache.ranger.biz.RangerPolicyAdmin;
import org.apache.ranger.biz.RangerPolicyAdminCacheForEngineOptions;
import org.apache.ranger.biz.RangerBizUtil;
import org.apache.ranger.biz.SecurityZoneDBStore;
import org.apache.ranger.biz.ServiceDBStore;
import org.apache.ranger.biz.ServiceDBStore.JSON_FILE_NAME_TYPE;
import org.apache.ranger.biz.ServiceMgr;
import org.apache.ranger.biz.TagDBStore;
import org.apache.ranger.biz.UserMgr;
import org.apache.ranger.biz.XUserMgr;
import org.apache.ranger.common.ContextUtil;
import org.apache.ranger.common.GUIDUtil;
import org.apache.ranger.common.MessageEnums;
import org.apache.ranger.common.RESTErrorUtil;
import org.apache.ranger.common.RangerConstants;
import org.apache.ranger.common.RangerSearchUtil;
import org.apache.ranger.common.RangerValidatorFactory;
import org.apache.ranger.common.ServiceUtil;
import org.apache.ranger.common.StringUtil;
import org.apache.ranger.common.UserSessionBase;
import org.apache.ranger.common.db.RangerTransactionSynchronizationAdapter;
import org.apache.ranger.db.RangerDaoManager;
import org.apache.ranger.db.XXPolicyDao;
import org.apache.ranger.db.XXSecurityZoneDao;
import org.apache.ranger.db.XXSecurityZoneRefServiceDao;
import org.apache.ranger.db.XXSecurityZoneRefTagServiceDao;
import org.apache.ranger.db.XXServiceDao;
import org.apache.ranger.db.XXServiceDefDao;
import org.apache.ranger.entity.*;
import org.apache.ranger.plugin.model.*;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItem;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemAccess;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyItemCondition;
import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyResource;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerAccessTypeDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerContextEnricherDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerEnumDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerPolicyConditionDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerResourceDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerServiceConfigDef;
import org.apache.ranger.plugin.model.validation.RangerPolicyValidator;
import org.apache.ranger.plugin.model.validation.RangerServiceDefValidator;
import org.apache.ranger.plugin.model.validation.RangerServiceValidator;
import org.apache.ranger.plugin.policyengine.RangerAccessResource;
import org.apache.ranger.plugin.policyengine.RangerAccessResourceImpl;
import org.apache.ranger.plugin.policyengine.RangerPolicyEngineImpl;
import org.apache.ranger.plugin.service.ResourceLookupContext;
import org.apache.ranger.plugin.store.EmbeddedServiceDefsUtil;
import org.apache.ranger.plugin.store.PList;
import org.apache.ranger.plugin.util.GrantRevokeRequest;
import org.apache.ranger.plugin.util.JsonUtilsV2;
import org.apache.ranger.plugin.util.RangerPluginCapability;
import org.apache.ranger.plugin.util.SearchFilter;
import org.apache.ranger.plugin.util.ServicePolicies;
import org.apache.ranger.security.context.RangerContextHolder;
import org.apache.ranger.security.context.RangerSecurityContext;
import org.apache.ranger.service.RangerAuditFields;
import org.apache.ranger.service.RangerDataHistService;
import org.apache.ranger.service.RangerPluginInfoService;
import org.apache.ranger.service.RangerPolicyLabelsService;
import org.apache.ranger.service.RangerPolicyService;
import org.apache.ranger.service.RangerServiceDefService;
import org.apache.ranger.service.RangerServiceService;
import org.apache.ranger.service.XUserService;
import org.apache.ranger.view.*;
import org.junit.Assert;
import org.junit.FixMethodOrder;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.ExpectedException;
import org.junit.runner.RunWith;
import org.junit.runners.MethodSorters;
import org.mockito.Answers;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

import com.sun.jersey.core.header.FormDataContentDisposition;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import static org.mockito.ArgumentMatchers.eq;

@RunWith(MockitoJUnitRunner.class)
@FixMethodOrder(MethodSorters.NAME_ASCENDING)
public class TestServiceREST {

	private static Long Id = 8L;

	private static final String HIVE_IMPL_CLASS_NAME = "org.apache.ranger.services.hive.RangerServiceHive";

        String importPoliceTestFilePath = "./src/test/java/org/apache/ranger/rest/importPolicy/import_policy_test_file.json";

	@InjectMocks
	ServiceREST serviceREST = new ServiceREST();

	@Mock
	RangerValidatorFactory validatorFactory;

	@Mock(answer = Answers.RETURNS_DEEP_STUBS)
	RangerDaoManager daoManager;

	@Mock
	GUIDUtil guidUtil;

	@Mock
	ServiceDBStore svcStore;

	@Mock
	SecurityZoneDBStore zoneStore;

	@Mock
	TagDBStore tagStore;

	@Mock
	RangerServiceService svcService;

	@Mock
	RangerDataHistService dataHistService;

        @Mock
        RangerExportPolicyList rangerExportPolicyList;

	@Mock
	RangerServiceDefService serviceDefService;

	@Mock
	RangerPolicyService policyService;

	@Mock
	StringUtil stringUtil;

	@Mock
	XUserService xUserService;

	@Mock
	XUserMgr xUserMgr;

	@Mock
	XUserMgr userMgr;

	@Mock
	RangerAuditFields rangerAuditFields;

	@Mock
	ContextUtil contextUtil;

	@Mock
	RangerBizUtil bizUtil;

	@Mock
	RESTErrorUtil restErrorUtil;

	@Mock
	RangerServiceDefValidator serviceDefValidator;

	@Mock
	RangerServiceValidator serviceValidator;

	@Mock
	RangerPolicyValidator policyValidator;

	@Mock
	ServiceMgr serviceMgr;

	@Mock
	VXResponse vXResponse;

	@Mock
	ServiceUtil serviceUtil;

	@Mock
	RangerSearchUtil searchUtil;

	@Mock
	StringUtils stringUtils;

	@Mock
	AssetMgr assetMgr;
	
	@Mock
    RangerPolicyLabelsService policyLabelsService;

	@Mock
    RangerPluginInfoService pluginInfoService;

	@Mock
	XXServiceDao xServiceDao;

	@Mock
	RangerPolicyEngineImpl rpImpl;
	
	@Mock
    RangerPolicyAdmin policyAdmin;

	@Mock
	RangerTransactionSynchronizationAdapter rangerTransactionSynchronizationAdapter;
	
	@Rule
	public ExpectedException thrown = ExpectedException.none();
	@Mock
	UserMgr           userMgrGrantor;
	private String capabilityVector;

	private final String grantor = "test-grantor-1";

	private final String owner_user = "test-owner-user-1";

	private final String zone_name = "test-zone-1";

	public void setup() {
		RangerSecurityContext context = new RangerSecurityContext();
		context.setUserSession(new UserSessionBase());
		RangerContextHolder.setSecurityContext(context);
		UserSessionBase currentUserSession = ContextUtil
				.getCurrentUserSession();
		currentUserSession.setXXPortalUser(new XXPortalUser());
		currentUserSession.setUserAdmin(true);
		capabilityVector = Long.toHexString(new RangerPluginCapability().getPluginCapabilities());
	}

	public RangerServiceDef rangerServiceDef() {
		List<RangerServiceConfigDef> configs = new ArrayList<RangerServiceConfigDef>();
		List<RangerResourceDef> resources = new ArrayList<RangerResourceDef>();
		List<RangerAccessTypeDef> accessTypes = new ArrayList<RangerAccessTypeDef>();
		List<RangerPolicyConditionDef> policyConditions = new ArrayList<RangerPolicyConditionDef>();
		List<RangerContextEnricherDef> contextEnrichers = new ArrayList<RangerContextEnricherDef>();
		List<RangerEnumDef> enums = new ArrayList<RangerEnumDef>();

		RangerServiceDef rangerServiceDef = new RangerServiceDef();
		rangerServiceDef.setId(Id);
		rangerServiceDef.setImplClass("RangerServiceHdfs");
		rangerServiceDef.setLabel("HDFS Repository");
		rangerServiceDef.setDescription("HDFS Repository");
		rangerServiceDef.setRbKeyDescription(null);
		rangerServiceDef.setUpdatedBy("Admin");
		rangerServiceDef.setUpdateTime(new Date());
		rangerServiceDef.setConfigs(configs);
		rangerServiceDef.setResources(resources);
		rangerServiceDef.setAccessTypes(accessTypes);
		rangerServiceDef.setPolicyConditions(policyConditions);
		rangerServiceDef.setContextEnrichers(contextEnrichers);
		rangerServiceDef.setEnums(enums);

		return rangerServiceDef;
	}

	public RangerService rangerService() {
		Map<String, String> configs = new HashMap<String, String>();
		configs.put("username", "servicemgr");
		configs.put("password", "servicemgr");
		configs.put("namenode", "servicemgr");
		configs.put("hadoop.security.authorization", "No");
		configs.put("hadoop.security.authentication", "Simple");
		configs.put("hadoop.security.auth_to_local", "");
		configs.put("dfs.datanode.kerberos.principal", "");
		configs.put("dfs.namenode.kerberos.principal", "");
		configs.put("dfs.secondary.namenode.kerberos.principal", "");
		configs.put("hadoop.rpc.protection", "Privacy");
		configs.put("commonNameForCertificate", "");

		RangerService rangerService = new RangerService();
		rangerService.setId(Id);
		rangerService.setConfigs(configs);
		rangerService.setCreateTime(new Date());
		rangerService.setDescription("service policy");
		rangerService.setGuid("1427365526516_835_0");
		rangerService.setIsEnabled(true);
		rangerService.setName("HDFS_1");
		rangerService.setDisplayName("HDFS_1");
		rangerService.setPolicyUpdateTime(new Date());
		rangerService.setType("1");
		rangerService.setUpdatedBy("Admin");
		rangerService.setUpdateTime(new Date());

		return rangerService;
	}

	RangerPolicy rangerPolicy() {
		List<RangerPolicyItemAccess> accesses = new ArrayList<RangerPolicyItemAccess>();
		List<String> users = new ArrayList<String>();
		List<String> groups = new ArrayList<String>();
		List<RangerPolicyItemCondition> conditions = new ArrayList<RangerPolicyItemCondition>();
		List<RangerPolicyItem> policyItems = new ArrayList<RangerPolicyItem>();
		RangerPolicyItem rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.setAccesses(accesses);
		rangerPolicyItem.setConditions(conditions);
		rangerPolicyItem.setGroups(groups);
		rangerPolicyItem.setUsers(users);
		rangerPolicyItem.setDelegateAdmin(false);

		policyItems.add(rangerPolicyItem);

		Map<String, RangerPolicyResource> policyResource = new HashMap<String, RangerPolicyResource>();
		RangerPolicyResource rangerPolicyResource = new RangerPolicyResource();
		rangerPolicyResource.setIsExcludes(true);
		rangerPolicyResource.setIsRecursive(true);
		rangerPolicyResource.setValue("1");
		rangerPolicyResource.setValues(users);
		policyResource.put("resource", rangerPolicyResource);
		RangerPolicy policy = new RangerPolicy();
		policy.setId(Id);
		policy.setCreateTime(new Date());
		policy.setDescription("policy");
		policy.setGuid("policyguid");
		policy.setIsEnabled(true);
		policy.setName("HDFS_1-1-20150316062453");
		policy.setUpdatedBy("Admin");
		policy.setUpdateTime(new Date());
		policy.setService("HDFS_1-1-20150316062453");
		policy.setIsAuditEnabled(true);
		policy.setPolicyItems(policyItems);
		policy.setResources(policyResource);

		return policy;
	}

	public XXServiceDef serviceDef() {
		XXServiceDef xServiceDef = new XXServiceDef();
		xServiceDef.setAddedByUserId(Id);
		xServiceDef.setCreateTime(new Date());
		xServiceDef.setDescription("HDFS Repository");
		xServiceDef.setGuid("1427365526516_835_0");
		xServiceDef.setId(Id);
		xServiceDef.setUpdateTime(new Date());
		xServiceDef.setUpdatedByUserId(Id);
		xServiceDef.setImplclassname("RangerServiceHdfs");
		xServiceDef.setLabel("HDFS Repository");
		xServiceDef.setRbkeylabel(null);
		xServiceDef.setRbkeydescription(null);
		xServiceDef.setIsEnabled(true);

		return xServiceDef;
	}

	private void stubStoredServiceForUpdate(RangerService existingService, XXServiceDef xServiceDef) throws Exception {
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);

		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(svcStore.getService(existingService.getId())).thenReturn(existingService);
		Mockito.when(xServiceDefDao.findByName(existingService.getType())).thenReturn(xServiceDef);
	}

	public XXService xService() {
		XXService xService = new XXService();
		xService.setAddedByUserId(Id);
		xService.setCreateTime(new Date());
		xService.setDescription("Hdfs service");
		xService.setGuid("serviceguid");
		xService.setId(Id);
		xService.setIsEnabled(true);
		xService.setName("Hdfs");
		xService.setPolicyUpdateTime(new Date());
		xService.setPolicyVersion(1L);
		xService.setType(1L);
		xService.setUpdatedByUserId(Id);
		xService.setUpdateTime(new Date());

		return xService;
	}

	public ServicePolicies servicePolicies() {
		ServicePolicies sp = new ServicePolicies();
		sp.setAuditMode("auditMode");
		RangerPolicy rangerPolicy = rangerPolicy();
		List<RangerPolicy> rpolList = new ArrayList<RangerPolicy>();
		rpolList.add(rangerPolicy);
		sp.setPolicies(rpolList);
		sp.setPolicyVersion(1l);
		sp.setServiceName("serviceName");
		sp.setServiceId(1l);
		return sp;
	}
	private List<Long> createLongList(){
		List<Long> list = new ArrayList<Long>();
		list.add(1L);
		list.add(2L);
		list.add(3L);
		return list;
	}
	private ArrayList<String> createUserList() {
		ArrayList<String> userList = new ArrayList<String>();
		userList.add("test-user-1");
		return userList;
	}
	private ArrayList<String> createGroupList() {
		ArrayList<String> groupList = new ArrayList<String>();
		groupList.add("test-group-1");
		return groupList;
	}
	private ArrayList<String> createRoleList() {
		ArrayList<String> roleList = new ArrayList<String>();
		roleList.add("test-role-1");
		return roleList;
	}
	private ArrayList<String> createGrantorGroupList() {
		ArrayList<String> grantorGroupList = new ArrayList<String>();
		grantorGroupList.add("test-grantor-group-1");
		return grantorGroupList;
	}

	private HashMap<String,String> createResourceMap() {
		HashMap<String,String> resourceMap = new HashMap<String,String>();
		resourceMap.put("test-resource-1", "test-resource-value-1");
		return resourceMap;
	}

	private ArrayList<String> createAccessTypeList() {
		ArrayList<String> accessTypeList = new ArrayList<String>();
		accessTypeList.add("test-access-type-1");
		return accessTypeList;
	}
	private GrantRevokeRequest createValidGrantRevokeRequest() {
		GrantRevokeRequest grantRevokeRequest = new GrantRevokeRequest();
		grantRevokeRequest.setUsers(new HashSet<>(createUserList()));
		grantRevokeRequest.setGroups(new HashSet<>(createGroupList()));
		grantRevokeRequest.setRoles(new HashSet<>(createRoleList()));
		grantRevokeRequest.setGrantor(grantor);
		grantRevokeRequest.setGrantorGroups(new HashSet<>(createGrantorGroupList()));
		grantRevokeRequest.setOwnerUser(owner_user);
		grantRevokeRequest.setResource(createResourceMap());
		grantRevokeRequest.setAccessTypes(new HashSet<>(createAccessTypeList()));
		grantRevokeRequest.setZoneName(zone_name);
		grantRevokeRequest.setIsRecursive(true);
		return grantRevokeRequest;
	}

	private XXPolicy getXXPolicy() {
		XXPolicy xxPolicy = new XXPolicy();
		xxPolicy.setId(Id);
		xxPolicy.setName("HDFS_1-1-20150316062453");
		xxPolicy.setAddedByUserId(Id);
		xxPolicy.setDescription("policy");
		xxPolicy.setGuid("policyguid");
		xxPolicy.setCreateTime(new Date());
		xxPolicy.setIsAuditEnabled(true);
		xxPolicy.setIsEnabled(true);
		xxPolicy.setService(1L);
		xxPolicy.setUpdatedByUserId(Id);
		xxPolicy.setUpdateTime(new Date());
		return xxPolicy;
	}

	@Test
	public void test1createServiceDef() throws Exception {
		RangerServiceDef rangerServiceDef = rangerServiceDef();

		Mockito.when(validatorFactory.getServiceDefValidator(svcStore))
				.thenReturn(serviceDefValidator);

		Mockito.when(
				svcStore.createServiceDef((RangerServiceDef) Mockito
						.any())).thenReturn(rangerServiceDef);

		RangerServiceDef dbRangerServiceDef = serviceREST
				.createServiceDef(rangerServiceDef);
		Assert.assertNotNull(dbRangerServiceDef);
		Assert.assertEquals(dbRangerServiceDef, rangerServiceDef);
		Assert.assertEquals(dbRangerServiceDef.getId(),
				rangerServiceDef.getId());
		Assert.assertEquals(dbRangerServiceDef.getName(),
				rangerServiceDef.getName());
		Assert.assertEquals(dbRangerServiceDef.getImplClass(),
				rangerServiceDef.getImplClass());
		Assert.assertEquals(dbRangerServiceDef.getLabel(),
				rangerServiceDef.getLabel());
		Assert.assertEquals(dbRangerServiceDef.getDescription(),
				rangerServiceDef.getDescription());
		Assert.assertEquals(dbRangerServiceDef.getRbKeyDescription(),
				rangerServiceDef.getRbKeyDescription());
		Assert.assertEquals(dbRangerServiceDef.getUpdatedBy(),
				rangerServiceDef.getUpdatedBy());
		Assert.assertEquals(dbRangerServiceDef.getUpdateTime(),
				rangerServiceDef.getUpdateTime());
		Assert.assertEquals(dbRangerServiceDef.getVersion(),
				rangerServiceDef.getVersion());
		Assert.assertEquals(dbRangerServiceDef.getConfigs(),
				rangerServiceDef.getConfigs());

		Mockito.verify(validatorFactory).getServiceDefValidator(svcStore);
		Mockito.verify(svcStore).createServiceDef(rangerServiceDef);
	}

	@Test
	public void test2updateServiceDef() throws Exception {
		RangerServiceDef rangerServiceDef = rangerServiceDef();

		Mockito.when(validatorFactory.getServiceDefValidator(svcStore))
				.thenReturn(serviceDefValidator);

		Mockito.when(
				svcStore.updateServiceDef((RangerServiceDef) Mockito
						.any())).thenReturn(rangerServiceDef);

		RangerServiceDef dbRangerServiceDef = serviceREST
				.updateServiceDef(rangerServiceDef, rangerServiceDef.getId());
		Assert.assertNotNull(dbRangerServiceDef);
		Assert.assertEquals(dbRangerServiceDef, rangerServiceDef);
		Assert.assertEquals(dbRangerServiceDef.getId(),
				rangerServiceDef.getId());
		Assert.assertEquals(dbRangerServiceDef.getName(),
				rangerServiceDef.getName());
		Assert.assertEquals(dbRangerServiceDef.getImplClass(),
				rangerServiceDef.getImplClass());
		Assert.assertEquals(dbRangerServiceDef.getLabel(),
				rangerServiceDef.getLabel());
		Assert.assertEquals(dbRangerServiceDef.getDescription(),
				rangerServiceDef.getDescription());
		Assert.assertEquals(dbRangerServiceDef.getRbKeyDescription(),
				rangerServiceDef.getRbKeyDescription());
		Assert.assertEquals(dbRangerServiceDef.getUpdatedBy(),
				rangerServiceDef.getUpdatedBy());
		Assert.assertEquals(dbRangerServiceDef.getUpdateTime(),
				rangerServiceDef.getUpdateTime());
		Assert.assertEquals(dbRangerServiceDef.getVersion(),
				rangerServiceDef.getVersion());
		Assert.assertEquals(dbRangerServiceDef.getConfigs(),
				rangerServiceDef.getConfigs());

		Mockito.verify(validatorFactory).getServiceDefValidator(svcStore);
		Mockito.verify(svcStore).updateServiceDef(rangerServiceDef);
	}

	@Test
	public void test3deleteServiceDef() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		RangerServiceDef rangerServiceDef = rangerServiceDef();
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		Mockito.when(validatorFactory.getServiceDefValidator(svcStore))
				.thenReturn(serviceDefValidator);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(Id)).thenReturn(xServiceDef);

		serviceREST.deleteServiceDef(rangerServiceDef.getId(), request);
		Mockito.verify(validatorFactory).getServiceDefValidator(svcStore);
		Mockito.verify(daoManager).getXXServiceDef();
	}

	@Test
	public void test4getServiceDefById() throws Exception {
		RangerServiceDef rangerServiceDef = rangerServiceDef();
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);

		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(Id)).thenReturn(xServiceDef);
		Mockito.when(!bizUtil.hasAccess(xServiceDef, null)).thenReturn(true);
		Mockito.when(svcStore.getServiceDef(rangerServiceDef.getId()))
				.thenReturn(rangerServiceDef);
		RangerServiceDef dbRangerServiceDef = serviceREST
				.getServiceDef(rangerServiceDef.getId());
		Assert.assertNotNull(dbRangerServiceDef);
		Assert.assertEquals(dbRangerServiceDef.getId(),
				rangerServiceDef.getId());
		Mockito.verify(svcStore).getServiceDef(rangerServiceDef.getId());
		Mockito.verify(daoManager).getXXServiceDef();
		Mockito.verify(bizUtil).hasAccess(xServiceDef, null);
	}

	@Test
	public void test5getServiceDefByName() throws Exception {
		RangerServiceDef rangerServiceDef = rangerServiceDef();
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);

		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.findByName(xServiceDef.getName()))
				.thenReturn(xServiceDef);
		Mockito.when(!bizUtil.hasAccess(xServiceDef, null)).thenReturn(true);
		Mockito.when(svcStore.getServiceDefByName(rangerServiceDef.getName()))
				.thenReturn(rangerServiceDef);
		RangerServiceDef dbRangerServiceDef = serviceREST
				.getServiceDefByName(rangerServiceDef.getName());
		Assert.assertNotNull(dbRangerServiceDef);
		Assert.assertEquals(dbRangerServiceDef.getName(),
				rangerServiceDef.getName());
		Mockito.verify(svcStore)
				.getServiceDefByName(rangerServiceDef.getName());
		Mockito.verify(daoManager).getXXServiceDef();
	}

	@Test
	public void test6createService() throws Exception {

		RangerService rangerService = rangerService();
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		Mockito.when(validatorFactory.getServiceValidator(svcStore))
				.thenReturn(serviceValidator);

		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.findByName(rangerService.getType()))
				.thenReturn(xServiceDef);

		Mockito.when(
				svcStore.createService((RangerService) Mockito.any()))
				.thenReturn(rangerService);

		RangerService dbRangerService = serviceREST
				.createService(rangerService);
		Assert.assertNotNull(dbRangerService);
		Assert.assertEquals(rangerService, dbRangerService);
		Assert.assertEquals(rangerService.getId(), dbRangerService.getId());
		Assert.assertEquals(rangerService.getConfigs(),
				dbRangerService.getConfigs());
		Assert.assertEquals(rangerService.getDescription(),
				dbRangerService.getDescription());
		Assert.assertEquals(rangerService.getGuid(), dbRangerService.getGuid());
		Assert.assertEquals(rangerService.getName(), dbRangerService.getName());
		Assert.assertEquals(rangerService.getPolicyVersion(),
				dbRangerService.getPolicyVersion());
		Assert.assertEquals(rangerService.getType(), dbRangerService.getType());
		Assert.assertEquals(rangerService.getVersion(),
				dbRangerService.getVersion());
		Assert.assertEquals(rangerService.getCreateTime(),
				dbRangerService.getCreateTime());
		Assert.assertEquals(rangerService.getUpdateTime(),
				dbRangerService.getUpdateTime());
		Assert.assertEquals(rangerService.getUpdatedBy(),
				dbRangerService.getUpdatedBy());

		Mockito.verify(validatorFactory).getServiceValidator(svcStore);
		Mockito.verify(svcStore).createService(rangerService);
	}

	@Test
	public void test7getServiceDefs() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		SearchFilter filter = new SearchFilter();
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		Mockito.when(
				searchUtil.getSearchFilter(request,
						serviceDefService.sortFields)).thenReturn(filter);

		List<RangerServiceDef> serviceDefsList = new ArrayList<RangerServiceDef>();
		RangerServiceDef serviceDef = rangerServiceDef();
		serviceDefsList.add(serviceDef);
		PList<RangerServiceDef> serviceDefList = new PList<RangerServiceDef>();
		serviceDefList.setPageSize(0);
		serviceDefList.setResultSize(1);
		serviceDefList.setSortBy("asc");
		serviceDefList.setSortType("1");
		serviceDefList.setStartIndex(0);
		serviceDefList.setTotalCount(10);
		serviceDefList.setList(serviceDefsList);
		Mockito.when(bizUtil.hasModuleAccess(RangerConstants.MODULE_RESOURCE_BASED_POLICIES)).thenReturn(true);
		Mockito.when(svcStore.getPaginatedServiceDefs(filter)).thenReturn(
				serviceDefList);
		RangerServiceDefList dbRangerServiceDef = serviceREST
				.getServiceDefs(request);
		Assert.assertNotNull(dbRangerServiceDef);
		Mockito.verify(searchUtil).getSearchFilter(request,
				serviceDefService.sortFields);
		Mockito.verify(svcStore).getPaginatedServiceDefs(filter);
	}

	@Test
	public void test8updateServiceDef() throws Exception {

		RangerService rangerService = rangerService();
		XXServiceDef xServiceDef = serviceDef();
        HttpServletRequest request = null;
		Map<String, Object> options = null;

		Mockito.when(validatorFactory.getServiceValidator(svcStore))
				.thenReturn(serviceValidator);

		stubStoredServiceForUpdate(rangerService, xServiceDef);

		Mockito.when(
				svcStore.updateService((RangerService) Mockito.any(), (Map<String, Object>) Mockito.any()))
				.thenReturn(rangerService);

		RangerService dbRangerService = serviceREST
				.updateService(rangerService, request);
		Assert.assertNotNull(dbRangerService);
		Assert.assertNotNull(dbRangerService);
		Assert.assertEquals(rangerService, dbRangerService);
		Assert.assertEquals(rangerService.getId(), dbRangerService.getId());
		Assert.assertEquals(rangerService.getConfigs(),
				dbRangerService.getConfigs());
		Assert.assertEquals(rangerService.getDescription(),
				dbRangerService.getDescription());
		Assert.assertEquals(rangerService.getGuid(), dbRangerService.getGuid());
		Assert.assertEquals(rangerService.getName(), dbRangerService.getName());
		Assert.assertEquals(rangerService.getPolicyVersion(),
				dbRangerService.getPolicyVersion());
		Assert.assertEquals(rangerService.getType(), dbRangerService.getType());
		Assert.assertEquals(rangerService.getVersion(),
				dbRangerService.getVersion());
		Assert.assertEquals(rangerService.getCreateTime(),
				dbRangerService.getCreateTime());
		Assert.assertEquals(rangerService.getUpdateTime(),
				dbRangerService.getUpdateTime());
		Assert.assertEquals(rangerService.getUpdatedBy(),
				dbRangerService.getUpdatedBy());
		Mockito.verify(validatorFactory).getServiceValidator(svcStore);
		Mockito.verify(daoManager).getXXServiceDef();
		Mockito.verify(svcStore).updateService(rangerService, options);
	}

	@Test
	public void test9deleteService() throws Exception {
		RangerService rangerService = rangerService();
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		Mockito.when(validatorFactory.getServiceValidator(svcStore))
				.thenReturn(serviceValidator);

		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.getById(Id)).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(
				xServiceDef);

		serviceREST.deleteService(rangerService.getId());

		Mockito.verify(validatorFactory).getServiceValidator(svcStore);
		Mockito.verify(daoManager).getXXService();
		Mockito.verify(daoManager).getXXServiceDef();
	}

	@Test
	public void test10getServiceById() throws Exception {
		RangerService rangerService = rangerService();
		Mockito.when(svcStore.getService(rangerService.getId())).thenReturn(
				rangerService);
		RangerService dbRangerService = serviceREST.getService(rangerService
				.getId());
		Assert.assertNotNull(dbRangerService);
		Assert.assertEquals(dbRangerService.getId(), dbRangerService.getId());
		Mockito.verify(svcStore).getService(dbRangerService.getId());
	}

	@Test
	public void test11getServiceByName() throws Exception {
		RangerService rangerService = rangerService();
		Mockito.when(svcStore.getServiceByName(rangerService.getName()))
				.thenReturn(rangerService);
		RangerService dbRangerService = serviceREST
				.getServiceByName(rangerService.getName());
		Assert.assertNotNull(dbRangerService);
		Assert.assertEquals(dbRangerService.getName(),
				dbRangerService.getName());
		Mockito.verify(svcStore).getServiceByName(dbRangerService.getName());
	}

	@Test
	public void test12deleteServiceDef() {
		RangerServiceDef rangerServiceDef = rangerServiceDef();
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		Mockito.when(validatorFactory.getServiceDefValidator(svcStore))
				.thenReturn(serviceDefValidator);

		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(Id)).thenReturn(xServiceDef);
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		serviceREST.deleteServiceDef(rangerServiceDef.getId(), request);
		Mockito.verify(validatorFactory).getServiceDefValidator(svcStore);
		Mockito.verify(daoManager).getXXServiceDef();
	}

	@Test
	public void test13lookupResource() throws Exception {
		String serviceName = "HDFS_1";
		ResourceLookupContext context = new ResourceLookupContext();
		context.setResourceName(serviceName);
		context.setUserInput("HDFS");
		XXService xService = xService();
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(serviceName)).thenReturn(xService);
		Mockito.when(bizUtil.hasAccess(xService, null)).thenReturn(true);
		List<String> list = serviceREST.lookupResource(serviceName, context);
		Assert.assertNotNull(list);
	}

	@Test
	public void test13bLookupResourceNotFound() throws Exception {
		String serviceName = "missing_service";
		ResourceLookupContext context = new ResourceLookupContext();
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);

		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(serviceName)).thenReturn(null);
		Mockito.when(restErrorUtil.createRESTException(Mockito.eq(HttpServletResponse.SC_NOT_FOUND), Mockito.eq("Not found"), Mockito.eq(true)))
				.thenReturn(new WebApplicationException(HttpServletResponse.SC_NOT_FOUND));

		WebApplicationException exception = Assert.assertThrows(WebApplicationException.class,
				() -> serviceREST.lookupResource(serviceName, context));

		Assert.assertEquals(HttpServletResponse.SC_NOT_FOUND, exception.getResponse().getStatus());
		Mockito.verify(restErrorUtil).createRESTException(HttpServletResponse.SC_NOT_FOUND, "Not found", true);
		Mockito.verify(serviceMgr, Mockito.never()).lookupResource(Mockito.anyString(), Mockito.any(), Mockito.any());
	}

	@Test
	public void test13cLookupResourceForbiddenWhenNoAccess() throws Exception {
		String serviceName = "HDFS_1";
		ResourceLookupContext context = new ResourceLookupContext();
		XXService xService = xService();
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		String deniedMsg = "Operation denied. User is not permitted to lookup resources for service " + serviceName;

		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(serviceName)).thenReturn(xService);
		Mockito.when(bizUtil.hasAccess(xService, null)).thenReturn(false);
		Mockito.when(restErrorUtil.createRESTException(Mockito.eq(HttpServletResponse.SC_FORBIDDEN), Mockito.eq(deniedMsg), Mockito.eq(true)))
				.thenReturn(new WebApplicationException(HttpServletResponse.SC_FORBIDDEN));

		WebApplicationException exception = Assert.assertThrows(WebApplicationException.class,
				() -> serviceREST.lookupResource(serviceName, context));

		Assert.assertEquals(HttpServletResponse.SC_FORBIDDEN, exception.getResponse().getStatus());
		Mockito.verify(restErrorUtil).createRESTException(HttpServletResponse.SC_FORBIDDEN, deniedMsg, true);
		Mockito.verify(serviceMgr, Mockito.never()).lookupResource(Mockito.anyString(), Mockito.any(), Mockito.any());
	}

	@Test
	public void test14grantAccess() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		String serviceName = "HDFS_1";
		GrantRevokeRequest grantRequestObj = new GrantRevokeRequest();
		grantRequestObj.setAccessTypes(null);
		grantRequestObj.setDelegateAdmin(true);
		grantRequestObj.setEnableAudit(true);
		grantRequestObj.setGrantor("read");
		grantRequestObj.setIsRecursive(true);

		Mockito.when(
				serviceUtil.isValidateHttpsAuthentication(serviceName, request))
				.thenReturn(false);
		RESTResponse restResponse = serviceREST.grantAccess(serviceName,
				grantRequestObj, request);
		Assert.assertNotNull(restResponse);
		Mockito.verify(serviceUtil).isValidateHttpsAuthentication(serviceName,
				request);
	}

	@Test
	public void test14_1_grantAccessWithMultiColumns() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);

		String serviceName = "HIVE";
		Set<String> userList = new HashSet<String>();
		userList.add("user1");
		userList.add("user2");
		userList.add("user3");

		Map<String, String> grantResource = new HashMap<>();
		grantResource.put("database", "demo");
		grantResource.put("table", "testtbl");
		grantResource.put("column", "column1,column2,colum3");
		GrantRevokeRequest grantRequestObj = new GrantRevokeRequest();

		grantRequestObj.setResource(grantResource);
		grantRequestObj.setUsers(userList);
		grantRequestObj.setAccessTypes(new HashSet<>(Arrays.asList("select")));
		grantRequestObj.setDelegateAdmin(true);
		grantRequestObj.setEnableAudit(true);
		grantRequestObj.setGrantor("systest");
		grantRequestObj.setIsRecursive(true);

		RangerAccessResource resource = new RangerAccessResourceImpl(serviceREST.getAccessResourceObjectMap(grantRequestObj.getResource()), "systest");

		RangerPolicy createPolicy = new RangerPolicy();
		createPolicy.setService(serviceName);
		createPolicy.setName("grant-" + System.currentTimeMillis());
		createPolicy.setDescription("created by grant");
		createPolicy.setIsAuditEnabled(grantRequestObj.getEnableAudit());

		Map<String, RangerPolicyResource> policyResources = new HashMap<>();
		Set<String> resourceNames = resource.getKeys();

		if (!CollectionUtils.isEmpty(resourceNames)) {
			for (String resourceName : resourceNames) {
				policyResources.put(resourceName, serviceREST.getPolicyResource(resource.getValue(resourceName), grantRequestObj));
			}
		}
		createPolicy.setResources(policyResources);

		RangerPolicyItem policyItem = new RangerPolicyItem();
		policyItem.setDelegateAdmin(grantRequestObj.getDelegateAdmin());
		policyItem.addUsers(grantRequestObj.getUsers());
		for (String accessType : grantRequestObj.getAccessTypes()) {
			policyItem.addAccess(new RangerPolicyItemAccess(accessType, Boolean.TRUE));
		}
		createPolicy.addPolicyItem(policyItem);
		createPolicy.setZoneName(null);

		List<String> grantColumns = (List<String>) resource.getValue("column");
		Map<String, RangerPolicyResource> policyResourceMap = createPolicy.getResources();
		List<String> createdPolicyColumns = policyResourceMap.get("column").getValues();

		Assert.assertTrue(createdPolicyColumns.containsAll(grantColumns));

		Mockito.when(
						serviceUtil.isValidateHttpsAuthentication(serviceName, request))
				.thenReturn(false);
		RESTResponse restResponse = serviceREST.grantAccess(serviceName,
				grantRequestObj, request);
		Assert.assertNotNull(restResponse);
		Mockito.verify(serviceUtil).isValidateHttpsAuthentication(serviceName,
				request);
	}

	@Test
	public void test15revokeAccess() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		String serviceName = "HDFS_1";
		Set<String> userList = new HashSet<String>();
		userList.add("user1");
		userList.add("user2");
		userList.add("user3");
		Set<String> groupList = new HashSet<String>();
		groupList.add("group1");
		groupList.add("group2");
		groupList.add("group3");
		GrantRevokeRequest revokeRequest = new GrantRevokeRequest();
		revokeRequest.setDelegateAdmin(true);
		revokeRequest.setEnableAudit(true);
		revokeRequest.setGrantor("read");
		revokeRequest.setGroups(groupList);
		revokeRequest.setUsers(userList);

		RESTResponse restResponse = serviceREST.revokeAccess(serviceName,
				revokeRequest, request);
		Assert.assertNotNull(restResponse);
	}

	@Test
	public void test16createPolicyFalse() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		RangerServiceDef rangerServiceDef = rangerServiceDef();

		List<RangerPolicy> policies = new ArrayList<RangerPolicy>();
		RangerPolicy rangPolicy = new RangerPolicy();
		policies.add(rangPolicy);

		String userName = "admin";
		Set<String> userGroupsList = new HashSet<String>();
		userGroupsList.add("group1");
		userGroupsList.add("group2");

		ServicePolicies servicePolicies = new ServicePolicies();
		servicePolicies.setServiceId(Id);
		servicePolicies.setServiceName("Hdfs_1");
		servicePolicies.setPolicyVersion(1L);
		servicePolicies.setPolicyUpdateTime(new Date());
		servicePolicies.setServiceDef(rangerServiceDef);
		servicePolicies.setPolicies(policies);

		List<RangerAccessTypeDef> rangerAccessTypeDefList = new ArrayList<RangerAccessTypeDef>();
		RangerAccessTypeDef rangerAccessTypeDefObj = new RangerAccessTypeDef();
		rangerAccessTypeDefObj.setLabel("Read");
		rangerAccessTypeDefObj.setName("read");
		rangerAccessTypeDefObj.setRbKeyLabel(null);
		rangerAccessTypeDefList.add(rangerAccessTypeDefObj);
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);

		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(
				policyValidator);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(Mockito.anyString())).thenReturn(
				xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(
				xServiceDef);
		Mockito.when(svcStore.createPolicy((RangerPolicy) Mockito.any()))
				.thenReturn(rangPolicy);

		RangerPolicy dbRangerPolicy = serviceREST.createPolicy(rangerPolicy,null);
		Assert.assertNotNull(dbRangerPolicy);
		Mockito.verify(bizUtil, Mockito.times(2)).isAdmin();
		Mockito.verify(validatorFactory).getPolicyValidator(svcStore);

		Mockito.verify(daoManager).getXXService();
		Mockito.verify(daoManager).getXXServiceDef();
	}

	@Test
	public void test17updatePolicyFalse() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		String userName = "admin";

		Set<String> userGroupsList = new HashSet<String>();
		userGroupsList.add("group1");
		userGroupsList.add("group2");

		List<RangerAccessTypeDef> rangerAccessTypeDefList = new ArrayList<RangerAccessTypeDef>();
		RangerAccessTypeDef rangerAccessTypeDefObj = new RangerAccessTypeDef();
		rangerAccessTypeDefObj.setLabel("Read");
		rangerAccessTypeDefObj.setName("read");
		rangerAccessTypeDefObj.setRbKeyLabel(null);
		rangerAccessTypeDefList.add(rangerAccessTypeDefObj);
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);

		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(
				policyValidator);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(Mockito.anyString())).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		RangerPolicy dbRangerPolicy = serviceREST.updatePolicy(rangerPolicy, Id);
		Assert.assertNull(dbRangerPolicy);
		Mockito.verify(validatorFactory).getPolicyValidator(svcStore);
	}

	@Test
	public void test18deletePolicyFalse() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();

		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(
				policyValidator);
		String userName = "admin";

		Set<String> userGroupsList = new HashSet<String>();
		userGroupsList.add("group1");
		userGroupsList.add("group2");

		List<RangerAccessTypeDef> rangerAccessTypeDefList = new ArrayList<RangerAccessTypeDef>();
		RangerAccessTypeDef rangerAccessTypeDefObj = new RangerAccessTypeDef();
		rangerAccessTypeDefObj.setLabel("Read");
		rangerAccessTypeDefObj.setName("read");
		rangerAccessTypeDefObj.setRbKeyLabel(null);
		rangerAccessTypeDefList.add(rangerAccessTypeDefObj);
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(
				policyValidator);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);
		Mockito.when(svcStore.getPolicy(Id)).thenReturn(rangerPolicy);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(Mockito.anyString())).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		serviceREST.deletePolicy(rangerPolicy.getId());
		Mockito.verify(validatorFactory).getPolicyValidator(svcStore);
	}

	@Test
	public void testDeletePolicy_delegatedAdminWithoutModifyAccessIsForbidden() throws Exception {
		// DELETE /service/plugins/policies/{id} by a non-admin delegated-admin whose grants do not
		// cover the policy's access-types. deletePolicy() must route the stored policy through the modify check and
		// must not delete when that check fails.
		RangerPolicy rangerPolicy = rangerPolicy();
		ServiceREST  spy          = Mockito.spy(serviceREST);

		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(policyValidator);
		Mockito.when(svcStore.getPolicy(Id)).thenReturn(rangerPolicy);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn("alice");
		Mockito.when(bizUtil.isAdmin()).thenReturn(false);
		Mockito.when(bizUtil.isKeyAdmin()).thenReturn(false);
		Mockito.when(svcStore.isServiceAdminUser(Mockito.anyString(), Mockito.anyString())).thenReturn(false);
		Mockito.when(userMgr.getGroupsForUser(Mockito.anyString())).thenReturn(new HashSet<String>());

		RangerPolicyAdmin policyAdmin = Mockito.mock(RangerPolicyAdmin.class);
		Mockito.doReturn(policyAdmin).when(spy).getPolicyAdminForDelegatedAdmin(Mockito.anyString());
		Mockito.when(policyAdmin.getRolesFromUserAndGroups(Mockito.anyString(), Mockito.anySet())).thenReturn(new HashSet<String>());
		Mockito.when(policyAdmin.isDelegatedAdminAccessAllowedForModify(Mockito.same(rangerPolicy), Mockito.eq("alice"), Mockito.anySet(), Mockito.anySet(), Mockito.anyMap())).thenReturn(false);
		Mockito.when(restErrorUtil.createRESTException(Mockito.eq(HttpServletResponse.SC_FORBIDDEN), Mockito.anyString(), Mockito.eq(true)))
				.thenReturn(new WebApplicationException(HttpServletResponse.SC_FORBIDDEN));

		try {
			spy.deletePolicy(Id);
			Assert.fail("deletePolicy() must throw when the modify check fails");
		} catch (WebApplicationException expected) {
			// expected
		}

		Mockito.verify(policyAdmin).isDelegatedAdminAccessAllowedForModify(Mockito.same(rangerPolicy), Mockito.eq("alice"), Mockito.anySet(), Mockito.anySet(), Mockito.anyMap());
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class));
	}

	@Test
	public void test19getPolicyFalse() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		Mockito.when(svcStore.getPolicy(rangerPolicy.getId())).thenReturn(
				rangerPolicy);
		String userName = "admin";

		Set<String> userGroupsList = new HashSet<String>();
		userGroupsList.add("group1");
		userGroupsList.add("group2");

		List<RangerAccessTypeDef> rangerAccessTypeDefList = new ArrayList<RangerAccessTypeDef>();
		RangerAccessTypeDef rangerAccessTypeDefObj = new RangerAccessTypeDef();
		rangerAccessTypeDefObj.setLabel("Read");
		rangerAccessTypeDefObj.setName("read");
		rangerAccessTypeDefObj.setRbKeyLabel(null);
		rangerAccessTypeDefList.add(rangerAccessTypeDefObj);
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(Mockito.anyString())).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		RangerPolicy dbRangerPolicy = serviceREST.getPolicy(rangerPolicy
				.getId());
		Assert.assertNotNull(dbRangerPolicy);
		Assert.assertEquals(dbRangerPolicy.getId(), rangerPolicy.getId());
		Mockito.verify(svcStore).getPolicy(rangerPolicy.getId());
	}

	@Test
	public void test20getPolicies() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		SearchFilter filter = new SearchFilter();
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		Mockito.when(
				searchUtil.getSearchFilter(request, policyService.sortFields))
				.thenReturn(filter);
		RangerPolicyList dbRangerPolicy = serviceREST.getPolicies(request);
		Assert.assertNotNull(dbRangerPolicy);
		Assert.assertEquals(dbRangerPolicy.getListSize(), 0);
		Mockito.verify(searchUtil).getSearchFilter(request,
				policyService.sortFields);
	}
	
	@Test
	public void test21countPolicies() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);

		SearchFilter filter = new SearchFilter();
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		Mockito.when(
				searchUtil.getSearchFilter(request, policyService.sortFields))
				.thenReturn(filter);

		Long data = serviceREST.countPolicies(request);
		Assert.assertNotNull(data);
		Mockito.verify(searchUtil).getSearchFilter(request,
				policyService.sortFields);
	}

	@Test
	public void test22getServicePoliciesById() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		RangerPolicy rangerPolicy = rangerPolicy();

		SearchFilter filter = new SearchFilter();
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		Mockito.when(
				searchUtil.getSearchFilter(request, policyService.sortFields))
				.thenReturn(filter);

		RangerPolicyList dbRangerPolicy = serviceREST.getServicePolicies(
				rangerPolicy.getId(), request);
		Assert.assertNotNull(dbRangerPolicy);
		Mockito.verify(searchUtil).getSearchFilter(request,
				policyService.sortFields);
		Mockito.verify(svcStore).getServicePolicies(Id, filter);
	}

	@Test
	public void test23getServicePoliciesByName() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		RangerPolicy rangerPolicy = rangerPolicy();

		List<RangerPolicy> ret  = Mockito.mock(List.class);
		SearchFilter filter = new SearchFilter();
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		Mockito.when(
				searchUtil.getSearchFilter(request, policyService.sortFields))
				.thenReturn(filter);

		Mockito.when(
				svcStore.getServicePolicies(rangerPolicy.getName(),
						filter)).thenReturn(ret);

		RangerPolicyList dbRangerPolicy = serviceREST.getServicePoliciesByName(
				rangerPolicy.getName(), request);
		Assert.assertNotNull(dbRangerPolicy);
	}

	@Test
	public void test24getServicePoliciesIfUpdated() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		String serviceName = "HDFS_1";
		Long lastKnownVersion = 1L;
		String pluginId = "1";

		ServicePolicies dbServicePolicies = serviceREST
				.getServicePoliciesIfUpdated(serviceName, lastKnownVersion, 0L,
						pluginId, "", "", false, capabilityVector, request);
		Assert.assertNull(dbServicePolicies);
	}


	@Test
	public void test25getPolicies() throws Exception {
		List<RangerPolicy> ret = new ArrayList<RangerPolicy>();
		SearchFilter filter = new SearchFilter();
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		Mockito.when(svcStore.getPolicies(filter)).thenReturn(ret);

		List<RangerPolicy> dbRangerPolicyList = serviceREST.getPolicies(filter);
		Assert.assertNotNull(dbRangerPolicyList);
		Mockito.verify(svcStore).getPolicies(filter);

	}

	@Test
	public void test26getServices() throws Exception {
		List<RangerService> ret = new ArrayList<RangerService>();
		SearchFilter filter = new SearchFilter();
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		Mockito.when(svcStore.getServices(filter)).thenReturn(ret);

		List<RangerService> dbRangerService = serviceREST.getServices(filter);
		Assert.assertNotNull(dbRangerService);
		Mockito.verify(svcStore).getServices(filter);
	}
	
	@Test
	public void test27getPoliciesWithoutServiceAdmin() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		SearchFilter filter = new SearchFilter();
		List<RangerPolicy> policies = new ArrayList<RangerPolicy>();
		policies.add(rangerPolicy());
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		Mockito.when(searchUtil.getSearchFilter(request, policyService.sortFields)).thenReturn(filter);
		Mockito.when(svcStore.getPolicies(filter)).thenReturn(policies);
		RangerPolicyList dbRangerPolicy = serviceREST.getPolicies(request);
		Assert.assertNotNull(dbRangerPolicy);
		/*here we are not setting service admin role,hence we will not get any policy without the service admin roles*/
		Assert.assertEquals(dbRangerPolicy.getListSize(), 0);
		Mockito.verify(searchUtil).getSearchFilter(request,
				policyService.sortFields);
	}

	@Test
	public void test28getPoliciesWithServiceAdmin() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		SearchFilter filter = new SearchFilter();
		XXService xs = Mockito.mock(XXService.class);
		xs.setType(3L);
		ServiceREST spySVCRest = Mockito.spy(serviceREST);
		List<RangerPolicy> policies = new ArrayList<RangerPolicy>();
		ServicePolicies svcPolicies = new ServicePolicies();
		svcPolicies.setPolicies(policies);
		svcPolicies.setServiceName("HDFS_1-1-20150316062453");
		RangerPolicy rPol=rangerPolicy();
		policies.add(rPol);
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		Mockito.when(searchUtil.getSearchFilter(request, policyService.sortFields)).thenReturn(filter);
		Mockito.when(svcStore.getPolicies(filter)).thenReturn(policies);
		/*here we are setting serviceAdminRole, so we will get the required policy with serviceAdmi role*/
		Mockito.when(svcStore.isServiceAdminUser(rPol.getService(), null)).thenReturn(true);
		RangerPolicyList dbRangerPolicy = spySVCRest.getPolicies(request);
		Assert.assertNotNull(dbRangerPolicy);
		Assert.assertEquals(dbRangerPolicy.getListSize(), 1);
		Mockito.verify(searchUtil).getSearchFilter(request,
				policyService.sortFields);
		Mockito.verify(svcStore).getPolicies(filter);
		Mockito.verify(svcStore).isServiceAdminUser(rPol.getService(), null);
	}


	@Test
	public void test30getPolicyFromEventTime() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);

		String strdt = new Date().toString();
		String userName="Admin";
		Set<String> userGroupsList = new HashSet<String>();
		userGroupsList.add("group1");
		userGroupsList.add("group2");
		Mockito.when(request.getParameter("eventTime")).thenReturn(strdt);
		Mockito.when(request.getParameter("policyId")).thenReturn("1");
		Mockito.when(request.getParameter("versionNo")).thenReturn("1");
		RangerPolicy policy=new RangerPolicy();
		Map<String, RangerPolicyResource> resources=new HashMap<String, RangerPolicyResource>();
		policy.setService("services");
		policy.setResources(resources);
		Mockito.when(svcStore.getPolicyFromEventTime(strdt, 1l)).thenReturn(policy);
		Mockito.when(bizUtil.isAdmin()).thenReturn(false);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);

		Mockito.when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean()))
				.thenThrow(new WebApplicationException());
		thrown.expect(WebApplicationException.class);
	
		RangerPolicy dbRangerPolicy = serviceREST
				.getPolicyFromEventTime(request);
		Assert.assertNull(dbRangerPolicy);
		Mockito.verify(request).getParameter("eventTime");
		Mockito.verify(request).getParameter("policyId");
		Mockito.verify(request).getParameter("versionNo");
	}

	@Test
	public void test31getServices() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		SearchFilter filter = new SearchFilter();
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		RangerServiceList dbRangerService = serviceREST.getServices(request);
		Assert.assertNull(dbRangerService);
	}
	
	
	@Test
	public void test32getPolicyVersionList() throws Exception {
		VXString vXString = new VXString();
		vXString.setValue("1");
		Mockito.when(svcStore.getPolicyVersionList(Id)).thenReturn(vXString);

		VXString dbVXString = serviceREST.getPolicyVersionList(Id);
		Assert.assertNotNull(dbVXString);
		Mockito.verify(svcStore).getPolicyVersionList(Id);
	}

	@Test
	public void test33getPolicyForVersionNumber() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		Mockito.when(svcStore.getPolicyForVersionNumber(Id, 1)).thenReturn(rangerPolicy);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		RangerPolicy dbRangerPolicy = serviceREST.getPolicyForVersionNumber(Id, 1);
		Assert.assertNotNull(dbRangerPolicy);
		Mockito.verify(svcStore).getPolicyForVersionNumber(Id, 1);
	}

	@Test
	public void test34countServices() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		PList<RangerService> ret  = Mockito.mock(PList.class);
		SearchFilter filter = new SearchFilter();
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		Mockito.when(
				searchUtil.getSearchFilter(request, policyService.sortFields))
				.thenReturn(filter);

		Mockito.when(svcStore.getPaginatedServices(filter)).thenReturn(ret);
		Long data = serviceREST.countServices(request);
		Assert.assertNotNull(data);
		Mockito.verify(searchUtil).getSearchFilter(request,
				policyService.sortFields);
		Mockito.verify(svcStore).getPaginatedServices(filter);
	}

	@Test
	public void test35validateConfig() throws Exception {
		RangerService rangerService = rangerService();
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(serviceMgr.validateConfig(rangerService, svcStore))
				.thenReturn(vXResponse);
		VXResponse dbVXResponse = serviceREST.validateConfig(rangerService);
		Assert.assertNotNull(dbVXResponse);
		Mockito.verify(serviceMgr).validateConfig(rangerService, svcStore);
	}

	@Test
	public void test35ValidateConfig_NonAdminUser_ThrowsForbidden() throws Exception {
		RangerService rangerService = rangerService();
		Mockito.when(bizUtil.isAdmin()).thenReturn(false);
		Mockito.when(restErrorUtil.createRESTException(Mockito.eq(HttpServletResponse.SC_FORBIDDEN),
				Mockito.eq(ServiceREST.ERR_VALIDATE_CONFIG_ADMIN_ONLY),
				Mockito.eq(true))).thenReturn(new WebApplicationException(HttpServletResponse.SC_FORBIDDEN));
		Assert.assertThrows(WebApplicationException.class, () -> serviceREST.validateConfig(rangerService));
		Mockito.verify(bizUtil).isAdmin();
		Mockito.verify(restErrorUtil).createRESTException(HttpServletResponse.SC_FORBIDDEN, ServiceREST.ERR_VALIDATE_CONFIG_ADMIN_ONLY, true);
		Mockito.verify(serviceMgr, Mockito.never()).validateConfig(Mockito.any(), Mockito.any());
	}

	@Test
	public void test35eValidateConfig_KeyAdminUser_KmsService_Succeeds() throws Exception {
		RangerService rangerService = rangerService();
		rangerService.setType("cm_kms");
		Mockito.when(bizUtil.isAdmin()).thenReturn(false);
		Mockito.when(bizUtil.isKeyAdmin()).thenReturn(true);
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		xServiceDef.setImplclassname(EmbeddedServiceDefsUtil.KMS_IMPL_CLASS_NAME);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.findByName("cm_kms")).thenReturn(xServiceDef);
		Mockito.when(serviceMgr.validateConfig(rangerService, svcStore)).thenReturn(vXResponse);
		VXResponse result = serviceREST.validateConfig(rangerService);
		Assert.assertNotNull(result);
		Mockito.verify(bizUtil).isAdmin();
		Mockito.verify(bizUtil).isKeyAdmin();
		Mockito.verify(serviceMgr).validateConfig(rangerService, svcStore);
	}

	@Test
	public void test35fValidateConfig_KeyAdminUser_NonKmsService_ThrowsForbidden() throws Exception {
		RangerService rangerService = rangerService();
		rangerService.setType("hdfs");
		Mockito.when(bizUtil.isAdmin()).thenReturn(false);
		Mockito.when(bizUtil.isKeyAdmin()).thenReturn(true);
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		xServiceDef.setImplclassname("org.apache.ranger.services.hdfs.RangerServiceHdfs");
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.findByName("hdfs")).thenReturn(xServiceDef);
		Mockito.when(restErrorUtil.createRESTException(Mockito.eq(HttpServletResponse.SC_FORBIDDEN), Mockito.anyString(), Mockito.eq(true)))
				.thenReturn(new WebApplicationException(HttpServletResponse.SC_FORBIDDEN));
		Assert.assertThrows(WebApplicationException.class, () -> serviceREST.validateConfig(rangerService));
		Mockito.verify(bizUtil).isAdmin();
		Mockito.verify(bizUtil).isKeyAdmin();
		Mockito.verify(serviceMgr, Mockito.never()).validateConfig(Mockito.any(), Mockito.any());
	}

	@Test
	public void test40applyPolicy() {
		RangerPolicy existingPolicy = rangerPolicy();
		RangerPolicy appliedPolicy = rangerPolicy();

                List<RangerPolicyItem> policyItem = new ArrayList<RangerPolicyItem>();
                existingPolicy.setPolicyItems(policyItem );
		appliedPolicy.setPolicyItems(null);

		Map<String, RangerPolicyResource> policyResources = new HashMap<String, RangerPolicyResource>();
		RangerPolicyResource rangerPolicyResource = new RangerPolicyResource("/tmp");
		rangerPolicyResource.setIsExcludes(true);
		rangerPolicyResource.setIsRecursive(true);
		policyResources.put("path", rangerPolicyResource);

		existingPolicy.setResources(policyResources);
		appliedPolicy.setResources(policyResources);

		RangerPolicyItem rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("read", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("write", true));
		rangerPolicyItem.addGroup("group1");
		rangerPolicyItem.addGroup("group2");
		rangerPolicyItem.addUser("user1");
		rangerPolicyItem.addUser("user2");
		rangerPolicyItem.setDelegateAdmin(true);

		existingPolicy.addPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addGroup("group1");
		rangerPolicyItem.addGroup("public");
		rangerPolicyItem.addUser("user1");
		rangerPolicyItem.addUser("finance");
		rangerPolicyItem.setDelegateAdmin(false);

		appliedPolicy.addPolicyItem(rangerPolicyItem);

		String existingPolicyStr = existingPolicy.toString();
		System.out.println("existingPolicy=" + existingPolicyStr);

		ServiceRESTUtil.processApplyPolicy(existingPolicy, appliedPolicy);

		String resultPolicyStr = existingPolicy.toString();
		System.out.println("resultPolicy=" + resultPolicyStr);

		assert(true);
	}

	@Test
	public void test41applyPolicy() {
		RangerPolicy existingPolicy = rangerPolicy();
		RangerPolicy appliedPolicy = rangerPolicy();

                List<RangerPolicyItem> policyItem = new ArrayList<RangerPolicyItem>();
                existingPolicy.setPolicyItems(policyItem);
		appliedPolicy.setPolicyItems(null);

		Map<String, RangerPolicyResource> policyResources = new HashMap<String, RangerPolicyResource>();
		RangerPolicyResource rangerPolicyResource = new RangerPolicyResource("/tmp");
		rangerPolicyResource.setIsExcludes(true);
		rangerPolicyResource.setIsRecursive(true);
		policyResources.put("path", rangerPolicyResource);

		existingPolicy.setResources(policyResources);
		appliedPolicy.setResources(policyResources);

		RangerPolicyItem rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("read", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("write", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("lock", true));
		rangerPolicyItem.addGroup("group1");
		rangerPolicyItem.addGroup("group2");
		rangerPolicyItem.addUser("user1");
		rangerPolicyItem.addUser("user2");
		rangerPolicyItem.setDelegateAdmin(true);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("read", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("write", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("lock", true));
		rangerPolicyItem.addGroup("group3");
		rangerPolicyItem.addUser("user3");
		rangerPolicyItem.setDelegateAdmin(true);

		existingPolicy.addPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("lock", true));
		rangerPolicyItem.addGroup("group1");
		rangerPolicyItem.addGroup("group2");
		rangerPolicyItem.addUser("user1");
		rangerPolicyItem.addUser("user2");
		rangerPolicyItem.setDelegateAdmin(false);

		existingPolicy.addAllowException(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addGroup("group2");
		rangerPolicyItem.addUser("user2");
		rangerPolicyItem.setDelegateAdmin(false);

		existingPolicy.addDenyPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("index", true));
		rangerPolicyItem.addGroup("public");
		rangerPolicyItem.addUser("user");
		rangerPolicyItem.setDelegateAdmin(false);

		existingPolicy.addDenyPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("index", true));

		rangerPolicyItem.addGroup("group1");
		rangerPolicyItem.addUser("user1");
		rangerPolicyItem.setDelegateAdmin(false);

		appliedPolicy.addPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));

		rangerPolicyItem.addGroup("public");
		rangerPolicyItem.addUser("user1");
		rangerPolicyItem.setDelegateAdmin(false);

		appliedPolicy.addDenyPolicyItem(rangerPolicyItem);

		String existingPolicyStr = existingPolicy.toString();
		System.out.println("existingPolicy=" + existingPolicyStr);

		ServiceRESTUtil.processApplyPolicy(existingPolicy, appliedPolicy);

		String resultPolicyStr = existingPolicy.toString();
		System.out.println("resultPolicy=" + resultPolicyStr);

		assert(true);
	}

	@Test
	public void test42grant() {
		RangerPolicy existingPolicy = rangerPolicy();
                List<RangerPolicyItem> policyItem = new ArrayList<RangerPolicyItem>();
                existingPolicy.setPolicyItems(policyItem );

		Map<String, RangerPolicyResource> policyResources = new HashMap<String, RangerPolicyResource>();
		RangerPolicyResource rangerPolicyResource = new RangerPolicyResource("/tmp");
		rangerPolicyResource.setIsExcludes(true);
		rangerPolicyResource.setIsRecursive(true);
		policyResources.put("path", rangerPolicyResource);

		existingPolicy.setResources(policyResources);

		RangerPolicyItem rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("read", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("write", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("lock", true));
		rangerPolicyItem.addGroup("group1");
		rangerPolicyItem.addGroup("group2");
		rangerPolicyItem.addUser("user1");
		rangerPolicyItem.addUser("user2");
		rangerPolicyItem.setDelegateAdmin(true);

		existingPolicy.addPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("read", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("write", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("lock", true));
		rangerPolicyItem.addGroup("group3");
		rangerPolicyItem.addUser("user3");
		rangerPolicyItem.setDelegateAdmin(true);

		existingPolicy.addPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("lock", true));
		rangerPolicyItem.addGroup("group1");
		rangerPolicyItem.addGroup("group2");
		rangerPolicyItem.addUser("user1");
		rangerPolicyItem.addUser("user2");
		rangerPolicyItem.setDelegateAdmin(false);

		existingPolicy.addAllowException(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addGroup("group2");
		rangerPolicyItem.addUser("user2");
		rangerPolicyItem.setDelegateAdmin(false);

		existingPolicy.addDenyPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("index", true));
		rangerPolicyItem.addGroup("public");
		rangerPolicyItem.addUser("user");
		rangerPolicyItem.setDelegateAdmin(false);

		existingPolicy.addDenyPolicyItem(rangerPolicyItem);

		GrantRevokeRequest grantRequestObj = new GrantRevokeRequest();
		Map<String, String> resource = new HashMap<String, String>();
		resource.put("path", "/tmp");
		grantRequestObj.setResource(resource);

		grantRequestObj.getUsers().add("user1");
		grantRequestObj.getGroups().add("group1");

		grantRequestObj.getAccessTypes().add("delete");
		grantRequestObj.getAccessTypes().add("index");

		grantRequestObj.setDelegateAdmin(true);

		grantRequestObj.setEnableAudit(true);
		grantRequestObj.setIsRecursive(true);

		grantRequestObj.setGrantor("test42Grant");

		String existingPolicyStr = existingPolicy.toString();
		System.out.println("existingPolicy=" + existingPolicyStr);

		ServiceRESTUtil.processGrantRequest(existingPolicy, grantRequestObj);

		String resultPolicyStr = existingPolicy.toString();
		System.out.println("resultPolicy=" + resultPolicyStr);

		assert(true);
	}

	@Test
	public void test43revoke() {
		RangerPolicy existingPolicy = rangerPolicy();

                List<RangerPolicyItem> policyItem = new ArrayList<RangerPolicyItem>();
                existingPolicy.setPolicyItems(policyItem );

		Map<String, RangerPolicyResource> policyResources = new HashMap<String, RangerPolicyResource>();
		RangerPolicyResource rangerPolicyResource = new RangerPolicyResource("/tmp");
		rangerPolicyResource.setIsExcludes(true);
		rangerPolicyResource.setIsRecursive(true);
		policyResources.put("path", rangerPolicyResource);

		existingPolicy.setResources(policyResources);

		RangerPolicyItem rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("read", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("write", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("lock", true));
		rangerPolicyItem.addGroup("group1");
		rangerPolicyItem.addGroup("group2");
		rangerPolicyItem.addUser("user1");
		rangerPolicyItem.addUser("user2");
		rangerPolicyItem.setDelegateAdmin(true);

		existingPolicy.addPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("read", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("write", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("lock", true));
		rangerPolicyItem.addGroup("group3");
		rangerPolicyItem.addUser("user3");
		rangerPolicyItem.setDelegateAdmin(true);

		existingPolicy.addPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("lock", true));
		rangerPolicyItem.addGroup("group1");
		rangerPolicyItem.addGroup("group2");
		rangerPolicyItem.addUser("user1");
		rangerPolicyItem.addUser("user2");
		rangerPolicyItem.setDelegateAdmin(false);

		existingPolicy.addAllowException(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("delete", true));
		rangerPolicyItem.addGroup("group2");
		rangerPolicyItem.addUser("user2");
		rangerPolicyItem.setDelegateAdmin(false);

		existingPolicy.addDenyPolicyItem(rangerPolicyItem);

		rangerPolicyItem = new RangerPolicyItem();
		rangerPolicyItem.addAccess(new RangerPolicyItemAccess("index", true));
		rangerPolicyItem.addGroup("public");
		rangerPolicyItem.addUser("user");
		rangerPolicyItem.setDelegateAdmin(false);

		existingPolicy.addDenyPolicyItem(rangerPolicyItem);

		GrantRevokeRequest revokeRequestObj = new GrantRevokeRequest();
		Map<String, String> resource = new HashMap<String, String>();
		resource.put("path", "/tmp");
		revokeRequestObj.setResource(resource);

		revokeRequestObj.getUsers().add("user1");
		revokeRequestObj.getGroups().add("group1");

		revokeRequestObj.getAccessTypes().add("delete");
		revokeRequestObj.getAccessTypes().add("index");

		revokeRequestObj.setDelegateAdmin(true);

		revokeRequestObj.setEnableAudit(true);
		revokeRequestObj.setIsRecursive(true);

		revokeRequestObj.setGrantor("test43Revoke");

		String existingPolicyStr = existingPolicy.toString();
		System.out.println("existingPolicy=" + existingPolicyStr);

		ServiceRESTUtil.processRevokeRequest(existingPolicy, revokeRequestObj);

		String resultPolicyStr = existingPolicy.toString();
		System.out.println("resultPolicy=" + resultPolicyStr);

		assert(true);
	}
	
	@Test
	public void test44getPolicyLabels() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		SearchFilter filter = new SearchFilter();
		Mockito.when(searchUtil.getSearchFilter(request, policyLabelsService.sortFields)).thenReturn(filter);
		List<String> ret = new ArrayList<String>();
		Mockito.when(svcStore.getPolicyLabels(filter)).thenReturn(ret);
		ret = serviceREST.getPolicyLabels(request);
		Assert.assertNotNull(ret);
		Mockito.verify(searchUtil).getSearchFilter(request, policyLabelsService.sortFields);
	}

	@Test
	public void test45exportPoliciesInJSON() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);

		List<RangerPolicy> rangerPolicyList = new ArrayList<RangerPolicy>();

		RangerPolicy rangerPolicy = rangerPolicy();
		rangerPolicyList.add(rangerPolicy);
		XXService xService = xService();

		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);

		request.setAttribute("serviceType", "hdfs,hbase,hive,yarn,knox,storm,solr,kafka,nifi,atlas,sqoop");
		HttpServletResponse response = Mockito.mock(HttpServletResponse.class);
		SearchFilter filter = new SearchFilter();
		filter.setParam("zoneName", "zone1");
		Mockito.when(searchUtil.getSearchFilter(request, policyService.sortFields)).thenReturn(filter);
		Mockito.when(svcStore.getPolicies(filter)).thenReturn(rangerPolicyList);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.isKeyAdmin()).thenReturn(false);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn("admin");
		Mockito.when(bizUtil.isAuditAdmin()).thenReturn(false);
		Mockito.when(bizUtil.isAuditKeyAdmin()).thenReturn(false);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);

		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(daoManager.getXXService().findByName("HDFS_1-1-20150316062453")).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef().getById(xService.getType())).thenReturn(xServiceDef);
		serviceREST.getPoliciesInJson(request, response, false);

		Mockito.verify(svcStore).getObjectInJson(rangerPolicyList, response, JSON_FILE_NAME_TYPE.POLICY);
	}

	@Test
	public void test46exportPoliciesInCSV() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);

		List<RangerPolicy> rangerPolicyList = new ArrayList<RangerPolicy>();

		RangerPolicy rangerPolicy = rangerPolicy();
		rangerPolicyList.add(rangerPolicy);
		XXService xService = xService();

		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);

		request.setAttribute("serviceType", "hdfs,hbase,hive,yarn,knox,storm,solr,kafka,nifi,atlas,sqoop");
		HttpServletResponse response = Mockito.mock(HttpServletResponse.class);
		SearchFilter filter = new SearchFilter();

		Mockito.when(searchUtil.getSearchFilter(request, policyService.sortFields)).thenReturn(filter);
		Mockito.when(svcStore.getPolicies(filter)).thenReturn(rangerPolicyList);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.isKeyAdmin()).thenReturn(false);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn("admin");
		Mockito.when(bizUtil.isAuditAdmin()).thenReturn(false);
		Mockito.when(bizUtil.isAuditKeyAdmin()).thenReturn(false);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);

		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);

		Mockito.when(daoManager.getXXService().findByName("HDFS_1-1-20150316062453")).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef().getById(xService.getType())).thenReturn(xServiceDef);
		serviceREST.getPoliciesInCsv(request, response);

		Mockito.verify(svcStore).getPoliciesInCSV(rangerPolicyList, response);
	}

      /*  @Test
        public void test47WhenPolicyListIsEmpty() throws Exception {
                HttpServletRequest request = Mockito.mock(HttpServletRequest.class);

                List<RangerPolicy> rangerPolicyList = new ArrayList<RangerPolicy>();
                request.setAttribute("serviceType", "hdfs,hbase,hive,yarn,knox,storm,solr,kafka,nifi,atlas,sqoop");
                HttpServletResponse response = Mockito.mock(HttpServletResponse.class);
                SearchFilter filter = new SearchFilter();

                Mockito.when(searchUtil.getSearchFilter(request, policyService.sortFields)).thenReturn(filter);
                Mockito.when(svcStore.getPolicies(filter)).thenReturn(rangerPolicyList);

                Mockito.when(((Object) response).getStatus()).thenReturn(204);
                serviceREST.getPoliciesInCsv(request, response);

                Assert.assertEquals(HttpServletResponse.SC_NO_CONTENT, response.getStatus());
                }
*/
	@Test
	public void test48exportPoliciesInExcel() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);

		List<RangerPolicy> rangerPolicyList = new ArrayList<RangerPolicy>();

		RangerPolicy rangerPolicy = rangerPolicy();
		rangerPolicyList.add(rangerPolicy);
		XXService xService = xService();

		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);

		request.setAttribute("serviceType", "hdfs,hbase,hive,yarn,knox,storm,solr,kafka,nifi,atlas,sqoop");
		HttpServletResponse response = Mockito.mock(HttpServletResponse.class);
		SearchFilter filter = new SearchFilter();

		Mockito.when(searchUtil.getSearchFilter(request, policyService.sortFields)).thenReturn(filter);
		Mockito.when(svcStore.getPolicies(filter)).thenReturn(rangerPolicyList);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.isKeyAdmin()).thenReturn(false);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn("admin");
		Mockito.when(bizUtil.isAuditAdmin()).thenReturn(false);
		Mockito.when(bizUtil.isAuditKeyAdmin()).thenReturn(false);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);

		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);

		Mockito.when(daoManager.getXXService().findByName("HDFS_1-1-20150316062453")).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef().getById(xService.getType())).thenReturn(xServiceDef);
		serviceREST.getPoliciesInExcel(request, response);
		Mockito.verify(svcStore).getPoliciesInExcel(rangerPolicyList, response);
	}


	@SuppressWarnings("unchecked")
	@Test
	public void test49importPoliciesFromFileAllowingOverride() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		RangerPolicyValidator policyValidator = Mockito.mock(RangerPolicyValidator.class) ;
		Map<String, RangerPolicy> policiesMap = new LinkedHashMap<String, RangerPolicy>();
		RangerPolicy rangerPolicy = rangerPolicy();
		RangerService service = rangerService();
		XXService xService = xService();
		policiesMap.put("Name", rangerPolicy);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXSecurityZoneRefServiceDao xSecZoneRefServiceDao = Mockito.mock(XXSecurityZoneRefServiceDao.class);
		XXSecurityZoneRefTagServiceDao xSecZoneRefTagServiceDao = Mockito.mock(XXSecurityZoneRefTagServiceDao.class);
		XXSecurityZoneRefService xSecZoneRefService = Mockito.mock(XXSecurityZoneRefService.class);
		XXSecurityZoneRefTagService xSecZoneRefTagService = Mockito.mock(XXSecurityZoneRefTagService.class);
		XXSecurityZoneDao xSecZoneDao = Mockito.mock(XXSecurityZoneDao.class);
		XXSecurityZone xSecZone = Mockito.mock(XXSecurityZone.class);
		List<XXSecurityZoneRefService> zoneServiceList = new ArrayList<>();
		List<XXSecurityZoneRefTagService> zoneTagServiceList = new ArrayList<>();
		zoneServiceList.add(xSecZoneRefService);
		zoneTagServiceList.add(xSecZoneRefTagService);
		Map<String, String> zoneMappingMap = new LinkedHashMap<String, String>();
		zoneMappingMap.put("ZoneSource", "ZoneDestination");

		String PARAM_SERVICE_TYPE = "serviceType";
		String serviceTypeList = "hdfs,hbase,hive,yarn,knox,storm,solr,kafka,nifi,atlas,sqoop";
		request.setAttribute("serviceType", "hdfs,hbase,hive,yarn,knox,storm,solr,kafka,nifi,atlas,sqoop");
		SearchFilter filter = new SearchFilter();
		filter.setParam("serviceType", "value");

		File jsonPolicyFile = getFile(importPoliceTestFilePath);
		InputStream uploadedInputStream = new FileInputStream(jsonPolicyFile);
		FormDataContentDisposition fileDetail = FormDataContentDisposition.name("file")
				.fileName(jsonPolicyFile.getName()).size(uploadedInputStream.toString().length()).build();
		boolean isOverride = true;

		InputStream zoneInputStream =IOUtils.toInputStream("ZoneSource=ZoneDestination", "UTF-8");

		Mockito.when(searchUtil.getSearchFilter(request, policyService.sortFields)).thenReturn(filter);
		Mockito.when(request.getParameter(PARAM_SERVICE_TYPE)).thenReturn(serviceTypeList);
		Mockito.when(svcStore.createPolicyMap(Mockito.any(Map.class), Mockito.any(List.class),Mockito.anyString(),Mockito.any(Map.class), Mockito.any(List.class), Mockito.any(List.class),
				Mockito.any(RangerPolicy.class), Mockito.any(Map.class))).thenReturn(policiesMap);
		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(policyValidator);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);

		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);

		Mockito.when(daoManager.getXXService().findByName("HDFS_1-1-20150316062453")).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef().getById(xService.getType())).thenReturn(xServiceDef);
		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(policyValidator);
		Mockito.when(svcStore.getMapFromInputStream(zoneInputStream)).thenReturn(zoneMappingMap);
		Mockito.when(daoManager.getXXSecurityZoneDao()).thenReturn(xSecZoneDao);
		Mockito.when(xSecZoneDao.findByZoneName(Mockito.anyString())).thenReturn(xSecZone);
		Mockito.when(daoManager.getXXSecurityZoneRefService()).thenReturn(xSecZoneRefServiceDao);
		Mockito.when(xSecZoneRefServiceDao.findByServiceNameAndZoneId(Mockito.anyString(),Mockito.anyLong())).thenReturn(zoneServiceList);
		Mockito.when(daoManager.getXXSecurityZoneRefTagService()).thenReturn(xSecZoneRefTagServiceDao);
		Mockito.when(xSecZoneRefTagServiceDao.findByTagServiceNameAndZoneId(Mockito.anyString(),Mockito.anyLong())).thenReturn(zoneTagServiceList);
		Mockito.when(svcStore.getServiceByName(Mockito.anyString())).thenReturn(service);
		serviceREST.importPoliciesFromFile(request, null, zoneInputStream, uploadedInputStream, fileDetail, isOverride , "unzoneToZone");

		Mockito.verify(svcStore).createPolicy(rangerPolicy);

	}

	@SuppressWarnings("unchecked")
	@Test
	public void test50importPoliciesFromFileNotAllowingOverride() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		Map<String, RangerPolicy> policiesMap = new LinkedHashMap<String, RangerPolicy>();
		RangerPolicy rangerPolicy = rangerPolicy();
		XXService xService = xService();
		policiesMap.put("Name", rangerPolicy);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		XXServiceDef xServiceDef = serviceDef();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXSecurityZoneRefServiceDao xSecZoneRefServiceDao = Mockito.mock(XXSecurityZoneRefServiceDao.class);
		XXSecurityZoneRefTagServiceDao xSecZoneRefTagServiceDao = Mockito.mock(XXSecurityZoneRefTagServiceDao.class);
		XXSecurityZoneRefService xSecZoneRefService = Mockito.mock(XXSecurityZoneRefService.class);
		XXSecurityZoneRefTagService xSecZoneRefTagService = Mockito.mock(XXSecurityZoneRefTagService.class);
		XXSecurityZoneDao xSecZoneDao = Mockito.mock(XXSecurityZoneDao.class);
		XXSecurityZone xSecZone = Mockito.mock(XXSecurityZone.class);
		List<XXSecurityZoneRefService> zoneServiceList = new ArrayList<>();
		List<XXSecurityZoneRefTagService> zoneTagServiceList = new ArrayList<>();
		zoneServiceList.add(xSecZoneRefService);
		zoneTagServiceList.add(xSecZoneRefTagService);
		Map<String, String> zoneMappingMap = new LinkedHashMap<String, String>();
		zoneMappingMap.put("ZoneSource", "ZoneDestination");

		String PARAM_SERVICE_TYPE = "serviceType";
		String serviceTypeList = "hdfs,hbase,hive,yarn,knox,storm,solr,kafka,nifi,atlas,sqoop";
		request.setAttribute("serviceType", "hdfs,hbase,hive,yarn,knox,storm,solr,kafka,nifi,atlas,sqoop");
		SearchFilter filter = new SearchFilter();
		filter.setParam("serviceType", "value");

		File jsonPolicyFile = getFile(importPoliceTestFilePath);
		InputStream uploadedInputStream = new FileInputStream(jsonPolicyFile);
		FormDataContentDisposition fileDetail = FormDataContentDisposition.name("file")
				.fileName(jsonPolicyFile.getName()).size(uploadedInputStream.toString().length()).build();
		boolean isOverride = false;

		InputStream zoneInputStream = IOUtils.toInputStream("ZoneSource=ZoneDestination", "UTF-8");

		Mockito.when(searchUtil.getSearchFilter(request, policyService.sortFields)).thenReturn(filter);
		Mockito.when(request.getParameter(PARAM_SERVICE_TYPE)).thenReturn(serviceTypeList);
		Mockito.when(svcStore.createPolicyMap(Mockito.any(Map.class), Mockito.any(List.class),Mockito.anyString(),Mockito.any(Map.class), Mockito.any(List.class), Mockito.any(List.class),
				Mockito.any(RangerPolicy.class), Mockito.any(Map.class))).thenReturn(policiesMap);
		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(policyValidator);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);

		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);

		Mockito.when(daoManager.getXXService().findByName("HDFS_1-1-20150316062453")).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef().getById(xService.getType())).thenReturn(xServiceDef);

		Mockito.when(svcStore.getMapFromInputStream(zoneInputStream)).thenReturn(zoneMappingMap);
		Mockito.when(daoManager.getXXSecurityZoneDao()).thenReturn(xSecZoneDao);
		Mockito.when(xSecZoneDao.findByZoneName(Mockito.anyString())).thenReturn(xSecZone);
		Mockito.when(daoManager.getXXSecurityZoneRefService()).thenReturn(xSecZoneRefServiceDao);
		Mockito.when(xSecZoneRefServiceDao.findByServiceNameAndZoneId(Mockito.anyString(),Mockito.anyLong())).thenReturn(zoneServiceList);
		Mockito.when(daoManager.getXXSecurityZoneRefTagService()).thenReturn(xSecZoneRefTagServiceDao);
		Mockito.when(xSecZoneRefTagServiceDao.findByTagServiceNameAndZoneId(Mockito.anyString(),Mockito.anyLong())).thenReturn(zoneTagServiceList);
		serviceREST.importPoliciesFromFile(request, null, zoneInputStream, uploadedInputStream, fileDetail, isOverride, "unzoneToUnZone");
		Mockito.verify(svcStore).createPolicy(rangerPolicy);

	}

	/*
	 * ROLE_KEY_ADMIN uses importPoliciesFromFile?deleteIfExists=true&serviceType=kms with a file holding one
	 * legitimate KMS policy and one Hive policy whose resource exactly matches an existing Hive deny policy.
	 * The Hive policy is not in the serviceType list, so it is skipped during create; the existing Hive policy
	 * must nevertheless not be deleted by a key admin.
	 */
	@Test
	public void test50aImportDeleteIfExistsKeyAdminCannotDeleteNonKmsPolicy() throws Exception {
		RangerPolicy existingHiveDenyPolicy = importPolicy(101L, "hive_svc", "existing-hive-deny", "database", "finance");
		RangerPolicy uploadedKmsPolicy      = importPolicy(null, "kms_svc", "uploaded-kms", "keyname", "key1");
		RangerPolicy uploadedHivePolicy     = importPolicy(null, "hive_svc", "uploaded-hive", "database", "finance");

		Assert.assertThrows(WebApplicationException.class, () -> runImportWithDeleteIfExists("keyadmin", false, true, "kms", uploadedKmsPolicy, EmbeddedServiceDefsUtil.KMS_IMPL_CLASS_NAME, uploadedHivePolicy, HIVE_IMPL_CLASS_NAME, existingHiveDenyPolicy));

		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class), Mockito.any());
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class));
	}

	/*
	 * ROLE_SYS_ADMIN, who is not allowed to manage KMS policies, must not be able to delete an existing KMS policy
	 * by uploading a policy for the same resource.
	 */
	@Test
	public void test50bImportDeleteIfExistsSysAdminCannotDeleteKmsPolicy() throws Exception {
		RangerPolicy existingKmsPolicy  = importPolicy(201L, "kms_svc", "existing-kms", "keyname", "key1");
		RangerPolicy uploadedHivePolicy = importPolicy(null, "hive_svc", "uploaded-hive", "database", "finance");
		RangerPolicy uploadedKmsPolicy  = importPolicy(null, "kms_svc", "uploaded-kms", "keyname", "key1");

		Assert.assertThrows(WebApplicationException.class, () -> runImportWithDeleteIfExists("admin", true, false, "hive", uploadedHivePolicy, HIVE_IMPL_CLASS_NAME, uploadedKmsPolicy, EmbeddedServiceDefsUtil.KMS_IMPL_CLASS_NAME, existingKmsPolicy));

		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class), Mockito.any());
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class));
	}

	/*
	 * Authorized deletes keep working: a key admin may replace an existing KMS policy via deleteIfExists.
	 */
	@Test
	public void test50cImportDeleteIfExistsKeyAdminCanDeleteKmsPolicy() throws Exception {
		RangerPolicy existingKmsPolicy = importPolicy(301L, "kms_svc2", "existing-kms", "keyname", "key2");
		RangerPolicy uploadedKmsPolicy = importPolicy(null, "kms_svc", "uploaded-kms", "keyname", "key1");
		RangerPolicy matchingKmsPolicy = importPolicy(null, "kms_svc2", "uploaded-kms2", "keyname", "key2");

		runImportWithDeleteIfExists("keyadmin", false, true, "kms", uploadedKmsPolicy, EmbeddedServiceDefsUtil.KMS_IMPL_CLASS_NAME, matchingKmsPolicy, EmbeddedServiceDefsUtil.KMS_IMPL_CLASS_NAME, existingKmsPolicy);

		Mockito.verify(svcStore).deletePolicy(existingKmsPolicy, null);
		Mockito.verify(svcStore).createPolicy(Mockito.argThat(p -> "kms_svc".equals(p.getService())));
	}

	/*
	 * Authorized deletes keep working: a system admin may replace an existing non-KMS policy via deleteIfExists.
	 */
	@Test
	public void test50dImportDeleteIfExistsSysAdminCanDeleteNonKmsPolicy() throws Exception {
		RangerPolicy existingHivePolicy = importPolicy(401L, "hive_svc2", "existing-hive", "database", "sales");
		RangerPolicy uploadedHivePolicy = importPolicy(null, "hive_svc", "uploaded-hive", "database", "finance");
		RangerPolicy matchingHivePolicy = importPolicy(null, "hive_svc2", "uploaded-hive2", "database", "sales");

		runImportWithDeleteIfExists("admin", true, false, "hive", uploadedHivePolicy, HIVE_IMPL_CLASS_NAME, matchingHivePolicy, HIVE_IMPL_CLASS_NAME, existingHivePolicy);

		Mockito.verify(svcStore).deletePolicy(existingHivePolicy, null);
		Mockito.verify(svcStore).createPolicy(Mockito.argThat(p -> "hive_svc".equals(p.getService())));
	}

	/*
	 * createPolicy with deleteIfExists=true outside of an import: a user without admin access on the existing
	 * policy must not be able to delete it.
	 */
	@Test
	public void test50eCreatePolicyDeleteIfExistsUserWithoutAdminAccessCannotDeletePolicy() throws Exception {
		RangerPolicy      existingPolicy = importPolicy(501L, "hive_svc", "existing-hive", "database", "finance");
		RangerPolicy      newPolicy      = importPolicy(null, "hive_svc", "new-hive", "database", "finance");
		RangerPolicyAdmin svcPolicyAdmin = Mockito.mock(RangerPolicyAdmin.class);
		Set<String>       userGroups     = Collections.emptySet();

		Assert.assertThrows(WebApplicationException.class, () -> runCreatePolicyWithDeleteIfExists("plain-user", userGroups, false, svcPolicyAdmin, newPolicy, existingPolicy));

		Mockito.verify(svcPolicyAdmin).isDelegatedAdminAccessAllowedForModify(Mockito.eq(existingPolicy), Mockito.eq("plain-user"), Mockito.eq(userGroups), Mockito.any(), Mockito.any());
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class), Mockito.any());
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class));
		Mockito.verify(svcStore, Mockito.never()).createPolicy(Mockito.any(RangerPolicy.class));
	}

	/*
	 * Same as above for a delegated-admin user who has no modify rights on the matched policy.
	 */
	@Test
	public void test50fCreatePolicyDeleteIfExistsDelegatedAdminWithoutModifyAccessCannotDeletePolicy() throws Exception {
		RangerPolicy      existingPolicy = importPolicy(502L, "hive_svc", "existing-hive", "database", "finance");
		RangerPolicy      newPolicy      = importPolicy(null, "hive_svc", "new-hive", "database", "finance");
		RangerPolicyAdmin svcPolicyAdmin = Mockito.mock(RangerPolicyAdmin.class);
		Set<String>       userGroups     = Collections.singleton("delegated-admin-grp");

		Assert.assertThrows(WebApplicationException.class, () -> runCreatePolicyWithDeleteIfExists("delegated-user", userGroups, false, svcPolicyAdmin, newPolicy, existingPolicy));

		Mockito.verify(svcPolicyAdmin).isDelegatedAdminAccessAllowedForModify(Mockito.eq(existingPolicy), Mockito.eq("delegated-user"), Mockito.eq(userGroups), Mockito.any(), Mockito.any());
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class), Mockito.any());
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class));
		Mockito.verify(svcStore, Mockito.never()).createPolicy(Mockito.any(RangerPolicy.class));
	}

	/*
	 * Authorized deletes keep working: a delegated admin with modify rights on the matched policy may replace it.
	 */
	@Test
	public void test50gCreatePolicyDeleteIfExistsDelegatedAdminWithModifyAccessCanDeletePolicy() throws Exception {
		RangerPolicy      existingPolicy = importPolicy(503L, "hive_svc", "existing-hive", "database", "finance");
		RangerPolicy      newPolicy      = importPolicy(null, "hive_svc", "new-hive", "database", "finance");
		RangerPolicyAdmin svcPolicyAdmin = Mockito.mock(RangerPolicyAdmin.class);
		Set<String>       userGroups     = Collections.singleton("delegated-admin-grp");

		runCreatePolicyWithDeleteIfExists("delegated-user", userGroups, true, svcPolicyAdmin, newPolicy, existingPolicy);

		Mockito.verify(svcStore).deletePolicy(existingPolicy, null);
		Mockito.verify(svcStore).createPolicy(newPolicy);
	}

	/*
	 * importPoliciesFromFile?updateIfExists=true&polResource=... with a services map goes through
	 * deletePoliciesForResource(). A key admin who is also a service admin of a non-KMS service can read that
	 * service's policies, but must not be able to delete them.
	 */
	@Test
	public void test50hImportUpdateIfExistsPolResourceKeyAdminCannotDeleteNonKmsPolicy() throws Exception {
		RangerPolicy existingPolicy = importPolicy(601L, "hive_dest", "existing-hive", "database", "finance");
		RangerPolicy uploadedPolicy = importPolicy(null, "hive_src", "uploaded-hive", "database", "sales");

		WebApplicationException ex = Assert.assertThrows(WebApplicationException.class, () -> runImportUpdateIfExistsWithPolResource("keyadmin", true, true, existingPolicy, uploadedPolicy));

		Assert.assertTrue("unexpected failure: " + ex.getMessage(), ex.getMessage().contains("Only KMS Policies"));

		Mockito.verify(svcStore).getServicePolicies(Mockito.eq("hive_dest"), Mockito.any(SearchFilter.class));
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class), Mockito.any());
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class));
	}

	/*
	 * Same import by a user who is allowed to read the matched policy through delegated admin, but has no modify
	 * rights on it: the delete must be refused.
	 */
	@Test
	public void test50iImportUpdateIfExistsPolResourceDelegatedAdminWithoutModifyAccessCannotDeletePolicy() throws Exception {
		RangerPolicy existingPolicy = importPolicy(602L, "hive_dest", "existing-hive", "database", "finance");
		RangerPolicy uploadedPolicy = importPolicy(null, "hive_src", "uploaded-hive", "database", "sales");

		WebApplicationException ex = Assert.assertThrows(WebApplicationException.class, () -> runImportUpdateIfExistsWithPolResource("delegated-user", false, false, existingPolicy, uploadedPolicy));

		Assert.assertTrue("unexpected failure: " + ex.getMessage(), ex.getMessage().contains("does not have delegated-admin privilege"));

		Mockito.verify(svcStore).getServicePolicies(Mockito.eq("hive_dest"), Mockito.any(SearchFilter.class));
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class), Mockito.any());
		Mockito.verify(svcStore, Mockito.never()).deletePolicy(Mockito.any(RangerPolicy.class));
	}

	// imports a policy of "hive_src" into "hive_dest" with updateIfExists=true and polResource set; "hive_dest" already holds existingPolicy
	private void runImportUpdateIfExistsWithPolResource(String loginId, boolean isKeyAdmin, boolean isServiceAdmin, RangerPolicy existingPolicy, RangerPolicy uploadedPolicy) throws Exception {
		String                                 sourceService    = uploadedPolicy.getService();
		String                                 destService      = existingPolicy.getService();
		HttpServletRequest                     request          = Mockito.mock(HttpServletRequest.class);
		RangerPolicyAdminCacheForEngineOptions policyAdminCache = Mockito.mock(RangerPolicyAdminCacheForEngineOptions.class);
		RangerPolicyAdmin                      destPolicyAdmin  = Mockito.mock(RangerPolicyAdmin.class);
		RangerService                          rangerService    = new RangerService();
		XXService                              xDestService     = new XXService();
		XXServiceDef                           xDestSvcDef      = new XXServiceDef();
		InputStream                            serviceMapStream = IOUtils.toInputStream("{}", "UTF-8"); // content is irrelevant: getMapFromInputStream() is stubbed
		InputStream                            fileStream       = IOUtils.toInputStream("{\"policies\":[" + JsonUtilsV2.objToJson(uploadedPolicy) + "]}", "UTF-8");
		FormDataContentDisposition             fileDetail       = FormDataContentDisposition.name("file").fileName("policies.json").build();
		Map<String, String>                    servicesMap      = new LinkedHashMap<>();

		servicesMap.put(sourceService, destService);

		rangerService.setName(destService);
		xDestService.setName(destService);
		xDestService.setType(7L);
		xDestSvcDef.setImplclassname(HIVE_IMPL_CLASS_NAME);

		Mockito.lenient().when(request.getParameter(ServiceREST.PARAM_UPDATE_IF_EXISTS)).thenReturn("true");
		Mockito.lenient().when(request.getParameter(SearchFilter.POL_RESOURCE)).thenReturn("finance");
		Mockito.lenient().when(request.getRemoteUser()).thenReturn(loginId);
		Mockito.lenient().when(searchUtil.getSearchFilter(Mockito.eq(request), Mockito.any())).thenReturn(new SearchFilter());
		Mockito.lenient().when(svcStore.getMapFromInputStream(serviceMapStream)).thenReturn(servicesMap);
		Mockito.lenient().when(svcStore.getServicePolicies(Mockito.eq(destService), Mockito.any(SearchFilter.class))).thenReturn(new ArrayList<>(Collections.singletonList(existingPolicy)));
		Mockito.lenient().when(svcStore.getServiceByName(destService)).thenReturn(rangerService);
		Mockito.lenient().when(svcStore.isServiceAdminUser(destService, loginId)).thenReturn(isServiceAdmin);
		Mockito.lenient().when(restErrorUtil.createRESTException(Mockito.anyString(), Mockito.any(MessageEnums.class))).thenAnswer(invocation -> webAppException(invocation.getArgument(0)));
		Mockito.lenient().when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean())).thenAnswer(invocation -> webAppException(invocation.getArgument(1)));
		Mockito.lenient().when(bizUtil.getCurrentUserLoginId()).thenReturn(loginId);
		Mockito.lenient().when(bizUtil.isAdmin()).thenReturn(false);
		Mockito.lenient().when(bizUtil.isKeyAdmin()).thenReturn(isKeyAdmin);
		Mockito.lenient().when(userMgr.getGroupsForUser(loginId)).thenReturn(Collections.emptySet());
		Mockito.lenient().when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.lenient().when(xServiceDao.findByName(destService)).thenReturn(xDestService);
		Mockito.lenient().when(daoManager.getXXServiceDef().getById(7L)).thenReturn(xDestSvcDef);
		Mockito.lenient().when(policyAdminCache.getServicePoliciesAdmin(Mockito.eq(destService), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any())).thenReturn(destPolicyAdmin);
		Mockito.lenient().when(destPolicyAdmin.isDelegatedAdminAccessAllowedForRead(Mockito.any(RangerPolicy.class), Mockito.eq(loginId), Mockito.any(), Mockito.any(), Mockito.any())).thenReturn(true);
		Mockito.lenient().when(destPolicyAdmin.isDelegatedAdminAccessAllowedForModify(Mockito.any(RangerPolicy.class), Mockito.eq(loginId), Mockito.any(), Mockito.any(), Mockito.any())).thenReturn(false);

		try (MockedStatic<RangerPolicyAdminCacheForEngineOptions> cacheStatic = Mockito.mockStatic(RangerPolicyAdminCacheForEngineOptions.class)) {
			cacheStatic.when(RangerPolicyAdminCacheForEngineOptions::getInstance).thenReturn(policyAdminCache);

			serviceREST.importPoliciesFromFile(request, serviceMapStream, null, fileStream, fileDetail, false, null);
		}
	}

	// Jersey 1 WebApplicationException has no message constructor; carry the message so that tests can tell failures apart
	private static WebApplicationException webAppException(String message) {
		return new WebApplicationException() {
			private static final long serialVersionUID = 1L;

			@Override
			public String getMessage() {
				return message;
			}
		};
	}

	private void runCreatePolicyWithDeleteIfExists(String loginId, Set<String> userGroups, boolean delegatedModifyAllowed, RangerPolicyAdmin svcPolicyAdmin, RangerPolicy newPolicy, RangerPolicy existingPolicy) throws Exception {
		HttpServletRequest                     request          = Mockito.mock(HttpServletRequest.class);
		RangerPolicyAdminCacheForEngineOptions policyAdminCache = Mockito.mock(RangerPolicyAdminCacheForEngineOptions.class);

		Mockito.lenient().when(request.getParameter(ServiceREST.PARAM_DELETE_IF_EXISTS)).thenReturn("true");
		Mockito.lenient().when(request.getRemoteUser()).thenReturn(loginId);
		Mockito.lenient().when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean())).thenReturn(new WebApplicationException());
		Mockito.lenient().when(restErrorUtil.createRESTException(Mockito.anyString(), Mockito.any(MessageEnums.class))).thenReturn(new WebApplicationException());
		Mockito.lenient().when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(policyValidator);
		Mockito.lenient().when(svcStore.getPolicy(existingPolicy.getId())).thenReturn(existingPolicy);
		Mockito.lenient().when(svcStore.isServiceAdminUser(Mockito.anyString(), Mockito.anyString())).thenReturn(false);
		Mockito.lenient().when(bizUtil.getCurrentUserLoginId()).thenReturn(loginId);
		Mockito.lenient().when(bizUtil.isAdmin()).thenReturn(false);
		Mockito.lenient().when(bizUtil.isKeyAdmin()).thenReturn(false);
		Mockito.lenient().when(userMgr.getGroupsForUser(loginId)).thenReturn(userGroups);
		Mockito.lenient().when(policyAdminCache.getServicePoliciesAdmin(Mockito.eq(existingPolicy.getService()), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any())).thenReturn(svcPolicyAdmin);
		Mockito.lenient().when(svcPolicyAdmin.getExactMatchPolicies(Mockito.any(RangerPolicy.class), Mockito.isNull())).thenReturn(Collections.singletonList(existingPolicy));
		Mockito.lenient().when(svcPolicyAdmin.isDelegatedAdminAccessAllowedForModify(Mockito.any(RangerPolicy.class), Mockito.eq(loginId), Mockito.any(), Mockito.any(), Mockito.any())).thenReturn(delegatedModifyAllowed);

		try (MockedStatic<RangerPolicyAdminCacheForEngineOptions> cacheStatic = Mockito.mockStatic(RangerPolicyAdminCacheForEngineOptions.class)) {
			cacheStatic.when(RangerPolicyAdminCacheForEngineOptions::getInstance).thenReturn(policyAdminCache);

			serviceREST.createPolicy(newPolicy, request);
		}
	}

	private RangerPolicy importPolicy(Long id, String serviceName, String policyName, String resourceName, String resourceValue) {
		RangerPolicy policy = new RangerPolicy();

		policy.setId(id);
		policy.setService(serviceName);
		policy.setName(policyName);
		policy.setPolicyType(RangerPolicy.POLICY_TYPE_ACCESS);
		policy.setResources(new HashMap<>(Collections.singletonMap(resourceName, new RangerPolicyResource(resourceValue))));

		return policy;
	}

	@SuppressWarnings("unchecked")
	private void runImportWithDeleteIfExists(String loginId, boolean isAdmin, boolean isKeyAdmin, String serviceTypeParam, RangerPolicy allowedPolicy, String allowedServiceImplClass,
			RangerPolicy otherPolicy, String otherServiceImplClass, RangerPolicy existingOtherPolicy) throws Exception {
		HttpServletRequest                     request          = Mockito.mock(HttpServletRequest.class);
		RangerPolicyAdminCacheForEngineOptions policyAdminCache = Mockito.mock(RangerPolicyAdminCacheForEngineOptions.class);
		RangerPolicyAdmin                      allowedSvcAdmin  = Mockito.mock(RangerPolicyAdmin.class);
		RangerPolicyAdmin                      otherSvcAdmin    = Mockito.mock(RangerPolicyAdmin.class);
		String                                 allowedService   = allowedPolicy.getService();
		String                                 otherService     = otherPolicy.getService();
		RangerService                          rangerService    = new RangerService();
		XXService                              xAllowedService  = new XXService();
		XXService                              xOtherService    = new XXService();
		XXServiceDef                           xAllowedSvcDef   = new XXServiceDef();
		XXServiceDef                           xOtherSvcDef     = new XXServiceDef();

		rangerService.setName(allowedService);
		xAllowedService.setName(allowedService);
		xAllowedService.setType(7L);
		xAllowedSvcDef.setImplclassname(allowedServiceImplClass);
		xOtherService.setName(otherService);
		xOtherService.setType(8L);
		xOtherSvcDef.setImplclassname(otherServiceImplClass);

		String                     json       = "{\"policies\":[" + JsonUtilsV2.objToJson(allowedPolicy) + "," + JsonUtilsV2.objToJson(otherPolicy) + "]}";
		InputStream                fileStream = IOUtils.toInputStream(json, "UTF-8");
		FormDataContentDisposition fileDetail = FormDataContentDisposition.name("file").fileName("policies.json").build();
		SearchFilter               filter     = new SearchFilter();

		filter.setParam(ServiceREST.PARAM_SERVICE_TYPE, serviceTypeParam);

		Mockito.lenient().when(request.getParameter(ServiceREST.PARAM_DELETE_IF_EXISTS)).thenReturn("true");
		Mockito.lenient().when(request.getParameter(ServiceREST.PARAM_SERVICE_TYPE)).thenReturn(serviceTypeParam);
		Mockito.lenient().when(request.getAttribute(ServiceREST.PARAM_IMPORT_IN_PROGRESS)).thenReturn(Boolean.TRUE);
		Mockito.lenient().when(request.getRemoteUser()).thenReturn(loginId);
		Mockito.lenient().when(searchUtil.getSearchFilter(Mockito.eq(request), Mockito.any())).thenReturn(filter);
		Mockito.lenient().when(svcStore.getServices(Mockito.any(SearchFilter.class))).thenReturn(new ArrayList<>(Collections.singletonList(rangerService)));
		Mockito.lenient().when(svcStore.createPolicyMap(Mockito.any(Map.class), Mockito.any(List.class), Mockito.any(), Mockito.any(Map.class), Mockito.any(List.class), Mockito.any(List.class), Mockito.any(RangerPolicy.class), Mockito.any(Map.class)))
				.thenAnswer(invocation -> {
					Map<String, RangerPolicy> policiesMap = invocation.getArgument(7);
					RangerPolicy              policy      = invocation.getArgument(6);

					policiesMap.put(policy.getService() + policy.getName(), policy);

					return policiesMap;
				});
		Mockito.lenient().when(svcStore.getPolicy(existingOtherPolicy.getId())).thenReturn(existingOtherPolicy);
		Mockito.lenient().when(restErrorUtil.createRESTException(Mockito.anyString(), Mockito.any(MessageEnums.class))).thenReturn(new WebApplicationException());
		Mockito.lenient().when(svcStore.isServiceAdminUser(Mockito.anyString(), Mockito.anyString())).thenReturn(false);
		Mockito.lenient().when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(policyValidator);
		Mockito.lenient().when(bizUtil.getCurrentUserLoginId()).thenReturn(loginId);
		Mockito.lenient().when(bizUtil.isAdmin()).thenReturn(isAdmin);
		Mockito.lenient().when(bizUtil.isKeyAdmin()).thenReturn(isKeyAdmin);
		Mockito.lenient().when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.lenient().when(xServiceDao.findByName(allowedService)).thenReturn(xAllowedService);
		Mockito.lenient().when(xServiceDao.findByName(otherService)).thenReturn(xOtherService);
		Mockito.lenient().when(daoManager.getXXServiceDef().getById(7L)).thenReturn(xAllowedSvcDef);
		Mockito.lenient().when(daoManager.getXXServiceDef().getById(8L)).thenReturn(xOtherSvcDef);
		Mockito.lenient().when(policyAdminCache.getServicePoliciesAdmin(Mockito.eq(allowedService), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any())).thenReturn(allowedSvcAdmin);
		Mockito.lenient().when(policyAdminCache.getServicePoliciesAdmin(Mockito.eq(otherService), Mockito.any(), Mockito.any(), Mockito.any(), Mockito.any())).thenReturn(otherSvcAdmin);
		Mockito.lenient().when(allowedSvcAdmin.getExactMatchPolicies(Mockito.any(RangerPolicy.class), Mockito.isNull())).thenReturn(Collections.emptyList());
		Mockito.lenient().when(otherSvcAdmin.getExactMatchPolicies(Mockito.any(RangerPolicy.class), Mockito.isNull())).thenReturn(Collections.singletonList(existingOtherPolicy));

		try (MockedStatic<RangerPolicyAdminCacheForEngineOptions> cacheStatic = Mockito.mockStatic(RangerPolicyAdminCacheForEngineOptions.class)) {
			cacheStatic.when(RangerPolicyAdminCacheForEngineOptions::getInstance).thenReturn(policyAdminCache);

			serviceREST.importPoliciesFromFile(request, null, null, fileStream, fileDetail, false, null);
		}
	}

	private File getFile(String testFilePath) throws IOException {
		File jsonPolicyFile = new File(testFilePath);
		if (jsonPolicyFile.getCanonicalPath().contains("/target/jstest")) {
			jsonPolicyFile = new File(jsonPolicyFile.getCanonicalPath().replace("/target/jstest", ""));
		}
		return jsonPolicyFile;
	}

	@Test
	public void test51getMetricByType() throws Exception {
		String type = "usergroup";
		String ret = "{\"groupCount\":1,\"userCountOfUserRole\":0,\"userCountOfKeyAdminRole\":1,"
				+ "\"userCountOfSysAdminRole\":3,\"userCountOfKeyadminAuditorRole\":0,\"userCountOfSysAdminAuditorRole\":0,\"userTotalCount\":4}";
		ServiceDBStore.METRIC_TYPE metricType = ServiceDBStore.METRIC_TYPE.getMetricTypeByName(type);
		Mockito.when(svcStore.getMetricByType(metricType)).thenReturn(ret);
		serviceREST.getMetricByType(type);
		Mockito.verify(svcStore).getMetricByType(metricType);
	}

	@Test
	public void test52deleteService() throws Exception {

		RangerService rangerService = rangerService();
		XXService xService = xService();
		List<XXService> referringServices = new ArrayList<XXService>();
		referringServices.add(xService);
		EmbeddedServiceDefsUtil embeddedServiceDefsUtil = EmbeddedServiceDefsUtil.instance();
		xService.setType(embeddedServiceDefsUtil.getTagServiceDefId());
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);

		String userLoginID = "testuser";
		Long userId = 8L;
		RangerSecurityContext context = new RangerSecurityContext();
		context.setUserSession(new UserSessionBase());
		RangerContextHolder.setSecurityContext(context);
		UserSessionBase session = ContextUtil.getCurrentUserSession();
		session.setUserAdmin(true);
		XXPortalUser xXPortalUser = new XXPortalUser();
		xXPortalUser.setLoginId(userLoginID);
		xXPortalUser.setId(userId);
		session.setXXPortalUser(xXPortalUser);

		Mockito.when(validatorFactory.getServiceValidator(svcStore)).thenReturn(serviceValidator);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByTagServiceId(Mockito.anyLong())).thenReturn(referringServices);
		Mockito.when(xServiceDao.getById(Id)).thenReturn(xService);
		Mockito.when(restErrorUtil.createRESTException(Mockito.anyString(), (MessageEnums) Mockito.any()))
				.thenThrow(new WebApplicationException());
		thrown.expect(WebApplicationException.class);
		serviceREST.deleteService(rangerService.getId());
	}

	@Test
	public void test53getPoliciesForResource() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		List<RangerService> rsList = new ArrayList<RangerService>();
		RangerService rs = rangerService();
		rsList.add(rs);

		Mockito.when(restErrorUtil.createRESTException(Mockito.anyString(), (MessageEnums) Mockito.any()))
				.thenThrow(new WebApplicationException());
		thrown.expect(WebApplicationException.class);

		serviceREST.getPoliciesForResource("servicedefname", "servicename", request);
	}

	@Test
	public void test54getPluginsInfo() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		SearchFilter filter = new SearchFilter();
		filter.setParam(SearchFilter.POLICY_NAME, "policyName");
		filter.setParam(SearchFilter.SERVICE_NAME, "serviceName");
		PList<RangerPluginInfo> paginatedPluginsInfo = new PList<RangerPluginInfo>();
		Mockito.when(searchUtil.getSearchFilter(request, pluginInfoService.getSortFields())).thenReturn(filter);
		Mockito.when(pluginInfoService.searchRangerPluginInfo(filter)).thenReturn(paginatedPluginsInfo);
		RangerPluginInfoList rPluginInfoList = serviceREST.getPluginsInfo(request);
		Assert.assertNotNull(rPluginInfoList);
		Mockito.verify(searchUtil).getSearchFilter(request, pluginInfoService.getSortFields());
		Mockito.verify(pluginInfoService).searchRangerPluginInfo(filter);
	}

	@Test
	public void test55getServicePoliciesIfUpdatedCatch() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		String serviceName = "HDFS_1";
		Long lastKnownVersion = 1L;
		String pluginId = "1";
		Mockito.when(serviceUtil.isValidateHttpsAuthentication(serviceName, request)).thenReturn(true);
		Mockito.when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean()))
				.thenThrow(new WebApplicationException());
		thrown.expect(WebApplicationException.class);
		serviceREST.getServicePoliciesIfUpdated(serviceName, lastKnownVersion, 0L, pluginId, "", "", false, capabilityVector, request);
	}

	@Test
	public void test56getServicePoliciesIfUpdated() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		ServicePolicies servicePolicies = servicePolicies();
		String serviceName = "HDFS_1";
		Long lastKnownVersion = 1L;
		String pluginId = "1";
		Mockito.when(serviceUtil.isValidateHttpsAuthentication(serviceName, request)).thenReturn(true);
		Mockito.when(svcStore.getServicePoliciesIfUpdated(Mockito.anyString(), Mockito.anyLong(), Mockito.anyBoolean())).thenReturn(servicePolicies);
		ServicePolicies dbServicePolicies = serviceREST.getServicePoliciesIfUpdated(serviceName, lastKnownVersion, 0L,
				pluginId, "", "", true, capabilityVector, request);
		Assert.assertNotNull(dbServicePolicies);
	}

	@Test
	public void test57getSecureServicePoliciesIfUpdatedFail() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		Long lastKnownVersion = 1L;
		String pluginId = "1";
		XXService xService = xService();
		XXServiceDef xServiceDef = serviceDef();
		String serviceName = xService.getName();
		RangerService rs = rangerService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		Mockito.when(serviceUtil.isValidService(serviceName, request)).thenReturn(true);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(serviceName)).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		Mockito.when(svcStore.getServiceByName(serviceName)).thenReturn(rs);
		Mockito.when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean()))
				.thenThrow(new WebApplicationException());
		thrown.expect(WebApplicationException.class);

		serviceREST.getSecureServicePoliciesIfUpdated(serviceName, lastKnownVersion, 0L, pluginId, "", "", false, capabilityVector, request);
	}

	@Test
	public void test58getSecureServicePoliciesIfUpdatedAllowedFail() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);

		Long lastKnownVersion = 1L;
		String pluginId = "1";
		XXService xService = xService();
		XXServiceDef xServiceDef = serviceDef();
		xServiceDef.setImplclassname("org.apache.ranger.services.kms.RangerServiceKMS");
		String serviceName = xService.getName();
		RangerService rs = rangerService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		Mockito.when(serviceUtil.isValidService(serviceName, request)).thenReturn(true);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(serviceName)).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		Mockito.when(svcStore.getServiceByNameForDP(serviceName)).thenReturn(rs);
		Mockito.when(bizUtil.isUserAllowed(rs, ServiceREST.Allowed_User_List_For_Grant_Revoke)).thenReturn(true);
		Mockito.when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean()))
				.thenThrow(new WebApplicationException());
		thrown.expect(WebApplicationException.class);

		serviceREST.getSecureServicePoliciesIfUpdated(serviceName, lastKnownVersion, 0L, pluginId, "", "", false, capabilityVector, request);
	}

	@Test
	public void test59getSecureServicePoliciesIfUpdatedSuccess() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);

		Long lastKnownVersion = 1L;
		String pluginId = "1";
		XXService xService = xService();
		XXServiceDef xServiceDef = serviceDef();
		xServiceDef.setImplclassname("org.apache.ranger.services.kms.RangerServiceKMS");
		String serviceName = xService.getName();
		RangerService rs = rangerService();
		ServicePolicies sp = servicePolicies();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		Mockito.when(serviceUtil.isValidService(serviceName, request)).thenReturn(true);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(serviceName)).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		Mockito.when(svcStore.getServiceByNameForDP(serviceName)).thenReturn(rs);
		Mockito.when(bizUtil.isUserAllowed(rs, ServiceREST.Allowed_User_List_For_Grant_Revoke)).thenReturn(true);
		Mockito.when(svcStore.getServicePoliciesIfUpdated(Mockito.anyString(), Mockito.anyLong(), Mockito.anyBoolean())).thenReturn(sp);
        	ServicePolicies dbServiceSecurePolicies = serviceREST.getSecureServicePoliciesIfUpdated(serviceName,
                		lastKnownVersion, 0L, pluginId, "", "", true, capabilityVector, request);
		Assert.assertNotNull(dbServiceSecurePolicies);
		Mockito.verify(serviceUtil).isValidService(serviceName, request);
		Mockito.verify(xServiceDao).findByName(serviceName);
		Mockito.verify(xServiceDefDao).getById(xService.getType());
		Mockito.verify(svcStore).getServiceByNameForDP(serviceName);
		Mockito.verify(bizUtil).isUserAllowed(rs, ServiceREST.Allowed_User_List_For_Grant_Revoke);
		Mockito.verify(svcStore).getServicePoliciesIfUpdated(serviceName, lastKnownVersion, false);
	}

	@Test
	public void test60getPolicyFromEventTime() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);

		String strdt = new Date().toString();
		Set<String> userGroupsList = new HashSet<String>();
		userGroupsList.add("group1");
		userGroupsList.add("group2");
		Mockito.when(request.getParameter("eventTime")).thenReturn(strdt);
		Mockito.when(request.getParameter("policyId")).thenReturn("1");
		Mockito.when(request.getParameter("versionNo")).thenReturn("1");
		RangerPolicy policy = new RangerPolicy();
		Map<String, RangerPolicyResource> resources = new HashMap<String, RangerPolicyResource>();
		policy.setService("services");
		policy.setResources(resources);
		Mockito.when(svcStore.getPolicyFromEventTime(strdt, 1l)).thenReturn(null);

		Mockito.when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean()))
				.thenThrow(new WebApplicationException());
		thrown.expect(WebApplicationException.class);

		serviceREST.getPolicyFromEventTime(request);
	}
	
	@Test
	public void test61getServiceWillOnlyReturnNameIdAndTypeForRoleUser() throws Exception {
		RangerService actualService = rangerService();
		
		String userLoginID = "testuser";
		Long userId = 8L;
		
		RangerSecurityContext context = new RangerSecurityContext();
		context.setUserSession(new UserSessionBase());
		RangerContextHolder.setSecurityContext(context);
		UserSessionBase currentUserSession = ContextUtil.getCurrentUserSession();
		currentUserSession.setUserAdmin(false);
		XXPortalUser xXPortalUser = new XXPortalUser();
		xXPortalUser.setLoginId(userLoginID);
		xXPortalUser.setId(userId);
		currentUserSession.setXXPortalUser(xXPortalUser);
		
		VXUser loggedInUser = new VXUser();
		List<String> loggedInUserRole = new ArrayList<String>();
		loggedInUserRole.add(RangerConstants.ROLE_USER);
		loggedInUser.setId(8L);
		loggedInUser.setName("testuser");
		loggedInUser.setUserRoleList(loggedInUserRole);
		currentUserSession.setUserRoleList(loggedInUserRole);
		Mockito.when(svcStore.getService(Id)).thenReturn(actualService);

		RangerService service = serviceREST.getService(Id);
		Assert.assertNotNull(service);
		Mockito.verify(svcStore).getService(Id);
		Assert.assertNull(service.getDescription());
		Assert.assertTrue(service.getConfigs().isEmpty());
		Assert.assertEquals(service.getId(), Id);
		Assert.assertEquals(service.getName(), "HDFS_1");
		Assert.assertEquals(service.getType(), "1");
	}

	@Test
	public void test62getServiceByNameWillOnlyReturnNameIdAndTypeForRoleUser() throws Exception {
		RangerService actualService = rangerService();
		
		String userLoginID = "testuser";
		Long userId = 8L;
		
		RangerSecurityContext context = new RangerSecurityContext();
		context.setUserSession(new UserSessionBase());
		RangerContextHolder.setSecurityContext(context);
		UserSessionBase currentUserSession = ContextUtil.getCurrentUserSession();
		currentUserSession.setUserAdmin(false);
		XXPortalUser xXPortalUser = new XXPortalUser();
		xXPortalUser.setLoginId(userLoginID);
		xXPortalUser.setId(userId);
		currentUserSession.setXXPortalUser(xXPortalUser);
		
		VXUser loggedInUser = new VXUser();
		List<String> loggedInUserRole = new ArrayList<String>();
		loggedInUserRole.add(RangerConstants.ROLE_USER);
		loggedInUser.setId(8L);
		loggedInUser.setName("testuser");
		loggedInUser.setUserRoleList(loggedInUserRole);
		currentUserSession.setUserRoleList(loggedInUserRole);
		Mockito.when(svcStore.getServiceByName(actualService.getName())).thenReturn(actualService);

		RangerService service = serviceREST.getServiceByName(actualService.getName());
		Assert.assertNotNull(service);
		Mockito.verify(svcStore).getServiceByName(actualService.getName());
		Assert.assertNull(service.getDescription());
		Assert.assertTrue(service.getConfigs().isEmpty());
		Assert.assertEquals(service.getId(), Id);
		Assert.assertEquals(service.getName(), "HDFS_1");
		Assert.assertEquals(service.getType(), "1");
	}
	
	@Test
	public void test63getServices() throws Exception{
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		PList<RangerService> paginatedSvcs = new PList<RangerService>();
		RangerService svc1 = rangerService();
		
		String userLoginID = "testuser";
		Long userId = 8L;
		
		RangerSecurityContext context = new RangerSecurityContext();
		context.setUserSession(new UserSessionBase());
		RangerContextHolder.setSecurityContext(context);
		UserSessionBase currentUserSession = ContextUtil.getCurrentUserSession();
		currentUserSession.setUserAdmin(false);
		XXPortalUser xXPortalUser = new XXPortalUser();
		xXPortalUser.setLoginId(userLoginID);
		xXPortalUser.setId(userId);
		currentUserSession.setXXPortalUser(xXPortalUser);
		
		VXUser loggedInUser = new VXUser();
		List<String> loggedInUserRole = new ArrayList<String>();
		loggedInUserRole.add(RangerConstants.ROLE_USER);
		loggedInUser.setId(8L);
		loggedInUser.setName("testuser");
		loggedInUser.setUserRoleList(loggedInUserRole);
		currentUserSession.setUserRoleList(loggedInUserRole);

		Map<String, String> configs = new HashMap<String, String>();
		configs.put("username", "servicemgr");
		configs.put("password", "servicemgr");
		configs.put("namenode", "servicemgr");
		configs.put("hadoop.security.authorization", "No");
		configs.put("hadoop.security.authentication", "Simple");
		configs.put("hadoop.security.auth_to_local", "");
		configs.put("dfs.datanode.kerberos.principal", "");
		configs.put("dfs.namenode.kerberos.principal", "");
		configs.put("dfs.secondary.namenode.kerberos.principal", "");
		configs.put("hadoop.rpc.protection", "Privacy");
		configs.put("commonNameForCertificate", "");

		RangerService svc2 = new RangerService();
		svc2.setId(9L);
		svc2.setConfigs(configs);
		svc2.setCreateTime(new Date());
		svc2.setDescription("service policy");
		svc2.setGuid("1427365526516_835_1");
		svc2.setIsEnabled(true);
		svc2.setName("YARN_1");
		svc2.setPolicyUpdateTime(new Date());
		svc2.setType("yarn");
		svc2.setUpdatedBy("Admin");
		svc2.setUpdateTime(new Date());
		
		List<RangerService> rangerServiceList = new ArrayList<RangerService>();
		rangerServiceList.add(svc1);
		rangerServiceList.add(svc2);
		
		paginatedSvcs.setList(rangerServiceList);
		
		SearchFilter filter = new SearchFilter();
		Mockito.when(searchUtil.getSearchFilter(request, svcService.sortFields)).thenReturn(filter);
		Mockito.when(svcStore.getPaginatedServices(filter)).thenReturn(paginatedSvcs);
		RangerServiceList retServiceList = serviceREST.getServices(request);
		Assert.assertNotNull(retServiceList);
		Assert.assertNull(retServiceList.getServices().get(0).getDescription());
		Assert.assertTrue(retServiceList.getServices().get(0).getConfigs().isEmpty());
		Assert.assertNull(retServiceList.getServices().get(1).getDescription());
		Assert.assertTrue(retServiceList.getServices().get(1).getConfigs().isEmpty());
		Assert.assertEquals(retServiceList.getServices().get(0).getId(), Id);
		Assert.assertEquals(retServiceList.getServices().get(0).getName(), "HDFS_1");
		Assert.assertEquals(retServiceList.getServices().get(0).getType(), "1");
		
		Assert.assertEquals(retServiceList.getServices().get(1).getId(), svc2.getId());
		Assert.assertEquals(retServiceList.getServices().get(1).getName(), "YARN_1");
		Assert.assertEquals(retServiceList.getServices().get(1).getType(), "yarn");
		
		
	}

	public void mockValidateGrantRevokeRequest(){
		Mockito.when(xUserService.getXUserByUserName(Mockito.anyString())).thenReturn(Mockito.mock(VXUser.class));
		Mockito.when(userMgr.getGroupByGroupName(Mockito.anyString())).thenReturn(Mockito.mock(VXGroup.class));
		Mockito.when(daoManager.getXXRole().findByRoleName(Mockito.anyString())).thenReturn(Mockito.mock(XXRole.class));
	}
	@Test
	public void test14bGrantAccess() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		String serviceName = "HDFS_1";
		GrantRevokeRequest grantRequestObj = createValidGrantRevokeRequest();
		Mockito.when(serviceUtil.isValidateHttpsAuthentication(serviceName, request))
				.thenReturn(true);
		Mockito.doNothing().when(bizUtil).failUnauthenticatedIfNotAllowed();
		mockValidateGrantRevokeRequest();
		Mockito.when(xUserService.getXUserByUserName(Mockito.anyString())).thenReturn(Mockito.mock(VXUser.class));
		Mockito.when(svcStore.getServiceByName(Mockito.anyString())).thenReturn(Mockito.mock(RangerService.class));
		Mockito.when(bizUtil.isUserRangerAdmin(Mockito.anyString())).thenReturn(true);
		Mockito.when(userMgrGrantor.getRolesByLoginId(Mockito.anyString())).thenReturn(Arrays.asList("ROLE_SYS_ADMIN"));
		RESTResponse restResponse = serviceREST.grantAccess(serviceName,
				grantRequestObj, request);
		Mockito.verify(svcStore, Mockito.times(1)).createPolicy(Mockito.any(RangerPolicy.class));
		assert restResponse != null;
		assert restResponse.getStatusCode() == RESTResponse.STATUS_SUCCESS;
	}
	@Test
	public void test64SecureGrantAccess(){
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		String serviceName = "HDFS_1";
		GrantRevokeRequest grantRequestObj = createValidGrantRevokeRequest();
		Mockito.when(serviceUtil.isValidService(serviceName, request)).thenReturn(true);
		Mockito.when(daoManager.getXXService().findByName(Mockito.anyString())).thenReturn(Mockito.mock(XXService.class));
		Mockito.when(daoManager.getXXServiceDef().getById(Mockito.anyLong())).thenReturn(Mockito.mock(XXServiceDef.class));
		try {
			Mockito.when(svcStore.getServiceByName(Mockito.anyString())).thenReturn(Mockito.mock(RangerService.class));
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		mockValidateGrantRevokeRequest();
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.isUserServiceAdmin(Mockito.any(RangerService.class), Mockito.anyString())).thenReturn(true);
		Mockito.when(userMgrGrantor.getRolesByLoginId(Mockito.anyString())).thenReturn(Arrays.asList("ROLE_SYS_ADMIN"));
		RESTResponse restResponse;
		try {
			restResponse = serviceREST.secureGrantAccess(serviceName, grantRequestObj, request);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		try {
			Mockito.verify(svcStore, Mockito.times(1)).createPolicy(Mockito.any(RangerPolicy.class));
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		assert restResponse != null;
		assert restResponse.getStatusCode() == RESTResponse.STATUS_SUCCESS;
	}
	@Test
	public void test15bRevokeAccess() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		String serviceName = "HDFS_1";
		GrantRevokeRequest revokeRequest = createValidGrantRevokeRequest();
		Mockito.when(serviceUtil.isValidateHttpsAuthentication(serviceName, request))
				.thenReturn(true);
		Mockito.doNothing().when(bizUtil).failUnauthenticatedIfNotAllowed();
		mockValidateGrantRevokeRequest();
		Mockito.when(xUserService.getXUserByUserName(Mockito.anyString())).thenReturn(Mockito.mock(VXUser.class));
		Mockito.when(bizUtil.isUserRangerAdmin(Mockito.anyString())).thenReturn(true);
		RESTResponse restResponse = serviceREST.revokeAccess(serviceName,
				revokeRequest, request);
		assert restResponse != null;
		assert restResponse.getStatusCode() == RESTResponse.STATUS_SUCCESS;
	}
	@Test
	public void test65SecureRevokeAccess(){
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		String serviceName = "HDFS_1";
		GrantRevokeRequest revokeRequest = createValidGrantRevokeRequest();
		Mockito.when(serviceUtil.isValidService(serviceName, request)).thenReturn(true);
		Mockito.when(daoManager.getXXService().findByName(Mockito.anyString())).thenReturn(Mockito.mock(XXService.class));
		Mockito.when(daoManager.getXXServiceDef().getById(Mockito.anyLong())).thenReturn(Mockito.mock(XXServiceDef.class));
		try {
			Mockito.when(svcStore.getServiceByName(Mockito.anyString())).thenReturn(Mockito.mock(RangerService.class));
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		mockValidateGrantRevokeRequest();
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.isUserRangerAdmin(Mockito.anyString())).thenReturn(true);
		RESTResponse restResponse = null;
		try {
			restResponse = serviceREST.secureRevokeAccess(serviceName,
					revokeRequest, request);
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		assert restResponse != null;
		assert restResponse.getStatusCode() == RESTResponse.STATUS_SUCCESS;
	}

	@Test
	public void test66ApplyPolicy(){
		ServiceREST serviceRESTSpy = Mockito.spy(serviceREST);
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		RangerPolicy policy = rangerPolicy();
		Mockito.doReturn(policy).when(serviceRESTSpy).createPolicy(Mockito.any(RangerPolicy.class), eq(null));
		RangerPolicy returnedPolicy = serviceRESTSpy.applyPolicy(policy, request);
		assert returnedPolicy != null;
		assert returnedPolicy.getId().equals(policy.getId());
		assert returnedPolicy.getName().equals(policy.getName());
	}

	@Test
	public void test67ResetPolicyCacheForAdmin(){
		boolean res = true;
		String serviceName = "HDFS_1";
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		RangerService rangerService = rangerService();
		try {
			Mockito.when(svcStore.getServiceByName(serviceName)).thenReturn(rangerService);
		} catch (Exception e) {
		}
		Mockito.when(svcStore.resetPolicyCache(serviceName)).thenReturn(res);
		boolean isReset = serviceREST.resetPolicyCache(serviceName);
		assert isReset == res;
		try {
			Mockito.verify(svcStore).getServiceByName(serviceName);
		} catch (Exception e) {
		}
	}

	@Test
	public void test68ResetPolicyCacheAll(){
		boolean res = true;
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(svcStore.resetPolicyCache(null)).thenReturn(res);
		boolean isReset = serviceREST.resetPolicyCacheAll();
		assert isReset == res;
	}

	@Test
	public void test69DeletePolicyDeltas() {
		int val = 1;
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		serviceREST.deletePolicyDeltas(val, request);
		Mockito.verify(svcStore).resetPolicyUpdateLog(Mockito.anyInt(), Mockito.anyInt());
	}

	@Test
	public void test70PurgeEmptyPolicies() {
		ServiceREST serviceRESTSpy = Mockito.spy(serviceREST);
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		String serviceName = "HDFS_1";
		try {
			Mockito.when(svcStore.getServiceByName(Mockito.anyString())).thenReturn(Mockito.mock(RangerService.class));
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		try {
			Mockito.when(svcStore.getServicePolicies(Mockito.anyString(), Mockito.anyLong())).thenReturn(servicePolicies());
		} catch (Exception e) {
			throw new RuntimeException(e);
		}
		serviceRESTSpy.purgeEmptyPolicies(serviceName, request);
		Mockito.verify(serviceRESTSpy, Mockito.never()).deletePolicy(Mockito.anyLong());
	}

	@Test
	public void test71DeleteClusterServices(){
		String clusterName = "cluster1";
		List<Long> idsToDelete = createLongList();
		Mockito.when(daoManager.getXXServiceConfigMap().findServiceIdsByClusterName(Mockito.anyString())).
				thenReturn(idsToDelete);
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		Mockito.when(validatorFactory.getServiceValidator(svcStore))
				.thenReturn(serviceValidator);
		Mockito.when(daoManager.getXXService().getById(Mockito.anyLong())).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(
				xServiceDef);
		ResponseEntity<List<ServiceDeleteResponse>> deletedResponse = serviceREST.deleteClusterServices(clusterName);
		assert deletedResponse.getStatusCode() == HttpStatus.OK;
		assert deletedResponse.getBody() != null;
		for (ServiceDeleteResponse response : deletedResponse.getBody()) {
			assert response.getIsDeleted();
		}
	}

	@Test
	public void test72updatePolicyWithPolicyIdIsNull() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		Long policyId = rangerPolicy.getId();
		rangerPolicy.setId(null);
		String userName = "admin";

		Set<String> userGroupsList = new HashSet<String>();
		userGroupsList.add("group1");
		userGroupsList.add("group2");

		List<RangerAccessTypeDef> rangerAccessTypeDefList = new ArrayList<RangerAccessTypeDef>();
		RangerAccessTypeDef rangerAccessTypeDefObj = new RangerAccessTypeDef();
		rangerAccessTypeDefObj.setLabel("Read");
		rangerAccessTypeDefObj.setName("read");
		rangerAccessTypeDefObj.setRbKeyLabel(null);
		rangerAccessTypeDefList.add(rangerAccessTypeDefObj);
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);

		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(
			policyValidator);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(Mockito.anyString())).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		RangerPolicy dbRangerPolicy = serviceREST.updatePolicy(rangerPolicy, policyId);
		Assert.assertNull(dbRangerPolicy);
		Mockito.verify(validatorFactory).getPolicyValidator(svcStore);
	}

	@Test
	public void test72updatePolicyWithInvalidPolicyId() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		String userName = "admin";

		Set<String> userGroupsList = new HashSet<String>();
		userGroupsList.add("group1");
		userGroupsList.add("group2");

		List<RangerAccessTypeDef> rangerAccessTypeDefList = new ArrayList<RangerAccessTypeDef>();
		RangerAccessTypeDef rangerAccessTypeDefObj = new RangerAccessTypeDef();
		rangerAccessTypeDefObj.setLabel("Read");
		rangerAccessTypeDefObj.setName("read");
		rangerAccessTypeDefObj.setRbKeyLabel(null);
		rangerAccessTypeDefList.add(rangerAccessTypeDefObj);
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);

		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean())).thenThrow(new WebApplicationException());
		thrown.expect(WebApplicationException.class);
		RangerPolicy dbRangerPolicy = serviceREST.updatePolicy(rangerPolicy, -11L);
		Assert.assertNull(dbRangerPolicy);
		Mockito.verify(validatorFactory).getPolicyValidator(svcStore);
	}

	@Test
	public void test73updateServiceDefWhenIdIsNull() throws Exception {
		RangerServiceDef rangerServiceDef = rangerServiceDef();
		Long id = rangerServiceDef.getId();
		rangerServiceDef.setId(null);

		Mockito.when(validatorFactory.getServiceDefValidator(svcStore))
			.thenReturn(serviceDefValidator);

		Mockito.when(
			svcStore.updateServiceDef((RangerServiceDef) Mockito
				.any())).thenReturn(rangerServiceDef);

		RangerServiceDef dbRangerServiceDef = serviceREST
			.updateServiceDef(rangerServiceDef, rangerServiceDef.getId());
		Assert.assertNotNull(dbRangerServiceDef);
		Assert.assertEquals(dbRangerServiceDef, rangerServiceDef);
		Assert.assertEquals(dbRangerServiceDef.getId(),
			rangerServiceDef.getId());
		Assert.assertEquals(dbRangerServiceDef.getName(),
			rangerServiceDef.getName());
		Assert.assertEquals(dbRangerServiceDef.getImplClass(),
			rangerServiceDef.getImplClass());
		Assert.assertEquals(dbRangerServiceDef.getLabel(),
			rangerServiceDef.getLabel());
		Assert.assertEquals(dbRangerServiceDef.getDescription(),
			rangerServiceDef.getDescription());
		Assert.assertEquals(dbRangerServiceDef.getRbKeyDescription(),
			rangerServiceDef.getRbKeyDescription());
		Assert.assertEquals(dbRangerServiceDef.getUpdatedBy(),
			rangerServiceDef.getUpdatedBy());
		Assert.assertEquals(dbRangerServiceDef.getUpdateTime(),
			rangerServiceDef.getUpdateTime());
		Assert.assertEquals(dbRangerServiceDef.getVersion(),
			rangerServiceDef.getVersion());
		Assert.assertEquals(dbRangerServiceDef.getConfigs(),
			rangerServiceDef.getConfigs());

		Mockito.verify(validatorFactory).getServiceDefValidator(svcStore);
		Mockito.verify(svcStore).updateServiceDef(rangerServiceDef);
	}
	@Test
	public void test74updateServiceDefWithInvalidDefId() throws Exception {
		RangerServiceDef rangerServiceDef = rangerServiceDef();

		Mockito.when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean())).thenThrow(new WebApplicationException());
		thrown.expect(WebApplicationException.class);

		RangerServiceDef dbRangerServiceDef = serviceREST
			.updateServiceDef(rangerServiceDef, -1L);
		Assert.assertNotNull(dbRangerServiceDef);
		Assert.assertEquals(dbRangerServiceDef, rangerServiceDef);
		Assert.assertEquals(dbRangerServiceDef.getId(),
			rangerServiceDef.getId());
		Assert.assertEquals(dbRangerServiceDef.getName(),
			rangerServiceDef.getName());
		Assert.assertEquals(dbRangerServiceDef.getImplClass(),
			rangerServiceDef.getImplClass());
		Assert.assertEquals(dbRangerServiceDef.getLabel(),
			rangerServiceDef.getLabel());
		Assert.assertEquals(dbRangerServiceDef.getDescription(),
			rangerServiceDef.getDescription());
		Assert.assertEquals(dbRangerServiceDef.getRbKeyDescription(),
			rangerServiceDef.getRbKeyDescription());
		Assert.assertEquals(dbRangerServiceDef.getUpdatedBy(),
			rangerServiceDef.getUpdatedBy());
		Assert.assertEquals(dbRangerServiceDef.getUpdateTime(),
			rangerServiceDef.getUpdateTime());
		Assert.assertEquals(dbRangerServiceDef.getVersion(),
			rangerServiceDef.getVersion());
		Assert.assertEquals(dbRangerServiceDef.getConfigs(),
			rangerServiceDef.getConfigs());

		Mockito.verify(validatorFactory).getServiceDefValidator(svcStore);
		Mockito.verify(svcStore).updateServiceDef(rangerServiceDef);
	}

	@Test
	public void test75GetPolicyByGUIDAndServiceNameAndZoneName() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		RangerService rangerService = rangerService();
		String serviceName = rangerService.getName();
		String zoneName = "zone-1";
		String userName = "admin";
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(Mockito.anyString())).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		Mockito.when(svcStore.getPolicy(rangerPolicy.getGuid(), serviceName, zoneName)).thenReturn(rangerPolicy);
		RangerPolicy dbRangerPolicy = serviceREST.getPolicyByGUIDAndServiceNameAndZoneName(rangerPolicy.getGuid(), serviceName, zoneName);
		Assert.assertNotNull(dbRangerPolicy);
		Assert.assertEquals(dbRangerPolicy.getId(), rangerPolicy.getId());
		Mockito.verify(svcStore).getPolicy(rangerPolicy.getGuid(), serviceName, zoneName);
	}

	@Test
	public void test76GetPolicyByGUID() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		String userName = "admin";

		Set<String> userGroupsList = new HashSet<String>();
		userGroupsList.add("group1");
		userGroupsList.add("group2");

		List<RangerAccessTypeDef> rangerAccessTypeDefList = new ArrayList<RangerAccessTypeDef>();
		RangerAccessTypeDef rangerAccessTypeDefObj = new RangerAccessTypeDef();
		rangerAccessTypeDefObj.setLabel("Read");
		rangerAccessTypeDefObj.setName("read");
		rangerAccessTypeDefObj.setRbKeyLabel(null);
		rangerAccessTypeDefList.add(rangerAccessTypeDefObj);
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(Mockito.anyString())).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		Mockito.when(svcStore.getPolicy(rangerPolicy.getGuid(), null, null)).thenReturn(rangerPolicy);
		RangerPolicy dbRangerPolicy = serviceREST.getPolicyByGUIDAndServiceNameAndZoneName(rangerPolicy.getGuid(), null, null);
		Assert.assertNotNull(dbRangerPolicy);
		Assert.assertEquals(dbRangerPolicy.getId(), rangerPolicy.getId());
		Mockito.verify(svcStore).getPolicy(rangerPolicy.getGuid(), null, null);
	}

	@Test
	public void test76DeletePolicyByGUIDAndServiceNameAndZoneName() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		RangerService rangerService = rangerService();
		String serviceName = rangerService.getName();
		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(policyValidator);
		String zoneName = "zone-1";
		String userName = "admin";
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(Mockito.anyString())).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		Mockito.when(svcStore.getPolicy(Id)).thenReturn(rangerPolicy);
		Mockito.when(svcStore.getPolicy(rangerPolicy.getGuid(), serviceName, zoneName)).thenReturn(rangerPolicy);
		serviceREST.deletePolicyByGUIDAndServiceNameAndZoneName(rangerPolicy.getGuid(), serviceName, zoneName);
		Mockito.verify(validatorFactory).getPolicyValidator(svcStore);
		Mockito.verify(svcStore).getPolicy(rangerPolicy.getGuid(), serviceName, zoneName);
	}

	@Test
	public void test77DeletePolicyByGUID() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		Mockito.when(validatorFactory.getPolicyValidator(svcStore)).thenReturn(policyValidator);
		String userName = "admin";
		XXServiceDef xServiceDef = serviceDef();
		XXService xService = xService();
		XXServiceDefDao xServiceDefDao = Mockito.mock(XXServiceDefDao.class);
		XXServiceDao xServiceDao = Mockito.mock(XXServiceDao.class);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);
		Mockito.when(daoManager.getXXService()).thenReturn(xServiceDao);
		Mockito.when(xServiceDao.findByName(Mockito.anyString())).thenReturn(xService);
		Mockito.when(daoManager.getXXServiceDef()).thenReturn(xServiceDefDao);
		Mockito.when(xServiceDefDao.getById(xService.getType())).thenReturn(xServiceDef);
		Mockito.when(svcStore.getPolicy(Id)).thenReturn(rangerPolicy);
		Mockito.when(svcStore.getPolicy(rangerPolicy.getGuid(), null, null)).thenReturn(rangerPolicy);
		serviceREST.deletePolicyByGUIDAndServiceNameAndZoneName(rangerPolicy.getGuid(), null, null);
		Mockito.verify(validatorFactory).getPolicyValidator(svcStore);
		Mockito.verify(svcStore).getPolicy(rangerPolicy.getGuid(), null, null);
	}

	@Test
	public void test78ResetPolicyCacheByServiceNameForServiceAdmin() {
		boolean isAdmin = false;
		boolean res = true;
		RangerService rangerService = rangerService();
		String serviceName = rangerService.getName();
		Mockito.when(bizUtil.isAdmin()).thenReturn(isAdmin);
		String userName = "admin";
		Mockito.when(bizUtil.getCurrentUserLoginId()).thenReturn(userName);
		try {
			Mockito.when(svcStore.getServiceByName(serviceName)).thenReturn(rangerService);
		} catch (Exception e) {
		}
		Mockito.when(bizUtil.isUserServiceAdmin(Mockito.any(RangerService.class), Mockito.anyString())).thenReturn(true);
		try {
			Mockito.when(svcStore.resetPolicyCache(serviceName)).thenReturn(true);
		} catch (Exception e) {
		}
		boolean isReset =serviceREST.resetPolicyCache(serviceName);
		assert isReset == res;
		Mockito.verify(bizUtil).isAdmin();
		Mockito.verify(bizUtil).isUserServiceAdmin(Mockito.any(RangerService.class),  Mockito.anyString());
		try {
			Mockito.verify(svcStore).getServiceByName(serviceName);
		} catch (Exception e) {
		}
		try {
			Mockito.verify(svcStore).resetPolicyCache(serviceName);
		} catch (Exception e) {
		}

	}

	@Test
	public void test79ResetPolicyCacheWhenServiceNameIsInvalid(){
		String serviceName = "HDFS_1";
		try {
			Mockito.when(svcStore.getServiceByName(serviceName)).thenReturn(null);
		} catch (Exception e) {
		}
		Mockito.when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean())).thenThrow(new WebApplicationException());
		thrown.expect(WebApplicationException.class);
		serviceREST.resetPolicyCache(serviceName);
		Mockito.verify(restErrorUtil).createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean());
	}

	@Test
	public void test80GetPolicyByNameAndServiceNameWithZoneName() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		RangerService rangerService = rangerService();
		XXPolicy xxPolicy = new XXPolicy();
		String serviceName = rangerService.getName();
		String policyName = rangerPolicy.getName();
		String zoneName = "zone-1";
		XXPolicyDao xXPolicyDao = Mockito.mock(XXPolicyDao.class);
		Mockito.when(daoManager.getXXPolicy()).thenReturn(xXPolicyDao);
		Mockito.when(daoManager.getXXPolicy().findPolicy(policyName,serviceName,zoneName)).thenReturn(xxPolicy);
		Mockito.when(policyService.getPopulatedViewObject(xxPolicy)).thenReturn(rangerPolicy);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		RangerPolicy dbRangerPolicy = serviceREST.getPolicyByName(serviceName, policyName, zoneName);
		Assert.assertNotNull(dbRangerPolicy);
		Assert.assertEquals(dbRangerPolicy, rangerPolicy);
		Assert.assertEquals(dbRangerPolicy.getId(), rangerPolicy.getId());
		Assert.assertEquals(dbRangerPolicy.getName(), rangerPolicy.getName());
	}

	@Test
	public void test81GetPolicyByNameAndServiceNameWithZoneNameIsNull() throws Exception {
		RangerPolicy rangerPolicy = rangerPolicy();
		RangerService rangerService = rangerService();
		XXPolicy xxPolicy = new XXPolicy();
		String serviceName = rangerService.getName();
		String policyName = rangerPolicy.getName();
		XXPolicyDao xXPolicyDao = Mockito.mock(XXPolicyDao.class);
		Mockito.when(daoManager.getXXPolicy()).thenReturn(xXPolicyDao);
		Mockito.when(daoManager.getXXPolicy().findPolicy(policyName,serviceName,null)).thenReturn(xxPolicy);
		Mockito.when(policyService.getPopulatedViewObject(xxPolicy)).thenReturn(rangerPolicy);
		Mockito.when(bizUtil.isAdmin()).thenReturn(true);
		RangerPolicy dbRangerPolicy = serviceREST.getPolicyByName(serviceName, policyName, null);
		Assert.assertNotNull(dbRangerPolicy);
		Assert.assertEquals(dbRangerPolicy, rangerPolicy);
		Assert.assertEquals(dbRangerPolicy.getId(), rangerPolicy.getId());
		Assert.assertEquals(dbRangerPolicy.getName(), rangerPolicy.getName());
	}

    @Test
    public void test82ServiceAccountViewers() throws Exception {
        HttpServletRequest      request = Mockito.mock(HttpServletRequest.class);
        RangerServiceHeaderInfo devHdfs = new RangerServiceHeaderInfo(1L, "dev_hdfs", "Dev HDFS", "hdfs");

        devHdfs.setServiceAccountUsers(Collections.singleton("hdfs"));
        devHdfs.setServiceAccountGroups(Collections.singleton("hadoop"));

        List<RangerServiceHeaderInfo> serviceHeaders = Collections.singletonList(devHdfs);

        Mockito.when(daoManager.getXXService().findServiceHeaders()).thenReturn(serviceHeaders);
        Mockito.when(bizUtil.hasAccess(Mockito.any(), Mockito.any())).thenReturn(true);
        Mockito.when(bizUtil.hasServiceAccountInfoAccess()).thenReturn(false);

        List<RangerServiceHeaderInfo> result = serviceREST.getServiceHeaders(request);
        Assert.assertNotNull(result);
        Assert.assertEquals(1, result.size());

        RangerServiceHeaderInfo res1 = result.get(0);

        Assert.assertEquals("dev_hdfs", res1.getName());
        Assert.assertEquals("hdfs", res1.getType());
        Assert.assertNull(res1.getServiceAccountUsers());
        Assert.assertNull(res1.getServiceAccountGroups());
    }

	@Test
	public void test155DownloadBlockedWhenUnauthenticatedAndFlagFalse() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		RangerContextHolder.setSecurityContext(null);                       // no session; flag=false (mock default)
		Mockito.doCallRealMethod().when(bizUtil).failUnauthenticatedDownloadIfNotAllowed();
		Mockito.when(restErrorUtil.createRESTException(Mockito.anyInt(), Mockito.anyString(), Mockito.anyBoolean()))
				.thenReturn(new WebApplicationException());
		Assert.assertThrows(WebApplicationException.class, () -> serviceREST.getServicePoliciesIfUpdated("HDFS_1",
				1L, 0L, "1", "", "", false, capabilityVector, request));
	}

	@Test
	public void test156GrantBlockedWhenUnauthenticatedAndFlagFalse() throws Exception {
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		GrantRevokeRequest grantRequest = createValidGrantRevokeRequest();
		Mockito.when(serviceUtil.isValidateHttpsAuthentication("HDFS_1", request)).thenReturn(true); // enter the guarded block
		Mockito.doCallRealMethod().when(bizUtil).failUnauthenticatedIfNotAllowed();
		RangerContextHolder.setSecurityContext(null);
		Mockito.when(restErrorUtil.createRESTException(Mockito.anyString())).thenReturn(new WebApplicationException());
		Assert.assertThrows(WebApplicationException.class, () -> serviceREST.grantAccess("HDFS_1", grantRequest, request));
	}

	@Test
	public void test157UpdateServiceRejectsTypeChange() throws Exception {
		RangerService service = rangerService();
		service.setType("kms");
		HttpServletRequest request = Mockito.mock(HttpServletRequest.class);
		RangerService storedService = rangerService();

		Mockito.when(svcStore.getService(storedService.getId())).thenReturn(storedService);
		Mockito.when(restErrorUtil.createRESTException("Service type cannot be changed on update", MessageEnums.DATA_NOT_UPDATABLE))
				.thenThrow(new WebApplicationException());

		Assert.assertThrows(WebApplicationException.class, () -> serviceREST.updateService(service, request));

		Mockito.verify(restErrorUtil).createRESTException("Service type cannot be changed on update", MessageEnums.DATA_NOT_UPDATABLE);
		Mockito.verify(svcStore, Mockito.never()).updateService(Mockito.any(), Mockito.any());
	}
}
