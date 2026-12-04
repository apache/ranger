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
package org.apache.ranger.biz;

import org.apache.ranger.common.ContextUtil;
import org.apache.ranger.common.MessageEnums;
import org.apache.ranger.common.PropertiesUtil;
import org.apache.ranger.common.RESTErrorUtil;
import org.apache.ranger.common.RangerCommonEnums;
import org.apache.ranger.common.RangerConstants;
import org.apache.ranger.common.RangerSuperUserConfig;
import org.apache.ranger.common.SearchCriteria;
import org.apache.ranger.common.SearchUtil;
import org.apache.ranger.common.StringUtil;
import org.apache.ranger.common.UserSessionBase;
import org.apache.ranger.db.RangerDaoManager;
import org.apache.ranger.db.XXGroupPermissionDao;
import org.apache.ranger.db.XXModuleDefDao;
import org.apache.ranger.db.XXPortalUserDao;
import org.apache.ranger.db.XXPortalUserRoleDao;
import org.apache.ranger.db.XXUserDao;
import org.apache.ranger.db.XXUserPermissionDao;
import org.apache.ranger.entity.XXGroupPermission;
import org.apache.ranger.entity.XXModuleDef;
import org.apache.ranger.entity.XXPortalUser;
import org.apache.ranger.entity.XXPortalUserRole;
import org.apache.ranger.entity.XXUser;
import org.apache.ranger.entity.XXUserPermission;
import org.apache.ranger.security.context.RangerContextHolder;
import org.apache.ranger.security.context.RangerSecurityContext;
import org.apache.ranger.service.XGroupPermissionService;
import org.apache.ranger.service.XPortalUserService;
import org.apache.ranger.service.XUserPermissionService;
import org.apache.ranger.view.VXGroupPermission;
import org.apache.ranger.view.VXPasswordChange;
import org.apache.ranger.view.VXPortalUser;
import org.apache.ranger.view.VXPortalUserList;
import org.apache.ranger.view.VXResponse;
import org.apache.ranger.view.VXString;
import org.apache.ranger.view.VXUserPermission;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;

import javax.persistence.EntityManager;
import javax.persistence.Query;
import javax.servlet.http.HttpServletResponse;
import javax.ws.rs.WebApplicationException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CopyOnWriteArraySet;

import static org.junit.jupiter.api.Assertions.assertThrows;

@ExtendWith(MockitoExtension.class)
@TestMethodOrder(MethodOrderer.MethodName.class)
public class TestUserMgr {
    private static       Long              userId      = 1L;
    private static final String            userLoginID = "testuser";
    @InjectMocks
    UserMgr userMgr = new UserMgr();
    @Mock
    VXPortalUser vxPortalUser;
    @Mock
    RangerDaoManager daoManager;
    @Mock
    RESTErrorUtil restErrorUtil;
    @Mock
    ContextUtil contextUtil;
    @Mock
    StringUtil stringUtil;
    @Mock
    SearchUtil searchUtil;
    @Mock
    RangerBizUtil rangerBizUtil;
    @Mock
    XUserPermissionService xUserPermissionService;
    @Mock
    XGroupPermissionService xGroupPermissionService;
    @Mock
    SessionMgr sessionMgr;
    @Mock
    XUserMgr xUserMgr;
    @Mock
    XPortalUserService xPortalUserService;

    public void setup() {
        RangerSecurityContext context = new RangerSecurityContext();
        context.setUserSession(new UserSessionBase());
        RangerContextHolder.setSecurityContext(context);
        UserSessionBase currentUserSession = ContextUtil.getCurrentUserSession();
        currentUserSession.setUserAdmin(true);
    }

    public void setupKeyAdmin() {
        RangerSecurityContext context = new RangerSecurityContext();
        context.setUserSession(new UserSessionBase());
        RangerContextHolder.setSecurityContext(context);
        UserSessionBase currentUserSession = ContextUtil.getCurrentUserSession();
        XXPortalUser    userKeyAdmin       = new XXPortalUser();
        userKeyAdmin.setId(userProfile().getId());
        userKeyAdmin.setLoginId(userProfile().getLoginId());
        currentUserSession.setXXPortalUser(userKeyAdmin);
        currentUserSession.setKeyAdmin(true);
    }

    public void setupUser() {
        RangerSecurityContext context = new RangerSecurityContext();
        context.setUserSession(new UserSessionBase());
        RangerContextHolder.setSecurityContext(context);
        UserSessionBase currentUserSession = ContextUtil.getCurrentUserSession();
        XXPortalUser    user               = new XXPortalUser();
        user.setId(userProfile().getId());
        user.setLoginId(userProfile().getLoginId());
        currentUserSession.setXXPortalUser(user);
    }

    public void setupRangerUserSyncUser() {
        RangerSecurityContext context = new RangerSecurityContext();
        context.setUserSession(new UserSessionBase());
        RangerContextHolder.setSecurityContext(context);
        UserSessionBase currentUserSession = ContextUtil.getCurrentUserSession();
        XXPortalUser    user               = new XXPortalUser();
        user.setId(1L);
        user.setLoginId("rangerusersync");
        user.setEmailAddress("test@test.com");
        currentUserSession.setXXPortalUser(user);
        currentUserSession.setUserAdmin(true);
    }

    @AfterEach
    public void destroySession() {
        RangerSecurityContext context = new RangerSecurityContext();
        context.setUserSession(null);
        RangerContextHolder.setSecurityContext(context);
    }

    @Test
    public void test01CreateUser() {
        setup();
        XXPortalUserDao     userDao = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);

        VXPortalUser userProfile = userProfile();

        Collection<String> userRoleList = new ArrayList<>();
        userRoleList.add("ROLE_USER");

        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        user.setPassword(userProfile.getPassword());
        user.setUserSource(userProfile.getUserSource());
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(user.getId());
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.create(Mockito.any())).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByUserId(userId)).thenReturn(list);
        Mockito.doNothing().when(rangerBizUtil).blockAuditorRoleUser();
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        XXPortalUser dbxxPortalUser = userMgr.createUser(userProfile, 1, userRoleList);
        Assertions.assertNotNull(dbxxPortalUser);
        userId = dbxxPortalUser.getId();

        Assertions.assertEquals(userId, dbxxPortalUser.getId());
        Assertions.assertEquals(userProfile.getFirstName(), dbxxPortalUser.getFirstName());
        Assertions.assertEquals(userProfile.getFirstName(), dbxxPortalUser.getFirstName());
        Assertions.assertEquals(userProfile.getLastName(), dbxxPortalUser.getLastName());
        Assertions.assertEquals(userProfile.getLoginId(), dbxxPortalUser.getLoginId());
        Assertions.assertEquals(userProfile.getEmailAddress(), dbxxPortalUser.getEmailAddress());
        Assertions.assertEquals(userProfile.getPassword(), dbxxPortalUser.getPassword());

        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUser();
        Mockito.verify(daoManager).getXXPortalUserRole();
    }

    @Test
    public void test02CreateUser() {
        setup();
        XXPortalUserDao     userDao = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);

        VXPortalUser       userProfile  = userProfile();
        Collection<String> userRoleList = new ArrayList<>();
        userRoleList.add("ROLE_USER");
        userProfile.setUserRoleList(userRoleList);

        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        user.setPassword(userProfile.getPassword());
        user.setUserSource(userProfile.getUserSource());
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(user.getId());
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.create(Mockito.any())).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByUserId(userId)).thenReturn(list);
        Mockito.doNothing().when(rangerBizUtil).blockAuditorRoleUser();
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        XXPortalUser dbxxPortalUser = userMgr.createUser(userProfile, 1);
        userId = dbxxPortalUser.getId();

        Assertions.assertNotNull(dbxxPortalUser);
        Assertions.assertEquals(userId, dbxxPortalUser.getId());
        Assertions.assertEquals(userProfile.getFirstName(), dbxxPortalUser.getFirstName());
        Assertions.assertEquals(userProfile.getFirstName(), dbxxPortalUser.getFirstName());
        Assertions.assertEquals(userProfile.getLastName(), dbxxPortalUser.getLastName());
        Assertions.assertEquals(userProfile.getLoginId(), dbxxPortalUser.getLoginId());
        Assertions.assertEquals(userProfile.getEmailAddress(), dbxxPortalUser.getEmailAddress());
        Assertions.assertEquals(userProfile.getPassword(), dbxxPortalUser.getPassword());

        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUser();
        Mockito.verify(daoManager).getXXPortalUserRole();
    }

    @Test
    public void test03ChangePasswordAsAdmin() {
        setup();
        XXPortalUserDao userDao     = Mockito.mock(XXPortalUserDao.class);
        VXPortalUser    userProfile = userProfile();

        VXPasswordChange pwdChange = new VXPasswordChange();
        pwdChange.setId(userProfile.getId());
        pwdChange.setLoginId(userProfile.getLoginId());
        pwdChange.setOldPassword(userProfile.getPassword());
        pwdChange.setEmailAddress(userProfile.getEmailAddress());
        pwdChange.setUpdPassword(userProfile.getPassword());

        XXPortalUser user = new XXPortalUser();

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.nullable(String.class))).thenReturn(user);

        XXPortalUserRoleDao xPortalUserRoleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(xPortalUserRoleDao);
        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        XXPortalUserRole       xxPortalUserRole    = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.changePassword(pwdChange);
        });

        XXPortalUser user2 = new XXPortalUser();
        user2.setId(userId);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user2);
        VXPasswordChange invalidpwdChange = new VXPasswordChange();
        invalidpwdChange.setId(userProfile.getId());
        invalidpwdChange.setLoginId(userProfile.getLoginId());
        invalidpwdChange.setOldPassword("invalidOldPassword");
        invalidpwdChange.setEmailAddress(userProfile.getEmailAddress());
        invalidpwdChange.setUpdPassword(userProfile.getPassword());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.changePassword(invalidpwdChange);
        });

        XXPortalUser externalUser = new XXPortalUser();
        externalUser.setUserSource(RangerCommonEnums.USER_EXTERNAL);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(externalUser);
        VXResponse vXResponse = new VXResponse();
        vXResponse.setStatusCode(HttpServletResponse.SC_FORBIDDEN);
        vXResponse.setMsgDesc("SECURITY:changePassword().Ranger External Users cannot change password. LoginId=" + pwdChange.getLoginId());
        Mockito.when(restErrorUtil.generateRESTException(Mockito.any())).thenReturn(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.changePassword(pwdChange);
        });
    }

    @Test
    public void test04ChangePasswordAsKeyAdmin() {
        setupKeyAdmin();
        XXPortalUserDao userDao     = Mockito.mock(XXPortalUserDao.class);
        VXPortalUser    userProfile = userProfile();

        VXPasswordChange pwdChange = new VXPasswordChange();
        pwdChange.setId(userProfile.getId());
        pwdChange.setLoginId(userProfile.getLoginId());
        pwdChange.setOldPassword(userProfile.getPassword());
        pwdChange.setEmailAddress(userProfile.getEmailAddress());
        pwdChange.setUpdPassword(userProfile.getPassword());

        XXPortalUser userKeyAdmin = new XXPortalUser();
        userKeyAdmin.setId(userProfile.getId());
        userKeyAdmin.setLoginId(userProfile.getLoginId());
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(userKeyAdmin);
        Mockito.when(stringUtil.equals(Mockito.anyString(), Mockito.nullable(String.class))).thenReturn(true);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(stringUtil.validatePassword(Mockito.anyString(), Mockito.any(String[].class))).thenReturn(true);

        XXPortalUserRoleDao xPortalUserRoleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(xPortalUserRoleDao);
        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        XXPortalUserRole       xxPortalUserRole    = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(xPortalUserRoleList);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        List<XXUserPermission>  xUserPermissionsList = new ArrayList<>();
        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);
        VXResponse dbVXResponse = userMgr.changePassword(pwdChange);
        Assertions.assertNotNull(dbVXResponse);
        Assertions.assertEquals(userProfile.getStatus(), dbVXResponse.getStatusCode());

        Mockito.verify(stringUtil).equals(Mockito.anyString(), Mockito.nullable(String.class));
        Mockito.verify(stringUtil).validatePassword(Mockito.anyString(), Mockito.any(String[].class));
    }

    @Test
    public void test05ChangePasswordAsUser() {
        setupUser();
        XXPortalUserDao userDao     = Mockito.mock(XXPortalUserDao.class);
        VXPortalUser    userProfile = userProfile();

        VXPasswordChange pwdChange = new VXPasswordChange();
        pwdChange.setId(userProfile.getId());
        pwdChange.setLoginId(userProfile.getLoginId());
        pwdChange.setOldPassword(userProfile.getPassword());
        pwdChange.setEmailAddress(userProfile.getEmailAddress());
        pwdChange.setUpdPassword(userProfile.getPassword());

        XXPortalUser user = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        Mockito.when(stringUtil.equals(Mockito.anyString(), Mockito.nullable(String.class))).thenReturn(true);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(stringUtil.validatePassword(Mockito.anyString(), Mockito.any(String[].class))).thenReturn(true);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        XXPortalUserRoleDao xPortalUserRoleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(xPortalUserRoleDao);
        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        XXPortalUserRole       xxPortalUserRole    = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        List<XXUserPermission>  xUserPermissionsList = new ArrayList<>();
        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(xPortalUserRoleList);

        VXResponse dbVXResponse = userMgr.changePassword(pwdChange);
        Assertions.assertNotNull(dbVXResponse);
        Assertions.assertEquals(userProfile.getStatus(), dbVXResponse.getStatusCode());

        Mockito.verify(stringUtil).equals(Mockito.anyString(), Mockito.nullable(String.class));
        Mockito.verify(stringUtil).validatePassword(Mockito.anyString(), Mockito.any(String[].class));
    }

    @Test
    public void test06ChangeEmailAddressAsAdmin() {
        setup();
        XXPortalUserDao      userDao             = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao  roleDao             = Mockito.mock(XXPortalUserRoleDao.class);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);
        XXModuleDefDao       xModuleDefDao       = Mockito.mock(XXModuleDefDao.class);

        XXModuleDef xModuleDef = new XXModuleDef();
        xModuleDef.setUpdatedByUserId(userId);
        xModuleDef.setAddedByUserId(userId);
        xModuleDef.setCreateTime(new Date());
        xModuleDef.setId(userId);
        xModuleDef.setModule("Policy manager");
        xModuleDef.setUpdateTime(new Date());
        xModuleDef.setUrl("/policy manager");

        VXPortalUser userProfile = userProfile();

        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);
        user.setUserSource(userProfile.getUserSource());
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());

        VXPasswordChange changeEmail = new VXPasswordChange();
        changeEmail.setEmailAddress("testuser@test.com");
        changeEmail.setId(user.getId());
        changeEmail.setLoginId(user.getLoginId());
        changeEmail.setOldPassword(userProfile.getPassword());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        List<XXUserPermission> xUserPermissionsList = new ArrayList<>();
        XXUserPermission       xUserPermissionObj   = new XXUserPermission();
        xUserPermissionObj.setAddedByUserId(userId);
        xUserPermissionObj.setCreateTime(new Date());
        xUserPermissionObj.setId(userId);
        xUserPermissionObj.setIsAllowed(1);
        xUserPermissionObj.setModuleId(1L);
        xUserPermissionObj.setUpdatedByUserId(userId);
        xUserPermissionObj.setUpdateTime(new Date());
        xUserPermissionObj.setUserId(userId);
        xUserPermissionsList.add(xUserPermissionObj);

        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        XXGroupPermission       xGroupPermissionObj  = new XXGroupPermission();
        xGroupPermissionObj.setAddedByUserId(userId);
        xGroupPermissionObj.setCreateTime(new Date());
        xGroupPermissionObj.setId(userId);
        xGroupPermissionObj.setIsAllowed(1);
        xGroupPermissionObj.setModuleId(1L);
        xGroupPermissionObj.setUpdatedByUserId(userId);
        xGroupPermissionObj.setUpdateTime(new Date());
        xGroupPermissionObj.setGroupId(userId);
        xGroupPermissionList.add(xGroupPermissionObj);

        VXUserPermission userPermission = new VXUserPermission();
        userPermission.setId(1L);
        userPermission.setIsAllowed(1);
        userPermission.setModuleId(1L);
        userPermission.setUserId(userId);
        userPermission.setUserName("xyz");
        userPermission.setOwner("admin");

        VXGroupPermission groupPermission = new VXGroupPermission();
        groupPermission.setId(1L);
        groupPermission.setIsAllowed(1);
        groupPermission.setModuleId(1L);
        groupPermission.setGroupId(userId);
        groupPermission.setGroupName("xyz");
        groupPermission.setOwner("admin");

        Mockito.when(stringUtil.validateEmail(Mockito.anyString())).thenReturn(true);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(list);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);
        Mockito.when(xGroupPermissionService.populateViewBean(xGroupPermissionObj)).thenReturn(groupPermission);
        Mockito.when(xUserPermissionService.populateViewBean(xUserPermissionObj)).thenReturn(userPermission);
        Mockito.when(daoManager.getXXModuleDef()).thenReturn(xModuleDefDao);
        Mockito.when(xModuleDefDao.findByModuleId(Mockito.anyLong())).thenReturn(xModuleDef);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        XXPortalUserRoleDao xPortalUserRoleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(xPortalUserRoleDao);
        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(xPortalUserRoleList);
        Mockito.when(daoManager.getXXModuleDef()).thenReturn(xModuleDefDao);
        Mockito.when(xModuleDefDao.findByModuleId(Mockito.anyLong())).thenReturn(xModuleDef);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.changeEmailAddress(user, changeEmail);
        });
    }

    @Test
    public void test07ChangeEmailAddressAsKeyAdmin() {
        setupKeyAdmin();
        XXPortalUserDao     userDao     = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao     = Mockito.mock(XXPortalUserRoleDao.class);
        VXPortalUser        userProfile = userProfile();

        XXPortalUser userKeyAdmin = new XXPortalUser();
        userKeyAdmin.setEmailAddress(userProfile.getEmailAddress());
        userKeyAdmin.setFirstName(userProfile.getFirstName());
        userKeyAdmin.setLastName(userProfile.getLastName());
        userKeyAdmin.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        userKeyAdmin.setPassword(encryptedPwd);
        userKeyAdmin.setUserSource(userProfile.getUserSource());
        userKeyAdmin.setPublicScreenName(userProfile.getPublicScreenName());
        userKeyAdmin.setId(userProfile.getId());

        VXPasswordChange changeEmail = new VXPasswordChange();
        changeEmail.setEmailAddress("testuser@test.com");
        changeEmail.setId(userKeyAdmin.getId());
        changeEmail.setLoginId(userKeyAdmin.getLoginId());
        changeEmail.setOldPassword(userProfile.getPassword());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        List<XXUserPermission> xUserPermissionsList = new ArrayList<>();
        XXUserPermission       xUserPermissionObj   = new XXUserPermission();
        xUserPermissionObj.setAddedByUserId(userId);
        xUserPermissionObj.setCreateTime(new Date());
        xUserPermissionObj.setId(userId);
        xUserPermissionObj.setIsAllowed(1);
        xUserPermissionObj.setModuleId(1L);
        xUserPermissionObj.setUpdatedByUserId(userId);
        xUserPermissionObj.setUpdateTime(new Date());
        xUserPermissionObj.setUserId(userId);
        xUserPermissionsList.add(xUserPermissionObj);

        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        XXGroupPermission       xGroupPermissionObj  = new XXGroupPermission();
        xGroupPermissionObj.setAddedByUserId(userId);
        xGroupPermissionObj.setCreateTime(new Date());
        xGroupPermissionObj.setId(userId);
        xGroupPermissionObj.setIsAllowed(1);
        xGroupPermissionObj.setModuleId(1L);
        xGroupPermissionObj.setUpdatedByUserId(userId);
        xGroupPermissionObj.setUpdateTime(new Date());
        xGroupPermissionObj.setGroupId(userId);
        xGroupPermissionList.add(xGroupPermissionObj);

        VXUserPermission userPermission = new VXUserPermission();
        userPermission.setId(1L);
        userPermission.setIsAllowed(1);
        userPermission.setModuleId(1L);
        userPermission.setUserId(userId);
        userPermission.setUserName("xyz");
        userPermission.setOwner("admin");

        VXGroupPermission groupPermission = new VXGroupPermission();
        groupPermission.setId(1L);
        groupPermission.setIsAllowed(1);
        groupPermission.setModuleId(1L);
        groupPermission.setGroupId(userId);
        groupPermission.setGroupName("xyz");
        groupPermission.setOwner("admin");

        Mockito.when(stringUtil.validateEmail(Mockito.anyString())).thenReturn(true);
        Mockito.when(stringUtil.equals(Mockito.anyString(), Mockito.anyString())).thenReturn(true);
        Mockito.when(stringUtil.normalizeEmail(Mockito.anyString())).thenReturn(changeEmail.getEmailAddress());
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(list);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(userKeyAdmin);
        XXPortalUserRoleDao xPortalUserRoleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(xPortalUserRoleDao);
        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(xPortalUserRoleList);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);
        Mockito.when(xGroupPermissionService.populateViewBean(xGroupPermissionObj)).thenReturn(groupPermission);
        Mockito.when(xUserPermissionService.populateViewBean(xUserPermissionObj)).thenReturn(userPermission);
        XXModuleDefDao xModuleDefDao = Mockito.mock(XXModuleDefDao.class);
        XXModuleDef    xModuleDef    = new XXModuleDef();
        xModuleDef.setModule("Users/Groups");
        Mockito.when(daoManager.getXXModuleDef()).thenReturn(xModuleDefDao);
        Mockito.when(xModuleDefDao.findByModuleId(groupPermission.getModuleId())).thenReturn(xModuleDef);
        VXPortalUser dbVXPortalUser = userMgr.changeEmailAddress(userKeyAdmin, changeEmail);
        Assertions.assertNotNull(dbVXPortalUser);
        Assertions.assertEquals(userId, dbVXPortalUser.getId());
        Assertions.assertEquals(userProfile.getLastName(), dbVXPortalUser.getLastName());
        Assertions.assertEquals(changeEmail.getLoginId(), dbVXPortalUser.getLoginId());
        Assertions.assertEquals(changeEmail.getEmailAddress(), dbVXPortalUser.getEmailAddress());
    }

    @Test
    public void test08ChangeEmailAddressAsUser() {
        setupUser();
        XXPortalUserDao      userDao             = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao  roleDao             = Mockito.mock(XXPortalUserRoleDao.class);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);
        XXModuleDefDao       xModuleDefDao       = Mockito.mock(XXModuleDefDao.class);
        XXModuleDef          xModuleDef          = Mockito.mock(XXModuleDef.class);
        VXPortalUser         userProfile         = userProfile();

        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);
        user.setUserSource(userProfile.getUserSource());
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());

        VXPasswordChange changeEmail = new VXPasswordChange();
        changeEmail.setEmailAddress("testuser@test.com");
        changeEmail.setId(user.getId());
        changeEmail.setLoginId(user.getLoginId());
        changeEmail.setOldPassword(userProfile.getPassword());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        List<XXUserPermission> xUserPermissionsList = new ArrayList<>();
        XXUserPermission       xUserPermissionObj   = new XXUserPermission();
        xUserPermissionObj.setAddedByUserId(userId);
        xUserPermissionObj.setCreateTime(new Date());
        xUserPermissionObj.setId(userId);
        xUserPermissionObj.setIsAllowed(1);
        xUserPermissionObj.setModuleId(1L);
        xUserPermissionObj.setUpdatedByUserId(userId);
        xUserPermissionObj.setUpdateTime(new Date());
        xUserPermissionObj.setUserId(userId);
        xUserPermissionsList.add(xUserPermissionObj);

        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        XXGroupPermission       xGroupPermissionObj  = new XXGroupPermission();
        xGroupPermissionObj.setAddedByUserId(userId);
        xGroupPermissionObj.setCreateTime(new Date());
        xGroupPermissionObj.setId(userId);
        xGroupPermissionObj.setIsAllowed(1);
        xGroupPermissionObj.setModuleId(1L);
        xGroupPermissionObj.setUpdatedByUserId(userId);
        xGroupPermissionObj.setUpdateTime(new Date());
        xGroupPermissionObj.setGroupId(userId);
        xGroupPermissionList.add(xGroupPermissionObj);

        VXUserPermission userPermission = new VXUserPermission();
        userPermission.setId(1L);
        userPermission.setIsAllowed(1);
        userPermission.setModuleId(1L);
        userPermission.setUserId(userId);
        userPermission.setUserName("xyz");
        userPermission.setOwner("admin");

        VXGroupPermission groupPermission = new VXGroupPermission();
        groupPermission.setId(1L);
        groupPermission.setIsAllowed(1);
        groupPermission.setModuleId(1L);
        groupPermission.setGroupId(userId);
        groupPermission.setGroupName("xyz");
        groupPermission.setOwner("admin");

        Mockito.when(stringUtil.validateEmail(Mockito.anyString())).thenReturn(true);
        Mockito.when(stringUtil.equals(Mockito.anyString(), Mockito.anyString())).thenReturn(true);
        Mockito.when(stringUtil.normalizeEmail(Mockito.anyString())).thenReturn(changeEmail.getEmailAddress());
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(list);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);
        Mockito.when(xGroupPermissionService.populateViewBean(xGroupPermissionObj)).thenReturn(groupPermission);
        Mockito.when(xUserPermissionService.populateViewBean(xUserPermissionObj)).thenReturn(userPermission);
        Mockito.when(daoManager.getXXModuleDef()).thenReturn(xModuleDefDao);
        Mockito.when(xModuleDefDao.findByModuleId(Mockito.anyLong())).thenReturn(xModuleDef);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        XXPortalUserRoleDao xPortalUserRoleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(xPortalUserRoleDao);
        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(xPortalUserRoleList);
        Mockito.when(daoManager.getXXModuleDef()).thenReturn(xModuleDefDao);
        Mockito.when(xModuleDefDao.findByModuleId(Mockito.anyLong())).thenReturn(xModuleDef);
        VXPortalUser dbVXPortalUser = userMgr.changeEmailAddress(user, changeEmail);
        Assertions.assertNotNull(dbVXPortalUser);
        Assertions.assertEquals(userId, dbVXPortalUser.getId());
        Assertions.assertEquals(userProfile.getLastName(), dbVXPortalUser.getLastName());
        Assertions.assertEquals(changeEmail.getLoginId(), dbVXPortalUser.getLoginId());
        Assertions.assertEquals(changeEmail.getEmailAddress(), dbVXPortalUser.getEmailAddress());

        user.setId(userProfile.getId());
        user.setLoginId("usertest123");
        String encryptCred = userMgr.encrypt(user.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptCred);
        Mockito.when(stringUtil.equals(Mockito.anyString(), Mockito.nullable(String.class))).thenReturn(true);
        Mockito.when(stringUtil.equals(Mockito.anyString(), Mockito.anyString())).thenReturn(false);
        Mockito.when(restErrorUtil.createRESTException("serverMsg.userMgrWrongPassword", MessageEnums.OPER_NO_PERMISSION, null, null, changeEmail.toString())).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.changeEmailAddress(user, changeEmail);
        });
    }

    @Test
    public void test09CreateUser() {
        setup();
        XXPortalUserDao      userDao             = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao  roleDao             = Mockito.mock(XXPortalUserRoleDao.class);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);

        XXPortalUser user        = new XXPortalUser();
        VXPortalUser userProfile = userProfile();

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        List<XXUserPermission> xUserPermissionsList = new ArrayList<>();
        XXUserPermission       xUserPermissionObj   = new XXUserPermission();
        xUserPermissionObj.setAddedByUserId(userId);
        xUserPermissionObj.setCreateTime(new Date());
        xUserPermissionObj.setId(userId);
        xUserPermissionObj.setIsAllowed(1);
        xUserPermissionObj.setModuleId(1L);
        xUserPermissionObj.setUpdatedByUserId(userId);
        xUserPermissionObj.setUpdateTime(new Date());
        xUserPermissionObj.setUserId(userId);
        xUserPermissionsList.add(xUserPermissionObj);

        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        XXGroupPermission       xGroupPermissionObj  = new XXGroupPermission();
        xGroupPermissionObj.setAddedByUserId(userId);
        xGroupPermissionObj.setCreateTime(new Date());
        xGroupPermissionObj.setId(userId);
        xGroupPermissionObj.setIsAllowed(1);
        xGroupPermissionObj.setModuleId(1L);
        xGroupPermissionObj.setUpdatedByUserId(userId);
        xGroupPermissionObj.setUpdateTime(new Date());
        xGroupPermissionObj.setGroupId(userId);
        xGroupPermissionList.add(xGroupPermissionObj);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.create(Mockito.any())).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);

        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);

        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.doNothing().when(rangerBizUtil).blockAuditorRoleUser();
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        VXPortalUser dbVXPortalUser = userMgr.createUser(userProfile);
        Assertions.assertNotNull(dbVXPortalUser);
        Assertions.assertEquals(user.getId(), dbVXPortalUser.getId());
        Assertions.assertEquals(user.getFirstName(), dbVXPortalUser.getFirstName());
        Assertions.assertEquals(user.getLastName(), dbVXPortalUser.getLastName());
        Assertions.assertEquals(user.getLoginId(), dbVXPortalUser.getLoginId());
        Assertions.assertEquals(user.getEmailAddress(), dbVXPortalUser.getEmailAddress());
        Assertions.assertEquals(user.getPassword(), dbVXPortalUser.getPassword());

        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUser();
        Mockito.verify(daoManager).getXXUserPermission();
        Mockito.verify(daoManager).getXXGroupPermission();

        Collection<String> reqRoleList = new ArrayList<>();
        reqRoleList.add(null);
        userProfile.setUserRoleList(reqRoleList);
        dbVXPortalUser = userMgr.createUser(userProfile);
    }

    @Test
    public void test10CreateDefaultAccountUser() {
        setup();
        XXPortalUserDao     userDao      = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao      = Mockito.mock(XXPortalUserRoleDao.class);
        VXPortalUser        userProfile  = userProfile();
        Collection<String>  userRoleList = new ArrayList<>();
        userRoleList.add("ROLE_USER");
        userProfile.setUserRoleList(userRoleList);
        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");

        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.doNothing().when(rangerBizUtil).blockAuditorRoleUser();
        userProfile.setOtherAttributes("other1");
        VXPortalUser dbVXPortalUser = userMgr.createDefaultAccountUser(userProfile);
        Assertions.assertNotNull(dbVXPortalUser);
        Assertions.assertEquals(user.getId(), dbVXPortalUser.getId());
        Assertions.assertEquals(user.getFirstName(), dbVXPortalUser.getFirstName());
        Assertions.assertEquals(user.getLastName(), dbVXPortalUser.getLastName());
        Assertions.assertEquals(user.getLoginId(), dbVXPortalUser.getLoginId());
        Assertions.assertEquals(user.getEmailAddress(), dbVXPortalUser.getEmailAddress());
        Assertions.assertEquals(user.getPassword(), dbVXPortalUser.getPassword());
        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUser();
        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUserRole();
    }

    @Test
    public void test11CreateDefaultAccountUser() {
        destroySession();
        setup();
        XXPortalUserDao     userDao     = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao     = Mockito.mock(XXPortalUserRoleDao.class);
        VXPortalUser        userProfile = userProfile();
        userProfile.setStatus(RangerCommonEnums.USER_EXTERNAL);
        Collection<String> userRoleList = new ArrayList<>();
        userRoleList.add("ROLE_USER");
        userProfile.setUserRoleList(userRoleList);
        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setUserSource(RangerCommonEnums.USER_EXTERNAL);
        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");

        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(null, user);
        Mockito.when(userDao.findByEmailAddress(Mockito.anyString())).thenReturn(null);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(userDao.create(Mockito.any())).thenReturn(user);
        Mockito.doNothing().when(rangerBizUtil).blockAuditorRoleUser();
        VXPortalUser dbVXPortalUser = userMgr.createDefaultAccountUser(userProfile);
        Assertions.assertNotNull(dbVXPortalUser);
        Assertions.assertEquals(user.getId(), dbVXPortalUser.getId());
        Assertions.assertEquals(user.getFirstName(), dbVXPortalUser.getFirstName());
        Assertions.assertEquals(user.getLastName(), dbVXPortalUser.getLastName());
        Assertions.assertEquals(user.getLoginId(), dbVXPortalUser.getLoginId());
        Assertions.assertEquals(user.getEmailAddress(), dbVXPortalUser.getEmailAddress());
        Assertions.assertEquals(user.getPassword(), dbVXPortalUser.getPassword());
        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUser();
        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUserRole();
    }

    @Test
    public void test12CreateDefaultAccountUser() {
        setup();
        XXPortalUserDao     userDao     = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao     = Mockito.mock(XXPortalUserRoleDao.class);
        VXPortalUser        userProfile = userProfile();
        userProfile.setStatus(RangerCommonEnums.USER_EXTERNAL);
        Collection<String> userRoleList = new ArrayList<>();
        userRoleList.add("ROLE_USER");
        userProfile.setUserRoleList(userRoleList);
        XXPortalUser xxPortalUser = new XXPortalUser();
        xxPortalUser.setEmailAddress(userProfile.getEmailAddress());
        xxPortalUser.setUserSource(RangerCommonEnums.USER_EXTERNAL);
        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");

        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(xxPortalUser);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.doNothing().when(rangerBizUtil).blockAuditorRoleUser();
        userProfile.setPassword("");
        userProfile.setEmailAddress(null);
        VXPortalUser dbVXPortalUser = userMgr.createDefaultAccountUser(userProfile);
        Assertions.assertNotNull(dbVXPortalUser);
        Assertions.assertEquals(xxPortalUser.getId(), dbVXPortalUser.getId());
        Assertions.assertEquals(xxPortalUser.getFirstName(), dbVXPortalUser.getFirstName());
        Assertions.assertEquals(xxPortalUser.getLastName(), dbVXPortalUser.getLastName());
        Assertions.assertEquals(xxPortalUser.getLoginId(), dbVXPortalUser.getLoginId());
        Assertions.assertEquals(xxPortalUser.getEmailAddress(), dbVXPortalUser.getEmailAddress());
        Assertions.assertEquals(xxPortalUser.getPassword(), dbVXPortalUser.getPassword());
        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUser();
        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUserRole();
    }

    @Test
    public void test13IsUserInRole() {
        XXPortalUserRoleDao roleDao          = Mockito.mock(XXPortalUserRoleDao.class);
        XXPortalUserRole    xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByRoleUserId(userId, "ROLE_USER")).thenReturn(xxPortalUserRole);
        boolean isValue = userMgr.isUserInRole(userId, "ROLE_USER");
        Assertions.assertTrue(isValue);
        Mockito.when(roleDao.findByRoleUserId(userId, "ROLE_USER")).thenReturn(null);
        isValue = userMgr.isUserInRole(userId, "ROLE_USER");
        Assertions.assertFalse(isValue);
    }

    @Test
    public void test14UpdateUserWithPass() {
        setup();
        XXPortalUserDao userDao     = Mockito.mock(XXPortalUserDao.class);
        VXPortalUser    userProfile = userProfile();
        userProfile.setPassword("password1234");
        XXPortalUser user = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.getById(userProfile.getId())).thenReturn(user);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.updateUserWithPass(userProfile);
        });
        Mockito.when(userDao.getById(userProfile.getId())).thenReturn(null);
        XXPortalUser dbXXPortalUser = userMgr.updateUserWithPass(userProfile);
        Assertions.assertNull(dbXXPortalUser);
    }

    @Test
    public void test15searchUsers() {
        Query          query          = Mockito.mock(Query.class);
        EntityManager  entityManager  = Mockito.mock(EntityManager.class);
        SearchCriteria searchCriteria = new SearchCriteria();
        searchCriteria.setDistinct(true);
        searchCriteria.setGetChildren(true);
        searchCriteria.setGetCount(true);
        searchCriteria.setMaxRows(12);
        searchCriteria.setOwnerId(userId);
        searchCriteria.setStartIndex(1);
        searchCriteria.setSortBy("userId");
        searchCriteria.setSortType("asc");
        Long count = 1L;
        Mockito.when(daoManager.getEntityManager()).thenReturn(entityManager);
        Mockito.when(entityManager.createQuery(Mockito.anyString())).thenReturn(query);
        Mockito.when(query.getSingleResult()).thenReturn(count);

        VXPortalUserList dbVXPortalUserList = userMgr.searchUsers(searchCriteria);
        Assertions.assertNotNull(dbVXPortalUserList);
        searchCriteria.setSortBy("loginId");
        dbVXPortalUserList = userMgr.searchUsers(searchCriteria);
        Assertions.assertNotNull(dbVXPortalUserList);
        searchCriteria.setSortBy("emailAddress");
        dbVXPortalUserList = userMgr.searchUsers(searchCriteria);
        Assertions.assertNotNull(dbVXPortalUserList);
        searchCriteria.setSortBy("firstName");
        dbVXPortalUserList = userMgr.searchUsers(searchCriteria);
        Assertions.assertNotNull(dbVXPortalUserList);
        searchCriteria.setSortBy("lastName");
        dbVXPortalUserList = userMgr.searchUsers(searchCriteria);
        Assertions.assertNotNull(dbVXPortalUserList);
        searchCriteria.setSortBy("source");
        searchCriteria.setSortType("");
        dbVXPortalUserList = userMgr.searchUsers(searchCriteria);
        Assertions.assertNotNull(dbVXPortalUserList);
        searchCriteria.setSortBy("");
        searchCriteria.setSortType("desc");
        dbVXPortalUserList = userMgr.searchUsers(searchCriteria);
        Assertions.assertNotNull(dbVXPortalUserList);

        VXPortalUser userProfile = userProfile();
        XXPortalUser user        = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setLoginId(userProfile.getLoginId());
        List<XXPortalUser> resultList = new ArrayList<>();
        resultList.add(user);
        Mockito.when(query.getResultList()).thenReturn(resultList);
        dbVXPortalUserList = userMgr.searchUsers(searchCriteria);
        Assertions.assertNotNull(dbVXPortalUserList);

        count = 0L;
        Mockito.when(query.getSingleResult()).thenReturn(count);
        dbVXPortalUserList = userMgr.searchUsers(searchCriteria);
        Assertions.assertNotNull(dbVXPortalUserList);
    }

    @Test
    public void test16FindByEmailAddress() {
        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);

        XXPortalUser user = new XXPortalUser();

        String emailId = "test001user@apache.org";
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByEmailAddress(emailId)).thenReturn(user);

        XXPortalUser dbXXPortalUser = userMgr.findByEmailAddress(emailId);
        Assertions.assertNotNull(dbXXPortalUser);
        Assertions.assertNotEquals(emailId, dbXXPortalUser.getEmailAddress());

        Mockito.verify(daoManager).getXXPortalUser();
    }

    @Test
    public void test17GetRolesForUser() {
        XXPortalUserRoleDao roleDao     = Mockito.mock(XXPortalUserRoleDao.class);
        VXPortalUser        userProfile = userProfile();

        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        user.setPassword(userProfile.getPassword());
        user.setUserSource(userProfile.getUserSource());
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(user.getId());
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByUserId(userId)).thenReturn(list);

        Collection<String> stringReturn = userMgr.getRolesForUser(user);
        Assertions.assertNotNull(stringReturn);

        Mockito.verify(daoManager).getXXPortalUserRole();
    }

    @Test
    public void test18DeleteUserRole() {
        setup();
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        String           userRole         = "ROLE_USER";
        XXPortalUser     user             = new XXPortalUser();
        xxPortalUserRole.setId(user.getId());
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByUserId(userId)).thenReturn(list);

        boolean deleteValue = userMgr.deleteUserRole(userId, userRole);
        Assertions.assertTrue(deleteValue);
    }

    @Test
    public void test19DeactivateUser() {
        setup();
        XXPortalUserDao      userDao             = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao  roleDao             = Mockito.mock(XXPortalUserRoleDao.class);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);
        VXGroupPermission    vXGroupPermission   = Mockito.mock(VXGroupPermission.class);
        XXModuleDefDao       xModuleDefDao       = Mockito.mock(XXModuleDefDao.class);
        XXModuleDef          xModuleDef          = Mockito.mock(XXModuleDef.class);
        VXUserPermission     vXUserPermission    = Mockito.mock(VXUserPermission.class);

        VXPortalUser userProfile = userProfile();

        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        user.setPassword(userProfile.getPassword());
        user.setUserSource(userProfile.getUserSource());
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());

        List<XXUserPermission> xUserPermissionsList = new ArrayList<>();
        XXUserPermission       xUserPermissionObj   = new XXUserPermission();
        xUserPermissionObj.setAddedByUserId(userId);
        xUserPermissionObj.setCreateTime(new Date());
        xUserPermissionObj.setId(userId);
        xUserPermissionObj.setIsAllowed(1);
        xUserPermissionObj.setModuleId(1L);
        xUserPermissionObj.setUpdatedByUserId(userId);
        xUserPermissionObj.setUpdateTime(new Date());
        xUserPermissionObj.setUserId(userId);
        xUserPermissionsList.add(xUserPermissionObj);

        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        XXGroupPermission       xGroupPermissionObj  = new XXGroupPermission();
        xGroupPermissionObj.setAddedByUserId(userId);
        xGroupPermissionObj.setCreateTime(new Date());
        xGroupPermissionObj.setId(userId);
        xGroupPermissionObj.setIsAllowed(1);
        xGroupPermissionObj.setModuleId(1L);
        xGroupPermissionObj.setUpdatedByUserId(userId);
        xGroupPermissionObj.setUpdateTime(new Date());
        xGroupPermissionObj.setGroupId(userId);
        xGroupPermissionList.add(xGroupPermissionObj);

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");

        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.update(user)).thenReturn(user);

        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(list);

        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);

        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);

        Mockito.when(xGroupPermissionService.populateViewBean(xGroupPermissionObj)).thenReturn(vXGroupPermission);

        Mockito.when(daoManager.getXXModuleDef()).thenReturn(xModuleDefDao);
        Mockito.when(xModuleDefDao.findByModuleId(Mockito.anyLong())).thenReturn(xModuleDef);

        Mockito.when(xUserPermissionService.populateViewBean(xUserPermissionObj)).thenReturn(vXUserPermission);
        Mockito.doNothing().when(rangerBizUtil).blockAuditorRoleUser();
        VXPortalUser dbVXPortalUser = userMgr.deactivateUser(null);
        Assertions.assertNull(dbVXPortalUser);
        dbVXPortalUser = userMgr.deactivateUser(user);
        Assertions.assertNotNull(dbVXPortalUser);
        Assertions.assertEquals(user.getId(), dbVXPortalUser.getId());
        Assertions.assertEquals(user.getFirstName(), dbVXPortalUser.getFirstName());
        Assertions.assertEquals(user.getLastName(), dbVXPortalUser.getLastName());
        Assertions.assertEquals(user.getLoginId(), dbVXPortalUser.getLoginId());

        Mockito.verify(daoManager).getXXPortalUser();
        Mockito.verify(daoManager).getXXUserPermission();
        Mockito.verify(daoManager).getXXGroupPermission();
        Mockito.verify(xUserPermissionService).populateViewBean(xUserPermissionObj);
        Mockito.verify(xGroupPermissionService).populateViewBean(xGroupPermissionObj);
    }

    @Test
    public void test20checkAccess() {
        setup();
        XXPortalUserDao xPortalUserDao = Mockito.mock(XXPortalUserDao.class);
        XXPortalUser    xPortalUser    = Mockito.mock(XXPortalUser.class);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(xPortalUserDao);
        Mockito.when(xPortalUserDao.getById(userId)).thenReturn(xPortalUser);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.checkAccess(userId);
        });

        Mockito.when(xPortalUserDao.getById(userId)).thenReturn(null);
        Mockito.when(restErrorUtil.create403RESTException("serverMsg.userMgrWrongUser: " + userId)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.checkAccess(userId);
        });
    }

    @Test
    public void test21getUserProfile() {
        setup();
        XXPortalUserDao xPortalUserDao = Mockito.mock(XXPortalUserDao.class);
        XXPortalUser    xPortalUser    = Mockito.mock(XXPortalUser.class);

        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        XXPortalUserRole       xxPortalUserRole    = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);

        List<XXUserPermission> xUserPermissionsList = new ArrayList<>();
        XXUserPermission       xUserPermissionObj   = new XXUserPermission();
        xUserPermissionObj.setAddedByUserId(userId);
        xUserPermissionObj.setCreateTime(new Date());
        xUserPermissionObj.setId(userId);
        xUserPermissionObj.setIsAllowed(1);
        xUserPermissionObj.setModuleId(1L);
        xUserPermissionObj.setUpdatedByUserId(userId);
        xUserPermissionObj.setUpdateTime(new Date());
        xUserPermissionObj.setUserId(userId);
        xUserPermissionsList.add(xUserPermissionObj);

        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        XXGroupPermission       xGroupPermissionObj  = new XXGroupPermission();
        xGroupPermissionObj.setAddedByUserId(userId);
        xGroupPermissionObj.setCreateTime(new Date());
        xGroupPermissionObj.setId(userId);
        xGroupPermissionObj.setIsAllowed(1);
        xGroupPermissionObj.setModuleId(1L);
        xGroupPermissionObj.setUpdatedByUserId(userId);
        xGroupPermissionObj.setUpdateTime(new Date());
        xGroupPermissionObj.setGroupId(userId);
        xGroupPermissionList.add(xGroupPermissionObj);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(xPortalUserDao);
        Mockito.when(xPortalUserDao.getById(userId)).thenReturn(null);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());
        //thrown.expect(WebApplicationException.class);
        Assertions.assertThrows(WebApplicationException.class, () -> {
            VXPortalUser dbVXPortalUser = userMgr.getUserProfile(userId);
            Mockito.when(xPortalUserDao.getById(userId)).thenReturn(xPortalUser);
            dbVXPortalUser = userMgr.getUserProfile(userId);
            Assertions.assertNotNull(dbVXPortalUser);
        });
    }

    @Test
    public void test22getUserProfileByLoginId() {
        setup();
        XXPortalUserDao xPortalUserDao = Mockito.mock(XXPortalUserDao.class);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(xPortalUserDao);
        VXPortalUser userProfile = userProfile();
        XXPortalUser user        = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        user.setPassword(userProfile.getPassword());
        user.setUserSource(userProfile.getUserSource());
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());
        userMgr.getUserProfileByLoginId();
        VXPortalUser dbVXPortalUser;
        Mockito.when(xPortalUserDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        XXPortalUserRoleDao xPortalUserRoleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(xPortalUserRoleDao);
        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        XXPortalUserRole       xxPortalUserRole    = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);
        Mockito.when(xPortalUserRoleDao.findByParentId(Mockito.anyLong())).thenReturn(xPortalUserRoleList);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        List<XXUserPermission>  xUserPermissionsList = new ArrayList<>();
        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);
        dbVXPortalUser = userMgr.getUserProfileByLoginId(user.getLoginId());
        Assertions.assertNotNull(dbVXPortalUser);
    }

    @Test
    public void test23setUserRoles() {
        setup();
        XXPortalUserDao userDao     = Mockito.mock(XXPortalUserDao.class);
        VXPortalUser    userProfile = userProfile();
        XXPortalUser    user        = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        user.setPassword(userProfile.getPassword());
        user.setUserSource(userProfile.getUserSource());
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());

        List<VXString> vStringRolesList = new ArrayList<>();
        VXString       vXStringObj      = new VXString();
        vXStringObj.setValue("ROLE_USER");
        vStringRolesList.add(vXStringObj);

        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        XXPortalUserRole       xxPortalUserRole    = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);

        List<XXUserPermission> xUserPermissionsList = new ArrayList<>();
        XXUserPermission       xUserPermissionObj   = new XXUserPermission();
        xUserPermissionObj.setAddedByUserId(userId);
        xUserPermissionObj.setCreateTime(new Date());
        xUserPermissionObj.setId(userId);
        xUserPermissionObj.setIsAllowed(1);
        xUserPermissionObj.setModuleId(1L);
        xUserPermissionObj.setUpdatedByUserId(userId);
        xUserPermissionObj.setUpdateTime(new Date());
        xUserPermissionObj.setUserId(userId);
        xUserPermissionsList.add(xUserPermissionObj);

        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        XXGroupPermission       xGroupPermissionObj  = new XXGroupPermission();
        xGroupPermissionObj.setAddedByUserId(userId);
        xGroupPermissionObj.setCreateTime(new Date());
        xGroupPermissionObj.setId(userId);
        xGroupPermissionObj.setIsAllowed(1);
        xGroupPermissionObj.setModuleId(1L);
        xGroupPermissionObj.setUpdatedByUserId(userId);
        xGroupPermissionObj.setUpdateTime(new Date());
        xGroupPermissionObj.setGroupId(userId);
        xGroupPermissionList.add(xGroupPermissionObj);

        List<VXGroupPermission> groupPermList   = new ArrayList<>();
        VXGroupPermission       groupPermission = new VXGroupPermission();
        groupPermission.setId(1L);
        groupPermission.setIsAllowed(1);
        groupPermission.setModuleId(1L);
        groupPermission.setGroupId(userId);
        groupPermission.setGroupName("xyz");
        groupPermission.setOwner("admin");
        groupPermList.add(groupPermission);

        XXModuleDef xModuleDef = new XXModuleDef();
        xModuleDef.setUpdatedByUserId(userId);
        xModuleDef.setAddedByUserId(userId);
        xModuleDef.setCreateTime(new Date());
        xModuleDef.setId(userId);
        xModuleDef.setModule("Policy manager");
        xModuleDef.setUpdateTime(new Date());
        xModuleDef.setUrl("/policy manager");

        VXUserPermission userPermission = new VXUserPermission();
        userPermission.setId(1L);
        userPermission.setIsAllowed(1);
        userPermission.setModuleId(1L);
        userPermission.setUserId(userId);
        userPermission.setUserName("xyz");
        userPermission.setOwner("admin");
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.getById(userId)).thenReturn(user);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.checkAccess(userId);
        });
    }

    @Test
    public void test24updateRoles() {
        setup();
        Collection<String> rolesList = new ArrayList<>();
        rolesList.add("ROLE_USER");
        rolesList.add("ROLE_SYS_ADMIN");
        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);
        XXPortalUserRoleDao userDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(userDao);
        Mockito.when(userDao.findByUserId(userId)).thenReturn(list);
        boolean isFound = userMgr.updateRoles(userId, rolesList);
        Assertions.assertFalse(isFound);

        Mockito.when(restErrorUtil.createRESTException("Invalid user role, please provide valid user role.", MessageEnums.INVALID_INPUT_DATA)).thenThrow(new WebApplicationException());

        rolesList.clear();
        rolesList.add("INVALID_ROLE");
        assertThrows(WebApplicationException.class, () -> {
            userMgr.updateRoles(userId, rolesList);
        });
    }

    @Test
    public void test25updatePasswordInSHA256() {
        XXPortalUserDao userDao      = Mockito.mock(XXPortalUserDao.class);
        VXPortalUser    userProfile  = userProfile();
        String          userName     = userProfile.getFirstName();
        String          userPassword = userProfile.getPassword();
        XXPortalUser    user         = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        user.setPassword(userProfile.getPassword());
        user.setUserSource(RangerCommonEnums.USER_APP);
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.update(user)).thenReturn(user);
        XXPortalUser dbXXPortalUser = userMgr.updatePasswordInSHA256(null, userPassword, false);
        Assertions.assertNull(dbXXPortalUser);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(null);
        dbXXPortalUser = userMgr.updatePasswordInSHA256(userName, userPassword, false);
        Assertions.assertNull(dbXXPortalUser);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        dbXXPortalUser = userMgr.updatePasswordInSHA256(userName, userPassword, true);
        Assertions.assertNotNull(dbXXPortalUser);
        dbXXPortalUser = userMgr.updatePasswordInSHA256(userName, "Secret", true);
        Assertions.assertNotNull(dbXXPortalUser);
    }

    @Test
    public void test26CreateUser() {
        setup();
        XXPortalUserDao     userDao = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);

        VXPortalUser userProfile = userProfile();

        Collection<String> userRoleList = new ArrayList<>();
        userRoleList.add("ROLE_USER");

        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);
        user.setUserSource(userProfile.getUserSource());
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(user.getId());
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.create(Mockito.any())).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByUserId(userId)).thenReturn(list);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        XXPortalUser dbxxPortalUser = userMgr.createUser(userProfile, 1, userRoleList);
        Assertions.assertNotNull(dbxxPortalUser);
        userId = dbxxPortalUser.getId();
        Assertions.assertEquals(userId, dbxxPortalUser.getId());
        Assertions.assertEquals(userProfile.getFirstName(), dbxxPortalUser.getFirstName());
        Assertions.assertEquals(userProfile.getFirstName(), dbxxPortalUser.getFirstName());
        Assertions.assertEquals(userProfile.getLastName(), dbxxPortalUser.getLastName());
        Assertions.assertEquals(userProfile.getLoginId(), dbxxPortalUser.getLoginId());
        Assertions.assertEquals(userProfile.getEmailAddress(), dbxxPortalUser.getEmailAddress());
        Assertions.assertEquals(encryptedPwd, dbxxPortalUser.getPassword());

        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUser();
        Mockito.verify(daoManager).getXXPortalUserRole();
    }

    @Test
    public void test27UpdateUser() {
        setup();
        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);

        VXPortalUser userProfile = userProfile();
        XXPortalUser user        = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.getById(userProfile.getId())).thenReturn(user);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.updateUser(userProfile);
        });
    }

    @Test
    public void test28UpdateUser() {
        setup();
        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);

        VXPortalUser userProfile = userProfile();
        XXPortalUser user        = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.getById(userProfile.getId())).thenReturn(null);
        XXPortalUser dbXXPortalUser = userMgr.updateUser(userProfile);
        Assertions.assertNull(dbXXPortalUser);
        user.setStatus(RangerCommonEnums.USER_EXTERNAL);
        user.setFirstName("null");
        user.setLastName("null");
        Mockito.when(userDao.getById(userProfile.getId())).thenReturn(user);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.updateUser(userProfile);
        });
    }

    @Test
    public void test29UpdateOldUserName() {
        setup();
        XXPortalUserDao userDao         = Mockito.mock(XXPortalUserDao.class);
        XXUserDao       xXUserDao       = Mockito.mock(XXUserDao.class);
        VXPortalUser    userProfile     = userProfile();
        String          userLoginId     = userProfile.getLoginId();
        String          newUserName     = "newUserName";
        String          currentPassword = userProfile.getPassword();

        XXPortalUser xXPortalUser = new XXPortalUser();
        xXPortalUser.setEmailAddress(userProfile.getEmailAddress());
        xXPortalUser.setFirstName(userProfile.getFirstName());
        xXPortalUser.setLastName(userProfile.getLastName());
        xXPortalUser.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        xXPortalUser.setPassword(encryptedPwd);
        xXPortalUser.setUserSource(userProfile.getUserSource());
        xXPortalUser.setPublicScreenName(userProfile.getPublicScreenName());
        xXPortalUser.setId(userProfile.getId());
        xXPortalUser.setUserSource(RangerCommonEnums.USER_APP);

        XXUser             xXUser       = new XXUser();
        Collection<String> userRoleList = new ArrayList<>();
        userRoleList.add("ROLE_USER");
        Collection<String> groupNameList = new ArrayList<>();
        groupNameList.add("Grp2");
        xXUser.setId(userId);
        xXUser.setDescription(userProfile.getPublicScreenName());
        xXUser.setName(userProfile.getLoginId());

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(userProfile.getLoginId())).thenReturn(xXPortalUser);
        Mockito.when(daoManager.getXXUser()).thenReturn(xXUserDao);
        Mockito.when(xXUserDao.findByUserName(xXUser.getName())).thenReturn(xXUser);

        xXUser.setName(newUserName);
        Mockito.when(xXUserDao.update(xXUser)).thenReturn(xXUser);

        xXPortalUser.setLoginId(newUserName);
        Mockito.when(userDao.update(xXPortalUser)).thenReturn(xXPortalUser);

        xXPortalUser = userMgr.updateOldUserName(userLoginId, newUserName, currentPassword);

        Assertions.assertNotNull(xXPortalUser);
        Assertions.assertEquals(newUserName, xXPortalUser.getLoginId());
        xXPortalUser.setUserSource(RangerCommonEnums.USER_EXTERNAL);
        Mockito.when(userDao.findByLoginId(userProfile.getLoginId())).thenReturn(xXPortalUser);
        xXPortalUser = userMgr.updateOldUserName(userLoginId, newUserName, currentPassword);
        xXPortalUser = userMgr.updateOldUserName(null, newUserName, currentPassword);
        Mockito.when(userDao.findByLoginId(userProfile.getLoginId())).thenReturn(null);
        xXPortalUser = userMgr.updateOldUserName(userLoginId, newUserName, currentPassword);
    }

    @Test
    public void test30getRolesByLoginId() {
        setup();
        XXPortalUserDao     userDao = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);

        VXPortalUser userProfile = userProfile();
        String       userLoginId = userProfile.getLoginId();

        Collection<String> userRoleList = new ArrayList<>();
        userRoleList.add("ROLE_USER");

        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setFirstName(userProfile.getFirstName());
        user.setLastName(userProfile.getLastName());
        user.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);
        user.setUserSource(userProfile.getUserSource());
        user.setPublicScreenName(userProfile.getPublicScreenName());
        user.setId(userProfile.getId());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(user.getId());
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(userProfile.getLoginId())).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByUserId(userId)).thenReturn(list);
        Collection<String> roleList = userMgr.getRolesByLoginId(userLoginId);
        Assertions.assertNotNull(roleList);
        Assertions.assertEquals(userLoginId, user.getLoginId());
        Assertions.assertEquals(userRoleList, roleList);
        roleList = userMgr.getRolesByLoginId(null);
        Mockito.when(roleDao.findByUserId(userId)).thenReturn(null);
        roleList = userMgr.getRolesByLoginId(userLoginId);
        Mockito.when(userDao.findByLoginId(userProfile.getLoginId())).thenReturn(null);
        roleList = userMgr.getRolesByLoginId(userLoginId);
        Assertions.assertNotNull(roleList);
    }

    @Test
    public void testGetRolesByLoginId_ConfigSuperUser() {
        setup();
        XXPortalUserDao     userDao = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);

        VXPortalUser userProfile = userProfile();
        String       userLoginId = userProfile.getLoginId();

        XXPortalUser user = new XXPortalUser();
        user.setLoginId(userLoginId);
        user.setId(userProfile.getId());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setUserRole(RangerConstants.ROLE_USER);
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(userLoginId)).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByUserId(user.getId())).thenReturn(list);
        RangerSuperUserConfig.resetForTests();
        PropertiesUtil.getPropertiesMap().put(RangerConstants.RANGER_ADMIN_SUPER_USERS, userLoginId);

        Collection<String> roles = userMgr.getRolesByLoginId(userLoginId);

        Assertions.assertEquals(Collections.singletonList(RangerConstants.ROLE_SYS_ADMIN), new ArrayList<>(roles));

        PropertiesUtil.getPropertiesMap().remove(RangerConstants.RANGER_ADMIN_SUPER_USERS);
        RangerSuperUserConfig.resetForTests();

        Collection<String> dbRoles = userMgr.getRolesByLoginId(userLoginId);
        Assertions.assertEquals(Collections.singletonList(RangerConstants.ROLE_USER), dbRoles);
        Mockito.verify(xUserMgr, Mockito.never()).getGroupsForUser(userLoginId);

        RangerSuperUserConfig.resetForTests();
    }

    @Test
    public void testGetDBRolesByLoginId_ConfigSuperUserKeepsDBRoles() {
        setup();
        XXPortalUserDao     userDao = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);

        VXPortalUser userProfile = userProfile();
        String       userLoginId = userProfile.getLoginId();

        XXPortalUser user = new XXPortalUser();
        user.setLoginId(userLoginId);
        user.setId(userProfile.getId());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setUserRole(RangerConstants.ROLE_KEY_ADMIN);
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(userLoginId)).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByUserId(user.getId())).thenReturn(list);
        RangerSuperUserConfig.resetForTests();
        PropertiesUtil.getPropertiesMap().put(RangerConstants.RANGER_ADMIN_SUPER_USERS, userLoginId);

        Assertions.assertEquals(Collections.singletonList(RangerConstants.ROLE_KEY_ADMIN), new ArrayList<>(userMgr.getDBRolesByLoginId(userLoginId)));
        Assertions.assertEquals(Collections.singletonList(RangerConstants.ROLE_SYS_ADMIN), new ArrayList<>(userMgr.getRolesByLoginId(userLoginId)));

        PropertiesUtil.getPropertiesMap().remove(RangerConstants.RANGER_ADMIN_SUPER_USERS);
        RangerSuperUserConfig.resetForTests();
    }

    @Test
    public void testGetRolesByLoginId_NoConfigMatch() {
        setup();
        XXPortalUserDao     userDao = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);

        VXPortalUser userProfile = userProfile();
        String       userLoginId = userProfile.getLoginId();

        XXPortalUser user = new XXPortalUser();
        user.setLoginId(userLoginId);
        user.setId(userProfile.getId());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setUserRole(RangerConstants.ROLE_USER);
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(userLoginId)).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByUserId(user.getId())).thenReturn(list);

        RangerSuperUserConfig.resetForTests();
        PropertiesUtil.getPropertiesMap().put(
                RangerConstants.RANGER_ADMIN_SUPER_USERS, "other-user");

        Collection<String> roles = userMgr.getRolesByLoginId(userLoginId);

        Assertions.assertEquals(Collections.singletonList(RangerConstants.ROLE_USER), roles);
        Mockito.verify(xUserMgr, Mockito.never()).getGroupsForUser(userLoginId);

        PropertiesUtil.getPropertiesMap().remove(
                RangerConstants.RANGER_ADMIN_SUPER_USERS);
        RangerSuperUserConfig.resetForTests();
    }

    @Test
    public void testGetRolesByLoginId_ConfigDisabledSkipsGroupLookup() {
        setup();
        XXPortalUserDao     userDao = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);

        VXPortalUser userProfile = userProfile();
        String       userLoginId = userProfile.getLoginId();

        XXPortalUser user = new XXPortalUser();
        user.setLoginId(userLoginId);
        user.setId(userProfile.getId());

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setUserRole(RangerConstants.ROLE_USER);
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(userLoginId)).thenReturn(user);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByUserId(user.getId())).thenReturn(list);

        Collection<String> roles = userMgr.getRolesByLoginId(userLoginId);

        Assertions.assertEquals(
                Collections.singletonList(RangerConstants.ROLE_USER),
                roles);
        Mockito.verify(xUserMgr, Mockito.never()).getGroupsForUser(
                Mockito.anyString());
    }

    @Test
    public void testGjUserToUserProfile_ConfigSuperUserOverridesRolesAndModules() {
        UserSessionBase session = new UserSessionBase();
        XXPortalUser portalUser = new XXPortalUser();

        portalUser.setId(99L);
        portalUser.setLoginId("config-admin");
        session.setXXPortalUser(portalUser);
        session.setSuperUser(true);

        RangerSecurityContext context = new RangerSecurityContext();
        context.setUserSession(session);
        RangerContextHolder.setSecurityContext(context);

        XXPortalUser user = new XXPortalUser();
        user.setId(99L);
        user.setLoginId("config-admin");
        user.setEmailAddress("config-admin@example.com");

        XXPortalUserRole userRole = new XXPortalUserRole();
        userRole.setUserRole(RangerConstants.ROLE_USER);

        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);
        XXModuleDefDao moduleDefDao = Mockito.mock(XXModuleDefDao.class);
        XXUserDao xUserDao = Mockito.mock(XXUserDao.class);

        XXModuleDef auditModule = new XXModuleDef();
        auditModule.setId(1L);
        auditModule.setModule(RangerConstants.MODULE_AUDIT);

        XXModuleDef keyModule = new XXModuleDef();
        keyModule.setId(2L);
        keyModule.setModule(RangerConstants.MODULE_KEY_MANAGER);

        XXUser xUser = new XXUser();
        xUser.setId(501L);

        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(99L)).thenReturn(Collections.singletonList(userRole));
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(Mockito.mock(org.apache.ranger.db.XXUserPermissionDao.class));
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(Mockito.mock(org.apache.ranger.db.XXGroupPermissionDao.class));
        Mockito.when(daoManager.getXXUserPermission().findByUserPermissionIdAndIsAllowed(99L)).thenReturn(Collections.emptyList());
        Mockito.when(daoManager.getXXGroupPermission().findbyVXPortalUserId(99L)).thenReturn(Collections.emptyList());
        Mockito.when(daoManager.getXXModuleDef()).thenReturn(moduleDefDao);
        Mockito.when(moduleDefDao.getAll()).thenReturn(Arrays.asList(auditModule, keyModule));
        Mockito.when(daoManager.getXXUser()).thenReturn(xUserDao);
        Mockito.when(xUserDao.findByPortalUserId(99L)).thenReturn(xUser);
        Mockito.when(stringUtil.validateEmail("config-admin@example.com")).thenReturn(true);

        VXPortalUser profile = new VXPortalUser();
        userMgr.gjUserToUserProfile(user, profile);

        Assertions.assertTrue(profile.getUserRoleList().contains(RangerConstants.ROLE_SYS_ADMIN));
        Assertions.assertFalse(profile.getUserRoleList().contains(RangerConstants.ROLE_KEY_ADMIN));
        Assertions.assertEquals(1, profile.getUserPermList().size());
        Assertions.assertEquals(RangerConstants.MODULE_AUDIT, profile.getUserPermList().get(0).getModuleName());

        destroySession();
    }

    @Test
    public void testMapXXPortalUserToVXPortalUser_ConfigSuperUserPreservesProfileRoles() {
        UserSessionBase session = new UserSessionBase();
        XXPortalUser portalUser = new XXPortalUser();

        portalUser.setId(99L);
        portalUser.setLoginId("config-admin");
        session.setXXPortalUser(portalUser);
        session.setSuperUser(true);

        RangerSecurityContext context = new RangerSecurityContext();
        context.setUserSession(session);
        RangerContextHolder.setSecurityContext(context);

        XXPortalUser user = new XXPortalUser();
        user.setId(99L);
        user.setLoginId("config-admin");
        user.setEmailAddress("config-admin@example.com");
        user.setUserSource(RangerCommonEnums.USER_APP);

        XXPortalUserRole userRole = new XXPortalUserRole();
        userRole.setUserRole(RangerConstants.ROLE_USER);

        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);
        XXModuleDefDao moduleDefDao = Mockito.mock(XXModuleDefDao.class);
        XXUserDao xUserDao = Mockito.mock(XXUserDao.class);

        XXModuleDef auditModule = new XXModuleDef();
        auditModule.setId(1L);
        auditModule.setModule(RangerConstants.MODULE_AUDIT);

        XXUser xUser = new XXUser();
        xUser.setId(501L);

        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(99L)).thenReturn(Collections.singletonList(userRole));
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(Mockito.mock(XXUserPermissionDao.class));
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(Mockito.mock(XXGroupPermissionDao.class));
        Mockito.when(daoManager.getXXUserPermission().findByUserPermissionIdAndIsAllowed(99L)).thenReturn(Collections.emptyList());
        Mockito.when(daoManager.getXXGroupPermission().findbyVXPortalUserId(99L)).thenReturn(Collections.emptyList());
        Mockito.when(daoManager.getXXModuleDef()).thenReturn(moduleDefDao);
        Mockito.when(moduleDefDao.getAll()).thenReturn(Collections.singletonList(auditModule));
        Mockito.when(daoManager.getXXUser()).thenReturn(xUserDao);
        Mockito.when(xUserDao.findByPortalUserId(99L)).thenReturn(xUser);
        Mockito.when(stringUtil.validateEmail("config-admin@example.com")).thenReturn(true);
        Mockito.when(sessionMgr.getLastSuccessLoginAuthTimeByUserId("config-admin")).thenReturn(new Date());

        VXPortalUser profile = userMgr.mapXXPortalUserToVXPortalUser(user, null);

        Assertions.assertEquals(
                Collections.singletonList(RangerConstants.ROLE_SYS_ADMIN),
                profile.getUserRoleList());
        Assertions.assertFalse(profile.getUserRoleList().contains(RangerConstants.ROLE_USER));

        destroySession();
    }

    @Test
    public void testMapXXPortalUserToVXPortalUser_HeaderRolesOverrideOwnProfileRolesAndModules() {
        XXPortalUser user = headerAuthAdminSession();

        XXPortalUserRole userRole = new XXPortalUserRole();
        userRole.setUserRole(RangerConstants.ROLE_USER);

        XXPortalUserRoleDao roleDao      = Mockito.mock(XXPortalUserRoleDao.class);
        XXModuleDefDao      moduleDefDao = Mockito.mock(XXModuleDefDao.class);
        XXUserDao           xUserDao     = Mockito.mock(XXUserDao.class);

        XXModuleDef auditModule = new XXModuleDef();
        auditModule.setId(1L);
        auditModule.setModule(RangerConstants.MODULE_AUDIT);

        XXUser xUser = new XXUser();
        xUser.setId(601L);

        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(98L)).thenReturn(Collections.singletonList(userRole));
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(Mockito.mock(XXUserPermissionDao.class));
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(Mockito.mock(XXGroupPermissionDao.class));
        Mockito.when(daoManager.getXXUserPermission().findByUserPermissionIdAndIsAllowed(98L)).thenReturn(Collections.emptyList());
        Mockito.when(daoManager.getXXGroupPermission().findbyVXPortalUserId(98L)).thenReturn(Collections.emptyList());
        Mockito.when(daoManager.getXXModuleDef()).thenReturn(moduleDefDao);
        Mockito.when(moduleDefDao.findByModuleNames(Collections.singleton(RangerConstants.MODULE_AUDIT))).thenReturn(Collections.singletonList(auditModule));
        Mockito.when(daoManager.getXXUser()).thenReturn(xUserDao);
        Mockito.when(xUserDao.findByPortalUserId(98L)).thenReturn(xUser);

        VXPortalUser profile = userMgr.mapXXPortalUserToVXPortalUser(user, null);

        Assertions.assertEquals(Collections.singletonList(RangerConstants.ROLE_SYS_ADMIN), profile.getUserRoleList());
        Assertions.assertEquals(1, profile.getUserPermList().size());
        Assertions.assertEquals(RangerConstants.MODULE_AUDIT, profile.getUserPermList().get(0).getModuleName());
        Assertions.assertEquals(1L, profile.getUserPermList().get(0).getModuleId());
        Assertions.assertEquals(601L, profile.getUserPermList().get(0).getUserId());
        Mockito.verify(moduleDefDao, Mockito.never()).getAll();

        destroySession();
    }

    @Test
    public void testMapXXPortalUserToVXPortalUser_HeaderRolesNotAppliedToOtherUserProfile() {
        headerAuthAdminSession();

        XXPortalUser otherUser = new XXPortalUser();
        otherUser.setId(100L);
        otherUser.setLoginId("other-user");

        XXPortalUserRole userRole = new XXPortalUserRole();
        userRole.setUserRole(RangerConstants.ROLE_USER);

        XXPortalUserRoleDao  roleDao            = Mockito.mock(XXPortalUserRoleDao.class);
        XXUserPermissionDao  userPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao groupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);

        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(100L)).thenReturn(Collections.singletonList(userRole));
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(userPermissionDao);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(groupPermissionDao);
        Mockito.when(userPermissionDao.findByUserPermissionIdAndIsAllowed(100L)).thenReturn(Collections.emptyList());
        Mockito.when(groupPermissionDao.findbyVXPortalUserId(100L)).thenReturn(Collections.emptyList());

        VXPortalUser profile = userMgr.mapXXPortalUserToVXPortalUser(otherUser, null);

        Assertions.assertEquals(Collections.singletonList(RangerConstants.ROLE_USER), profile.getUserRoleList());

        destroySession();
    }

    private XXPortalUser headerAuthAdminSession() {
        UserSessionBase session    = new UserSessionBase();
        XXPortalUser    portalUser = new XXPortalUser();

        portalUser.setId(98L);
        portalUser.setLoginId("header-admin");
        session.setXXPortalUser(portalUser);
        session.setHeaderAuthRole(RangerConstants.ROLE_SYS_ADMIN);
        session.setUserRoleList(Collections.singletonList(RangerConstants.ROLE_SYS_ADMIN));
        session.setUserAdmin(true);

        UserSessionBase.RangerUserPermission permission = new UserSessionBase.RangerUserPermission();
        permission.setUserPermissions(new CopyOnWriteArraySet<>(Collections.singletonList(RangerConstants.MODULE_AUDIT)));
        session.setRangerUserPermission(permission);

        RangerContextHolder.setSecurityContext(new RangerSecurityContext());
        RangerContextHolder.getSecurityContext().setUserSession(session);

        return portalUser;
    }

    @Test
    public void testMapXXPortalUserToVXPortalUser_ConfigSuperUserKeepsOtherUserDbRoles() {
        XXPortalUser keyAdminUser = configSuperUserSessionAndKeyAdminUser();

        VXPortalUser profile = userMgr.mapXXPortalUserToVXPortalUser(keyAdminUser, null);

        Assertions.assertEquals(Collections.singletonList(RangerConstants.ROLE_KEY_ADMIN), profile.getUserRoleList());

        destroySession();
    }

    @Test
    public void testCheckAccess_ConfigSuperUserCannotAccessKeyAdminUser() {
        XXPortalUser    keyAdminUser = configSuperUserSessionAndKeyAdminUser();
        XXPortalUserDao userDao      = Mockito.mock(XXPortalUserDao.class);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId("keyadmin-user")).thenReturn(keyAdminUser);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenReturn(new WebApplicationException());

        Assertions.assertThrows(WebApplicationException.class, () -> userMgr.checkAccess(keyAdminUser));

        destroySession();
    }

    private XXPortalUser configSuperUserSessionAndKeyAdminUser() {
        UserSessionBase session    = new UserSessionBase();
        XXPortalUser    portalUser = new XXPortalUser();

        portalUser.setId(99L);
        portalUser.setLoginId("config-admin");
        session.setXXPortalUser(portalUser);
        session.setSuperUser(true);

        RangerSecurityContext context = new RangerSecurityContext();
        context.setUserSession(session);
        RangerContextHolder.setSecurityContext(context);

        XXPortalUser keyAdminUser = new XXPortalUser();
        keyAdminUser.setId(100L);
        keyAdminUser.setLoginId("keyadmin-user");
        keyAdminUser.setUserSource(RangerCommonEnums.USER_APP);

        XXPortalUserRole keyAdminRole = new XXPortalUserRole();
        keyAdminRole.setUserRole(RangerConstants.ROLE_KEY_ADMIN);

        XXPortalUserRoleDao  roleDao            = Mockito.mock(XXPortalUserRoleDao.class);
        XXUserPermissionDao  userPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao groupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);

        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(100L)).thenReturn(Collections.singletonList(keyAdminRole));
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(userPermissionDao);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(groupPermissionDao);
        Mockito.when(userPermissionDao.findByUserPermissionIdAndIsAllowed(100L)).thenReturn(Collections.emptyList());
        Mockito.when(groupPermissionDao.findbyVXPortalUserId(100L)).thenReturn(Collections.emptyList());

        return keyAdminUser;
    }

    @Test
    public void test31checkAccess() {
        setup();
        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        final XXPortalUser xPortalUser = Mockito.mock(XXPortalUser.class);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.checkAccess(xPortalUser);
        });

        destroySession();
        Mockito.when(restErrorUtil.create403RESTException(Mockito.anyString())).thenThrow(new WebApplicationException());
        XXPortalUser nullPortalUser = null;

        assertThrows(WebApplicationException.class, () -> {
            userMgr.checkAccess(nullPortalUser);
        });
    }

    @Test
    public void test32checkAdminAccess() {
        setup();
        userMgr.checkAdminAccess();
        destroySession();
        Mockito.when(restErrorUtil.create403RESTException("Operation not allowed. loggedInUser=. Not Logged In.")).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.checkAdminAccess();
        });
    }

    @Test
    public void test34updateRoleForExternalUsers() {
        setupRangerUserSyncUser();
        XXPortalUserDao     userDao            = Mockito.mock(XXPortalUserDao.class);
        XXUserPermissionDao xUserPermissionDao = Mockito.mock(XXUserPermissionDao.class);
        Collection<String>  existingRoleList   = new ArrayList<>();
        existingRoleList.add(RangerConstants.ROLE_USER);
        Collection<String> reqRoleList = new ArrayList<>();
        reqRoleList.add(RangerConstants.ROLE_SYS_ADMIN);

        VXPortalUser userProfile = userProfile();
        XXPortalUser user        = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userProfile.getId());
        xxPortalUserRole.setUserRole(RangerConstants.ROLE_USER);
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        List<XXUserPermission> xUserPermissionsList = new ArrayList<>();
        XXUserPermission       xUserPermissionObj   = new XXUserPermission();
        xUserPermissionObj.setAddedByUserId(userId);
        xUserPermissionObj.setCreateTime(new Date());
        xUserPermissionObj.setId(userId);
        xUserPermissionObj.setIsAllowed(1);
        xUserPermissionObj.setModuleId(1L);
        xUserPermissionObj.setUpdatedByUserId(userId);
        xUserPermissionObj.setUpdateTime(new Date());
        xUserPermissionObj.setUserId(userId);
        xUserPermissionsList.add(xUserPermissionObj);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.getById(userProfile.getId())).thenReturn(user);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        Mockito.when(xUserPermissionDao.findByUserPermissionId(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.updateRoleForExternalUsers(reqRoleList, existingRoleList, userProfile);
        });
    }

    @Test
    public void test35mapVXPortalUserToXXPortalUser() {
        setup();
        Collection<String> existingRoleList = new ArrayList<>();
        existingRoleList.add(RangerConstants.ROLE_USER);
        Collection<String> reqRoleList = new ArrayList<>();
        reqRoleList.add(RangerConstants.ROLE_SYS_ADMIN);

        VXPortalUser userProfile = userProfile();
        userProfile.setFirstName("null");
        userProfile.setLastName("null");
        XXPortalUser user = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);

        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userProfile.getId());
        xxPortalUserRole.setUserRole(RangerConstants.ROLE_USER);
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        List<XXUserPermission> xUserPermissionsList = new ArrayList<>();
        XXUserPermission       xUserPermissionObj   = new XXUserPermission();
        xUserPermissionObj.setAddedByUserId(userId);
        xUserPermissionObj.setCreateTime(new Date());
        xUserPermissionObj.setId(userId);
        xUserPermissionObj.setIsAllowed(1);
        xUserPermissionObj.setModuleId(1L);
        xUserPermissionObj.setUpdatedByUserId(userId);
        xUserPermissionObj.setUpdateTime(new Date());
        xUserPermissionObj.setUserId(userId);
        xUserPermissionsList.add(xUserPermissionObj);
        XXPortalUser dbVXPortalUser = userMgr.mapVXPortalUserToXXPortalUser(userProfile);
        Assertions.assertNotNull(dbVXPortalUser);
        Assertions.assertEquals(userProfile.getLoginId(), dbVXPortalUser.getLoginId());
        Assertions.assertEquals(userProfile.getEmailAddress(), dbVXPortalUser.getEmailAddress());

        userProfile.setLoginId(null);
        Mockito.when(restErrorUtil.createRESTException("LoginId should not be null or blank, It is", MessageEnums.INVALID_INPUT_DATA)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.mapVXPortalUserToXXPortalUser(userProfile);
        });
    }

    @Test
    public void test36UpdateUser() {
        setup();
        XXPortalUserDao userDao     = Mockito.mock(XXPortalUserDao.class);
        VXPortalUser    userProfile = userProfile();
        XXPortalUser    user        = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        userProfile.setFirstName("User");
        userProfile.setLastName("User");
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.getById(userProfile.getId())).thenReturn(user);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.updateUser(userProfile);
        });
    }

    @Test
    public void test37createUserSearchQuery() {
        EntityManager  entityManager  = Mockito.mock(EntityManager.class);
        String         queryString    = "Select id,loginId,emailAddress,firstName,lastName,statusList,publicScreenName,status from XXPortalUser";
        Query          query          = Mockito.mock(Query.class);
        SearchCriteria searchCriteria = new SearchCriteria();
        searchCriteria.setDistinct(true);
        searchCriteria.setGetChildren(true);
        searchCriteria.setGetCount(true);
        searchCriteria.setMaxRows(12);
        searchCriteria.setOwnerId(userId);
        searchCriteria.setStartIndex(1);
        searchCriteria.setSortBy("asc");
        VXPortalUser vXPortalUser = userProfile();
        List<String> userRoleList = new ArrayList<>();
        userRoleList.add("ROLE_USER");
        List<Integer> statusList = new ArrayList<>();
        statusList.add(1);
        searchCriteria.addParam("roleList", userRoleList);
        searchCriteria.addParam("userId", vXPortalUser.getId());
        searchCriteria.addParam("loginId", vXPortalUser.getLoginId());
        searchCriteria.addParam("emailAddress", vXPortalUser.getEmailAddress());
        searchCriteria.addParam("firstName", vXPortalUser.getFirstName());
        searchCriteria.addParam("lastName", vXPortalUser.getLastName());
        searchCriteria.addParam("statusList", statusList);
        searchCriteria.addParam("publicScreenName", vXPortalUser.getPublicScreenName());
        searchCriteria.addParam("status", vXPortalUser.getStatus());
        searchCriteria.addParam("familyScreenName", vXPortalUser.getPublicScreenName());
        Mockito.when(daoManager.getEntityManager()).thenReturn(entityManager);
        Mockito.when(entityManager.createQuery(Mockito.anyString())).thenReturn(query);
        Query newQuery = userMgr.createUserSearchQuery(query.toString(), queryString, searchCriteria);
        Assertions.assertNotNull(newQuery);
        userRoleList.add("ROLE_SYS_ADMIN");
        statusList.add(0);
        searchCriteria.addParam("statusList", statusList);
        searchCriteria.addParam("roleList", userRoleList);
        newQuery = userMgr.createUserSearchQuery(query.toString(), queryString, searchCriteria);
    }

    @Test
    public void test38mapVXPortalUserToXXPortalUser() {
        Collection<String> existingRoleList = new ArrayList<>();
        existingRoleList.add(RangerConstants.ROLE_USER);
        VXPortalUser dbVXPortalUser = userMgr.mapXXPortalUserToVXPortalUser(null, existingRoleList);
        XXPortalUser user           = new XXPortalUser();
        Assertions.assertNull(dbVXPortalUser);
        dbVXPortalUser = userMgr.mapXXPortalUserToVXPortalUser(user, existingRoleList);
        Assertions.assertNull(dbVXPortalUser);
    }

    @Test
    public void test39gjUserToUserProfile() {
        VXPortalUser vXPortalUser = new VXPortalUser();
        XXPortalUser xXPortalUser = new XXPortalUser();
        userMgr.gjUserToUserProfile(xXPortalUser, vXPortalUser);
    }

    @Test
    public void test40deleteUserRole() {
        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        userMgr.deleteUserRole(1L, xxPortalUserRole);
    }

    @Test
    public void test41mapXXPortalUserToVXPortalUserForDefaultAccount() {
        VXPortalUser        vXPortalUser = userProfile();
        XXPortalUser        xXPortalUser = xxPortalUser(vXPortalUser);
        XXPortalUserRoleDao roleDao      = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);
        Mockito.when(roleDao.findByParentId(xXPortalUser.getId())).thenReturn(list);
        VXPortalUser dbVXPortalUser = userMgr.mapXXPortalUserToVXPortalUserForDefaultAccount(xXPortalUser);
        Assertions.assertNotNull(dbVXPortalUser);
    }

    @Test
    public void test42EncryptWithOlderAlgo() {
        VXPortalUser vXPortalUser  = userProfile();
        String       encodedpasswd = userMgr.encryptWithOlderAlgo(vXPortalUser.getLoginId(), vXPortalUser.getPassword());
        Assertions.assertNotNull(encodedpasswd);
        encodedpasswd = userMgr.encryptWithOlderAlgo(null, vXPortalUser.getPassword());
        Assertions.assertNotNull(encodedpasswd);
        encodedpasswd = userMgr.encryptWithOlderAlgo(vXPortalUser.getLoginId(), null);
        Assertions.assertNotNull(encodedpasswd);
        encodedpasswd = userMgr.encryptWithOlderAlgo(null, null);
        Assertions.assertNotNull(encodedpasswd);
    }

    @Test
    public void test43IsNewPasswordDifferent() {
        VXPortalUser vXPortalUser = userProfile();
        String       newCred      = "New5ecret4User21";
        boolean      isDifferent  = userMgr.isNewPasswordDifferent(vXPortalUser.getLoginId(), vXPortalUser.getPassword(), newCred);
        Assertions.assertTrue(isDifferent);
        isDifferent = userMgr.isNewPasswordDifferent(vXPortalUser.getLoginId(), vXPortalUser.getPassword(), vXPortalUser.getPassword());
        Assertions.assertFalse(isDifferent);
        isDifferent = userMgr.isNewPasswordDifferent(vXPortalUser.getLoginId(), null, newCred);
        Assertions.assertTrue(isDifferent);
        isDifferent = userMgr.isNewPasswordDifferent(null, vXPortalUser.getPassword(), newCred);
        Assertions.assertTrue(isDifferent);
        isDifferent = userMgr.isNewPasswordDifferent(null, null, newCred);
        Assertions.assertTrue(isDifferent);
    }

    @Test
    public void test44IsPasswordValid() {
        VXPortalUser vXPortalUser = userProfile();
        boolean      isValid      = userMgr.isPasswordValid(vXPortalUser.getLoginId(), "ceb4f32325eda6142bd65215f4c0f371", vXPortalUser.getPassword());
        Assertions.assertFalse(isValid);
    }

    @Test
    public void test45ChangePassword() {
        destroySession();
        setupUser();
        VXPortalUser userProfile = userProfile();
        XXPortalUser user2       = new XXPortalUser();
        user2.setId(userId);

        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(daoManager.getXXPortalUser().findByLoginId(Mockito.anyString())).thenReturn(user2);
        VXPasswordChange invalidpwdChange = new VXPasswordChange();
        invalidpwdChange.setId(userProfile.getId());
        invalidpwdChange.setLoginId(userProfile.getLoginId());
        invalidpwdChange.setOldPassword("invalidOldPassword");
        invalidpwdChange.setEmailAddress(userProfile.getEmailAddress());
        invalidpwdChange.setUpdPassword(userProfile.getPassword());
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.changePassword(invalidpwdChange);
        });
    }

    @Test
    public void test46ChangePassword() {
        destroySession();
        setupUser();
        VXPortalUser userProfile = userProfile();
        XXPortalUser gjUser      = new XXPortalUser();
        gjUser.setId(userId);
        VXPasswordChange invalidpwdChange = new VXPasswordChange();
        invalidpwdChange.setId(userProfile.getId());
        invalidpwdChange.setLoginId(userProfile.getLoginId() + 1);
        invalidpwdChange.setOldPassword("invalidOldPassword");
        invalidpwdChange.setEmailAddress(userProfile.getEmailAddress());
        invalidpwdChange.setUpdPassword(userProfile.getPassword());

        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(invalidpwdChange.getLoginId())).thenReturn(gjUser);

        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.changePassword(invalidpwdChange);
        });
    }

    @Test
    public void test47ChangePasswordAsUser() {
        destroySession();
        setupUser();
        XXPortalUserDao userDao     = Mockito.mock(XXPortalUserDao.class);
        VXPortalUser    userProfile = userProfile();

        VXPasswordChange pwdChange = new VXPasswordChange();
        pwdChange.setId(userProfile.getId());
        pwdChange.setLoginId(userProfile.getLoginId());
        pwdChange.setOldPassword(userProfile.getPassword());
        pwdChange.setEmailAddress(userProfile.getEmailAddress());
        pwdChange.setUpdPassword(userProfile.getPassword());

        XXPortalUser user = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        String encryptCred = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptCred);
        user.setOldPasswords(encryptCred);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        Mockito.when(stringUtil.equals(Mockito.anyString(), Mockito.nullable(String.class))).thenReturn(true);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(stringUtil.validatePassword(Mockito.anyString(), Mockito.any(String[].class))).thenReturn(true);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        XXPortalUserRoleDao xPortalUserRoleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(xPortalUserRoleDao);
        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        XXPortalUserRole       xxPortalUserRole    = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        List<XXUserPermission>  xUserPermissionsList = new ArrayList<>();
        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(xPortalUserRoleList);
        Mockito.when(restErrorUtil.createRESTException("serverMsg.userMgrOldPassword", MessageEnums.INVALID_INPUT_DATA, user.getId(), "password", user.toString())).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.changePassword(pwdChange);
        });
    }

    @Test
    public void test48ChangePasswordAsUser() {
        destroySession();
        setupUser();
        XXPortalUserDao userDao     = Mockito.mock(XXPortalUserDao.class);
        VXPortalUser    userProfile = userProfile();

        VXPasswordChange pwdChange = new VXPasswordChange();
        pwdChange.setId(userProfile.getId());
        pwdChange.setLoginId(userProfile.getLoginId());
        pwdChange.setOldPassword(userProfile.getPassword());
        pwdChange.setEmailAddress(userProfile.getEmailAddress());
        pwdChange.setUpdPassword(userProfile.getPassword());

        XXPortalUser user = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        String encryptCred = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptCred);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        Mockito.when(stringUtil.equals(Mockito.anyString(), Mockito.nullable(String.class))).thenReturn(true);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(stringUtil.validatePassword(Mockito.anyString(), Mockito.any(String[].class))).thenReturn(false);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(user);
        XXPortalUserRoleDao xPortalUserRoleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(xPortalUserRoleDao);
        List<XXPortalUserRole> xPortalUserRoleList = new ArrayList<>();
        XXPortalUserRole       xxPortalUserRole    = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        xPortalUserRoleList.add(xxPortalUserRole);
        XXUserPermissionDao  xUserPermissionDao  = Mockito.mock(XXUserPermissionDao.class);
        XXGroupPermissionDao xGroupPermissionDao = Mockito.mock(XXGroupPermissionDao.class);
        Mockito.when(daoManager.getXXUserPermission()).thenReturn(xUserPermissionDao);
        List<XXUserPermission>  xUserPermissionsList = new ArrayList<>();
        List<XXGroupPermission> xGroupPermissionList = new ArrayList<>();
        Mockito.when(xUserPermissionDao.findByUserPermissionIdAndIsAllowed(userProfile.getId())).thenReturn(xUserPermissionsList);
        Mockito.when(daoManager.getXXGroupPermission()).thenReturn(xGroupPermissionDao);
        Mockito.when(xGroupPermissionDao.findbyVXPortalUserId(userProfile.getId())).thenReturn(xGroupPermissionList);
        XXPortalUserRoleDao roleDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(roleDao.findByParentId(Mockito.anyLong())).thenReturn(xPortalUserRoleList);
        Mockito.when(restErrorUtil.createRESTException("serverMsg.userMgrNewPassword", MessageEnums.INVALID_PASSWORD, null, null, pwdChange.getLoginId())).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.changePassword(pwdChange);
        });
    }

    @Test
    public void test49CreateDefaultAccountUser() {
        destroySession();
        setup();
        XXPortalUserDao     userDao     = Mockito.mock(XXPortalUserDao.class);
        XXPortalUserRoleDao roleDao     = Mockito.mock(XXPortalUserRoleDao.class);
        VXPortalUser        userProfile = userProfile();
        userProfile.setStatus(RangerCommonEnums.USER_EXTERNAL);
        Collection<String> userRoleList = new ArrayList<>();
        userRoleList.add("ROLE_USER");
        userProfile.setUserRoleList(userRoleList);
        XXPortalUser user = new XXPortalUser();
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setUserSource(RangerCommonEnums.USER_EXTERNAL);
        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");

        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(null, user);
        Mockito.when(userDao.findByEmailAddress(Mockito.anyString())).thenReturn(null);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(roleDao);
        Mockito.when(userDao.create(Mockito.any())).thenReturn(user);
        Mockito.doNothing().when(rangerBizUtil).blockAuditorRoleUser();
        userProfile.setEmailAddress(null);
        VXPortalUser dbVXPortalUser = userMgr.createDefaultAccountUser(userProfile);
        Assertions.assertNotNull(dbVXPortalUser);
        Assertions.assertEquals(user.getId(), dbVXPortalUser.getId());
        Assertions.assertEquals(user.getFirstName(), dbVXPortalUser.getFirstName());
        Assertions.assertEquals(user.getLastName(), dbVXPortalUser.getLastName());
        Assertions.assertEquals(user.getLoginId(), dbVXPortalUser.getLoginId());
        Assertions.assertEquals(user.getEmailAddress(), dbVXPortalUser.getEmailAddress());
        Assertions.assertEquals(user.getPassword(), dbVXPortalUser.getPassword());
        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUser();
        Mockito.verify(daoManager, Mockito.atLeast(1)).getXXPortalUserRole();

        Mockito.when(userDao.findByLoginId(Mockito.anyString())).thenReturn(null);
        Mockito.when(userDao.findByEmailAddress(Mockito.anyString())).thenReturn(user);
        Mockito.when(restErrorUtil.createRESTException("The email address " + user.getEmailAddress() + " you've provided already exists. Please try again with different email address.", MessageEnums.OPER_NOT_ALLOWED_FOR_STATE)).thenThrow(new WebApplicationException());

        userProfile.setEmailAddress(user.getEmailAddress());
        assertThrows(WebApplicationException.class, () -> {
            userMgr.createDefaultAccountUser(userProfile);
        });
    }

    @Test
    public void test50AddUserRole() {
        setupUser();
        XXPortalUserRole xxPortalUserRole = new XXPortalUserRole();
        xxPortalUserRole.setId(userId);
        xxPortalUserRole.setUserRole("ROLE_USER");
        List<XXPortalUserRole> list = new ArrayList<>();
        list.add(xxPortalUserRole);
        XXPortalUserRoleDao userDao = Mockito.mock(XXPortalUserRoleDao.class);
        Mockito.when(daoManager.getXXPortalUserRole()).thenReturn(userDao);
        Mockito.when(userDao.findByUserId(userId)).thenReturn(list);
        try {
            userMgr.addUserRole(userId, "ROLE_SYS_ADMIN");
        } catch (Exception ignored) {
        }
        destroySession();
        userMgr.addUserRole(userId, "ROLE_SYS_ADMIN");
    }

    @Test
    public void test51UpdateUserWithPass() {
        setup();
        XXPortalUserDao userDao     = Mockito.mock(XXPortalUserDao.class);
        VXPortalUser    userProfile = userProfile();
        userProfile.setPassword("password1234");
        XXPortalUser user = new XXPortalUser();
        user.setId(userProfile.getId());
        user.setLoginId(userProfile.getLoginId());
        user.setEmailAddress(userProfile.getEmailAddress());
        user.setLoginId(userProfile.getLoginId());
        String encryptedPwd = userMgr.encrypt(userProfile.getLoginId(), userProfile.getPassword());
        user.setPassword(encryptedPwd);
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.getById(userProfile.getId())).thenReturn(user);
        Mockito.when(restErrorUtil.createRESTException(HttpServletResponse.SC_FORBIDDEN, "Logged-In user is not allowed to access requested user data", true)).thenThrow(new WebApplicationException());

        assertThrows(WebApplicationException.class, () -> {
            userMgr.updateUserWithPass(userProfile);
        });
    }

    @Test
    public void testIsUserDisabled_returnsTrueForNotActiveLocalAccount() {
        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);

        XXPortalUser user = new XXPortalUser();
        user.setLoginId(userLoginID);
        user.setStatus(RangerCommonEnums.ACT_STATUS_DISABLED);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(userLoginID)).thenReturn(user);

        Assertions.assertTrue(userMgr.isUserNotActive(userLoginID));
    }

    @Test
    public void testIsUserNotActive_returnsFalseForEnabledLocalAccount() {
        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);

        XXPortalUser user = new XXPortalUser();
        user.setLoginId(userLoginID);
        user.setStatus(RangerCommonEnums.ACT_STATUS_ACTIVE);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(userLoginID)).thenReturn(user);

        Assertions.assertFalse(userMgr.isUserNotActive(userLoginID));
    }

    @Test
    public void testIsUserNotActive_returnsFalseWhenNoLocalAccountExists() {
        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(userLoginID)).thenReturn(null);

        Assertions.assertFalse(userMgr.isUserNotActive(userLoginID));
    }

    @Test
    public void testIsUserNotActive_returnsFalseForBlankLoginId() {
        Assertions.assertFalse(userMgr.isUserNotActive(""));
        Assertions.assertFalse(userMgr.isUserNotActive(null));
    }

    @Test
    public void testIsUserNotActive_returnsTrueForDeactivatedLocalAccount() {
        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);

        XXPortalUser user = new XXPortalUser();
        user.setLoginId(userLoginID);
        user.setStatus(RangerCommonEnums.ACT_STATUS_DEACTIVATED);

        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        Mockito.when(userDao.findByLoginId(userLoginID)).thenReturn(user);

        Assertions.assertTrue(userMgr.isUserNotActive(userLoginID));
    }

    @Test
    public void testIsUserNotActive_returnsTrueForNonActiveLocalAccountStatuses() {
        XXPortalUserDao userDao = Mockito.mock(XXPortalUserDao.class);
        int[] nonActiveStatuses = {
                RangerCommonEnums.ACT_STATUS_PENDING_APPROVAL,
                RangerCommonEnums.ACT_STATUS_PENDING_ACTIVATION,
                RangerCommonEnums.ACT_STATUS_REJECTED,
                RangerCommonEnums.ACT_STATUS_PRE_REGISTRATION,
                RangerCommonEnums.ACT_STATUS_NO_LOGIN
        };
        Mockito.when(daoManager.getXXPortalUser()).thenReturn(userDao);
        for (int status : nonActiveStatuses) {
            XXPortalUser user = new XXPortalUser();
            user.setLoginId(userLoginID);
            user.setStatus(status);
            Mockito.when(userDao.findByLoginId(userLoginID)).thenReturn(user);
            Assertions.assertTrue(userMgr.isUserNotActive(userLoginID), "status " + status + " should be treated as not able to log in");
        }
    }

    private VXPortalUser userProfile() {
        VXPortalUser userProfile = new VXPortalUser();
        userProfile.setEmailAddress("test@test.com");
        userProfile.setFirstName("user12");
        userProfile.setLastName("test12");
        userProfile.setLoginId(userLoginID);
        userProfile.setPassword("usertest12323");
        userProfile.setUserSource(1);
        userProfile.setPublicScreenName("testuser");
        userProfile.setId(userId);
        return userProfile;
    }

    private XXPortalUser xxPortalUser(VXPortalUser userProfile) {
        XXPortalUser xxPortalUser = new XXPortalUser();
        xxPortalUser.setEmailAddress(userProfile.getEmailAddress());
        xxPortalUser.setFirstName(userProfile.getFirstName());
        xxPortalUser.setLastName(userProfile.getLastName());
        xxPortalUser.setLoginId(userProfile.getLoginId());
        xxPortalUser.setPassword(userProfile.getPassword());
        xxPortalUser.setUserSource(userProfile.getUserSource());
        xxPortalUser.setPublicScreenName(userProfile.getPublicScreenName());
        return xxPortalUser;
    }
}
