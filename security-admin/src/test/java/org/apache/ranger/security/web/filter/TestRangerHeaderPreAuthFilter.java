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
package org.apache.ranger.security.web.filter;

import org.apache.ranger.biz.UserMgr;
import org.apache.ranger.common.PropertiesUtil;
import org.apache.ranger.entity.XXAuthSession;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.core.userdetails.User;

import javax.servlet.FilterChain;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@TestMethodOrder(MethodOrderer.MethodName.class)
public class TestRangerHeaderPreAuthFilter {
    @BeforeEach
    public void setUp() {
        SecurityContextHolder.clearContext();
    }

    @AfterEach
    public void tearDown() {
        SecurityContextHolder.clearContext();

        PropertiesUtil.getPropertiesMap().remove(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED);
        PropertiesUtil.getPropertiesMap().remove(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME);
        PropertiesUtil.getPropertiesMap().remove(RangerHeaderPreAuthFilter.PROP_SPIFFE_HEADER_NAME);
        PropertiesUtil.getPropertiesMap().remove(RangerHeaderPreAuthFilter.PROP_REQUEST_ID_HEADER_NAME);
        PropertiesUtil.getPropertiesMap().remove(RangerHeaderPreAuthFilter.PROP_ROLES_HEADER_NAME);
    }

    @Test
    public void testDoFilter_disabled_passesThrough() throws Exception {
        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);
        FilterChain         chain    = mock(FilterChain.class);

        filter.doFilter(request, response, chain);

        verify(chain).doFilter(request, response);
        verify(userMgr, never()).getRolesByLoginId(anyString());
        assertNull(SecurityContextHolder.getContext().getAuthentication());
    }

    @Test
    public void testDoFilter_enabled_missingUsername_passesThrough() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);
        FilterChain         chain    = mock(FilterChain.class);

        // no username header — getHeader returns null by default

        filter.doFilter(request, response, chain);

        verify(chain).doFilter(request, response);
        verify(userMgr, never()).getRolesByLoginId(anyString());
        assertNull(SecurityContextHolder.getContext().getAuthentication());
    }

    @Test
    public void testDoFilter_enabled_withUsername_setsAuthenticationFromRangerDbRoles() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        when(userMgr.getRolesByLoginId("joeuser")).thenReturn(Arrays.asList("ROLE_SYS_ADMIN", "ROLE_USER"));

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);
                assertTrue(auth instanceof RangerAuthenticationToken);
                RangerAuthenticationToken rangerAuth = (RangerAuthenticationToken) auth;
                assertEquals(XXAuthSession.AUTH_TYPE_TRUSTED_PROXY, rangerAuth.getAuthType());
                assertEquals("joeuser", auth.getName());

                Collection<?> authorities = auth.getAuthorities();
                assertEquals(2, authorities.size());
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_SYS_ADMIN".equals(a.toString())));
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_USER".equals(a.toString())));
            }
        };

        filter.doFilter(request, response, chain);
    }

    @Test
    public void testDoFilter_enabled_withSpiffeHeader_setsSpiffeIdAuthentication() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_SPIFFE_HEADER_NAME, "X-Spiffe-Id");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        // The full SPIFFE ID is the username in Ranger, so roles are looked up by the whole SPIFFE ID.
        String spiffeId = "spiffe://prod-cluster.k8s.example.com/ns/ingress-nginx/sa/nginx-ingress";

        when(userMgr.getRolesByLoginId(spiffeId)).thenReturn(Collections.singletonList("ROLE_USER"));

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn(null);
        // Realistic production SPIFFE ID: DNS-style Kubernetes cluster trust domain + namespace/service-account.
        when(request.getHeader("X-Spiffe-Id")).thenReturn(spiffeId);

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);
                assertTrue(auth instanceof RangerAuthenticationToken);
                RangerAuthenticationToken rangerAuth = (RangerAuthenticationToken) auth;
                assertEquals(XXAuthSession.AUTH_TYPE_TRUSTED_PROXY, rangerAuth.getAuthType());
                assertEquals(spiffeId, auth.getName());
            }
        };

        filter.doFilter(request, response, chain);
    }

    @Test
    public void testDoFilter_enabled_usernameHeaderTakesPrecedenceOverSpiffe() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_SPIFFE_HEADER_NAME, "X-Spiffe-Id");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        when(userMgr.getRolesByLoginId("joeuser")).thenReturn(Collections.singletonList("ROLE_USER"));

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);
                assertEquals("joeuser", auth.getName());
            }
        };

        filter.doFilter(request, response, chain);

        verify(userMgr, never()).getRolesByLoginId("service-sa");
    }

    @Test
    public void testDoFilter_enabled_multipleSpiffeHeaders_usesFirstValid() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_SPIFFE_HEADER_NAME, "X-Spiffe-Id, X-Workload-Id");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        String spiffeId = "spiffe://my-cluster/ns/service-namespace/sa/service-sa";

        when(userMgr.getRolesByLoginId(spiffeId)).thenReturn(Collections.singletonList("ROLE_USER"));

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Spiffe-Id")).thenReturn("not-a-spiffe-id");
        when(request.getHeader("X-Workload-Id")).thenReturn(spiffeId);

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);
                assertEquals(spiffeId, auth.getName());
            }
        };

        filter.doFilter(request, response, chain);
    }

    @Test
    public void testDoFilter_enabled_malformedSpiffeHeader_passesThrough() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_SPIFFE_HEADER_NAME, "X-Spiffe-Id");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);
        FilterChain         chain    = mock(FilterChain.class);

        when(request.getHeader("X-Spiffe-Id")).thenReturn("not-a-spiffe-id");

        filter.doFilter(request, response, chain);

        verify(chain).doFilter(request, response);
        verify(userMgr, never()).getRolesByLoginId(anyString());
        assertNull(SecurityContextHolder.getContext().getAuthentication());
    }

    @Test
    public void testDoFilter_enabled_specValidNonSpireLayoutSpiffeHeader_authenticatesFullId() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_SPIFFE_HEADER_NAME, "X-Spiffe-Id");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        // Valid SPIFFE ID per the SPIFFE spec that does not use the SPIRE /ns/<ns>/sa/<sa> layout.
        // The full SPIFFE ID is used as the authenticated principal.
        String spiffeId = "spiffe://example.org/workload/frontend";

        when(userMgr.getRolesByLoginId(spiffeId)).thenReturn(Collections.singletonList("ROLE_USER"));

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Spiffe-Id")).thenReturn(spiffeId);

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);
                assertTrue(auth instanceof RangerAuthenticationToken);
                RangerAuthenticationToken rangerAuth = (RangerAuthenticationToken) auth;
                assertEquals(XXAuthSession.AUTH_TYPE_TRUSTED_PROXY, rangerAuth.getAuthType());
                assertEquals(spiffeId, auth.getName());
            }
        };

        filter.doFilter(request, response, chain);
    }

    @Test
    public void testDoFilter_enabled_spiffeHeaderWithIllegalChars_passesThrough() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_SPIFFE_HEADER_NAME, "X-Spiffe-Id");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);
        FilterChain         chain    = mock(FilterChain.class);

        // Correct layout but the service-account contains whitespace, which is not an allowed SPIFFE character.
        when(request.getHeader("X-Spiffe-Id")).thenReturn("spiffe://my-cluster/ns/prod/sa/service sa");

        filter.doFilter(request, response, chain);

        verify(chain).doFilter(request, response);
        verify(userMgr, never()).getRolesByLoginId(anyString());
        assertNull(SecurityContextHolder.getContext().getAuthentication());
    }

    @Test
    public void testDoFilter_enabled_existingAuthenticatedContext_doesNotOverrideAuthentication() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        UsernamePasswordAuthenticationToken existingAuth = new UsernamePasswordAuthenticationToken("existing-user", "pwd", Collections.singletonList(new SimpleGrantedAuthority("test-role")));

        SecurityContextHolder.getContext().setAuthentication(existingAuth);

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);
        FilterChain         chain    = mock(FilterChain.class);

        filter.doFilter(request, response, chain);

        verify(chain).doFilter(request, response);
        verify(userMgr, never()).getRolesByLoginId(anyString());
        assertEquals(existingAuth, SecurityContextHolder.getContext().getAuthentication());
    }

    @Test
    public void testDoFilter_enabled_withExternalRolesHeader_mapsToInternalRoles() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_ROLES_HEADER_NAME, "X-Forwarded-Roles");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");
        when(request.getHeader("X-Forwarded-Roles")).thenReturn("authz-role-admin, authz-role-user");

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);
                assertTrue(auth instanceof RangerAuthenticationToken);
                RangerAuthenticationToken rangerAuth = (RangerAuthenticationToken) auth;
                assertEquals(XXAuthSession.AUTH_TYPE_TRUSTED_PROXY, rangerAuth.getAuthType());
                assertEquals("joeuser", auth.getName());

                Collection<?> authorities = auth.getAuthorities();
                assertEquals(2, authorities.size());
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_SYS_ADMIN".equals(a.toString())));
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_USER".equals(a.toString())));
            }
        };

        filter.doFilter(request, response, chain);

        verify(userMgr, never()).getRolesByLoginId(anyString());
    }

    @Test
    void testDoFilter_enabled_withExternalScopedRolesHeader_mapsToInternalRoles() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_ROLES_HEADER_NAME, "X-Forwarded-Roles");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");
        when(request.getHeader("X-Forwarded-Roles")).thenReturn("udf:authz-role-admin, udf:authz-role-user");

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);
                assertTrue(auth instanceof RangerAuthenticationToken);
                RangerAuthenticationToken rangerAuth = (RangerAuthenticationToken) auth;
                assertEquals(XXAuthSession.AUTH_TYPE_TRUSTED_PROXY, rangerAuth.getAuthType());
                assertEquals("joeuser", auth.getName());

                Collection<?> authorities = auth.getAuthorities();
                assertEquals(2, authorities.size());
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_SYS_ADMIN".equals(a.toString())));
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_USER".equals(a.toString())));
            }
        };

        filter.doFilter(request, response, chain);

        verify(userMgr, never()).getRolesByLoginId(anyString());
    }

    @Test
    public void testDoFilter_enabled_withRolesHeader_setsAuthenticationFromHeaderRoles() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_ROLES_HEADER_NAME, "X-Forwarded-Roles");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");
        when(request.getHeader("X-Forwarded-Roles")).thenReturn("ROLE_SYS_ADMIN, ROLE_USER");

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);
                assertTrue(auth instanceof RangerAuthenticationToken);
                RangerAuthenticationToken rangerAuth = (RangerAuthenticationToken) auth;
                assertEquals(XXAuthSession.AUTH_TYPE_TRUSTED_PROXY, rangerAuth.getAuthType());
                assertEquals("joeuser", auth.getName());

                Collection<?> authorities = auth.getAuthorities();
                assertEquals(2, authorities.size());
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_SYS_ADMIN".equals(a.toString())));
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_USER".equals(a.toString())));
            }
        };

        filter.doFilter(request, response, chain);

        // roles came from the trusted header, so the Ranger DB must not be consulted
        verify(userMgr, never()).getRolesByLoginId(anyString());
    }

    @Test
    public void testDoFilter_enabled_rolesHeaderWithUnknownRoles_ignoresInvalidAndKeepsValid() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_ROLES_HEADER_NAME, "X-Forwarded-Roles");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");
        when(request.getHeader("X-Forwarded-Roles")).thenReturn("ROLE_ADMIN_AUDITOR, ROLE_BOGUS, , ROLE_USER");

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);

                Collection<?> authorities = auth.getAuthorities();
                assertEquals(2, authorities.size());
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_ADMIN_AUDITOR".equals(a.toString())));
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_USER".equals(a.toString())));
            }
        };

        filter.doFilter(request, response, chain);

        verify(userMgr, never()).getRolesByLoginId(anyString());
    }

    @Test
    public void testDoFilter_enabled_rolesHeaderWithNoValidRoles_fallsBackToRangerDbRoles() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_ROLES_HEADER_NAME, "X-Forwarded-Roles");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        when(userMgr.getRolesByLoginId("joeuser")).thenReturn(Collections.singletonList("ROLE_USER"));

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");
        when(request.getHeader("X-Forwarded-Roles")).thenReturn("ROLE_BOGUS");

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);

                Collection<?> authorities = auth.getAuthorities();
                assertEquals(1, authorities.size());
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_USER".equals(a.toString())));
            }
        };

        filter.doFilter(request, response, chain);

        verify(userMgr).getRolesByLoginId("joeuser");
    }

    @Test
    public void testDoFilter_enabled_rolesHeaderConfiguredButAbsent_fallsBackToRangerDbRoles() throws Exception {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_ROLES_HEADER_NAME, "X-Forwarded-Roles");

        RangerHeaderPreAuthFilter filter  = new RangerHeaderPreAuthFilter();
        UserMgr                   userMgr = mock(UserMgr.class);

        filter.userMgr = userMgr;
        filter.initialize();

        when(userMgr.getRolesByLoginId("joeuser")).thenReturn(Arrays.asList("ROLE_SYS_ADMIN", "ROLE_USER"));

        HttpServletRequest  request  = mock(HttpServletRequest.class);
        HttpServletResponse response = mock(HttpServletResponse.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");
        // roles header configured but not present in the request

        FilterChain chain = new FilterChain() {
            @Override
            public void doFilter(ServletRequest req, ServletResponse res) {
                org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

                assertNotNull(auth);

                Collection<?> authorities = auth.getAuthorities();
                assertEquals(2, authorities.size());
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_SYS_ADMIN".equals(a.toString())));
                assertTrue(authorities.stream().anyMatch(a -> "ROLE_USER".equals(a.toString())));
            }
        };

        filter.doFilter(request, response, chain);

        verify(userMgr).getRolesByLoginId("joeuser");
    }

    @Test
    void testDoFilter_enabled_existingTrustedProxyAuthn_sameUserAndRoles_keepsAuthentication() throws Exception {
        RangerHeaderPreAuthFilter filter       = rolesHeaderFilter();
        RangerAuthenticationToken existingAuth = trustedProxyToken("joeuser", "ROLE_SYS_ADMIN", "ROLE_USER");

        SecurityContextHolder.getContext().setAuthentication(existingAuth);

        HttpServletRequest request = mock(HttpServletRequest.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");
        when(request.getHeader("X-Forwarded-Roles")).thenReturn("udf:authz-role-user, udf:authz-role-admin");

        filter.doFilter(request, mock(HttpServletResponse.class), mock(FilterChain.class));

        assertSame(existingAuth, SecurityContextHolder.getContext().getAuthentication());
        verify(request).setAttribute(RangerHeaderPreAuthFilter.ATTR_HEADER_AUTH_ROLES, Arrays.asList("ROLE_USER", "ROLE_SYS_ADMIN"));
        verify(filter.userMgr, never()).getRolesByLoginId(anyString());
    }

    @Test
    void testDoFilter_enabled_existingTrustedProxyAuthn_changedRoles_replacesAuthentication() throws Exception {
        RangerHeaderPreAuthFilter filter = rolesHeaderFilter();

        SecurityContextHolder.getContext().setAuthentication(trustedProxyToken("joeuser", "ROLE_SYS_ADMIN"));

        HttpServletRequest request = mock(HttpServletRequest.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");
        when(request.getHeader("X-Forwarded-Roles")).thenReturn("udf:authz-role-auditor");

        filter.doFilter(request, mock(HttpServletResponse.class), mock(FilterChain.class));

        org.springframework.security.core.Authentication auth = SecurityContextHolder.getContext().getAuthentication();

        assertEquals("joeuser", auth.getName());
        assertEquals(1, auth.getAuthorities().size());
        assertTrue(auth.getAuthorities().stream().anyMatch(a -> "ROLE_ADMIN_AUDITOR".equals(a.getAuthority())));
        verify(request).setAttribute(RangerHeaderPreAuthFilter.ATTR_HEADER_AUTH_ROLES, Collections.singletonList("ROLE_ADMIN_AUDITOR"));
    }

    @Test
    void testDoFilter_enabled_existingTrustedProxyAuthn_changedUser_replacesAuthentication() throws Exception {
        RangerHeaderPreAuthFilter filter = rolesHeaderFilter();

        SecurityContextHolder.getContext().setAuthentication(trustedProxyToken("joeuser", "ROLE_SYS_ADMIN"));

        HttpServletRequest request = mock(HttpServletRequest.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("janeuser");
        when(request.getHeader("X-Forwarded-Roles")).thenReturn("udf:authz-role-admin");

        filter.doFilter(request, mock(HttpServletResponse.class), mock(FilterChain.class));

        assertEquals("janeuser", SecurityContextHolder.getContext().getAuthentication().getName());
    }

    @Test
    void testDoFilter_enabled_existingTrustedProxyAuthn_noRolesHeader_keepsAuthenticationWithoutDbLookup() throws Exception {
        RangerHeaderPreAuthFilter filter       = rolesHeaderFilter();
        RangerAuthenticationToken existingAuth = trustedProxyToken("joeuser", "ROLE_SYS_ADMIN");

        SecurityContextHolder.getContext().setAuthentication(existingAuth);

        HttpServletRequest request = mock(HttpServletRequest.class);

        when(request.getHeader("X-Forwarded-User")).thenReturn("joeuser");

        filter.doFilter(request, mock(HttpServletResponse.class), mock(FilterChain.class));

        assertSame(existingAuth, SecurityContextHolder.getContext().getAuthentication());
        verify(request, never()).setAttribute(eq(RangerHeaderPreAuthFilter.ATTR_HEADER_AUTH_ROLES), any());
        verify(filter.userMgr, never()).getRolesByLoginId(anyString());
    }

    @Test
    void testIsAuthenticationChanged_nullExistingAuthn_returnsTrue() throws Exception {
        Method isAuthenticationChanged = RangerHeaderPreAuthFilter.class.getDeclaredMethod("isAuthenticationChanged", Authentication.class, String.class, List.class);

        isAuthenticationChanged.setAccessible(true);

        assertEquals(Boolean.TRUE, isAuthenticationChanged.invoke(null, null, "alice", null));
        assertEquals(Boolean.TRUE, isAuthenticationChanged.invoke(null, null, "alice", Collections.singletonList(new SimpleGrantedAuthority("ROLE_SYS_ADMIN"))));
    }

    private RangerHeaderPreAuthFilter rolesHeaderFilter() {
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_HEADER_AUTH_ENABLED, "true");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_USERNAME_HEADER_NAME, "X-Forwarded-User");
        PropertiesUtil.getPropertiesMap().put(RangerHeaderPreAuthFilter.PROP_ROLES_HEADER_NAME, "X-Forwarded-Roles");

        RangerHeaderPreAuthFilter filter = new RangerHeaderPreAuthFilter();

        filter.userMgr = mock(UserMgr.class);
        filter.initialize();

        return filter;
    }

    private static RangerAuthenticationToken trustedProxyToken(String username, String... roles) {
        List<GrantedAuthority> authorities = new ArrayList<>();

        for (String role : roles) {
            authorities.add(new SimpleGrantedAuthority(role));
        }

        return new RangerAuthenticationToken(new User(username, "", authorities), authorities, XXAuthSession.AUTH_TYPE_TRUSTED_PROXY);
    }
}
