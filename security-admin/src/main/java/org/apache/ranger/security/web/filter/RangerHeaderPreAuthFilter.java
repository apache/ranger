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

import org.apache.commons.lang3.StringUtils;
import org.apache.ranger.biz.UserMgr;
import org.apache.ranger.common.PropertiesUtil;
import org.apache.ranger.common.RangerConstants;
import org.apache.ranger.entity.XXAuthSession;
import org.apache.ranger.plugin.util.SpiffeIdUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.web.authentication.WebAuthenticationDetails;
import org.springframework.web.filter.GenericFilterBean;

import javax.annotation.PostConstruct;
import javax.servlet.FilterChain;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServletRequest;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

public class RangerHeaderPreAuthFilter extends GenericFilterBean {
    private static final Logger LOG = LoggerFactory.getLogger(RangerHeaderPreAuthFilter.class);

    public static final String PROP_HEADER_AUTH_ENABLED        = "ranger.admin.authn.header.enabled";
    public static final String PROP_USERNAME_HEADER_NAME       = "ranger.admin.authn.header.username";
    public static final String PROP_SPIFFE_HEADER_NAME         = "ranger.admin.authn.header.spiffe";
    public static final String PROP_REQUEST_ID_HEADER_NAME     = "ranger.admin.authn.header.requestid";
    public static final String PROP_ROLES_HEADER_NAME          = "ranger.admin.authn.header.roles";
    public static final String ROLE_NAMESPACE_SEP              = ":";

    /**
     * Request attribute holding the Ranger roles resolved from the roles header of the current request;
     * absent when the request did not carry any recognized role.
     */
    public static final String ATTR_HEADER_AUTH_ROLES = "rangerHeaderAuthRoles";

    /**
     * External-facing role names accepted in the configured roles header, mapped to Ranger's
     * internal role constants (see {@link RangerConstants#VALID_USER_ROLE_LIST}).
     */
    private static final Map<String, String> EXTERNAL_ROLE_TO_RANGER_ROLE;

    static {
        Map<String, String> roleMap = new HashMap<>();

        roleMap.put("authz-role-admin", RangerConstants.ROLE_SYS_ADMIN);
        roleMap.put("authz-role-auditor", RangerConstants.ROLE_ADMIN_AUDITOR);
        roleMap.put("authz-role-user", RangerConstants.ROLE_USER);
        roleMap.put("authz-role-key-admin", RangerConstants.ROLE_KEY_ADMIN);
        roleMap.put("authz-role-key-admin-auditor", RangerConstants.ROLE_KEY_ADMIN_AUDITOR);

        EXTERNAL_ROLE_TO_RANGER_ROLE = Collections.unmodifiableMap(roleMap);
    }

    private boolean      headerAuthEnabled;
    private String       userNameHeaderName;
    private List<String> spiffeHeaderNames;
    private String       rolesHeaderName;

    @Autowired
    UserMgr userMgr;

    @PostConstruct
    protected void initialize() {
        headerAuthEnabled = PropertiesUtil.getBooleanProperty(PROP_HEADER_AUTH_ENABLED, false);

        if (headerAuthEnabled) {
            userNameHeaderName = PropertiesUtil.getProperty(PROP_USERNAME_HEADER_NAME);
            spiffeHeaderNames  = SpiffeIdUtil.parseHeaderNames(PropertiesUtil.getProperty(PROP_SPIFFE_HEADER_NAME));
            rolesHeaderName    = PropertiesUtil.getProperty(PROP_ROLES_HEADER_NAME);

            if (StringUtils.isBlank(userNameHeaderName) && spiffeHeaderNames.isEmpty()) {
                LOG.warn("Disabling header-based authentication, as neither {} nor {} is set", PROP_USERNAME_HEADER_NAME, PROP_SPIFFE_HEADER_NAME);

                headerAuthEnabled = false;
            }
        }
    }

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain) throws IOException, ServletException {
        if (headerAuthEnabled) {
            Authentication existingAuthn       = SecurityContextHolder.getContext().getAuthentication();
            boolean        isTrustedProxyAuthn = isTrustedProxyAuthentication(existingAuthn);

            /* trusted-proxy authn restored from the HTTP session is re-validated against the headers of every request, so that changes in the user or roles sent by the proxy take effect without re-login */
            if (existingAuthn == null || !existingAuthn.isAuthenticated() || isTrustedProxyAuthn) {
                HttpServletRequest httpRequest = (HttpServletRequest) request;
                String             username    = resolvePrincipal(httpRequest);

                if (StringUtils.isNotBlank(username)) {
                    List<GrantedAuthority> headerAuthorities = getAuthoritiesFromHeader(httpRequest);

                    if (headerAuthorities != null && !headerAuthorities.isEmpty()) {
                        httpRequest.setAttribute(ATTR_HEADER_AUTH_ROLES, toRoleNames(headerAuthorities));
                    }

                    if (!isTrustedProxyAuthn || isAuthenticationChanged(existingAuthn, username, headerAuthorities)) {
                        List<GrantedAuthority>    grantedAuthorities = getAuthorities(headerAuthorities, username);
                        final UserDetails         principal          = new User(username, "", grantedAuthorities);
                        RangerAuthenticationToken authToken          = new RangerAuthenticationToken(principal, grantedAuthorities, XXAuthSession.AUTH_TYPE_TRUSTED_PROXY);

                        authToken.setDetails(new WebAuthenticationDetails(httpRequest));

                        SecurityContextHolder.getContext().setAuthentication(authToken);

                        LOG.debug("Authenticated request using trusted headers for user={}, roles={}", username, toRoleNames(grantedAuthorities));
                    }
                } else if (!isTrustedProxyAuthn) {
                    LOG.debug("No trusted identity header found in the request!");
                }
            }
        } else {
            LOG.debug("Header-based authentication is disabled!");
        }

        chain.doFilter(request, response);
    }

    /**
     * Resolves the principal from trusted headers. The username header (user identity) takes
     * precedence; when it is absent, the SPIFFE header (service identity) is used and the
     * full SPIFFE ID becomes the principal (SPIFFE IDs are used as usernames in Ranger).
     */
    private String resolvePrincipal(HttpServletRequest httpRequest) {
        String username = StringUtils.isNotBlank(userNameHeaderName) ? StringUtils.trimToNull(httpRequest.getHeader(userNameHeaderName)) : null;

        if (StringUtils.isNotBlank(username)) {
            return username;
        }

        for (String spiffeHeaderName : spiffeHeaderNames) {
            String spiffeId = StringUtils.trimToNull(httpRequest.getHeader(spiffeHeaderName));

            if (SpiffeIdUtil.isValidSpiffeId(spiffeId)) {
                LOG.debug("Resolved SPIFFE ID '{}' from header '{}'", spiffeId, spiffeHeaderName);

                return spiffeId;
            } else if (StringUtils.isNotBlank(spiffeId)) {
                LOG.warn("SPIFFE header '{}' value is not a well-formed SPIFFE ID", spiffeHeaderName);
            }
        }

        return null;
    }

    /**
     * Resolves the authorities to assign to the authenticated user. When the trusted proxy
     * supplies roles via the configured roles header, those roles are honored; otherwise the
     * roles persisted for the user in the Ranger DB are used.
     */
    private List<GrantedAuthority> getAuthorities(List<GrantedAuthority> headerAuthorities, String username) {
        List<GrantedAuthority> ret = headerAuthorities;

        if (ret == null || ret.isEmpty()) {
            ret = getAuthoritiesFromRanger(username);
        }

        return ret == null ? Collections.emptyList() : ret;
    }

    private static boolean isTrustedProxyAuthentication(Authentication authn) {
        return authn instanceof RangerAuthenticationToken && authn.isAuthenticated() && ((RangerAuthenticationToken) authn).getAuthType() == XXAuthSession.AUTH_TYPE_TRUSTED_PROXY;
    }

    /**
     * A missing existing authentication is treated as changed. Roles are compared only when the current request
     * carries roles in the header, to avoid looking up the Ranger DB on every request; the session layer handles
     * requests without header roles.
     */
    private static boolean isAuthenticationChanged(Authentication existingAuthn, String username, List<GrantedAuthority> headerAuthorities) {
        boolean ret = existingAuthn == null || !StringUtils.equals(existingAuthn.getName(), username);

        if (!ret && headerAuthorities != null && !headerAuthorities.isEmpty()) {
            ret = !new HashSet<>(toRoleNames(existingAuthn.getAuthorities())).equals(new HashSet<>(toRoleNames(headerAuthorities)));
        }

        return ret;
    }

    private static List<String> toRoleNames(Collection<? extends GrantedAuthority> authorities) {
        List<String> ret = new ArrayList<>();

        if (authorities != null) {
            for (GrantedAuthority authority : authorities) {
                if (authority != null && authority.getAuthority() != null && !ret.contains(authority.getAuthority())) {
                    ret.add(authority.getAuthority());
                }
            }
        }

        return ret;
    }

    /**
     * Loads authorities from the configured roles header. External-facing role names
     * ({@code authz-role-admin}, {@code authz-role-auditor}, etc.) are mapped to Ranger's
     * internal role constants before being added to the authentication token. Internal role
     * names from {@link RangerConstants#VALID_USER_ROLE_LIST} are also accepted; any other
     * value is ignored.
     */
    private List<GrantedAuthority> getAuthoritiesFromHeader(HttpServletRequest httpRequest) {
        List<GrantedAuthority> ret = null;

        if (StringUtils.isNotBlank(rolesHeaderName)) {
            String rolesHeaderValue = httpRequest.getHeader(rolesHeaderName);

            if (StringUtils.isNotBlank(rolesHeaderValue)) {
                ret = new ArrayList<>();

                for (String role : rolesHeaderValue.split(",")) {
                    String trimmedRole = StringUtils.trimToNull(role);

                    if (trimmedRole != null) {
                        String rangerRole = resolveRoleFromHeader(trimmedRole);

                        if (rangerRole != null) {
                            ret.add(new SimpleGrantedAuthority(rangerRole));
                        } else {
                            LOG.warn("Ignoring unrecognized role '{}' received in header '{}'", trimmedRole, rolesHeaderName);
                        }
                    }
                }
            }
        }

        return ret;
    }

    /**
     * Maps an external-facing role name from the roles header to a Ranger internal role constant,
     * or returns the value unchanged when it is already a recognized internal role name.
     */
    private String resolveRoleFromHeader(String headerRole) {
        String ret = EXTERNAL_ROLE_TO_RANGER_ROLE.get(headerRole);

        if (ret == null) {
            if (RangerConstants.VALID_USER_ROLE_LIST.contains(headerRole)) {
                ret = headerRole;
            } else {
                int idxSep = headerRole.indexOf(ROLE_NAMESPACE_SEP);

                if (idxSep != -1) {
                    String roleName = headerRole.substring(idxSep + ROLE_NAMESPACE_SEP.length());

                    ret = EXTERNAL_ROLE_TO_RANGER_ROLE.get(roleName);
                }
            }
        }

        LOG.debug("resolveRoleFromHeader({}): ret={}", headerRole, ret);

        return ret;
    }

    /**
     * Loads authorities from Ranger DB
     */
    private List<GrantedAuthority> getAuthoritiesFromRanger(String username) {
        List<GrantedAuthority> ret      = null;
        Collection<String>     roleList = userMgr.getRolesByLoginId(username);

        if (roleList != null && !roleList.isEmpty()) {
            ret = new ArrayList<>();

            for (String role : roleList) {
                if (StringUtils.isNotBlank(role)) {
                    ret.add(new SimpleGrantedAuthority(role));
                }
            }
        }

        return ret;
    }
}
