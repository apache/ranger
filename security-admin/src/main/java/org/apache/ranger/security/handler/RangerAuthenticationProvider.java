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

package org.apache.ranger.security.handler;

import org.apache.ranger.authentication.unix.jaas.RoleUserAuthorityGranter;
import org.apache.ranger.authorization.hadoop.config.RangerAdminConfig;
import org.apache.ranger.authorization.utils.StringUtil;
import org.apache.ranger.biz.SessionMgr;
import org.apache.ranger.biz.UserMgr;
import org.apache.ranger.common.PropertiesUtil;
import org.apache.ranger.util.Pbkdf2PasswordEncoderCust;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.support.MessageSourceAccessor;
import org.springframework.ldap.core.support.DefaultTlsDirContextAuthenticationStrategy;
import org.springframework.ldap.core.support.LdapContextSource;
import org.springframework.security.authentication.AuthenticationProvider;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.authentication.DisabledException;
import org.springframework.security.authentication.LockedException;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.authentication.dao.DaoAuthenticationProvider;
import org.springframework.security.authentication.jaas.DefaultJaasAuthenticationProvider;
import org.springframework.security.authentication.jaas.memory.InMemoryConfiguration;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.core.GrantedAuthority;
import org.springframework.security.core.SpringSecurityMessageSource;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.userdetails.User;
import org.springframework.security.core.userdetails.UserDetails;
import org.springframework.security.ldap.DefaultSpringSecurityContextSource;
import org.springframework.security.ldap.authentication.BindAuthenticator;
import org.springframework.security.ldap.authentication.LdapAuthenticationProvider;
import org.springframework.security.ldap.authentication.LdapAuthenticator;
import org.springframework.security.ldap.authentication.ad.ActiveDirectoryLdapAuthenticationProvider;
import org.springframework.security.ldap.search.FilterBasedLdapUserSearch;
import org.springframework.security.ldap.userdetails.DefaultLdapAuthoritiesPopulator;
import org.springframework.security.provisioning.JdbcUserDetailsManager;

import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.AppConfigurationEntry.LoginModuleControlFlag;
import javax.security.auth.login.Configuration;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

public class RangerAuthenticationProvider implements AuthenticationProvider {
    private static final Logger logger = LoggerFactory.getLogger(RangerAuthenticationProvider.class);

    private static final AtomicBoolean AD_BIND_MODE_LOGGED         = new AtomicBoolean();
    private static final AtomicBoolean SEARCH_BIND_EMPTY_DN_WARNED = new AtomicBoolean();
    private static final AtomicBoolean UPN_BIND_BASE_DN_WARNED     = new AtomicBoolean();
    private static final AtomicBoolean UNKNOWN_AD_BIND_MODE_WARNED = new AtomicBoolean();

    private final boolean isFipsEnabled;

    protected MessageSourceAccessor messages = SpringSecurityMessageSource.getAccessor();

    @Autowired
    UserMgr userMgr;

    @Autowired
    SessionMgr sessionMgr;

    @Autowired
    @Qualifier("userService")
    private JdbcUserDetailsManager userDetailsService;

    private String            rangerAuthenticationMethod;
    private LdapAuthenticator authenticator;
    private boolean           ssoEnabled;

    public RangerAuthenticationProvider() {
        this.isFipsEnabled = RangerAdminConfig.getInstance().isFipsEnabled();
    }

    @Override
    public Authentication authenticate(Authentication authentication) throws AuthenticationException {
        if (isSsoEnabled()) {
            if (authentication != null) {
                authentication = getSSOAuthentication(authentication);

                if (authentication != null && authentication.isAuthenticated()) {
                    return authentication;
                }
            }
        } else {
            String sha256PasswordUpdateDisable = PropertiesUtil.getProperty("ranger.sha256Password.update.disable", "false");

            if (rangerAuthenticationMethod == null) {
                rangerAuthenticationMethod = "NONE";
            }

            if (authentication != null) {
                if ("LDAP".equalsIgnoreCase(rangerAuthenticationMethod)) {
                    authentication = getLdapAuthentication(authentication);

                    if (authentication != null && authentication.isAuthenticated()) {
                        blockNotActiveUser(authentication.getName());

                        return authentication;
                    } else {
                        authentication = getLdapBindAuthentication(authentication);

                        if (authentication != null && authentication.isAuthenticated()) {
                            blockNotActiveUser(authentication.getName());

                            return authentication;
                        }
                    }
                } else if ("ACTIVE_DIRECTORY".equalsIgnoreCase(rangerAuthenticationMethod)) {
                    authentication = getADAuthentication(authentication);

                    if (authentication != null && authentication.isAuthenticated()) {
                        blockNotActiveUser(authentication.getName());

                        return authentication;
                    }
                } else if ("UNIX".equalsIgnoreCase(rangerAuthenticationMethod)) {
                    boolean isPAMAuthEnabled = PropertiesUtil.getBooleanProperty("ranger.pam.authentication.enabled", false);

                    authentication = (isPAMAuthEnabled ? getPamAuthentication(authentication) : getUnixAuthentication(authentication));

                    if (authentication != null && authentication.isAuthenticated()) {
                        blockNotActiveUser(authentication.getName());

                        return authentication;
                    }
                } else if ("PAM".equalsIgnoreCase(rangerAuthenticationMethod)) {
                    authentication = getPamAuthentication(authentication);

                    if (authentication != null && authentication.isAuthenticated()) {
                        blockNotActiveUser(authentication.getName());

                        return authentication;
                    }
                }

                // Following are JDBC
                if (authentication != null && authentication.getName() != null && sessionMgr.isLoginIdLocked(authentication.getName())) {
                    logger.debug("Failed to authenticate since user account is locked");

                    throw new LockedException(messages.getMessage("AbstractUserDetailsAuthenticationProvider.locked", "User account is locked"));
                }

                if (this.isFipsEnabled) {
                    try {
                        authentication = getJDBCAuthentication(authentication, "");
                    } catch (Exception e) {
                        logger.error("JDBC Authentication failure: ", e);
                        throw e;
                    }

                    return authentication;
                }

                String encoder = "SHA256";

                try {
                    authentication = getJDBCAuthentication(authentication, encoder);
                } catch (Exception e) {
                    logger.debug("JDBC Authentication failure: ", e);
                }

                if (authentication != null && authentication.isAuthenticated()) {
                    return authentication;
                }

                if (authentication != null && !authentication.isAuthenticated()) {
                    logger.info("Authentication with SHA-256 failed. Now trying with MD5.");

                    encoder = "MD5";

                    String userName     = authentication.getName();
                    String userPassword = null;

                    if (authentication.getCredentials() != null) {
                        userPassword = authentication.getCredentials().toString();
                    }

                    try {
                        authentication = getJDBCAuthentication(authentication, encoder);
                    } catch (Exception e) {
                        throw e;
                    }

                    if (authentication != null && authentication.isAuthenticated()) {
                        if ("false".equalsIgnoreCase(sha256PasswordUpdateDisable)) {
                            userMgr.updatePasswordInSHA256(userName, userPassword, false);
                        }
                    }

                    return authentication;
                }

                return authentication;
            }
        }

        return authentication;
    }

    @Override
    public boolean supports(Class<?> authentication) {
        return authentication.equals(UsernamePasswordAuthenticationToken.class);
    }

    /**
     * ACTIVE_DIRECTORY dispatcher. ranger.ldap.ad.bind.mode selects one of
     * three explicit modes instead of always trying search+bind and falling
     * back to the UPN path:
     * <ul>
     * <li>legacy (default) - the pre-fix behavior, unchanged: search+bind
     * attempt followed by the UPN path with the original filter semantics</li>
     * <li>search-bind - strict service-account bind; an empty
     * ranger.ldap.ad.bind.dn logs a single WARN and skips the directory
     * entirely; no UPN fallback</li>
     * <li>upn-bind - direct user bind with no service account; requires
     * ranger.ldap.ad.base.dn, which is passed as rootDn to Spring's
     * ActiveDirectoryLdapAuthenticationProvider so the search stays inside the
     * admin-scoped tree; the filter comes from ranger.ldap.ad.upn.searchfilter
     * with Spring's native {0}=user@domain substitution</li>
     * </ul>
     * Unknown mode values fall back to legacy with a WARN. The JDBC fallback
     * for local accounts is preserved in every mode.
     */
    public Authentication getADAuthentication(Authentication authentication) {
        String mode = adBindMode();
        logAdBindModeOnce(mode);

        if ("search-bind".equalsIgnoreCase(mode)) {
            String rangerADBindDN = PropertiesUtil.getProperty("ranger.ldap.ad.bind.dn", "");

            if (rangerADBindDN.trim().isEmpty()) {
                warnEmptySearchBindDnOnce();

                return authentication;
            }

            return getADBindAuthentication(authentication);
        }

        if ("upn-bind".equalsIgnoreCase(mode)) {
            return getADUpnAuthentication(authentication);
        }

        if (!"legacy".equalsIgnoreCase(mode)) {
            warnUnknownAdBindModeOnce(mode);
        }

        // legacy: the pre-fix sequence, unchanged
        authentication = getADBindAuthentication(authentication);

        if (authentication != null && authentication.isAuthenticated()) {
            return authentication;
        }

        return getADLegacyUpnAuthentication(authentication);
    }

    /**
     * Direct user-bind against Active Directory (user@domain) without a bind
     * account. Only usable through ranger.ldap.ad.bind.mode=upn-bind.
     */
    private Authentication getADUpnAuthentication(Authentication authentication) {
        String rangerADBaseDn = PropertiesUtil.getProperty("ranger.ldap.ad.base.dn", "");

        if (rangerADBaseDn.trim().isEmpty()) {
            warnUpnBindBaseDnOnce();

            return authentication;
        }

        try {
            String rangerADURL           = PropertiesUtil.getProperty("ranger.ldap.ad.url", "");
            String rangerADDomain        = PropertiesUtil.getProperty("ranger.ldap.ad.domain", "");
            String rangerLdapDefaultRole = PropertiesUtil.getProperty("ranger.ldap.default.role", "ROLE_USER");

            // base.dn is passed as rootDn so the search stays inside the tree the
            // administrator scoped, instead of the whole domain partition.
            ActiveDirectoryLdapAuthenticationProvider adAuthenticationProvider = new ActiveDirectoryLdapAuthenticationProvider(rangerADDomain, rangerADURL, rangerADBaseDn);

            adAuthenticationProvider.setConvertSubErrorCodesToExceptions(true);
            adAuthenticationProvider.setUseAuthenticationRequestCredentials(true);
            adAuthenticationProvider.setSearchFilter(upnSearchFilter());

            // Grab the user-name and password out of the authentication object.
            String userName     = authentication.getName();
            String userPassword = "";

            if (authentication.getCredentials() != null) {
                userPassword = authentication.getCredentials().toString();
            }

            // getting user authenticated
            if (userName != null && userPassword != null && !userName.trim().isEmpty() && !userPassword.trim().isEmpty()) {
                final List<GrantedAuthority> grantedAuths = new ArrayList<>();

                grantedAuths.add(new SimpleGrantedAuthority(rangerLdapDefaultRole));

                final UserDetails    principal           = new User(userName, userPassword, grantedAuths);
                final Authentication finalAuthentication = new UsernamePasswordAuthenticationToken(principal, userPassword, grantedAuths);

                authentication = adAuthenticationProvider.authenticate(finalAuthentication);
            }

            return authentication;
        } catch (Exception e) {
            logger.error("AD Authentication Failed:", e);
        }

        return authentication;
    }

    private Authentication getADLegacyUpnAuthentication(Authentication authentication) {
        try {
            String rangerADURL                = PropertiesUtil.getProperty("ranger.ldap.ad.url", "");
            String rangerADDomain             = PropertiesUtil.getProperty("ranger.ldap.ad.domain", "");
            String rangerLdapDefaultRole      = PropertiesUtil.getProperty("ranger.ldap.default.role", "ROLE_USER");
            String rangerLdapUserSearchFilter = PropertiesUtil.getProperty("ranger.ldap.ad.user.searchfilter", "(sAMAccountName={0})");

            ActiveDirectoryLdapAuthenticationProvider adAuthenticationProvider = new ActiveDirectoryLdapAuthenticationProvider(rangerADDomain, rangerADURL);

            adAuthenticationProvider.setConvertSubErrorCodesToExceptions(true);
            adAuthenticationProvider.setUseAuthenticationRequestCredentials(true);
            adAuthenticationProvider.setSearchFilter(rangerLdapUserSearchFilter);

            // Grab the user-name and password out of the authentication object.
            String userName     = authentication.getName();
            String userPassword = "";

            if (authentication.getCredentials() != null) {
                userPassword = authentication.getCredentials().toString();
            }

            // getting user authenticated
            if (userName != null && userPassword != null && !userName.trim().isEmpty() && !userPassword.trim().isEmpty()) {
                final List<GrantedAuthority> grantedAuths = new ArrayList<>();

                grantedAuths.add(new SimpleGrantedAuthority(rangerLdapDefaultRole));

                final UserDetails    principal           = new User(userName, userPassword, grantedAuths);
                final Authentication finalAuthentication = new UsernamePasswordAuthenticationToken(principal, userPassword, grantedAuths);

                authentication = adAuthenticationProvider.authenticate(finalAuthentication);
            }

            return authentication;
        } catch (Exception e) {
            logger.error("AD Authentication Failed:", e);
        }

        return authentication;
    }

    /**
     * The search filter for upn-bind mode, with Spring's native substitution
     * semantics: {0} is replaced with user@domain.
     */
    static String upnSearchFilter() {
        String filter = PropertiesUtil.getProperty("ranger.ldap.ad.upn.searchfilter", "(&(objectClass=user)(userPrincipalName={0}))");

        if (filter == null || filter.trim().isEmpty()) {
            return "(&(objectClass=user)(userPrincipalName={0}))";
        }

        return filter;
    }

    static String adBindMode() {
        String rawMode = PropertiesUtil.getProperty("ranger.ldap.ad.bind.mode", "legacy");

        if (rawMode == null || rawMode.trim().isEmpty()) {
            return "legacy";
        }

        return rawMode.trim();
    }

    private void logAdBindModeOnce(String mode) {
        if (AD_BIND_MODE_LOGGED.compareAndSet(false, true)) {
            logger.info("Ranger AD bind mode [{}] from ranger.ldap.ad.bind.mode", mode);
        }
    }

    private void warnEmptySearchBindDnOnce() {
        if (SEARCH_BIND_EMPTY_DN_WARNED.compareAndSet(false, true)) {
            logger.warn("ranger.ldap.ad.bind.mode=search-bind but ranger.ldap.ad.bind.dn is empty - AD authentication is disabled; configure a service account or set ranger.ldap.ad.bind.mode=upn-bind for direct-bind login without one");
        }
    }

    private void warnUpnBindBaseDnOnce() {
        if (UPN_BIND_BASE_DN_WARNED.compareAndSet(false, true)) {
            logger.warn("ranger.ldap.ad.bind.mode=upn-bind requires ranger.ldap.ad.base.dn - AD authentication is disabled; set base.dn to the directory tree the search should cover");
        }
    }

    private void warnUnknownAdBindModeOnce(String mode) {
        if (UNKNOWN_AD_BIND_MODE_WARNED.compareAndSet(false, true)) {
            logger.warn("Unknown ranger.ldap.ad.bind.mode [{}] - falling back to legacy; expected legacy, search-bind or upn-bind", mode);
        }
    }

    public Authentication getPamAuthentication(Authentication authentication) {
        try {
            String                            rangerLdapDefaultRole      = PropertiesUtil.getProperty("ranger.ldap.default.role", "ROLE_USER");
            DefaultJaasAuthenticationProvider jaasAuthenticationProvider = new DefaultJaasAuthenticationProvider();
            String                            loginModuleName            = "org.apache.ranger.authentication.unix.jaas.PamLoginModule";
            LoginModuleControlFlag            controlFlag                = LoginModuleControlFlag.REQUIRED;
            Map<String, String>               options                    = PropertiesUtil.getPropertiesMap();

            if (!options.containsKey("ranger.pam.service")) {
                options.put("ranger.pam.service", "ranger-admin");
            }

            AppConfigurationEntry                appConfigurationEntry          = new AppConfigurationEntry(loginModuleName, controlFlag, options);
            AppConfigurationEntry[]              appConfigurationEntries        = new AppConfigurationEntry[] {appConfigurationEntry};
            Map<String, AppConfigurationEntry[]> appConfigurationEntriesOptions = new HashMap<>();

            appConfigurationEntriesOptions.put("SPRINGSECURITY", appConfigurationEntries);

            Configuration configuration = new InMemoryConfiguration(appConfigurationEntriesOptions);

            jaasAuthenticationProvider.setConfiguration(configuration);

            RoleUserAuthorityGranter   authorityGranter  = new RoleUserAuthorityGranter();
            RoleUserAuthorityGranter[] authorityGranters = new RoleUserAuthorityGranter[] {authorityGranter};

            jaasAuthenticationProvider.setAuthorityGranters(authorityGranters);
            jaasAuthenticationProvider.afterPropertiesSet();

            String userName     = authentication.getName();
            String userPassword = "";

            if (authentication.getCredentials() != null) {
                userPassword = authentication.getCredentials().toString();
            }

            // getting user authenticated
            if (userName != null && userPassword != null && !userName.trim().isEmpty() && !userPassword.trim().isEmpty()) {
                final List<GrantedAuthority> grantedAuths = new ArrayList<>();

                grantedAuths.add(new SimpleGrantedAuthority(rangerLdapDefaultRole));

                final UserDetails    principal           = new User(userName, userPassword, grantedAuths);
                final Authentication finalAuthentication = new UsernamePasswordAuthenticationToken(principal, userPassword, grantedAuths);

                authentication = jaasAuthenticationProvider.authenticate(finalAuthentication);
                authentication = getAuthenticationWithGrantedAuthority(authentication);
            }

            return authentication;
        } catch (Exception e) {
            logger.debug("Pam Authentication Failed:", e);
        }

        return authentication;
    }

    public Authentication getUnixAuthentication(Authentication authentication) {
        try {
            String                               rangerLdapDefaultRole          = PropertiesUtil.getProperty("ranger.ldap.default.role", "ROLE_USER");
            DefaultJaasAuthenticationProvider    jaasAuthenticationProvider     = new DefaultJaasAuthenticationProvider();
            String                               loginModuleName                = "org.apache.ranger.authentication.unix.jaas.RemoteUnixLoginModule";
            LoginModuleControlFlag               controlFlag                    = LoginModuleControlFlag.REQUIRED;
            Map<String, String>                  options                        = PropertiesUtil.getPropertiesMap();
            AppConfigurationEntry                appConfigurationEntry          = new AppConfigurationEntry(loginModuleName, controlFlag, options);
            AppConfigurationEntry[]              appConfigurationEntries        = new AppConfigurationEntry[] {appConfigurationEntry};
            Map<String, AppConfigurationEntry[]> appConfigurationEntriesOptions = new HashMap<>();

            appConfigurationEntriesOptions.put("SPRINGSECURITY", appConfigurationEntries);

            Configuration configuration = new InMemoryConfiguration(appConfigurationEntriesOptions);

            jaasAuthenticationProvider.setConfiguration(configuration);

            RoleUserAuthorityGranter   authorityGranter  = new RoleUserAuthorityGranter();
            RoleUserAuthorityGranter[] authorityGranters = new RoleUserAuthorityGranter[] {authorityGranter};

            jaasAuthenticationProvider.setAuthorityGranters(authorityGranters);
            jaasAuthenticationProvider.afterPropertiesSet();

            String userName     = authentication.getName();
            String userPassword = "";

            if (authentication.getCredentials() != null) {
                userPassword = authentication.getCredentials().toString();
            }

            // getting user authenticated
            if (userName != null && userPassword != null && !userName.trim().isEmpty() && !userPassword.trim().isEmpty()) {
                final List<GrantedAuthority> grantedAuths = new ArrayList<>();

                grantedAuths.add(new SimpleGrantedAuthority(rangerLdapDefaultRole));

                final UserDetails    principal           = new User(userName, userPassword, grantedAuths);
                final Authentication finalAuthentication = new UsernamePasswordAuthenticationToken(principal, userPassword, grantedAuths);

                authentication = jaasAuthenticationProvider.authenticate(finalAuthentication);
                authentication = getAuthenticationWithGrantedAuthority(authentication);
            }

            return authentication;
        } catch (Exception e) {
            logger.debug("Unix Authentication Failed:", e);
        }

        return authentication;
    }

    public String getRangerAuthenticationMethod() {
        return rangerAuthenticationMethod;
    }

    public void setRangerAuthenticationMethod(String rangerAuthenticationMethod) {
        this.rangerAuthenticationMethod = rangerAuthenticationMethod;
    }

    public LdapAuthenticator getAuthenticator() {
        return authenticator;
    }

    public void setAuthenticator(LdapAuthenticator authenticator) {
        this.authenticator = authenticator;
    }

    public Authentication getAuthenticationWithGrantedAuthority(Authentication authentication) {
        UsernamePasswordAuthenticationToken result;

        if (authentication != null && authentication.isAuthenticated()) {
            final List<GrantedAuthority> grantedAuths = getAuthorities(authentication.getName());
            final UserDetails            userDetails  = new User(authentication.getName(), authentication.getCredentials().toString(), grantedAuths);

            result = new UsernamePasswordAuthenticationToken(userDetails, authentication.getCredentials(), grantedAuths);
            result.setDetails(authentication.getDetails());

            return result;
        }

        return authentication;
    }

    /**
     * @return the ssoEnabled
     */
    public boolean isSsoEnabled() {
        return ssoEnabled;
    }

    /**
     * @param ssoEnabled the ssoEnabled to set
     */
    public void setSsoEnabled(boolean ssoEnabled) {
        this.ssoEnabled = ssoEnabled;
    }

    private Authentication getLdapAuthentication(Authentication authentication) {
        try {
            // getting ldap settings
            String  rangerLdapURL                = PropertiesUtil.getProperty("ranger.ldap.url", "");
            String  rangerLdapUserDNPattern      = PropertiesUtil.getProperty("ranger.ldap.user.dnpattern", "");
            String  rangerLdapGroupSearchBase    = PropertiesUtil.getProperty("ranger.ldap.group.searchbase", "");
            String  rangerLdapGroupSearchFilter  = PropertiesUtil.getProperty("ranger.ldap.group.searchfilter", "");
            String  rangerLdapGroupRoleAttribute = PropertiesUtil.getProperty("ranger.ldap.group.roleattribute", "");
            String  rangerLdapDefaultRole        = PropertiesUtil.getProperty("ranger.ldap.default.role", "ROLE_USER");
            boolean rangerIsStartTlsEnabled      = Boolean.parseBoolean(PropertiesUtil.getProperty("ranger.ldap.starttls", "false"));

            // taking the user-name and password from the authentication
            // object.
            String userName     = authentication.getName();
            String userPassword = "";

            if (authentication.getCredentials() != null) {
                userPassword = authentication.getCredentials().toString();
            }

            // populating LDAP context source with LDAP URL and user-DN-pattern
            LdapContextSource ldapContextSource = new DefaultSpringSecurityContextSource(rangerLdapURL);

            if (rangerIsStartTlsEnabled) {
                ldapContextSource.setPooled(false);
                ldapContextSource.setAuthenticationStrategy(new DefaultTlsDirContextAuthenticationStrategy());
            }

            ldapContextSource.setCacheEnvironmentProperties(false);
            ldapContextSource.setAnonymousReadOnly(true);

            // Creating BindAuthenticator using Ldap Context Source.
            BindAuthenticator bindAuthenticator = new BindAuthenticator(ldapContextSource);
            //String[] userDnPatterns = new String[] { rangerLdapUserDNPattern };
            String[] userDnPatterns = rangerLdapUserDNPattern.split(";");

            bindAuthenticator.setUserDnPatterns(userDnPatterns);

            LdapAuthenticationProvider ldapAuthenticationProvider;

            if (!StringUtil.isEmpty(rangerLdapGroupSearchBase) && !StringUtil.isEmpty(rangerLdapGroupSearchFilter)) {
                // Creating LDAP authorities populator using Ldap context source and
                // Ldap group search base.
                // populating LDAP authorities populator with group search
                // base,group role attribute, group search filter.
                DefaultLdapAuthoritiesPopulator defaultLdapAuthoritiesPopulator = new DefaultLdapAuthoritiesPopulator(ldapContextSource, rangerLdapGroupSearchBase);
                defaultLdapAuthoritiesPopulator.setGroupRoleAttribute(rangerLdapGroupRoleAttribute);
                defaultLdapAuthoritiesPopulator.setGroupSearchFilter(rangerLdapGroupSearchFilter);
                defaultLdapAuthoritiesPopulator.setIgnorePartialResultException(true);

                // Creating Ldap authentication provider using BindAuthenticator and Ldap authentication populator
                ldapAuthenticationProvider = new LdapAuthenticationProvider(bindAuthenticator, defaultLdapAuthoritiesPopulator);
            } else {
                ldapAuthenticationProvider = new LdapAuthenticationProvider(bindAuthenticator);
            }

            // getting user authenticated
            if (userName != null && userPassword != null && !userName.trim().isEmpty() && !userPassword.trim().isEmpty()) {
                final List<GrantedAuthority> grantedAuths = new ArrayList<>();

                grantedAuths.add(new SimpleGrantedAuthority(rangerLdapDefaultRole));

                final UserDetails principal = new User(userName, userPassword, grantedAuths);

                final Authentication finalAuthentication = new UsernamePasswordAuthenticationToken(principal, userPassword, grantedAuths);

                authentication = ldapAuthenticationProvider.authenticate(finalAuthentication);
                authentication = getAuthenticationWithGrantedAuthority(authentication);
            }

            return authentication;
        } catch (Exception e) {
            logger.error("LDAP Authentication Failed:", e);
        }

        return authentication;
    }

    private Authentication getADBindAuthentication(Authentication authentication) {
        try {
            String  rangerADURL                = PropertiesUtil.getProperty("ranger.ldap.ad.url", "");
            String  rangerLdapADBase           = PropertiesUtil.getProperty("ranger.ldap.ad.base.dn", "");
            String  rangerADBindDN             = PropertiesUtil.getProperty("ranger.ldap.ad.bind.dn", "");
            String  rangerADBindPassword       = PropertiesUtil.getProperty("ranger.ldap.ad.bind.password", "");
            String  rangerLdapDefaultRole      = PropertiesUtil.getProperty("ranger.ldap.default.role", "ROLE_USER");
            String  rangerLdapReferral         = PropertiesUtil.getProperty("ranger.ldap.ad.referral", "follow");
            String  rangerLdapUserSearchFilter = PropertiesUtil.getProperty("ranger.ldap.ad.user.searchfilter", "(sAMAccountName={0})");
            boolean rangerIsStartTlsEnabled    = Boolean.parseBoolean(PropertiesUtil.getProperty("ranger.ldap.starttls", "false"));
            String  userName                   = authentication.getName();
            String  userPassword               = "";

            if (authentication.getCredentials() != null) {
                userPassword = authentication.getCredentials().toString();
            }

            LdapContextSource ldapContextSource = new DefaultSpringSecurityContextSource(rangerADURL);

            ldapContextSource.setUserDn(rangerADBindDN);
            ldapContextSource.setPassword(rangerADBindPassword);
            ldapContextSource.setReferral(rangerLdapReferral);
            ldapContextSource.setCacheEnvironmentProperties(true);
            ldapContextSource.setAnonymousReadOnly(false);
            ldapContextSource.setPooled(true);

            if (rangerIsStartTlsEnabled) {
                ldapContextSource.setPooled(false);
                ldapContextSource.setAuthenticationStrategy(new DefaultTlsDirContextAuthenticationStrategy());
            }

            ldapContextSource.afterPropertiesSet();

            //String searchFilter="(sAMAccountName={0})";
            if (rangerLdapUserSearchFilter == null || rangerLdapUserSearchFilter.trim().isEmpty()) {
                rangerLdapUserSearchFilter = "(sAMAccountName={0})";
            }

            FilterBasedLdapUserSearch userSearch = new FilterBasedLdapUserSearch(rangerLdapADBase, rangerLdapUserSearchFilter, ldapContextSource);

            userSearch.setSearchSubtree(true);

            BindAuthenticator bindAuthenticator = new BindAuthenticator(ldapContextSource);

            bindAuthenticator.setUserSearch(userSearch);
            bindAuthenticator.afterPropertiesSet();

            LdapAuthenticationProvider ldapAuthenticationProvider = new LdapAuthenticationProvider(bindAuthenticator);

            if (userName != null && userPassword != null && !userName.trim().isEmpty() && !userPassword.trim().isEmpty()) {
                final List<GrantedAuthority> grantedAuths = new ArrayList<>();

                grantedAuths.add(new SimpleGrantedAuthority(rangerLdapDefaultRole));

                final UserDetails    principal           = new User(userName, userPassword, grantedAuths);
                final Authentication finalAuthentication = new UsernamePasswordAuthenticationToken(principal, userPassword, grantedAuths);

                authentication = ldapAuthenticationProvider.authenticate(finalAuthentication);
                authentication = getAuthenticationWithGrantedAuthority(authentication);
            }

            return authentication;
        } catch (Exception e) {
            logger.error("AD bind Authentication Failed:", e);
        }

        return authentication;
    }

    private Authentication getLdapBindAuthentication(Authentication authentication) {
        try {
            String  rangerLdapURL                = PropertiesUtil.getProperty("ranger.ldap.url", "");
            String  rangerLdapUserDNPattern      = PropertiesUtil.getProperty("ranger.ldap.user.dnpattern", "");
            String  rangerLdapGroupSearchBase    = PropertiesUtil.getProperty("ranger.ldap.group.searchbase", "");
            String  rangerLdapGroupSearchFilter  = PropertiesUtil.getProperty("ranger.ldap.group.searchfilter", "");
            String  rangerLdapGroupRoleAttribute = PropertiesUtil.getProperty("ranger.ldap.group.roleattribute", "");
            String  rangerLdapDefaultRole        = PropertiesUtil.getProperty("ranger.ldap.default.role", "ROLE_USER");
            String  rangerLdapBase               = PropertiesUtil.getProperty("ranger.ldap.base.dn", "");
            String  rangerLdapBindDN             = PropertiesUtil.getProperty("ranger.ldap.bind.dn", "");
            String  rangerLdapBindPassword       = PropertiesUtil.getProperty("ranger.ldap.bind.password", "");
            String  rangerLdapReferral           = PropertiesUtil.getProperty("ranger.ldap.referral", "follow");
            String  rangerLdapUserSearchFilter   = PropertiesUtil.getProperty("ranger.ldap.user.searchfilter", "(uid={0})");
            boolean rangerIsStartTlsEnabled      = Boolean.parseBoolean(PropertiesUtil.getProperty("ranger.ldap.starttls", "false"));
            String  userName                     = authentication.getName();
            String  userPassword                 = "";

            if (authentication.getCredentials() != null) {
                userPassword = authentication.getCredentials().toString();
            }

            LdapContextSource ldapContextSource = new DefaultSpringSecurityContextSource(rangerLdapURL);

            ldapContextSource.setUserDn(rangerLdapBindDN);
            ldapContextSource.setPassword(rangerLdapBindPassword);
            ldapContextSource.setReferral(rangerLdapReferral);
            ldapContextSource.setCacheEnvironmentProperties(false);
            ldapContextSource.setAnonymousReadOnly(false);
            ldapContextSource.setPooled(true);

            if (rangerIsStartTlsEnabled) {
                ldapContextSource.setPooled(false);
                ldapContextSource.setAuthenticationStrategy(new DefaultTlsDirContextAuthenticationStrategy());
            }

            ldapContextSource.afterPropertiesSet();

            DefaultLdapAuthoritiesPopulator defaultLdapAuthoritiesPopulator = new DefaultLdapAuthoritiesPopulator(ldapContextSource, rangerLdapGroupSearchBase);

            defaultLdapAuthoritiesPopulator.setGroupRoleAttribute(rangerLdapGroupRoleAttribute);
            defaultLdapAuthoritiesPopulator.setGroupSearchFilter(rangerLdapGroupSearchFilter);
            defaultLdapAuthoritiesPopulator.setIgnorePartialResultException(true);

            //String searchFilter="(uid={0})";
            if (rangerLdapUserSearchFilter == null || rangerLdapUserSearchFilter.trim().isEmpty()) {
                rangerLdapUserSearchFilter = "(uid={0})";
            }

            FilterBasedLdapUserSearch userSearch = new FilterBasedLdapUserSearch(rangerLdapBase, rangerLdapUserSearchFilter, ldapContextSource);

            userSearch.setSearchSubtree(true);

            BindAuthenticator bindAuthenticator = new BindAuthenticator(ldapContextSource);

            bindAuthenticator.setUserSearch(userSearch);

            String[] userDnPatterns = new String[] {rangerLdapUserDNPattern};

            bindAuthenticator.setUserDnPatterns(userDnPatterns);
            bindAuthenticator.afterPropertiesSet();

            LdapAuthenticationProvider ldapAuthenticationProvider = new LdapAuthenticationProvider(bindAuthenticator, defaultLdapAuthoritiesPopulator);

            if (userName != null && userPassword != null && !userName.trim().isEmpty() && !userPassword.trim().isEmpty()) {
                final List<GrantedAuthority> grantedAuths = new ArrayList<>();

                grantedAuths.add(new SimpleGrantedAuthority(rangerLdapDefaultRole));

                final UserDetails    principal           = new User(userName, userPassword, grantedAuths);
                final Authentication finalAuthentication = new UsernamePasswordAuthenticationToken(principal, userPassword, grantedAuths);

                authentication = ldapAuthenticationProvider.authenticate(finalAuthentication);
                authentication = getAuthenticationWithGrantedAuthority(authentication);
            }

            return authentication;
        } catch (Exception e) {
            logger.error("LDAP bind Authentication Failed:", e);
        }

        return authentication;
    }

    private Authentication getJDBCAuthentication(Authentication authentication, String encoder) throws AuthenticationException {
        try {
            DaoAuthenticationProvider authenticator = new DaoAuthenticationProvider();

            authenticator.setUserDetailsService(userDetailsService);

            if (this.isFipsEnabled) {
                if (authentication != null && authentication.getCredentials() != null && !authentication.isAuthenticated()) {
                    Pbkdf2PasswordEncoderCust passwordEncoder = new Pbkdf2PasswordEncoderCust(authentication.getName());

                    passwordEncoder.setEncodeHashAsBase64(true);
                    authenticator.setPasswordEncoder(passwordEncoder);
                }
            } else {
                if ("SHA256".equalsIgnoreCase(encoder) && authentication != null) {
                    authenticator.setPasswordEncoder(new RangerCustomPasswordEncoder(authentication.getName(), "SHA-256"));
                } else if ("MD5".equalsIgnoreCase(encoder) && authentication != null) {
                    authenticator.setPasswordEncoder(new RangerCustomPasswordEncoder(authentication.getName(), "MD5"));
                }
            }

            String userName     = "";
            String userPassword = "";

            if (authentication != null) {
                userName = authentication.getName();

                if (authentication.getCredentials() != null) {
                    userPassword = authentication.getCredentials().toString();
                }
            }

            String rangerLdapDefaultRole = PropertiesUtil.getProperty("ranger.ldap.default.role", "ROLE_USER");

            if (userName != null && userPassword != null && !userName.trim().isEmpty() && !userPassword.trim().isEmpty()) {
                final List<GrantedAuthority> grantedAuths = new ArrayList<>();

                grantedAuths.add(new SimpleGrantedAuthority(rangerLdapDefaultRole));

                final UserDetails    principal           = new User(userName, userPassword, grantedAuths);
                final Authentication finalAuthentication = new UsernamePasswordAuthenticationToken(principal, userPassword, grantedAuths);

                authentication = authenticator.authenticate(finalAuthentication);

                return getAuthenticationWithGrantedAuthority(authentication);
            } else {
                if (authentication != null && !authentication.isAuthenticated()) {
                    throw new BadCredentialsException("Bad credentials");
                }
            }
        } catch (Exception e) {
            throw e;
        } catch (Throwable t) {
            throw new BadCredentialsException("Bad credentials", t);
        }

        return authentication;
    }

    private void blockNotActiveUser(String userName) {
        if (userName != null && userMgr.isUserNotActive(userName)) {
            logger.info("Authentication rejected - Ranger account for user [{}] is disabled", userName);
            throw new DisabledException(messages.getMessage("AbstractUserDetailsAuthenticationProvider.disabled", "User account is disabled"));
        }
    }

    private List<GrantedAuthority> getAuthorities(String username) {
        Collection<String>           roleList     = userMgr.getRolesByLoginId(username);
        final List<GrantedAuthority> grantedAuths = new ArrayList<>();

        for (String role : roleList) {
            grantedAuths.add(new SimpleGrantedAuthority(role));
        }

        return grantedAuths;
    }

    private Authentication getSSOAuthentication(Authentication authentication) throws AuthenticationException {
        return authentication;
    }
}
