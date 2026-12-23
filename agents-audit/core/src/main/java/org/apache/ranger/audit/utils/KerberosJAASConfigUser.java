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

package org.apache.ranger.audit.utils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.security.auth.Subject;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.Configuration;
import javax.security.auth.login.LoginContext;
import javax.security.auth.login.LoginException;

/**
 * Used to authenticate and execute actions when Kerberos is enabled and a keytab is being used.
 *
 * */
public class KerberosJAASConfigUser extends AbstractKerberosUser {
    private static final Logger LOG = LoggerFactory.getLogger(KerberosJAASConfigUser.class);

    private static final String JAAS_USE_KEYTAB       = "useKeyTab";
    private static final String JAAS_USE_TICKET_CACHE = "useTicketCache";

    private final String        configName;
    private final Configuration config;
    private final boolean       optionUseKeyTab;
    private final boolean       optionUseTicketCache;

    public KerberosJAASConfigUser(final String configName, final Configuration config) {
        this.configName           = configName;
        this.config               = config;
        this.optionUseKeyTab      = getBooleanOption(JAAS_USE_KEYTAB);
        this.optionUseTicketCache = getBooleanOption(JAAS_USE_TICKET_CACHE);
    }


    @Override
    public String getPrincipal() {
        String                  ret     = null;
        AppConfigurationEntry[] entries = config.getAppConfigurationEntry(configName);

        if (entries != null) {
           for (AppConfigurationEntry entry : entries) {
               if (entry.getOptions().containsKey(InMemoryJAASConfiguration.JAAS_PRINCIPAL_PROP)) {
                   ret = (String) entry.getOptions().get(InMemoryJAASConfiguration.JAAS_PRINCIPAL_PROP);

                   break;
               }
           }
        }

        return ret;
    }

    /**
     * In-place relogin is used only with {@code useKeyTab=true} and
     * {@code useTicketCache=true}. In that combination {@code logout(); login()}
     * fails with {@code "No key to store"}, while a repeated {@code login()}
     * re-reads the ticket cache and falls back to the keytab.
     *
     * <p>With {@code useTicketCache=false} (the Cloudera Manager default for
     * plugins, and {@code rangeradmin_jaas.conf}), a repeated {@code login()} on
     * the same {@link LoginContext} returns the TGT from the first login without
     * contacting the KDC, so a full {@code logout(); login()} is required.
     */
    @Override
    protected boolean useKeytabRelogin() {
        return optionUseKeyTab && optionUseTicketCache;
    }

    private boolean getBooleanOption(String optionName) {
        boolean                 ret     = false;
        AppConfigurationEntry[] entries = config.getAppConfigurationEntry(configName);

        if (entries != null) {
            for (AppConfigurationEntry entry : entries) {
                Object value = entry.getOptions().get(optionName);

                if (value != null && Boolean.parseBoolean(value.toString())) {
                    ret = true;

                    break;
                }
            }
        }

        return ret;
    }

    @Override
    protected LoginContext createLoginContext(Subject subject) throws LoginException {
        if (LOG.isDebugEnabled()) {
            LOG.debug("==> KerberosJAASConfigUser.createLoginContext()");
        }

        if (LOG.isDebugEnabled()) {
            LOG.debug("<== KerberosJAASConfigUser.createLoginContext(), Subject: " + subject);
        }

        return new LoginContext(configName, subject, null, config);
    }
}
