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

import org.junit.Test;

import javax.security.auth.Subject;
import javax.security.auth.login.AppConfigurationEntry;
import javax.security.auth.login.Configuration;
import javax.security.auth.login.LoginException;

import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class KerberosJAASConfigUserTest {
    private static final String CONFIG_NAME = "TestConfig";
    private static final String PRINCIPAL   = "user@EXAMPLE.COM";

    @Test
    public void testGetPrincipal() {
        Map<String, Object> options = new HashMap<>();

        options.put(InMemoryJAASConfiguration.JAAS_PRINCIPAL_PROP, PRINCIPAL);

        Configuration config = mock(Configuration.class);

        when(config.getAppConfigurationEntry(CONFIG_NAME)).thenReturn(buildEntries(options));

        assertEquals(PRINCIPAL, new KerberosJAASConfigUser(CONFIG_NAME, config).getPrincipal());
    }

    @Test
    public void testGetPrincipalNullEntries() {
        Configuration config = mock(Configuration.class);

        when(config.getAppConfigurationEntry(CONFIG_NAME)).thenReturn(null);

        KerberosJAASConfigUser user = new KerberosJAASConfigUser(CONFIG_NAME, config);

        assertNull(user.getPrincipal());
        assertFalse(user.useKeytabRelogin());
    }

    @Test(expected = LoginException.class)
    public void testCreateLoginContextFailsForNullConfigName() throws Exception {
        new KerberosJAASConfigUser(null, mock(Configuration.class)).createLoginContext(new Subject());
    }

    @Test
    public void testUseKeytabReloginFalseWhenTicketCacheNotSet() {
        assertFalse(newUser("true", null).useKeytabRelogin());
    }

    @Test
    public void testUseKeytabReloginFalseWhenTicketCacheDisabled() {
        assertFalse(newUser("true", "false").useKeytabRelogin());
    }

    @Test
    public void testUseKeytabReloginFalseWhenKeyTabDisabled() {
        assertFalse(newUser("false", "true").useKeytabRelogin());
    }

    @Test
    public void testUseKeytabReloginTrueWhenKeyTabAndTicketCacheEnabled() {
        assertTrue(newUser("true", "true").useKeytabRelogin());
    }

    private static KerberosJAASConfigUser newUser(String useKeyTab, String useTicketCache) {
        Map<String, Object> options = new HashMap<>();

        options.put("useKeyTab", useKeyTab);

        if (useTicketCache != null) {
            options.put("useTicketCache", useTicketCache);
        }

        Configuration config = mock(Configuration.class);

        when(config.getAppConfigurationEntry(CONFIG_NAME)).thenReturn(buildEntries(options));

        return new KerberosJAASConfigUser(CONFIG_NAME, config);
    }

    private static AppConfigurationEntry[] buildEntries(Map<String, Object> options) {
        return new AppConfigurationEntry[] {new AppConfigurationEntry("com.sun.security.auth.module.Krb5LoginModule", AppConfigurationEntry.LoginModuleControlFlag.REQUIRED, options)};
    }
}
