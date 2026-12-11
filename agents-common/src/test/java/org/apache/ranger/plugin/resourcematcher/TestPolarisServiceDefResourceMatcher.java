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
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ranger.plugin.resourcematcher;

import org.apache.ranger.plugin.model.RangerPolicy.RangerPolicyResource;
import org.apache.ranger.plugin.model.RangerServiceDef;
import org.apache.ranger.plugin.model.RangerServiceDef.RangerResourceDef;
import org.apache.ranger.plugin.policyengine.RangerAccessRequest.ResourceElementMatchingScope;
import org.apache.ranger.plugin.store.EmbeddedServiceDefsUtil;
import org.apache.ranger.plugin.util.RangerAccessRequestUtil;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestPolarisServiceDefResourceMatcher {
    @Test
    public void testPolarisResourcesAreCaseSensitive() throws Exception {
        RangerServiceDef serviceDef = loadPolarisServiceDef();

        assertNotNull(serviceDef);
        assertFalse(serviceDef.getResources().isEmpty());

        for (RangerResourceDef resourceDef : serviceDef.getResources()) {
            Map<String, String> options = resourceDef.getMatcherOptions();

            assertEquals(RangerDefaultResourceMatcher.class.getName(), resourceDef.getMatcher(), resourceDef.getName());
            assertFalse(RangerAbstractResourceMatcher.getOptionIgnoreCase(options), resourceDef.getName());
            assertTrue(RangerAbstractResourceMatcher.getOptionWildCard(options), resourceDef.getName());
        }
    }

    @Test
    public void testNamespacePolicyDoesNotMatchDifferentCase() throws Exception {
        RangerResourceDef            resourceDef = findResource("namespace");
        RangerDefaultResourceMatcher matcher     = createMatcher(resourceDef, "Sales");
        Map<String, Object>          evalContext = evalContext();

        assertTrue(matcher.isMatch("Sales", ResourceElementMatchingScope.SELF, evalContext));
        assertFalse(matcher.isMatch("sales", ResourceElementMatchingScope.SELF, evalContext));
        assertFalse(matcher.isMatch("SALES", ResourceElementMatchingScope.SELF, evalContext));
    }

    @Test
    public void testTablePolicyDoesNotMatchDifferentCase() throws Exception {
        RangerResourceDef            resourceDef = findResource("table");
        RangerDefaultResourceMatcher matcher     = createMatcher(resourceDef, "Orders");
        Map<String, Object>          evalContext = evalContext();

        assertTrue(matcher.isMatch("Orders", ResourceElementMatchingScope.SELF, evalContext));
        assertFalse(matcher.isMatch("orders", ResourceElementMatchingScope.SELF, evalContext));
    }

    @Test
    public void testWildcardMatchRemainsCaseSensitive() throws Exception {
        RangerResourceDef            resourceDef = findResource("namespace");
        RangerDefaultResourceMatcher matcher     = createMatcher(resourceDef, "Sal*");
        Map<String, Object>          evalContext = evalContext();

        assertTrue(matcher.isMatch("Sales", ResourceElementMatchingScope.SELF, evalContext));
        assertFalse(matcher.isMatch("sales", ResourceElementMatchingScope.SELF, evalContext));
    }

    private RangerServiceDef loadPolarisServiceDef() throws Exception {
        return EmbeddedServiceDefsUtil.instance().getEmbeddedServiceDef(EmbeddedServiceDefsUtil.EMBEDDED_SERVICEDEF_POLARIS_NAME);
    }

    private RangerResourceDef findResource(String name) throws Exception {
        RangerResourceDef ret = null;

        for (RangerResourceDef resourceDef : loadPolarisServiceDef().getResources()) {
            if (name.equals(resourceDef.getName())) {
                ret = resourceDef;
                break;
            }
        }

        assertNotNull(ret, name);

        return ret;
    }

    private RangerDefaultResourceMatcher createMatcher(RangerResourceDef resourceDef, String policyValue) {
        RangerDefaultResourceMatcher matcher        = new RangerDefaultResourceMatcher();
        RangerPolicyResource         policyResource = new RangerPolicyResource();

        policyResource.setValues(Collections.singletonList(policyValue));
        matcher.setResourceDef(resourceDef);
        matcher.setPolicyResource(policyResource);
        matcher.init();

        return matcher;
    }

    private Map<String, Object> evalContext() {
        Map<String, Object> evalContext = new HashMap<>();

        RangerAccessRequestUtil.setCurrentUserInContext(evalContext, "user");

        return evalContext;
    }
}
