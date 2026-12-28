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

import org.apache.ranger.common.PropertiesUtil;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import javax.servlet.FilterChain;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.HttpSession;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
@TestMethodOrder(MethodOrderer.MethodName.class)
public class TestRangerCSRFPreventionFilter {
    private static final String X_CUSTOM_HEADER = "X-CUSTOM_HEADER";
    private final        String userAgent       = "Mozilla";

    private static HttpServletResponse mockJsonErrorResponse(StringWriter responseBody) throws IOException {
        HttpServletResponse mockRes = Mockito.mock(HttpServletResponse.class);

        Mockito.when(mockRes.getWriter()).thenReturn(new PrintWriter(responseBody));

        return mockRes;
    }

    @Test
    public void testIsBrowser_matchesConfiguredAgents() throws Exception {
        System.setProperty("ranger.rest-csrf.browser-useragents-regex", "Mozilla,Chrome");
        System.setProperty("ranger.rest-csrf.custom-header", "X-XSRF-HEADER");
        System.setProperty("ranger.rest-csrf.methods-to-ignore", "GET,OPTIONS");

        RangerCSRFPreventionFilter filter = new RangerCSRFPreventionFilter();

        assertTrue(filter.isBrowser("Mozilla/5.0"));
        assertTrue(filter.isBrowser("Chrome/129"));
        assertFalse(filter.isBrowser("curl/8.0"));
    }

    @Test
    public void testNoHeaderDefaultConfig_badRequest() throws ServletException, IOException {
        // CSRF has not been sent
        HttpServletRequest mockReq = Mockito.mock(HttpServletRequest.class);
        Mockito.when(mockReq.getHeader(RangerCSRFPreventionFilter.HEADER_DEFAULT)).thenReturn(null);
        Mockito.when(mockReq.getHeader(RangerCSRFPreventionFilter.HEADER_USER_AGENT)).thenReturn(userAgent);

        Mockito.when(mockReq.getMethod()).thenReturn("POST");

        HttpSession session = Mockito.mock(HttpSession.class);
        Mockito.when(session.getAttribute(RangerCSRFPreventionFilter.CSRF_TOKEN)).thenReturn("valueUnimportant");
        Mockito.when(mockReq.getSession()).thenReturn(session);

        StringWriter        responseBody = new StringWriter();
        HttpServletResponse mockRes      = mockJsonErrorResponse(responseBody);
        FilterChain         mockChain    = Mockito.mock(FilterChain.class);

        // Object under test
        RangerCSRFPreventionFilter filter = new RangerCSRFPreventionFilter();
        filter.doFilter(mockReq, mockRes, mockChain);

        Mockito.verify(mockRes).setStatus(HttpServletResponse.SC_BAD_REQUEST);
        Mockito.verify(mockRes).setContentType("application/json;charset=UTF-8");
        Mockito.verify(mockRes, atLeastOnce()).getWriter();
        assertTrue(responseBody.toString().contains(RangerCSRFPreventionFilter.CSRF_REJECT_MSG_DESC));
        Mockito.verifyNoInteractions(mockChain);
    }

    @Test
    public void testHeaderPresentDefaultConfig_goodRequest() throws ServletException, IOException {
        // CSRF HAS been sent
        HttpServletRequest mockReq = Mockito.mock(HttpServletRequest.class);
        Mockito.when(mockReq.getHeader(RangerCSRFPreventionFilter.HEADER_DEFAULT)).thenReturn("valueUnimportant");

        HttpSession session = Mockito.mock(HttpSession.class);
        Mockito.when(session.getAttribute(RangerCSRFPreventionFilter.CSRF_TOKEN)).thenReturn("valueUnimportant");
        Mockito.when(mockReq.getSession()).thenReturn(session);

        // Objects to verify interactions based on request
        HttpServletResponse mockRes   = Mockito.mock(HttpServletResponse.class);
        FilterChain         mockChain = Mockito.mock(FilterChain.class);

        // Object under test
        RangerCSRFPreventionFilter filter = new RangerCSRFPreventionFilter();
        filter.doFilter(mockReq, mockRes, mockChain);

        Mockito.verify(mockChain).doFilter(mockReq, mockRes);
    }

    @Test
    public void testHeaderPresentDefaultConfig_badRequest() throws ServletException, IOException {
        // CSRF HAS been sent
        HttpServletRequest mockReq = Mockito.mock(HttpServletRequest.class);
        Mockito.when(mockReq.getHeader(RangerCSRFPreventionFilter.HEADER_DEFAULT)).thenReturn("valueUnimportant");
        Mockito.when(mockReq.getHeader(RangerCSRFPreventionFilter.HEADER_USER_AGENT)).thenReturn(userAgent);
        Mockito.when(mockReq.getMethod()).thenReturn("POST");

        HttpSession session = Mockito.mock(HttpSession.class);
        Mockito.when(session.getAttribute(RangerCSRFPreventionFilter.CSRF_TOKEN)).thenReturn("otherToken");
        Mockito.when(mockReq.getSession()).thenReturn(session);

        StringWriter        responseBody = new StringWriter();
        HttpServletResponse mockRes      = mockJsonErrorResponse(responseBody);
        FilterChain         mockChain    = Mockito.mock(FilterChain.class);

        // Object under test
        RangerCSRFPreventionFilter filter = new RangerCSRFPreventionFilter();
        filter.doFilter(mockReq, mockRes, mockChain);

        Mockito.verify(mockChain, Mockito.never()).doFilter(mockReq, mockRes);
        assertTrue(responseBody.toString().contains(RangerCSRFPreventionFilter.CSRF_REJECT_MSG_DESC));
    }

    @Test
    public void testHeaderPresentCustomHeaderConfig_goodRequest() throws ServletException, IOException {
        // CSRF HAS been sent
        PropertiesUtil.getPropertiesMap().put("ranger.rest-csrf.custom-header", X_CUSTOM_HEADER);
        HttpServletRequest mockReq = Mockito.mock(HttpServletRequest.class);
        Mockito.when(mockReq.getHeader(X_CUSTOM_HEADER)).thenReturn("valueUnimportant");

        HttpSession session = Mockito.mock(HttpSession.class);
        Mockito.when(session.getAttribute(RangerCSRFPreventionFilter.CSRF_TOKEN)).thenReturn("valueUnimportant");
        Mockito.when(mockReq.getSession()).thenReturn(session);

        // Objects to verify interactions based on request
        HttpServletResponse mockRes   = Mockito.mock(HttpServletResponse.class);
        FilterChain         mockChain = Mockito.mock(FilterChain.class);

        // Object under test
        RangerCSRFPreventionFilter filter = new RangerCSRFPreventionFilter();
        filter.doFilter(mockReq, mockRes, mockChain);

        Mockito.verify(mockChain).doFilter(mockReq, mockRes);
        PropertiesUtil.getPropertiesMap().remove("ranger.rest-csrf.custom-header");
    }

    @Test
    public void testMissingHeaderWithCustomHeaderConfig_badRequest() throws ServletException, IOException {
        // CSRF has not been sent
        PropertiesUtil.getPropertiesMap().put("ranger.rest-csrf.custom-header", X_CUSTOM_HEADER);
        HttpServletRequest mockReq = Mockito.mock(HttpServletRequest.class);
        Mockito.when(mockReq.getHeader(X_CUSTOM_HEADER)).thenReturn(null);
        Mockito.when(mockReq.getHeader(RangerCSRFPreventionFilter.HEADER_USER_AGENT)).thenReturn(userAgent);
        Mockito.when(mockReq.getMethod()).thenReturn("POST");

        HttpSession session = Mockito.mock(HttpSession.class);
        Mockito.when(session.getAttribute(RangerCSRFPreventionFilter.CSRF_TOKEN)).thenReturn("valueUnimportant");
        Mockito.when(mockReq.getSession()).thenReturn(session);

        StringWriter        responseBody = new StringWriter();
        HttpServletResponse mockRes      = mockJsonErrorResponse(responseBody);
        FilterChain         mockChain    = Mockito.mock(FilterChain.class);

        // Object under test
        RangerCSRFPreventionFilter filter = new RangerCSRFPreventionFilter();
        filter.doFilter(mockReq, mockRes, mockChain);

        Mockito.verifyNoInteractions(mockChain);
        PropertiesUtil.getPropertiesMap().remove("ranger.rest-csrf.custom-header");
    }

    @Test
    public void testMissingHeaderIgnoreGETMethodConfig_goodRequest() throws ServletException, IOException {
        // CSRF has not been sent
        HttpServletRequest mockReq = Mockito.mock(HttpServletRequest.class);
        Mockito.when(mockReq.getHeader(RangerCSRFPreventionFilter.HEADER_DEFAULT)).thenReturn(null);
        Mockito.when(mockReq.getMethod()).thenReturn("GET");
        Mockito.when(mockReq.getHeader(RangerCSRFPreventionFilter.HEADER_USER_AGENT)).thenReturn(userAgent);

        // Objects to verify interactions based on request
        HttpServletResponse mockRes   = Mockito.mock(HttpServletResponse.class);
        FilterChain         mockChain = Mockito.mock(FilterChain.class);

        // Object under test
        RangerCSRFPreventionFilter filter = new RangerCSRFPreventionFilter();
        filter.doFilter(mockReq, mockRes, mockChain);

        Mockito.verify(mockChain).doFilter(mockReq, mockRes);
    }

    @Test
    public void testMissingHeaderMultipleIgnoreMethodsConfig_badRequest() throws ServletException, IOException {
        // CSRF has not been sent
        HttpServletRequest mockReq = Mockito.mock(HttpServletRequest.class);
        Mockito.when(mockReq.getHeader(RangerCSRFPreventionFilter.HEADER_DEFAULT)).thenReturn(null);
        Mockito.when(mockReq.getMethod()).thenReturn("PUT");
        Mockito.when(mockReq.getHeader(RangerCSRFPreventionFilter.HEADER_USER_AGENT)).thenReturn(userAgent);

        HttpSession session = Mockito.mock(HttpSession.class);
        Mockito.when(session.getAttribute(RangerCSRFPreventionFilter.CSRF_TOKEN)).thenReturn("valueUnimportant");
        Mockito.when(mockReq.getSession()).thenReturn(session);

        StringWriter        responseBody = new StringWriter();
        HttpServletResponse mockRes      = mockJsonErrorResponse(responseBody);
        FilterChain         mockChain    = Mockito.mock(FilterChain.class);

        // Object under test
        RangerCSRFPreventionFilter filter = new RangerCSRFPreventionFilter();
        filter.doFilter(mockReq, mockRes, mockChain);

        Mockito.verifyNoInteractions(mockChain);
    }

    @Test
    public void testDoFilter_allowsWhenSpnegoAndTrustedProxy() throws Exception {
        RangerCSRFPreventionFilter filter = new RangerCSRFPreventionFilter();

        HttpServletRequest  req   = Mockito.mock(HttpServletRequest.class);
        HttpServletResponse res   = Mockito.mock(HttpServletResponse.class);
        FilterChain         chain = Mockito.mock(FilterChain.class);

        when(req.getAttribute("spnegoEnabled")).thenReturn(true);
        when(req.getAttribute("trustedProxyEnabled")).thenReturn(true);

        filter.doFilter(req, res, chain);

        verify(chain, times(1)).doFilter(any(ServletRequest.class), any(ServletResponse.class));
        verify(res, never()).setStatus(eq(HttpServletResponse.SC_BAD_REQUEST));
    }
}
