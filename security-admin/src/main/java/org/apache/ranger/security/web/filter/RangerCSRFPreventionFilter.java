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
import org.apache.ranger.common.PropertiesUtil;
import org.apache.ranger.plugin.util.JsonUtilsV2;
import org.apache.ranger.view.VXResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.servlet.Filter;
import javax.servlet.FilterChain;
import javax.servlet.FilterConfig;
import javax.servlet.ServletException;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.HttpSession;

import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

public class RangerCSRFPreventionFilter implements Filter {
    private static final Logger LOG = LoggerFactory.getLogger(RangerCSRFPreventionFilter.class);

    public static final String BROWSER_USER_AGENT_PARAM       = "ranger.rest-csrf.browser-useragents-regex";
    public static final String BROWSER_USER_AGENTS_DEFAULT    = "Mozilla,Opera,Chrome";
    public static final String CUSTOM_METHODS_TO_IGNORE_PARAM = "ranger.rest-csrf.methods-to-ignore";
    public static final String METHODS_TO_IGNORE_DEFAULT      = "GET,OPTIONS,HEAD,TRACE";
    public static final String CUSTOM_HEADER_PARAM            = "ranger.rest-csrf.custom-header";
    public static final String HEADER_DEFAULT                 = "X-XSRF-HEADER";
    public static final String HEADER_USER_AGENT              = "User-Agent";
    public static final String CSRF_TOKEN                     = "_csrfToken";

    public static final String CSRF_REJECT_LOG_MESSAGE = "Missing header or invalid Header value for CSRF Vulnerability Protection";
    public static final String CSRF_REJECT_MSG_DESC = "CSRF token invalid or missing; refresh the page or re-login.";

    private static final boolean IS_CSRF_ENABLED = PropertiesUtil.getBooleanProperty("ranger.rest-csrf.enabled", true);

    private String      headerName = HEADER_DEFAULT;
    private Set<String> methodsToIgnore;
    private String[]    browserUserAgents;

    public RangerCSRFPreventionFilter() {
        try {
            if (IS_CSRF_ENABLED) {
                init(null);
            }
        } catch (Exception e) {
            LOG.error("Error while initializing Filter : {}", e.getMessage());
        }
    }

    public void init(FilterConfig filterConfig) throws ServletException {
        String customHeader = PropertiesUtil.getProperty(CUSTOM_HEADER_PARAM, HEADER_DEFAULT);

        if (customHeader != null) {
            headerName = customHeader;
        }

        String customMethodsToIgnore = PropertiesUtil.getProperty(CUSTOM_METHODS_TO_IGNORE_PARAM, METHODS_TO_IGNORE_DEFAULT);

        if (customMethodsToIgnore != null) {
            parseMethodsToIgnore(customMethodsToIgnore);
        } else {
            parseMethodsToIgnore(METHODS_TO_IGNORE_DEFAULT);
        }

        String agents = PropertiesUtil.getProperty(BROWSER_USER_AGENT_PARAM, BROWSER_USER_AGENTS_DEFAULT);

        if (agents == null) {
            agents = BROWSER_USER_AGENTS_DEFAULT;
        }

        parseBrowserUserAgents(agents);

        LOG.info("Adding cross-site request forgery (CSRF) protection");
    }

    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain) throws IOException, ServletException {
        if (IS_CSRF_ENABLED) {
            final HttpServletRequest  httpRequest         = (HttpServletRequest) request;
            final HttpServletResponse httpResponse        = (HttpServletResponse) response;
            boolean                   spnegoEnabled       = httpRequest.getAttribute("spnegoEnabled") != null && Boolean.parseBoolean(String.valueOf(httpRequest.getAttribute("spnegoEnabled")));
            boolean                   trustedProxyEnabled = httpRequest.getAttribute("trustedProxyEnabled") != null && Boolean.parseBoolean(String.valueOf(httpRequest.getAttribute("trustedProxyEnabled")));

            handleHttpInteraction(new ServletFilterHttpInteraction(httpRequest, httpResponse, chain), spnegoEnabled, trustedProxyEnabled);
        } else {
            chain.doFilter(request, response);
        }
    }

    public void destroy() {
    }

    public void handleHttpInteraction(HttpInteraction httpInteraction, boolean spnegoEnabled, boolean trustedProxyEnabled) throws IOException, ServletException {
        HttpSession session         = ((ServletFilterHttpInteraction) httpInteraction).getSession();
        String      clientCsrfToken = httpInteraction.getHeader(headerName);
        String      actualCsrfToken = StringUtils.EMPTY;

        if (session != null) {
            actualCsrfToken = (String) session.getAttribute(CSRF_TOKEN);
        } else {
            LOG.debug("Session is null");
        }

        LOG.debug("actualCsrfToken = {}, clientCsrfToken = {}, trustedProxy = {}, for {}", actualCsrfToken, clientCsrfToken, trustedProxyEnabled, ((ServletFilterHttpInteraction) httpInteraction).httpRequest.getRequestURI());

        /* When the request is from Knox, then spnegoEnabled and trustedProxyEnabled are true.
         * In this case Knox inserts XSRF header with proper value for POST & PUT requests and hence proceed with authentication filter
         */
        if ((spnegoEnabled && trustedProxyEnabled) || clientCsrfToken != null && clientCsrfToken.equals(actualCsrfToken) || !isBrowser(httpInteraction.getHeader(HEADER_USER_AGENT)) || methodsToIgnore.contains(httpInteraction.getMethod())) {
            httpInteraction.proceed();
        } else {
            LOG.error(CSRF_REJECT_LOG_MESSAGE);

            httpInteraction.sendCsrfRejected();
        }
    }

    protected boolean isBrowser(String userAgent) {
        boolean isWeb = false;

        if (browserUserAgents != null && browserUserAgents.length > 0 && userAgent != null) {
            for (String ua : browserUserAgents) {
                if (userAgent.toLowerCase().startsWith(ua.toLowerCase())) {
                    isWeb = true;
                    break;
                }
            }
        }

        return isWeb;
    }

    void parseMethodsToIgnore(String mti) {
        String[] methods = mti.split(",");

        methodsToIgnore = new HashSet<>();

        Collections.addAll(methodsToIgnore, methods);
    }

    void parseBrowserUserAgents(String userAgents) {
        browserUserAgents = userAgents.split(",");
    }

    public interface HttpInteraction {
        /**
         * Returns the value of a header.
         *
         * @param header name of header
         * @return value of header
         */
        String getHeader(String header);

        /**
         * Returns the method.
         *
         * @return method
         */
        String getMethod();

        /**
         * Called by the filter after it decides that the request may proceed.
         *
         * @throws IOException if there is an I/O error
         * @throws ServletException if the implementation relies on the servlet API and a
         * servlet API call has failed
         */
        void proceed() throws IOException, ServletException;

        /**
         * Called by the filter after it decides that the request is a potential
         * CSRF attack and therefore must be rejected.
         *
         * @throws IOException if there is an I/O error
         */
        void sendCsrfRejected() throws IOException;
    }

    private static final class ServletFilterHttpInteraction implements HttpInteraction {
        private final FilterChain         chain;
        private final HttpServletRequest  httpRequest;
        private final HttpServletResponse httpResponse;

        /**
         * Creates a new ServletFilterHttpInteraction.
         *
         * @param httpRequest request to process
         * @param httpResponse response to process
         * @param chain filter chain to forward to if HTTP interaction is allowed
         */
        public ServletFilterHttpInteraction(HttpServletRequest httpRequest, HttpServletResponse httpResponse, FilterChain chain) {
            this.httpRequest  = httpRequest;
            this.httpResponse = httpResponse;
            this.chain        = chain;
        }

        @Override
        public String getHeader(String header) {
            return httpRequest.getHeader(header);
        }

        @Override
        public String getMethod() {
            return httpRequest.getMethod();
        }

        @Override
        public void proceed() throws IOException, ServletException {
            chain.doFilter(httpRequest, httpResponse);
        }

        @Override
        public void sendCsrfRejected() throws IOException {
            VXResponse vxResponse = new VXResponse();

            vxResponse.setStatusCode(VXResponse.STATUS_ERROR);
            vxResponse.setMsgDesc(CSRF_REJECT_MSG_DESC);

            httpResponse.setStatus(HttpServletResponse.SC_BAD_REQUEST);
            httpResponse.setContentType("application/json;charset=UTF-8");
            httpResponse.setCharacterEncoding("UTF-8");
            httpResponse.getWriter().write(JsonUtilsV2.objToJson(vxResponse));
        }

        public HttpSession getSession() {
            return httpRequest.getSession();
        }
    }
}
