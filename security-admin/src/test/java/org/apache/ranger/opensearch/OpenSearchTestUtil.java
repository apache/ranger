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

package org.apache.ranger.opensearch;

import org.apache.http.HttpHost;
import org.apache.http.HttpResponse;
import org.apache.http.ProtocolVersion;
import org.apache.http.RequestLine;
import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.message.BasicHttpResponse;
import org.apache.http.message.BasicRequestLine;
import org.apache.http.message.BasicStatusLine;
import org.apache.http.util.EntityUtils;
import org.apache.ranger.common.SearchCriteria;
import org.apache.ranger.common.StringUtil;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;

import java.lang.reflect.Constructor;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Shared helpers for the OpenSearch audit unit tests.
 */
final class OpenSearchTestUtil {
    private static final ProtocolVersion HTTP_1_1 = new ProtocolVersion("HTTP", 1, 1);

    private OpenSearchTestUtil() {
    }

    /**
     * Creates an {@link OpenSearchAccessAuditsService} wired to the given (mocked) client.
     */
    static OpenSearchAccessAuditsService newServiceWithClient(RestClient client) {
        OpenSearchAccessAuditsService service       = new OpenSearchAccessAuditsService();
        OpenSearchMgr                 openSearchMgr = mock(OpenSearchMgr.class);

        when(openSearchMgr.getClient()).thenReturn(client);
        when(openSearchMgr.getIndex()).thenReturn("ranger_audits");

        service.openSearchMgr             = openSearchMgr;
        service.openSearchUtil            = new OpenSearchUtil();
        service.openSearchUtil.stringUtil = new StringUtil();

        return service;
    }

    /**
     * Creates a minimal {@link SearchCriteria} for the given page, sorted by event time (newest first).
     */
    static SearchCriteria pageCriteria(int startIndex, int pageSize) {
        SearchCriteria searchCriteria = new SearchCriteria();

        searchCriteria.setStartIndex(startIndex);
        searchCriteria.setMaxRows(pageSize);
        searchCriteria.setSortBy("eventTime");
        searchCriteria.setSortType("desc");

        return searchCriteria;
    }

    /**
     * Creates an OpenSearch search response reporting {@code total} matches, holding {@code numHits} sample audit records.
     */
    static Response searchResponse(long total, String relation, int numHits) throws Exception {
        StringBuilder hits = new StringBuilder();

        for (int i = 0; i < numHits; i++) {
            if (i > 0) {
                hits.append(',');
            }

            hits.append("{\"_source\":{\"id\":\"audit-").append(i)
                    .append("\",\"access\":\"select\",\"reqUser\":\"user").append(i)
                    .append("\",\"result\":1}}");
        }

        String body = "{\"hits\":{\"total\":{\"value\":" + total + ",\"relation\":\"" + relation + "\"},\"hits\":[" + hits + "]}}";

        return response(200, body);
    }

    static ResponseException errorResponse(int status, String body) throws Exception {
        return new ResponseException(response(status, body));
    }

    static String requestBody(Request request) throws Exception {
        return EntityUtils.toString(request.getEntity());
    }

    private static Response response(int status, String body) throws Exception {
        RequestLine  requestLine  = new BasicRequestLine("POST", "/ranger_audits/_search", HTTP_1_1);
        HttpHost     host         = new HttpHost("localhost", 9200, "http");
        HttpResponse httpResponse = new BasicHttpResponse(new BasicStatusLine(HTTP_1_1, status, ""));

        httpResponse.setEntity(new StringEntity(body, ContentType.APPLICATION_JSON));

        Constructor<Response> constructor = Response.class.getDeclaredConstructor(RequestLine.class, HttpHost.class, HttpResponse.class);

        constructor.setAccessible(true);

        return constructor.newInstance(requestLine, host, httpResponse);
    }
}
