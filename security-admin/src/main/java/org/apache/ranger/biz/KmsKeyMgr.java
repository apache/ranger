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

package org.apache.ranger.biz;

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.collections.Predicate;
import org.apache.commons.collections.PredicateUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.ProviderUtils;
import org.apache.hadoop.security.SecureClientLogin;
import org.apache.hadoop.security.authentication.util.KerberosName;
import org.apache.ranger.authorization.utils.JsonUtils;
import org.apache.ranger.common.ContextUtil;
import org.apache.ranger.common.MessageEnums;
import org.apache.ranger.common.PropertiesUtil;
import org.apache.ranger.common.RESTErrorUtil;
import org.apache.ranger.common.RangerConfigUtil;
import org.apache.ranger.common.SortField;
import org.apache.ranger.common.StringUtil;
import org.apache.ranger.db.RangerDaoManagerBase;
import org.apache.ranger.entity.XXService;
import org.apache.ranger.entity.XXServiceConfigMap;
import org.apache.ranger.plugin.model.RangerService;
import org.apache.ranger.plugin.util.KeySearchFilter;
import org.apache.ranger.plugin.util.PasswordUtils;
import org.apache.ranger.plugin.util.RangerJersey2ClientBuilder;
import org.apache.ranger.view.VXKmsKey;
import org.apache.ranger.view.VXKmsKeyList;
import org.glassfish.jersey.client.ClientProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import javax.security.auth.Subject;
import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.WebApplicationException;
import javax.ws.rs.client.Client;
import javax.ws.rs.client.Entity;
import javax.ws.rs.client.WebTarget;
import javax.ws.rs.core.MediaType;
import javax.ws.rs.core.Response;

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URL;
import java.security.PrivilegedAction;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

@Component
public class KmsKeyMgr {
    private static final Logger logger = LoggerFactory.getLogger(KmsKeyMgr.class);

    static final String NAME_RULES       = "hadoop.security.auth_to_local";
    static final String RANGER_AUTH_TYPE = "hadoop.security.authentication";
    static final String HOST_NAME        = "ranger.service.host";
    private static final String              KMS_KEY_LIST_URI     = "v1/keys/names";                //GET
    private static final String              KMS_ADD_KEY_URI      = "v1/keys";                    //POST
    private static final String              KMS_ROLL_KEY_URI     = "v1/key/${alias}";            //POST
    private static final String              KMS_DELETE_KEY_URI   = "v1/key/${alias}";            //DELETE
    private static final String              KMS_KEY_METADATA_URI = "v1/key/${alias}/_metadata";  //GET
    private static final String              KMS_URL_CONFIG       = "provider";
    private static final String              KMS_PASSWORD         = "password";
    private static final String              KMS_USERNAME         = "username";
    private static final String              KERBEROS_TYPE        = "kerberos";
    private static final String              ADMIN_USER_PRINCIPAL = "ranger.admin.kerberos.principal";
    private static final String              ADMIN_USER_KEYTAB    = "ranger.admin.kerberos.keytab";
    private static final Map<String, String> providerList         = new HashMap<>();
    private static       int                 nextProvider;

    @Autowired
    ServiceDBStore svcStore;

    @Autowired
    RESTErrorUtil restErrorUtil;

    @Autowired
    RangerConfigUtil configUtil;

    @Autowired
    RangerDaoManagerBase rangerDaoManagerBase;

    @Autowired
    RangerBizUtil rangerBizUtil;

    public VXKmsKeyList searchKeys(HttpServletRequest request, String repoName) throws Exception {
        String[] providers = null;

        try {
            providers = getKMSURL(repoName);
        } catch (WebApplicationException e) {
            throw e;
        } catch (Exception e) {
            logger.error("getKey({}) failed", repoName, e);
            throwServiceNotFoundException(repoName);
        }

        List<VXKmsKey> vXKeys       = new ArrayList<>();
        VXKmsKeyList   vxKmsKeyList = new VXKmsKeyList();
        String         connProvider = null;
        boolean        isKerberos   = false;

        try {
            isKerberos = checkKerberos();
        } catch (Exception e1) {
            logger.error("checkKerberos({}) failed", repoName, e1);
        }

        if (providers != null) {
            for (int i = 0; i < providers.length; i++) {
                Client c                  = getClient();
                String currentUserLoginId = StringUtil.getUTFEncodedString(ContextUtil.getCurrentUserLoginId());
                String keyLists           = KMS_KEY_LIST_URI.replaceAll(Pattern.quote("${userName}"), currentUserLoginId);

                connProvider = providers[i];

                String uri = providers[i] + (providers[i].endsWith("/") ? keyLists : ("/" + keyLists));

                if (!isKerberos) {
                    uri = uri.concat("?user.name=" + currentUserLoginId);
                } else {
                    uri = uri.concat("?doAs=" + currentUserLoginId);
                }

                final WebTarget target = c.target(uri);
                try {
                    Response response;
                    if (!isKerberos) {
                        response = target.request(MediaType.APPLICATION_JSON).get();
                    } else {
                        Subject sub = getSubjectForKerberos(repoName);
                        response = Subject.doAs(sub, (PrivilegedAction<Response>) () -> target.request(MediaType.APPLICATION_JSON).get());
                    }

                    logger.debug(" Search Key RESPONSE: [{}]", response.getStatus());

                    if (response.getStatus() == Response.Status.OK.getStatusCode()) {
                        String jsonString = response.readEntity(String.class);
                        logger.debug(" Search Key JSON string: [{}]", jsonString);
                        List<String> keys = JsonUtils.jsonToListString(jsonString);

                        Collections.sort(keys);

                        VXKmsKeyList   vxKmsKeyList2 = new VXKmsKeyList();
                        List<VXKmsKey> vXKeys2       = new ArrayList<>();

                        for (String name : keys) {
                            VXKmsKey key = new VXKmsKey();

                            key.setName(name);

                            vXKeys2.add(key);
                        }

                        vxKmsKeyList2.setVXKeys(vXKeys2);

                        vxKmsKeyList = getFilteredKeyList(request, vxKmsKeyList2);

                        break;
                    } else {
                        throw new WebApplicationException(response);
                    }
                } catch (Exception e) {
                    if (e instanceof WebApplicationException || i == providers.length - 1) {
                        throw e;
                    } else {
                        continue;
                    }
                }
            }
        }

        //details
        if (vxKmsKeyList != null && vxKmsKeyList.getVXKeys() != null && !vxKmsKeyList.getVXKeys().isEmpty()) {
            List<VXKmsKey> lstKMSKey  = vxKmsKeyList.getVXKeys();
            int            startIndex = restErrorUtil.parseInt(request.getParameter("startIndex"), 0, "Invalid value for parameter startIndex", MessageEnums.INVALID_INPUT_DATA, null, "startIndex");

            startIndex = startIndex < 0 ? 0 : startIndex;

            int pageSize = restErrorUtil.parseInt(request.getParameter("pageSize"), 0, "Invalid value for parameter pageSize", MessageEnums.INVALID_INPUT_DATA, null, "pageSize");

            pageSize = pageSize < 0 ? 0 : pageSize;

            vxKmsKeyList.setResultSize(lstKMSKey.size());
            vxKmsKeyList.setTotalCount(lstKMSKey.size());

            if ((startIndex + pageSize) <= lstKMSKey.size()) {
                lstKMSKey = lstKMSKey.subList(startIndex, (startIndex + pageSize));
            } else {
                startIndex = startIndex >= lstKMSKey.size() ? 0 : startIndex;
                lstKMSKey  = lstKMSKey.subList(startIndex, lstKMSKey.size());
            }

            if (CollectionUtils.isNotEmpty(lstKMSKey)) {
                for (VXKmsKey kmsKey : lstKMSKey) {
                    if (kmsKey != null) {
                        VXKmsKey key = getKeyFromUri(connProvider, kmsKey.getName(), isKerberos, repoName);

                        vXKeys.add(key);
                    }
                }
            }

            vxKmsKeyList.setStartIndex(startIndex);
            vxKmsKeyList.setPageSize(pageSize);
        }

        if (vxKmsKeyList != null) {
            vxKmsKeyList.setVXKeys(vXKeys);
        }

        return vxKmsKeyList;
    }

    public VXKmsKey rolloverKey(String provider, VXKmsKey vXKey) throws Exception {
        String[] providers = null;

        rangerBizUtil.blockAuditorRoleUser();

        try {
            providers = getKMSURL(provider);
        } catch (WebApplicationException e) {
            throw e;
        } catch (Exception e) {
            logger.error("rolloverKey({}, {}) failed", provider, vXKey.getName(), e);
            throwServiceNotFoundException(provider);
        }

        VXKmsKey ret        = null;
        boolean  isKerberos = false;

        try {
            isKerberos = checkKerberos();
        } catch (Exception e1) {
            logger.error("checkKerberos({}) failed", provider, e1);
        }

        if (providers != null) {
            for (int i = 0; i < providers.length; i++) {
                Client c                  = getClient();
                String rollRest           = KMS_ROLL_KEY_URI.replaceAll(Pattern.quote("${alias}"), vXKey.getName());
                String currentUserLoginId = StringUtil.getUTFEncodedString(ContextUtil.getCurrentUserLoginId());
                String uri                = providers[i] + (providers[i].endsWith("/") ? rollRest : ("/" + rollRest));

                if (!isKerberos) {
                    uri = uri.concat("?user.name=" + currentUserLoginId);
                } else {
                    uri = uri.concat("?doAs=" + currentUserLoginId);
                }

                final WebTarget r          = c.target(uri);
                final String    jsonString = JsonUtils.objectToJson(vXKey);

                try {
                    Response response;

                    if (!isKerberos) {
                        response = r.request(MediaType.APPLICATION_JSON).post(Entity.json(jsonString));
                    } else {
                        Subject sub = getSubjectForKerberos(provider);
                        response = Subject.doAs(sub, (PrivilegedAction<Response>) () -> r.request(MediaType.APPLICATION_JSON).post(Entity.json(jsonString)));
                    }

                    logger.debug("Roll RESPONSE: [{}]", response.getStatus());

                    if (response.getStatus() == Response.Status.OK.getStatusCode()) {
                        ret = JsonUtils.jsonToObject(response.readEntity(String.class), VXKmsKey.class);
                    } else {
                        String errorResponse = response.readEntity(String.class);
                        logger.error("Roll Key failed with status [{}], error response: [{}]", response.getStatus(), errorResponse);
                        throw new WebApplicationException(errorResponse, response.getStatus());
                    }
                    break;
                } catch (Exception e) {
                    if (e instanceof WebApplicationException || i == providers.length - 1) {
                        throw e;
                    } else {
                        continue;
                    }
                }
            }
        }
        return ret;
    }

    public void deleteKey(String provider, String name) throws Exception {
        String[] providers = null;

        rangerBizUtil.blockAuditorRoleUser();

        try {
            providers = getKMSURL(provider);
        } catch (WebApplicationException e) {
            throw e;
        } catch (Exception e) {
            logger.error("deleteKey({}, {}) failed", provider, name, e);
            throwServiceNotFoundException(provider);
        }

        boolean isKerberos = false;

        try {
            isKerberos = checkKerberos();
        } catch (Exception e1) {
            logger.error("checkKerberos({}) failed", provider, e1);
        }

        if (providers != null) {
            for (int i = 0; i < providers.length; i++) {
                Client c                  = getClient();
                String deleteRest         = KMS_DELETE_KEY_URI.replaceAll(Pattern.quote("${alias}"), name);
                String currentUserLoginId = StringUtil.getUTFEncodedString(ContextUtil.getCurrentUserLoginId());
                String uri                = providers[i] + (providers[i].endsWith("/") ? deleteRest : ("/" + deleteRest));

                if (!isKerberos) {
                    uri = uri.concat("?user.name=" + currentUserLoginId);
                } else {
                    uri = uri.concat("?doAs=" + currentUserLoginId);
                }

                final WebTarget r = c.target(uri);
                try {
                    Response response;

                    if (!isKerberos) {
                        response = r.request().delete();
                    } else {
                        Subject sub = getSubjectForKerberos(provider);
                        response = Subject.doAs(sub, (PrivilegedAction<Response>) () -> r.request().delete());
                    }
                    logger.debug("delete RESPONSE: [{}]", response.getStatus());
                    if (response.getStatus() == Response.Status.OK.getStatusCode() || response.getStatus() == Response.Status.NO_CONTENT.getStatusCode()) {
                        break;
                    } else {
                        String errorResponse = response.readEntity(String.class);
                        logger.error("Delete Key failed with status [{}], error response: [{}]", response.getStatus(), errorResponse);
                        throw new WebApplicationException(errorResponse, response.getStatus());
                    }
                } catch (Exception e) {
                    if (e instanceof WebApplicationException || i == providers.length - 1) {
                        throw e;
                    } else {
                        continue;
                    }
                }
            }
        }
    }

    public VXKmsKey createKey(String provider, VXKmsKey vXKey) throws Exception {
        String[] providers = null;

        rangerBizUtil.blockAuditorRoleUser();

        try {
            providers = getKMSURL(provider);
        } catch (WebApplicationException e) {
            throw e;
        } catch (Exception e) {
            logger.error("createKey({}, {}) failed", provider, vXKey.getName(), e);
            throwServiceNotFoundException(provider);
        }

        VXKmsKey ret        = null;
        boolean  isKerberos = false;

        try {
            isKerberos = checkKerberos();
        } catch (Exception e1) {
            logger.error("checkKerberos({}) failed", provider, e1);
        }

        if (providers != null) {
            for (int i = 0; i < providers.length; i++) {
                Client c                  = getClient();
                String currentUserLoginId = StringUtil.getUTFEncodedString(ContextUtil.getCurrentUserLoginId());
                String uri                = providers[i] + (providers[i].endsWith("/") ? KMS_ADD_KEY_URI : ("/" + KMS_ADD_KEY_URI));

                if (!isKerberos) {
                    uri = uri.concat("?user.name=" + currentUserLoginId);
                } else {
                    uri = uri.concat("?doAs=" + currentUserLoginId);
                }

                final WebTarget r          = c.target(uri);
                final String    jsonString = JsonUtils.objectToJson(vXKey);

                try {
                    Response response;

                    if (!isKerberos) {
                        response = r.request(MediaType.APPLICATION_JSON).post(Entity.json(jsonString));
                    } else {
                        Subject sub = getSubjectForKerberos(provider);
                        response = Subject.doAs(sub, (PrivilegedAction<Response>) () -> r.request(MediaType.APPLICATION_JSON).post(Entity.json(jsonString)));
                    }

                    logger.debug("Create RESPONSE: [{}]", response.getStatus());

                    if (response.getStatus() == Response.Status.CREATED.getStatusCode() || response.getStatus() == Response.Status.OK.getStatusCode()) {
                        ret = JsonUtils.jsonToObject(response.readEntity(String.class), VXKmsKey.class);
                    } else {
                        String errorResponse = response.readEntity(String.class);
                        logger.error("Create Key failed with status [{}], error response: [{}]", response.getStatus(), errorResponse);

                        throw new WebApplicationException(errorResponse, response.getStatus());
                    }

                    return ret;
                } catch (Exception e) {
                    if (e instanceof WebApplicationException || i == providers.length - 1) {
                        throw e;
                    } else {
                        continue;
                    }
                }
            }
        }

        return ret;
    }

    public VXKmsKey getKey(String provider, String name) throws Exception {
        String[] providers = null;

        try {
            providers = getKMSURL(provider);
        } catch (WebApplicationException e) {
            throw e;
        } catch (Exception e) {
            logger.error("getKey({}, {}) failed", provider, name, e);
            throwServiceNotFoundException(provider);
        }

        boolean isKerberos = false;

        try {
            isKerberos = checkKerberos();
        } catch (Exception e1) {
            logger.error("checkKerberos({}) failed", provider, e1);
        }

        if (providers != null) {
            for (int i = 0; i < providers.length; i++) {
                Client c                  = getClient();
                String keyRest            = KMS_KEY_METADATA_URI.replaceAll(Pattern.quote("${alias}"), name);
                String currentUserLoginId = StringUtil.getUTFEncodedString(ContextUtil.getCurrentUserLoginId());
                String uri                = providers[i] + (providers[i].endsWith("/") ? keyRest : ("/" + keyRest));

                if (!isKerberos) {
                    uri = uri.concat("?user.name=" + currentUserLoginId);
                } else {
                    uri = uri.concat("?doAs=" + currentUserLoginId);
                }

                final WebTarget r = c.target(uri);

                try {
                    Response response;

                    if (!isKerberos) {
                        response = r.request(MediaType.APPLICATION_JSON).get();
                    } else {
                        Subject sub = getSubjectForKerberos(provider);
                        response = Subject.doAs(sub, (PrivilegedAction<Response>) () -> r.request(MediaType.APPLICATION_JSON).get());
                    }
                    logger.debug("RESPONSE: [{}]", response.getStatus());
                    if (response.getStatus() == Response.Status.OK.getStatusCode()) {
                        return JsonUtils.jsonToObject(response.readEntity(String.class), VXKmsKey.class);
                    } else {
                        String errorResponse = response.readEntity(String.class);
                        logger.error("Get Key failed with status [{}], error response: [{}]", response.getStatus(), errorResponse);

                        throw new WebApplicationException(errorResponse, response.getStatus());
                    }
                } catch (Exception e) {
                    if (e instanceof WebApplicationException || i == providers.length - 1) {
                        throw e;
                    } else {
                        continue;
                    }
                }
            }
        }

        return null;
    }

    public VXKmsKey getKeyFromUri(String provider, String name, boolean isKerberos, String repoName) throws Exception {
        Client c                  = getClient();
        String keyRest            = KMS_KEY_METADATA_URI.replaceAll(Pattern.quote("${alias}"), name);
        String currentUserLoginId = StringUtil.getUTFEncodedString(ContextUtil.getCurrentUserLoginId());
        String uri                = provider + (provider.endsWith("/") ? keyRest : ("/" + keyRest));

        if (!isKerberos) {
            uri = uri.concat("?user.name=" + currentUserLoginId);
        } else {
            uri = uri.concat("?doAs=" + currentUserLoginId);
        }

        final WebTarget r = c.target(uri);
        Response        response;

        if (!isKerberos) {
            response = r.request(MediaType.APPLICATION_JSON).get();
        } else {
            Subject sub = getSubjectForKerberos(repoName);
            response = Subject.doAs(sub, (PrivilegedAction<Response>) () -> r.request(MediaType.APPLICATION_JSON).get());
        }

        logger.debug("RESPONSE: [{}]", response.getStatus());

        if (response.getStatus() == Response.Status.OK.getStatusCode()) {
            return JsonUtils.jsonToObject(response.readEntity(String.class), VXKmsKey.class);
        } else {
            String errorResponse = response.readEntity(String.class);
            logger.error("Get Key from URI failed with status [{}], error response: [{}]", response.getStatus(), errorResponse);

            throw new WebApplicationException(errorResponse, response.getStatus());
        }
    }

    public VXKmsKeyList getFilteredKeyList(HttpServletRequest request, VXKmsKeyList vXKmsKeyList) {
        List<SortField> sortFields = new ArrayList<>();

        sortFields.add(new SortField(KeySearchFilter.KEY_NAME, KeySearchFilter.KEY_NAME));

        KeySearchFilter filter = getKeySearchFilter(request, sortFields);

        Predicate pred = getPredicate(filter);

        if (pred != null) {
            CollectionUtils.filter(vXKmsKeyList.getVXKeys(), pred);
        }

        return vXKmsKeyList;
    }

    private void throwServiceNotFoundException(String serviceName) {
        throw restErrorUtil.createRESTException(
                "Service Name (Provider) '" + serviceName + "' not found or invalid",
                MessageEnums.DATA_NOT_FOUND);
    }

    private String[] getKMSURL(String name) throws Exception {
        String[] providers;
        String   dbKmsUrl;

        try {
            RangerService rangerService = svcStore.getServiceByName(name);

            if (rangerService == null) {
                throw new Exception("Service " + name + " not found");
            }

            dbKmsUrl = rangerService.getConfigs().get(KMS_URL_CONFIG);
        } catch (Exception excp) {
            logger.error("getServiceByName({}) failed", name, excp);

            throw new Exception("getServiceByName(" + name + ") failed", excp);
        }

        try {
            String kmsUrl = dbKmsUrl;

            if (providerList.containsKey(kmsUrl)) {
                kmsUrl = providerList.get(kmsUrl);
            } else {
                providerList.put(kmsUrl, kmsUrl);
            }

            providers = createProvider(dbKmsUrl, kmsUrl);
        } catch (Exception excp) {
            logger.error("createProvider({}) failed", name, excp);

            // createProvider did not produce a dial URL. A blocked saved provider is still invalid input.
            validateProviderUrl(name, dbKmsUrl);

            throw new Exception("getServiceByName(" + name + ") failed", excp);
        }

        if (providers == null) {
            throw new Exception("Providers for service " + name + " not found");
        }

        // Validate each resolved URL: these are what the client actually dials
        for (String provider : providers) {
            validateProviderUrl(name, provider);
        }

        return providers;
    }

    private void validateProviderUrl(String serviceName, String url) {
        try {
            ServiceMgr.validateOutboundServiceConfigs(Collections.singletonMap(KMS_URL_CONFIG, url));
        } catch (Exception e) {
            logger.warn("Rejected KMS provider for service {}: {}", serviceName, e.getMessage());

            throw restErrorUtil.createRESTException(e.getMessage(), MessageEnums.INVALID_INPUT_DATA);
        }
    }

    private String[] createProvider(String dbKmsUrl, String uri) throws IOException, URISyntaxException {
        URI    providerUri = new URI(uri);
        URL    origUrl     = new URL(extractKMSPath(providerUri).toString());
        String authority   = origUrl.getAuthority();

        // check for ';' which delimits the backup hosts
        if (StringUtils.isEmpty(authority)) {
            throw new IOException("No valid authority in kms uri [" + origUrl + "]");
        }

        // Check if port is present in authority
        // In the current scheme, all hosts have to run on the same port
        int    port      = -1;
        String hostsPart = authority;

        if (authority.contains(":")) {
            String[] t = authority.split(":");

            try {
                port = Integer.parseInt(t[1]);
            } catch (Exception e) {
                throw new IOException("Could not parse port in kms uri [" + origUrl + "]");
            }

            hostsPart = t[0];
        }

        return createProvider(dbKmsUrl, providerUri, origUrl, port, hostsPart);
    }

    private static Path extractKMSPath(URI uri) {
        return ProviderUtils.unnestUri(uri);
    }

    private String[] createProvider(String dbkmsUrl, URI providerUri, URL origUrl, int port, String hostsPart) throws IOException {
        String[] hosts     = hostsPart.split(";");
        String[] providers = new String[hosts.length];

        if (hosts.length == 1) {
            providers[0] = origUrl.toString();
        } else {
            String providerNext = providerUri.getScheme() + "://" + origUrl.getProtocol() + "@";

            for (int i = nextProvider; i < hosts.length; i++) {
                providerNext = providerNext + hosts[i];

                if (i != (hosts.length - 1)) {
                    providerNext = providerNext + ";";
                }
            }

            for (int i = 0; i < nextProvider && i < hosts.length; i++) {
                providerNext = providerNext + ";" + hosts[i];
            }

            if (nextProvider != hosts.length - 1) {
                nextProvider = nextProvider + 1;
            } else {
                nextProvider = 0;
            }

            providerNext = providerNext + ":" + port + origUrl.getPath();

            providerList.put(dbkmsUrl, providerNext);

            for (int i = 0; i < hosts.length; i++) {
                try {
                    String url = origUrl.getProtocol() + "://" + hosts[i] + ":" + port + origUrl.getPath();

                    providers[i] = new URI(url).toString();
                } catch (URISyntaxException e) {
                    throw new IOException("Could not Prase KMS URL..", e);
                }
            }
        }

        return providers;
    }

    private Subject getSubjectForKerberos(String provider) throws Exception {
        String userName  = getKMSUserName(provider);
        String password  = getKMSPassword(provider);
        String nameRules = PropertiesUtil.getProperty(NAME_RULES);

        if (StringUtils.isEmpty(nameRules)) {
            KerberosName.setRules("DEFAULT");

            nameRules = "DEFAULT";
        } else {
            KerberosName.setRules(nameRules);
        }

        Subject sub;
        String  rangerPrincipal = SecureClientLogin.getPrincipal(PropertiesUtil.getProperty(ADMIN_USER_PRINCIPAL), PropertiesUtil.getProperty(HOST_NAME));

        if (checkKerberos()) {
            if (SecureClientLogin.isKerberosCredentialExists(rangerPrincipal, PropertiesUtil.getProperty(ADMIN_USER_KEYTAB))) {
                sub = SecureClientLogin.loginUserFromKeytab(rangerPrincipal, PropertiesUtil.getProperty(ADMIN_USER_KEYTAB), nameRules);
            } else {
                sub = SecureClientLogin.loginUserWithPassword(userName, password);
            }
        } else {
            sub = SecureClientLogin.login(userName);
        }

        return sub;
    }

    private String getKMSPassword(String srvName) throws Exception {
        XXService          rangerService = rangerDaoManagerBase.getXXService().findByName(srvName);
        XXServiceConfigMap xxConfigMap   = rangerDaoManagerBase.getXXServiceConfigMap().findByServiceAndConfigKey(rangerService.getId(), KMS_PASSWORD);
        String             encryptedPwd  = xxConfigMap.getConfigvalue();

        return PasswordUtils.decryptPassword(encryptedPwd);
    }

    private String getKMSUserName(String srvName) throws Exception {
        RangerService rangerService = svcStore.getServiceByName(srvName);

        return rangerService.getConfigs().get(KMS_USERNAME);
    }

    private boolean checkKerberos() {
        return KERBEROS_TYPE.equalsIgnoreCase(PropertiesUtil.getProperty(RANGER_AUTH_TYPE, "simple"));
    }

    private synchronized Client getClient() {
        // Use RangerJersey2ClientBuilder instead of unsafe ClientBuilder.newBuilder().build() to prevent MOXy usage
        Client client = RangerJersey2ClientBuilder.newClient();

        // Do not follow redirects: a provider could otherwise send Ranger Admin to a host the provider check rejects
        client.property(ClientProperties.FOLLOW_REDIRECTS, Boolean.FALSE);

        return client;
    }

    private Predicate getPredicate(KeySearchFilter filter) {
        if (filter == null || filter.isEmpty()) {
            return null;
        }

        List<Predicate> predicates = new ArrayList<>();

        addPredicateForKeyName(filter.getParam(KeySearchFilter.KEY_NAME), predicates);

        return CollectionUtils.isEmpty(predicates) ? null : PredicateUtils.allPredicate(predicates);
    }

    private Predicate addPredicateForKeyName(final String name, List<Predicate> predicates) {
        if (StringUtils.isEmpty(name)) {
            return null;
        }

        Predicate ret = object -> {
            if (object == null) {
                return false;
            }

            boolean ret1 = false;

            if (object instanceof VXKmsKey) {
                VXKmsKey vXKmsKey = (VXKmsKey) object;

                if (StringUtils.isEmpty(vXKmsKey.getName())) {
                    ret1 = true;
                } else {
                    ret1 = vXKmsKey.getName().contains(name);
                }
            } else {
                ret1 = true;
            }

            return ret1;
        };

        if (predicates != null) {
            predicates.add(ret);
        }

        return ret;
    }

    private KeySearchFilter getKeySearchFilter(HttpServletRequest request, List<SortField> sortFields) {
        if (request == null) {
            return null;
        }

        KeySearchFilter ret = new KeySearchFilter();

        if (MapUtils.isEmpty(request.getParameterMap())) {
            ret.setParams(new HashMap<>());
        }

        ret.setParam(KeySearchFilter.KEY_NAME, request.getParameter(KeySearchFilter.KEY_NAME));

        extractCommonCriteriasForFilter(request, ret, sortFields);

        return ret;
    }

    private KeySearchFilter extractCommonCriteriasForFilter(HttpServletRequest request, KeySearchFilter ret, List<SortField> sortFields) {
        int startIndex = restErrorUtil.parseInt(request.getParameter(KeySearchFilter.START_INDEX), 0, "Invalid value for parameter startIndex", MessageEnums.INVALID_INPUT_DATA, null, KeySearchFilter.START_INDEX);

        ret.setStartIndex(startIndex);

        int pageSize = restErrorUtil.parseInt(request.getParameter(KeySearchFilter.PAGE_SIZE), configUtil.getDefaultMaxRows(), "Invalid value for parameter pageSize", MessageEnums.INVALID_INPUT_DATA, null, KeySearchFilter.PAGE_SIZE);

        ret.setMaxRows(pageSize);

        ret.setGetCount(restErrorUtil.parseBoolean(request.getParameter("getCount"), true));

        String  sortBy  = restErrorUtil.validateString(request.getParameter(KeySearchFilter.SORT_BY), StringUtil.VALIDATION_ALPHA, "Invalid value for parameter sortBy", MessageEnums.INVALID_INPUT_DATA, null, KeySearchFilter.SORT_BY);
        boolean sortSet = false;

        if (!StringUtils.isEmpty(sortBy)) {
            for (SortField sortField : sortFields) {
                if (sortField.getParamName().equalsIgnoreCase(sortBy)) {
                    ret.setSortBy(sortField.getParamName());

                    String sortType = restErrorUtil.validateString(request.getParameter("sortType"), StringUtil.VALIDATION_ALPHA, "Invalid value for parameter sortType", MessageEnums.INVALID_INPUT_DATA, null, "sortType");

                    ret.setSortType(sortType);

                    sortSet = true;

                    break;
                }
            }
        }

        if (!sortSet && !StringUtils.isEmpty(sortBy)) {
            logger.info("Invalid or unsupported sortBy field passed. sortBy={}", sortBy, new Throwable());
        }

        if (ret.getParams() == null) {
            ret.setParams(new HashMap<>());
        }

        return ret;
    }
}
