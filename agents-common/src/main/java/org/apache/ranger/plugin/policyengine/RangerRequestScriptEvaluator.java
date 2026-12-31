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

package org.apache.ranger.plugin.policyengine;

import org.apache.commons.collections.CollectionUtils;
import org.apache.commons.collections.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.ranger.authorization.utils.JsonUtils;
import org.apache.ranger.authorization.utils.StringUtil;
import org.apache.ranger.plugin.contextenricher.RangerTagForEval;
import org.apache.ranger.plugin.util.JavaScriptEdits;
import org.apache.ranger.plugin.util.MacroProcessor;
import org.apache.ranger.plugin.util.RangerAccessRequestUtil;
import org.apache.ranger.plugin.util.RangerPerfTracer;
import org.apache.ranger.plugin.util.RangerTimeRangeChecker;
import org.apache.ranger.plugin.util.RangerUserStore;
import org.apache.ranger.plugin.util.ScriptEngineUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.script.Bindings;
import javax.script.ScriptEngine;
import javax.script.ScriptException;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TimeZone;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_ACCESS_TIME;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_ACCESS_TYPE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_ACTION;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_APP_TYPE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_ATTR;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_CLIENT_IP_ADDRESS;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_CLIENT_TYPE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_CLUSTER_NAME;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_CLUSTER_TYPE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_FORWARDED_ADDRESSES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_REMOTE_IP_ADDRESS;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_REQUEST;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_REQUEST_DATA;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_RESOURCE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_RESOURCE_MATCHING_SCOPE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_TAG;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_TAGS;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_TAG_NAMES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_UGA;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_USER;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_USER_ATTRIBUTES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_USER_GROUPS;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_USER_GROUP_ATTRIBUTES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD_USER_ROLES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD__MATCH_TYPE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD__NAME;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD__OWNER_USER;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_FIELD__TYPE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_TAG_ATTR;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_TAG_ATTR_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_TAG_ATTR_NAMES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_TAG_ATTR_NAMES_Q;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_TAG_ATTR_Q;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_TAG_ATTR_Q_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_TAG_NAMES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_TAG_NAMES_Q;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_UG_ATTR;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_UG_ATTR_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_UG_ATTR_NAMES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_UG_ATTR_NAMES_Q;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_UG_ATTR_Q;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_UG_ATTR_Q_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_UG_NAMES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_UG_NAMES_Q;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_UR_NAMES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_UR_NAMES_Q;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_USER_ATTR;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_USER_ATTR_NAMES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_USER_ATTR_NAMES_Q;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_GET_USER_ATTR_Q;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_HAS_ANY_TAG;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_HAS_NO_TAG;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_HAS_TAG;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_HAS_TAG_ATTR;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_HAS_UG_ATTR;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_HAS_USER_ATTR;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_IS_ACCESS_TIME_AFTER;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_IS_ACCESS_TIME_BEFORE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_IS_ACCESS_TIME_BETWEEN;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_IS_IN_ANY_GROUP;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_IS_IN_ANY_ROLE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_IS_IN_GROUP;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_IS_IN_ROLE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_IS_NOT_IN_ANY_GROUP;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_IS_NOT_IN_ANY_ROLE;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_TAG_ATTR_NAMES_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_TAG_ATTR_NAMES_Q_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_TAG_NAMES_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_TAG_NAMES_Q_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_UG_ATTR_NAMES_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_UG_ATTR_NAMES_Q_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_UG_NAMES_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_UG_NAMES_Q_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_UR_NAMES_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_UR_NAMES_Q_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_USER_ATTR_NAMES_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_MACRO_USER_ATTR_NAMES_Q_CSV;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_POLYFILL_INCLUDES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_POLYFILL_INTERSECTS;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_ATTR;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_REQ;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_RES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_TAG;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_TAGNAMES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_TAGS;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_UG;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_UGA;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_UGNAMES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_URNAMES;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_USER;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR__CTX;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR__CTX_JSON;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_ctx;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_tag;
import static org.apache.ranger.plugin.util.RangerCommonConstants.SCRIPT_VAR_tagAttr;

public final class RangerRequestScriptEvaluator implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(RangerRequestScriptEvaluator.class);

    private static final Logger  PERF_POLICY_CONDITION_SCRIPT_TOJSON          = RangerPerfTracer.getPerfLogger("policy.condition.script.tojson");
    private static final Logger  PERF_POLICY_CONDITION_SCRIPT_EVAL            = RangerPerfTracer.getPerfLogger("policy.condition.script.eval");
    private static final String  TAG_ATTR_DATE_FORMAT_PROP                    = "ranger.plugin.tag.attr.additional.date.formats";
    private static final String  TAG_ATTR_DATE_FORMAT_SEPARATOR               = "||";
    private static final String  TAG_ATTR_DATE_FORMAT_SEPARATOR_REGEX         = "\\|\\|";
    private static final String  DEFAULT_RANGER_TAG_ATTRIBUTE_DATE_FORMAT     = "yyyy/MM/dd";
    private static final String  DEFAULT_ATLAS_TAG_ATTRIBUTE_DATE_FORMAT_NAME = "ATLAS_DATE_FORMAT";
    private static final String  DEFAULT_ATLAS_TAG_ATTRIBUTE_DATE_FORMAT      = "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'";
    private static final String  SCRIPT_SAFE_PREEXEC                          = ScriptEngineUtil.SCRIPT_SAFE_PREEXEC;
    private static final String  SCRIPT_PREEXEC                               = SCRIPT_VAR__CTX + "=JSON.parse(" + SCRIPT_VAR__CTX_JSON + "); J=JSON.stringify;" +
            SCRIPT_VAR_REQ + "=" + SCRIPT_VAR__CTX + "." + SCRIPT_FIELD_REQUEST + ";" +
            SCRIPT_VAR_RES + "=" + SCRIPT_VAR_REQ + "." + SCRIPT_FIELD_RESOURCE + ";" +
            SCRIPT_VAR_USER + "=" + SCRIPT_VAR_REQ + "." + SCRIPT_FIELD_USER_ATTRIBUTES + ";" +
            SCRIPT_VAR_UGNAMES + "=" + SCRIPT_VAR_REQ + "." + SCRIPT_FIELD_USER_GROUPS + ";" +
            SCRIPT_VAR_ATTR + "=" + SCRIPT_VAR_REQ + "." + SCRIPT_FIELD_ATTR + ";" +
            SCRIPT_VAR_UG + "=" + SCRIPT_VAR_REQ + "." + SCRIPT_FIELD_USER_GROUP_ATTRIBUTES + ";" +
            SCRIPT_VAR_UGA + "=" + SCRIPT_VAR_REQ + "." + SCRIPT_FIELD_UGA + ";" +
            SCRIPT_VAR_URNAMES + "=" + SCRIPT_VAR_REQ + "." + SCRIPT_FIELD_USER_ROLES + ";" +
            SCRIPT_VAR_TAG + "=" + SCRIPT_VAR__CTX + "." + SCRIPT_FIELD_TAG + ";" +
            SCRIPT_VAR_TAGS + "=" + SCRIPT_VAR__CTX + "." + SCRIPT_FIELD_TAGS + ";" +
            SCRIPT_VAR_TAGNAMES + "=" + SCRIPT_VAR__CTX + "." + SCRIPT_FIELD_TAG_NAMES + ";";
    private static final Pattern JSON_VAR_NAMES_PATTERN                       = Pattern.compile(getJsonVarNamesPattern());
    private static final Pattern USER_ATTRIBUTES_PATTERN                      = Pattern.compile(getUserAttributesPattern());
    private static final Pattern GROUP_ATTRIBUTES_PATTERN                     = Pattern.compile(getGroupAttributesPattern());
    private static final String  STR_QUOTE                                    = "'";
    private static final String  STR_COMMA                                    = ",";

    private static final MacroProcessor MACRO_PROCESSOR = new MacroProcessor(getMacrosMap());

    private static       String[]                            dateFormatStrings        = {};
    private static final ThreadLocal<List<SimpleDateFormat>> THREADLOCAL_DATE_FORMATS = ThreadLocal.withInitial(() -> {
        List<SimpleDateFormat> ret = new ArrayList<>();

        for (String dateFormatString : dateFormatStrings) {
            try {
                if (StringUtils.isNotBlank(dateFormatString)) {
                    if (StringUtils.equalsIgnoreCase(dateFormatString, DEFAULT_ATLAS_TAG_ATTRIBUTE_DATE_FORMAT_NAME)) {
                        dateFormatString = DEFAULT_ATLAS_TAG_ATTRIBUTE_DATE_FORMAT;
                    }
                    SimpleDateFormat df = new SimpleDateFormat(dateFormatString);
                    df.setLenient(false);
                    ret.add(df);
                }
            } catch (Exception exception) {
                // Ignore
            }
        }

        return ret;
    });

    private final RangerAccessRequest                 accessRequest;
    private final ScriptEngine                        scriptEngine;
    private final Bindings                            bindings;
    private       boolean                             initDone;
    private       Map<String, String>                 userAttrs  = Collections.emptyMap();
    private       Map<String, Map<String, String>>    groupAttrs = Collections.emptyMap();
    private       Map<String, Map<String, Object>>    tags       = Collections.emptyMap();
    private       Map<String, Object>                 tag        = Collections.emptyMap();
    private       Collection<String>                  userGroups = Collections.emptySet();
    private       Collection<String>                  userRoles  = Collections.emptySet();
    private       Collection<String>                  tagNames   = Collections.emptySet();
    private       boolean                             result;

    public RangerRequestScriptEvaluator(RangerAccessRequest accessRequest, ScriptEngine scriptEngine) {
        this(accessRequest, scriptEngine, true);
    }

    public RangerRequestScriptEvaluator(RangerAccessRequest accessRequest, ScriptEngine scriptEngine, boolean enableJsonCtx) {
        this.accessRequest = accessRequest.getReadOnlyCopy();
        this.scriptEngine  = scriptEngine;
        this.bindings      = scriptEngine.createBindings();

        try {
            RangerTagForEval    currentTag = this.getCurrentTag();
            Map<String, String> tagAttribs = currentTag != null ? currentTag.getAttributes() : Collections.emptyMap();

            bindings.put(SCRIPT_VAR_ctx, this);
            bindings.put(SCRIPT_VAR_tag, currentTag);
            bindings.put(SCRIPT_VAR_tagAttr, tagAttribs);

            String preExecScript = "";

            if (enableJsonCtx) {
                bindings.put(SCRIPT_VAR__CTX_JSON, this.toJson());

                preExecScript += SCRIPT_PREEXEC;
            }

            if (StringUtils.isNotBlank(preExecScript)) {
                try {
                    scriptEngine.eval(preExecScript, bindings);
                } catch (ScriptException excp) {
                    LOG.error("RangerRequestScriptEvaluator(): initialization failed", excp);
                }
            }
        } catch (RuntimeException | Error excp) {
            close();
            throw excp;
        }
    }

    @Override
    public void close() {
        if (bindings instanceof AutoCloseable) {
            try {
                ((AutoCloseable) bindings).close();
            } catch (Exception excp) {
                LOG.warn("RangerRequestScriptEvaluator.close(): failed to close script bindings", excp);
            }
        }
    }

    public static boolean needsJsonCtxEnabled(String script) {
        boolean ret = false;

        if (script != null) {
            Matcher matcher = JSON_VAR_NAMES_PATTERN.matcher(script);

            ret = matcher.find();
        }

        return ret;
    }

    public static boolean hasUserAttributeReference(String script) {
        boolean ret = false;

        if (script != null) {
            Matcher matcher = USER_ATTRIBUTES_PATTERN.matcher(script);

            ret = matcher.find();
        }

        return ret;
    }

    public static boolean hasGroupAttributeReference(String script) {
        boolean ret = false;

        if (script != null) {
            Matcher matcher = GROUP_ATTRIBUTES_PATTERN.matcher(script);

            ret = matcher.find();
        }

        return ret;
    }

    public static boolean hasUserGroupAttributeReference(String script) {
        return hasUserAttributeReference(script) || hasGroupAttributeReference(script);
    }

    public static boolean hasUserGroupAttributeReference(Collection<String> scripts) {
        return scripts != null && scripts.stream().anyMatch(RangerRequestScriptEvaluator::hasUserGroupAttributeReference);
    }

    public static String expandMacros(String script) {
        return MACRO_PROCESSOR.expandMacros(script);
    }

    public static void init(Configuration config) {
        StringBuilder sb = new StringBuilder(DEFAULT_RANGER_TAG_ATTRIBUTE_DATE_FORMAT);

        sb.append(TAG_ATTR_DATE_FORMAT_SEPARATOR).append(DEFAULT_ATLAS_TAG_ATTRIBUTE_DATE_FORMAT_NAME);

        String additionalDateFormatsValue = config != null ? config.get(TAG_ATTR_DATE_FORMAT_PROP) : null;

        if (StringUtils.isNotBlank(additionalDateFormatsValue)) {
            sb.append(TAG_ATTR_DATE_FORMAT_SEPARATOR).append(additionalDateFormatsValue);
        }

        String[] formatStrings = sb.toString().split(TAG_ATTR_DATE_FORMAT_SEPARATOR_REGEX);

        Arrays.sort(formatStrings, (first, second) -> Integer.compare(second.length(), first.length()));

        RangerRequestScriptEvaluator.dateFormatStrings = formatStrings;
    }

    public Object evaluateScript(String script) {
        script = expandMacros(script);

        return evaluateScriptImpl(script);
    }

    public Object evaluateConditionScript(String script) {
        Object ret = evaluateScript(script);

        if (ret == null) {
            ret = getResult();
        }

        if (ret instanceof Boolean) {
            result = (Boolean) ret;
        }

        return ret;
    }

    public String getResource() {
        String               ret = null;
        RangerAccessResource val = RangerAccessRequestUtil.getCurrentResourceFromContext(getRequestContext());

        if (val != null) {
            ret = val.getAsString();
        }

        return ret;
    }

    public String getResourceZone() {
        String ret = RangerAccessRequestUtil.getResourceZoneNameFromContext(getRequestContext());

        return ret != null ? ret : StringUtils.EMPTY;
    }

    public Set<String> getResourceZones() {
        Set<String> ret = RangerAccessRequestUtil.getResourceZoneNamesFromContext(getRequestContext());

        return ret != null ? ret : Collections.emptySet();
    }

    public String getRequestContextAttribute(String attributeName) {
        String ret = null;

        if (StringUtils.isNotBlank(attributeName)) {
            Object val = getRequestContext().get(attributeName);

            if (val != null) {
                ret = val.toString();
            }
        }

        return ret;
    }

    public boolean isAccessTypeAny() {
        return accessRequest.isAccessTypeAny();
    }

    public boolean isAccessTypeDelegatedAdmin() {
        return accessRequest.isAccessTypeDelegatedAdmin();
    }

    public String getUser() {
        return accessRequest.getUser();
    }

    public Set<String> getUserGroups() {
        return accessRequest.getUserGroups();
    }

    public Set<String> getUserRoles() {
        return RangerAccessRequestUtil.getUserRoles(accessRequest);
    }

    public Date getAccessTime() {
        return accessRequest.getAccessTime() != null ? accessRequest.getAccessTime() : new Date();
    }

    public String getClientIPAddress() {
        return accessRequest.getClientIPAddress();
    }

    public String getClientType() {
        return accessRequest.getClientType();
    }

    public String getAction() {
        return accessRequest.getAction();
    }

    public String getRequestData() {
        return accessRequest.getRequestData();
    }

    public String getSessionId() {
        return accessRequest.getSessionId();
    }

    public RangerTagForEval getCurrentTag() {
        RangerTagForEval ret = RangerAccessRequestUtil.getCurrentTagFromContext(getRequestContext());

        if (ret == null) {
            if (LOG.isDebugEnabled()) {
                logDebug("RangerRequestScriptEvaluator.getCurrentTag() - No current TAG object. Script execution must be for resource-based policy.");
            }
        }
        return ret;
    }

    public String getCurrentTagType() {
        RangerTagForEval tagObject = getCurrentTag();
        return (tagObject != null) ? tagObject.getType() : null;
    }

    public Set<String> getAllTagTypes() {
        init();

        return Collections.unmodifiableSet(tags.keySet());
    }

    public Map<String, String> getTagAttributes(final String tagType) {
        Set<RangerTagForEval> tags = StringUtils.isBlank(tagType) ? null : getAllTags();

        // Assumption: There is exactly one tag with given tagType in the list of tags - may not be true ***TODO**
        // This will get attributes of the first tagType that matches
        return CollectionUtils.isEmpty(tags) ? null :
                tags.stream()
                        .filter(tag -> tagType.equals(tag.getType()))
                        .map(RangerTagForEval::getAttributes)
                        .filter(MapUtils::isNotEmpty)
                        .findFirst()
                        .orElse(null);
    }

    public List<Map<String, String>> getTagAttributesForAllMatchingTags(final String tagType) {
        Set<RangerTagForEval> tags = StringUtils.isBlank(tagType) ? null : getAllTags();

        return CollectionUtils.isEmpty(tags) ? null :
                tags.stream()
                        .filter(tag -> tagType.equals(tag.getType()))
                        .map(RangerTagForEval::getAttributes)
                        .filter(MapUtils::isNotEmpty)
                        .collect(Collectors.toList());
    }

    public Set<String> getAttributeNames(final String tagType) {
        Map<String, String> attributes = getTagAttributes(tagType);

        return attributes == null ? null : attributes.keySet();
    }

    public String getAttributeValue(final String tagType, final String attributeName) {
        Map<String, String> attributes = (StringUtils.isBlank(tagType) || StringUtils.isBlank(attributeName)) ? null : getTagAttributes(tagType);

        return attributes == null ? null : attributes.get(attributeName);
    }

    public List<String> getAttributeValueForAllMatchingTags(final String tagType, final String attributeName) {
        Set<RangerTagForEval> tags = StringUtils.isBlank(tagType) || StringUtils.isBlank(attributeName) ? null : getAllTags();

        return CollectionUtils.isEmpty(tags) ? null :
                tags.stream()
                        .filter(tag -> tagType.equals(tag.getType()))
                        .map(RangerTagForEval::getAttributes)
                        .filter(MapUtils::isNotEmpty)
                        .map(tagAttrs -> tagAttrs.get(attributeName))
                        .filter(Objects::nonNull)
                        .sorted()
                        .collect(Collectors.toList());
    }

    public String getAttributeValue(final String attributeName) {
        RangerTagForEval    tag        = StringUtils.isBlank(attributeName) ? null : getCurrentTag();
        Map<String, String> attributes = tag == null ? null : tag.getAttributes();

        return attributes == null ? null : attributes.get(attributeName);
    }

    public boolean getResult() {
        return result;
    }

    public void setResult(final boolean result) {
        this.result = result;
    }

    public Date getAsDate(String value) {
        Date ret = StringUtils.isBlank(value) ? null : THREADLOCAL_DATE_FORMATS.get().stream()
                .map(dateFormat -> getAsDate(value, dateFormat))
                .filter(Objects::nonNull)
                .findFirst()
                .orElse(null);

        if (ret == null) {
            logError("RangerRequestScriptEvaluator.getAsDate() - Could not convert [" + value + "] to Date using any of the Format-Strings: " + Arrays.toString(dateFormatStrings));
        } else {
            ret = StringUtil.getUTCDateForLocalDate(ret);
        }

        return ret;
    }

    public Date getTagAttributeAsDate(String tagType, String attributeName) {
        String attrValue = getAttributeValue(tagType, attributeName);

        return getAsDate(attrValue);
    }

    public boolean isAccessedAfter(String tagType, String attributeName) {
        Date accessDate = getAccessTime();
        Date expiryDate = getTagAttributeAsDate(tagType, attributeName);

        return expiryDate == null || accessDate.after(expiryDate) || accessDate.equals(expiryDate);
    }

    public boolean isAccessedAfter(String attributeName) {
        Date accessDate = getAccessTime();
        Date expiryDate = getAsDate(getAttributeValue(attributeName));

        return expiryDate == null || accessDate.after(expiryDate) || accessDate.equals(expiryDate);
    }

    public boolean isAccessedBefore(String tagType, String attributeName) {
        Date accessDate = getAccessTime();
        Date expiryDate = getTagAttributeAsDate(tagType, attributeName);

        return !(expiryDate == null || accessDate.after(expiryDate));
    }

    public boolean isAccessedBefore(String attributeName) {
        Date accessDate = getAccessTime();
        Date expiryDate = getAsDate(getAttributeValue(attributeName));

        return !(expiryDate == null || accessDate.after(expiryDate));
    }

    public String tagNames(Object... args) {
        init();

        return toCsv(tagNames, args);
    }

    public String tagNamesQ(Object... args) {
        init();

        return toCsvQ(tagNames, args);
    }

    public String tagAttrNames(Object... args) {
        init();

        return toCsv(getTagAttrNames(), args);
    }

    public String tagAttrNamesQ(Object... args) {
        init();

        return toCsvQ(getTagAttrNames(), args);
    }

    public String tagAttr(String attrName, Object... args) {
        init();

        return toCsv(getTagAttr(attrName), args);
    }

    public String tagAttrQ(String attrName, Object... args) {
        init();

        return toCsvQ(getTagAttr(attrName), args);
    }

    public String ugNames(Object... args) {
        init();

        return toCsv(userGroups, args);
    }

    public String ugNamesQ(Object... args) {
        init();

        return toCsvQ(userGroups, args);
    }

    public String ugAttrNames(Object... args) {
        init();

        return toCsv(getUgAttrNames(), args);
    }

    public String ugAttrNamesQ(Object... args) {
        init();

        return toCsvQ(getUgAttrNames(), args);
    }

    public String ugAttr(String attrName, Object... args) {
        init();

        return toCsv(getUgAttr(attrName), args);
    }

    public String ugAttrQ(String attrName, Object... args) {
        init();

        return toCsvQ(getUgAttr(attrName), args);
    }

    public String urNames(Object... args) {
        init();

        return toCsv(userRoles, args);
    }

    public String urNamesQ(Object... args) {
        init();

        return toCsvQ(userRoles, args);
    }

    public String userAttrNames(Object... args) {
        init();

        return toCsv(getUserAttrNames(), args);
    }

    public String userAttrNamesQ(Object... args) {
        init();

        return toCsvQ(getUserAttrNames(), args);
    }

    public String userAttr(String attrName, Object... args) {
        init();

        String attrVal = userAttrs.get(attrName);

        return toCsv(Collections.singletonList(attrVal), args);
    }

    public String userAttrQ(String attrName, Object... args) {
        init();

        String attrVal = userAttrs.get(attrName);

        return toCsvQ(Collections.singletonList(attrVal), args);
    }

    public boolean hasTag(String tagName) {
        init();

        return tags.containsKey(tagName);
    }

    public boolean hasAnyTag() {
        init();

        return !tags.isEmpty();
    }

    public boolean hasUserAttr(String attrName) {
        init();

        return userAttrs.containsKey(attrName);
    }

    public boolean hasUgAttr(String attrName) {
        init();

        return groupAttrs.values().stream().anyMatch(attrs -> attrs.containsKey(attrName));
    }

    public boolean hasTagAttr(String attrName) {
        init();

        Set<RangerTagForEval> tags = RangerAccessRequestUtil.getRequestTagsFromContext(accessRequest.getContext());

        return tags != null && tags.stream().anyMatch(tag -> tag.getAttributes().containsKey(attrName));
    }

    public boolean isInGroup(String groupName) {
        init();

        return userGroups.contains(groupName);
    }

    public boolean isInRole(String roleName) {
        init();

        return userRoles.contains(roleName);
    }

    public boolean isInAnyGroup() {
        init();

        return !userGroups.isEmpty();
    }

    public boolean isInAnyRole() {
        init();

        return !userRoles.isEmpty();
    }

    public boolean isAccessTimeAfter(String strTime) {
        return isAccessTimeBetween(strTime, null, null);
    }

    public boolean isAccessTimeAfter(String strTime, String timeZone) {
        return isAccessTimeBetween(strTime, null, timeZone);
    }

    public boolean isAccessTimeBefore(String strTime) {
        return isAccessTimeBetween(null, strTime, null);
    }

    public boolean isAccessTimeBefore(String strTime, String timeZone) {
        return isAccessTimeBetween(null, strTime, timeZone);
    }

    public boolean isAccessTimeBetween(String fromTime, String toTime) {
        return isAccessTimeBetween(fromTime, toTime, null);
    }

    public boolean isAccessTimeBetween(String fromTime, String toTime, String timeZone) {
        RangerTimeRangeChecker evaluator = new RangerTimeRangeChecker(fromTime, toTime, timeZone);

        return evaluator.isInRange(getAccessTime().getTime());
    }

    // for backward compatibility
    public String ugNamesCsv() {
        return ugNames(null, STR_COMMA);
    }

    public String ugNamesCsvQ() {
        return ugNamesQ(null, STR_COMMA, STR_QUOTE);
    }

    public String urNamesCsv() {
        return urNames(null, STR_COMMA);
    }

    public String urNamesCsvQ() {
        return urNamesQ(null, STR_COMMA, STR_QUOTE);
    }

    public String tagNamesCsv() {
        return tagNames(null, STR_COMMA);
    }

    public String tagNamesCsvQ() {
        return tagNamesQ(null, STR_COMMA, STR_QUOTE);
    }

    public String userAttrNamesCsv() {
        return userAttrNames(null, STR_COMMA);
    }

    public String userAttrNamesCsvQ() {
        return userAttrNamesQ(null, STR_COMMA, STR_QUOTE);
    }

    public String ugAttrNamesCsv() {
        return ugAttrNames(null, STR_COMMA);
    }

    public String ugAttrNamesCsvQ() {
        return ugAttrNamesQ(null, STR_COMMA, STR_QUOTE);
    }

    public String tagAttrNamesCsv() {
        return tagAttrNames(null, STR_COMMA);
    }

    public String tagAttrNamesCsvQ() {
        return tagAttrNamesQ(null, STR_COMMA, STR_QUOTE);
    }

    public String ugAttrCsv(String attrName) {
        return ugAttr(attrName, null, STR_COMMA);
    }

    public String ugAttrCsvQ(String attrName) {
        return ugAttrQ(attrName, null, STR_COMMA, STR_QUOTE);
    }

    public String tagAttrCsv(String attrName) {
        return tagAttr(attrName, null, STR_COMMA);
    }

    public String tagAttrCsvQ(String attrName) {
        return tagAttrQ(attrName, null, STR_COMMA, STR_QUOTE);
    }

    public void logDebug(Object msg) {
        LOG.debug(Objects.toString(msg));
    }

    public void logInfo(Object msg) {
        LOG.info(Objects.toString(msg));
    }

    public void logWarn(Object msg) {
        LOG.warn(Objects.toString(msg));
    }

    public void logError(Object msg) {
        LOG.error(Objects.toString(msg));
    }

    public void logFatal(Object msg) {
        LOG.error(Objects.toString(msg));
    }

    private Object evaluateScriptImpl(String script) {
        Object           ret  = null;
        RangerPerfTracer perf = null;

        try {
            if (RangerPerfTracer.isPerfTraceEnabled(PERF_POLICY_CONDITION_SCRIPT_EVAL)) {
                perf = RangerPerfTracer.getPerfTracer(PERF_POLICY_CONDITION_SCRIPT_EVAL, "RangerRequestScriptEvaluator.evaluateScript(requestHash=" + accessRequest.hashCode() + ")");
            }

            String preExec = SCRIPT_SAFE_PREEXEC;

            if (script.contains(".includes(")) {
                preExec += SCRIPT_POLYFILL_INCLUDES;
            }

            if (script.contains(".intersects(")) {
                preExec += SCRIPT_POLYFILL_INTERSECTS;
            }

            if (JavaScriptEdits.hasDoubleBrackets(script)) {
                script = JavaScriptEdits.replaceDoubleBrackets(script);
            }

            ret = scriptEngine.eval(preExec + script, bindings);
        } catch (NullPointerException nullp) {
            LOG.error("RangerRequestScriptEvaluator.evaluateScript(): eval called with NULL argument(s)", nullp);
        } catch (ScriptException excp) {
            LOG.error("RangerRequestScriptEvaluator.evaluateScript(): failed to evaluate script", excp);
        } catch (Throwable t) {
            LOG.error("RangerRequestScriptEvaluator.evaluateScript(): failed to evaluate script", t);
        } finally {
            RangerPerfTracer.log(perf);
        }

        return ret;
    }

    private String toJson() {
        RangerPerfTracer perf = null;

        if (RangerPerfTracer.isPerfTraceEnabled(PERF_POLICY_CONDITION_SCRIPT_TOJSON)) {
            perf = RangerPerfTracer.getPerfTracer(PERF_POLICY_CONDITION_SCRIPT_TOJSON, "RangerRequestScriptEvaluator.toJson(requestHash=" + accessRequest.hashCode() + ")");
        }

        Map<String, Object> ret        = new HashMap<>();
        Map<String, Object> request    = new HashMap<>();
        Date                accessTime = accessRequest.getAccessTime();

        init();

        if (accessTime != null) {
            request.put(SCRIPT_FIELD_ACCESS_TIME, accessTime.getTime());
        }

        request.put(SCRIPT_FIELD_ACCESS_TYPE, accessRequest.getAccessType());
        request.put(SCRIPT_FIELD_ACTION, accessRequest.getAction());
        request.put(SCRIPT_FIELD_APP_TYPE, accessRequest.getAppType());
        request.put(SCRIPT_FIELD_CLIENT_IP_ADDRESS, accessRequest.getClientIPAddress());
        request.put(SCRIPT_FIELD_CLIENT_TYPE, accessRequest.getClientType());
        request.put(SCRIPT_FIELD_CLUSTER_NAME, accessRequest.getClusterName());
        request.put(SCRIPT_FIELD_CLUSTER_TYPE, accessRequest.getClusterType());
        request.put(SCRIPT_FIELD_FORWARDED_ADDRESSES, accessRequest.getForwardedAddresses());
        request.put(SCRIPT_FIELD_REMOTE_IP_ADDRESS, accessRequest.getRemoteIPAddress());
        request.put(SCRIPT_FIELD_REQUEST_DATA, accessRequest.getRequestData());

        if (accessRequest.getResource() != null) {
            Map<String, Object> resource = new HashMap<>(accessRequest.getResource().getAsMap());

            resource.put(SCRIPT_FIELD__OWNER_USER, accessRequest.getResource().getOwnerUser());

            request.put(SCRIPT_FIELD_RESOURCE, resource);
        }

        request.put(SCRIPT_FIELD_RESOURCE_MATCHING_SCOPE, accessRequest.getResourceMatchingScope());

        request.put(SCRIPT_FIELD_USER, getUser());
        request.put(SCRIPT_FIELD_USER_GROUPS, userGroups);
        request.put(SCRIPT_FIELD_USER_ROLES, userRoles);

        request.put(SCRIPT_FIELD_USER_ATTRIBUTES, userAttrs);

        request.put(SCRIPT_FIELD_USER_GROUP_ATTRIBUTES, groupAttrs);
        request.put(SCRIPT_FIELD_UGA, new UserGroupsAttributes(userGroups, groupAttrs).getAttributes());

        String attrJson = RangerAccessRequestUtil.getContextAttrJson(getRequestContext());

        request.put(SCRIPT_FIELD_ATTR, JsonUtils.jsonToMapStringObject(attrJson));

        ret.put(SCRIPT_FIELD_REQUEST, request);

        ret.put(SCRIPT_FIELD_TAGS, tags);
        ret.put(SCRIPT_FIELD_TAG_NAMES, tagNames);
        ret.put(SCRIPT_FIELD_TAG, tag);

        String strRet = JsonUtils.objectToJson(ret);

        RangerPerfTracer.log(perf);

        return strRet;
    }

    private Date getAsDate(String value, SimpleDateFormat df) {
        Date ret = null;

        TimeZone savedTimeZone = df.getTimeZone();
        try {
            ret = df.parse(value);
        } catch (ParseException exception) {
            // Ignore
        } finally {
            df.setTimeZone(savedTimeZone);
        }

        return ret;
    }

    private void init() {
        if (!initDone) {
            RangerUserStore                  userStore        = RangerAccessRequestUtil.getRequestUserStoreFromContext(accessRequest.getContext());
            Map<String, Map<String, String>> userAttrMapping  = userStore != null ? userStore.getUserAttrMapping() : Collections.emptyMap();
            Map<String, Map<String, String>> groupAttrMapping = userStore != null ? userStore.getGroupAttrMapping() : Collections.emptyMap();

            userGroups = getSorted(getUserGroups());
            userRoles  = getSorted(getUserRoles());
            userAttrs  = copyMap(userAttrMapping.get(accessRequest.getUser()));
            groupAttrs = new HashMap<>();

            userAttrs.put(SCRIPT_FIELD__NAME, getUser());

            for (String groupName : userGroups) {
                Map<String, String> attrs = groupAttrMapping.get(groupName);

                attrs = attrs != null ? new HashMap<>(attrs) : new HashMap<>();

                attrs.put(SCRIPT_FIELD__NAME, groupName);

                groupAttrs.put(groupName, attrs);
            }

            Set<RangerTagForEval> requestTags = RangerAccessRequestUtil.getRequestTagsFromContext(getRequestContext());

            if (CollectionUtils.isNotEmpty(requestTags)) {
                RangerTagForEval currentTag = RangerAccessRequestUtil.getCurrentTagFromContext(getRequestContext());

                tag  = (currentTag != null) ? toMap(currentTag) : Collections.emptyMap();
                tags = requestTags.stream().collect(Collectors.toMap(RangerTagForEval::getType, RangerRequestScriptEvaluator::toMap, (oldVal, newVal) -> newVal));

                tagNames = getSorted(tags.keySet());
            } else {
                tags     = Collections.emptyMap();
                tagNames = Collections.emptySet();
                tag      = Collections.emptyMap();
            }

            initDone = true;
        }
    }

    private Map<String, Object> getRequestContext() {
        return accessRequest.getContext();
    }

    private Set<RangerTagForEval> getAllTags() {
        Set<RangerTagForEval> ret = RangerAccessRequestUtil.getRequestTagsFromContext(accessRequest.getContext());
        if (ret == null) {
            if (LOG.isDebugEnabled()) {
                String resource = accessRequest.getResource().getAsString();

                logDebug("RangerRequestScriptEvaluator.getAllTags() - No TAGS. No TAGS for the RangerAccessResource=" + resource);
            }
        }

        return ret;
    }

    private static Map<String, Object> toMap(RangerTagForEval tag) {
        Map<String, Object> ret = new HashMap<>();

        if (tag.getAttributes() != null) {
            ret.putAll(tag.getAttributes());
        }

        ret.put(SCRIPT_FIELD__TYPE, tag.getType());
        ret.put(SCRIPT_FIELD__MATCH_TYPE, tag.getMatchType());

        return ret;
    }

    private Collection<String> getSorted(Collection<String> values) {
        final Collection<String> ret;

        if (values == null) {
            ret = Collections.emptyList();
        } else if (values.size() > 1) {
            List<String> lst = new ArrayList<>(values);

            Collections.sort(lst);

            ret = lst;
        } else {
            ret = values;
        }

        return ret;
    }

    private Map<String, String> copyMap(Map<String, String> obj) {
        return obj == null ? new HashMap<>() : new HashMap<>(obj);
    }

    private List<Object> getUgAttr(String attrName) {
        return userGroups.stream()
                .map(groupAttrs::get)
                .filter(Objects::nonNull)
                .map(attrs -> attrs.get(attrName))
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
    }

    private List<Object> getTagAttr(String attrName) {
        Set<RangerTagForEval> tags = StringUtils.isBlank(attrName) ? null : getAllTags();

        return tags == null ? Collections.emptyList() : tags.stream()
                .map(RangerTagForEval::getAttributes)
                .filter(Objects::nonNull)
                .map(attrs -> attrs.get(attrName))
                .filter(Objects::nonNull)
                .sorted()
                .collect(Collectors.toList());
    }

    private Collection<String> getUserAttrNames() {
        Collection<String> ret = getSorted(userAttrs.keySet());

        if (ret.contains(SCRIPT_FIELD__NAME)) {
            if (ret.size() == 1) { // SCRIPT_FIELD__NAME is the only entry; return empty list
                ret = Collections.emptyList();
            } else { // ret is safe to mutate when size > 1 - see getSorted()
                ret.remove(SCRIPT_FIELD__NAME);
            }
        }

        return ret;
    }

    private Collection<String> getUgAttrNames() {
        return getSorted(
                groupAttrs.values().stream()
                        .flatMap(attrs -> attrs.keySet().stream())
                        .filter(attr -> !SCRIPT_FIELD__NAME.equals(attr))
                        .collect(Collectors.toSet()));
    }

    private Collection<String> getTagAttrNames() {
        Set<RangerTagForEval> tags = getAllTags();

        return tags == null ? Collections.emptySet() : getSorted(
                tags.stream()
                        .map(RangerTagForEval::getAttributes)
                        .filter(Objects::nonNull)
                        .flatMap(attrs -> attrs.keySet().stream())
                        .filter(attr -> !SCRIPT_FIELD__TYPE.equals(attr) && !SCRIPT_FIELD__MATCH_TYPE.equals(attr))
                        .collect(Collectors.toSet()));
    }

    private String toCsv(Collection<?> values, Object[] args) {
        String separator = getSeparator(args);
        String ret       = values.stream().filter(Objects::nonNull).map(String::valueOf).collect(Collectors.joining(separator));

        if (StringUtils.isEmpty(ret)) {
            ret = getDefaultValue(args);
        }

        return ret == null ? StringUtils.EMPTY : ret;
    }

    private String toCsvQ(Collection<?> values, Object[] args) {
        String openQuote  = getOpenQuote(args);
        String closeQuote = getCloseQuote(args, openQuote);
        String separator  = getSeparator(args);
        String ret        = values.stream().filter(Objects::nonNull).map(value -> openQuote + value + closeQuote).collect(Collectors.joining(separator));

        if (StringUtils.isEmpty(ret)) {
            String defValue = getDefaultValue(args);

            if (defValue != null) {
                ret = (openQuote + defValue + closeQuote);
            }
        }

        return ret;
    }

    private String getDefaultValue(Object[] args) {
        Object ret = (args != null && args.length > 0) ? args[0] : null;

        return ret != null ? ret.toString() : null;
    }

    private String getSeparator(Object[] args) {
        Object ret = (args != null && args.length > 1) ? args[1] : STR_COMMA;

        return ret != null ? ret.toString() : "";
    }

    private String getOpenQuote(Object[] args) {
        Object ret = (args != null && args.length > 2) ? args[2] : STR_QUOTE;

        return ret != null ? ret.toString() : "";
    }

    private String getCloseQuote(Object[] args, String openQuote) {
        Object ret = (args != null && args.length > 3) ? args[3] : null;

        return ret != null ? ret.toString() : openQuote;
    }

    private static String getJsonVarNamesPattern() {
        List<String> varNames = new ArrayList<>();

        /* include only variables setup by JSON.parse()
         *
        varNames.add(SCRIPT_VAR_ctx);
        varNames.add(SCRIPT_VAR_tag);
        varNames.add(SCRIPT_VAR_tagAttr);
         *
         */
        varNames.add(SCRIPT_VAR__CTX);
        varNames.add(SCRIPT_VAR_ATTR);
        varNames.add(SCRIPT_VAR_REQ);
        varNames.add(SCRIPT_VAR_RES);
        varNames.add(SCRIPT_VAR_TAG);
        varNames.add(SCRIPT_VAR_TAGNAMES);
        varNames.add(SCRIPT_VAR_TAGS);
        varNames.add(SCRIPT_VAR_UGA);
        varNames.add(SCRIPT_VAR_UG);
        varNames.add(SCRIPT_VAR_UGNAMES);
        varNames.add(SCRIPT_VAR_URNAMES);
        varNames.add(SCRIPT_VAR_USER);

        return "\\b(" + StringUtils.join(varNames, '|') + ")\\b";
    }

    private static String getUserAttributesPattern() {
        List<String> varNames = new ArrayList<>();

        varNames.add(SCRIPT_VAR_USER);

        varNames.add(SCRIPT_MACRO_GET_USER_ATTR);
        varNames.add(SCRIPT_MACRO_GET_USER_ATTR_Q);

        varNames.add(SCRIPT_MACRO_GET_USER_ATTR_NAMES);
        varNames.add(SCRIPT_MACRO_GET_USER_ATTR_NAMES_Q);
        varNames.add(SCRIPT_MACRO_USER_ATTR_NAMES_CSV);
        varNames.add(SCRIPT_MACRO_USER_ATTR_NAMES_Q_CSV);

        varNames.add(SCRIPT_MACRO_HAS_USER_ATTR);

        varNames.add("userAttr");
        varNames.add("userAttrQ");
        varNames.add("userAttrNames");
        varNames.add("userAttrNamesQ");
        varNames.add("userAttrNamesCsv");
        varNames.add("userAttrNamesCsvQ");
        varNames.add("hasUserAttr");

        return "\\b(" + StringUtils.join(varNames, '|') + ")\\b";
    }

    private static String getGroupAttributesPattern() {
        List<String> varNames = new ArrayList<>();

        varNames.add(SCRIPT_VAR_UG);
        varNames.add(SCRIPT_VAR_UGA);

        varNames.add(SCRIPT_MACRO_GET_UG_ATTR);
        varNames.add(SCRIPT_MACRO_GET_UG_ATTR_Q);
        varNames.add(SCRIPT_MACRO_GET_UG_ATTR_CSV);
        varNames.add(SCRIPT_MACRO_GET_UG_ATTR_Q_CSV);

        varNames.add(SCRIPT_MACRO_GET_UG_ATTR_NAMES);
        varNames.add(SCRIPT_MACRO_GET_UG_ATTR_NAMES_Q);
        varNames.add(SCRIPT_MACRO_UG_ATTR_NAMES_CSV);
        varNames.add(SCRIPT_MACRO_UG_ATTR_NAMES_Q_CSV);

        varNames.add(SCRIPT_MACRO_HAS_UG_ATTR);

        varNames.add("ugAttr");
        varNames.add("ugAttrQ");
        varNames.add("ugAttrCsv");
        varNames.add("ugAttrCsvQ");

        varNames.add("ugAttrNames");
        varNames.add("ugAttrNamesQ");
        varNames.add("ugAttrNamesCsv");
        varNames.add("ugAttrNamesCsvQ");

        varNames.add("hasUgAttr");

        return "\\b(" + StringUtils.join(varNames, '|') + ")\\b";
    }

    private static Map<String, String> getMacrosMap() {
        Map<String, String> ret = new HashMap<>();

        ret.put(SCRIPT_MACRO_GET_TAG_NAMES, "ctx.tagNames");
        ret.put(SCRIPT_MACRO_GET_TAG_NAMES_Q, "ctx.tagNamesQ");
        ret.put(SCRIPT_MACRO_GET_TAG_ATTR_NAMES, "ctx.tagAttrNames");
        ret.put(SCRIPT_MACRO_GET_TAG_ATTR_NAMES_Q, "ctx.tagAttrNamesQ");
        ret.put(SCRIPT_MACRO_GET_TAG_ATTR, "ctx.tagAttr");
        ret.put(SCRIPT_MACRO_GET_TAG_ATTR_Q, "ctx.tagAttrQ");
        ret.put(SCRIPT_MACRO_GET_UG_NAMES, "ctx.ugNames");
        ret.put(SCRIPT_MACRO_GET_UG_NAMES_Q, "ctx.ugNamesQ");
        ret.put(SCRIPT_MACRO_GET_UG_ATTR_NAMES, "ctx.ugAttrNames");
        ret.put(SCRIPT_MACRO_GET_UG_ATTR_NAMES_Q, "ctx.ugAttrNamesQ");
        ret.put(SCRIPT_MACRO_GET_UG_ATTR, "ctx.ugAttr");
        ret.put(SCRIPT_MACRO_GET_UG_ATTR_Q, "ctx.ugAttrQ");
        ret.put(SCRIPT_MACRO_GET_UR_NAMES, "ctx.urNames");
        ret.put(SCRIPT_MACRO_GET_UR_NAMES_Q, "ctx.urNamesQ");
        ret.put(SCRIPT_MACRO_GET_USER_ATTR_NAMES, "ctx.userAttrNames");
        ret.put(SCRIPT_MACRO_GET_USER_ATTR_NAMES_Q, "ctx.userAttrNamesQ");
        ret.put(SCRIPT_MACRO_GET_USER_ATTR, "ctx.userAttr");
        ret.put(SCRIPT_MACRO_GET_USER_ATTR_Q, "ctx.userAttrQ");

        ret.put(SCRIPT_MACRO_GET_TAG_ATTR_CSV, "ctx.tagAttrCsv");
        ret.put(SCRIPT_MACRO_GET_TAG_ATTR_Q_CSV, "ctx.tagAttrCsvQ");
        ret.put(SCRIPT_MACRO_GET_UG_ATTR_CSV, "ctx.ugAttrCsv");
        ret.put(SCRIPT_MACRO_GET_UG_ATTR_Q_CSV, "ctx.ugAttrCsvQ");
        ret.put(SCRIPT_MACRO_TAG_ATTR_NAMES_CSV, "ctx.tagAttrNamesCsv()");
        ret.put(SCRIPT_MACRO_TAG_ATTR_NAMES_Q_CSV, "ctx.tagAttrNamesCsvQ()");
        ret.put(SCRIPT_MACRO_TAG_NAMES_CSV, "ctx.tagNamesCsv()");
        ret.put(SCRIPT_MACRO_TAG_NAMES_Q_CSV, "ctx.tagNamesCsvQ()");
        ret.put(SCRIPT_MACRO_UG_ATTR_NAMES_CSV, "ctx.ugAttrNamesCsv()");
        ret.put(SCRIPT_MACRO_UG_ATTR_NAMES_Q_CSV, "ctx.ugAttrNamesCsvQ()");
        ret.put(SCRIPT_MACRO_UG_NAMES_CSV, "ctx.ugNamesCsv()");
        ret.put(SCRIPT_MACRO_UG_NAMES_Q_CSV, "ctx.ugNamesCsvQ()");
        ret.put(SCRIPT_MACRO_UR_NAMES_CSV, "ctx.urNamesCsv()");
        ret.put(SCRIPT_MACRO_UR_NAMES_Q_CSV, "ctx.urNamesCsvQ()");
        ret.put(SCRIPT_MACRO_USER_ATTR_NAMES_CSV, "ctx.userAttrNamesCsv()");
        ret.put(SCRIPT_MACRO_USER_ATTR_NAMES_Q_CSV, "ctx.userAttrNamesCsvQ()");
        ret.put(SCRIPT_MACRO_HAS_TAG, "ctx.hasTag");
        ret.put(SCRIPT_MACRO_HAS_ANY_TAG, "ctx.hasAnyTag()");
        ret.put(SCRIPT_MACRO_HAS_NO_TAG, "!ctx.hasAnyTag()");
        ret.put(SCRIPT_MACRO_HAS_USER_ATTR, "ctx.hasUserAttr");
        ret.put(SCRIPT_MACRO_HAS_UG_ATTR, "ctx.hasUgAttr");
        ret.put(SCRIPT_MACRO_HAS_TAG_ATTR, "ctx.hasTagAttr");
        ret.put(SCRIPT_MACRO_IS_IN_GROUP, "ctx.isInGroup");
        ret.put(SCRIPT_MACRO_IS_IN_ROLE, "ctx.isInRole");
        ret.put(SCRIPT_MACRO_IS_IN_ANY_GROUP, "ctx.isInAnyGroup()");
        ret.put(SCRIPT_MACRO_IS_IN_ANY_ROLE, "ctx.isInAnyRole()");
        ret.put(SCRIPT_MACRO_IS_NOT_IN_ANY_GROUP, "!ctx.isInAnyGroup()");
        ret.put(SCRIPT_MACRO_IS_NOT_IN_ANY_ROLE, "!ctx.isInAnyRole()");
        ret.put(SCRIPT_MACRO_IS_ACCESS_TIME_AFTER, "ctx.isAccessTimeAfter");
        ret.put(SCRIPT_MACRO_IS_ACCESS_TIME_BEFORE, "ctx.isAccessTimeBefore");
        ret.put(SCRIPT_MACRO_IS_ACCESS_TIME_BETWEEN, "ctx.isAccessTimeBetween");

        return ret;
    }

    public static class UserGroupsAttributes {
        private final Collection<String>               groupNames;
        private final Map<String, Map<String, String>> groupAttributes;

        public UserGroupsAttributes(Collection<String> groupNames, Map<String, Map<String, String>> groupAttributes) {
            this.groupNames      = groupNames;
            this.groupAttributes = groupAttributes;
        }

        /*
          {
            sVal: {
              attr1: val1,
              attr2: val2
            },
            mVal: {
              attr1: [ val1, val1_2 ],
              attr2: [ val2, val2_2 ]
            }
          }
         */
        public Map<String, Map<String, Object>> getAttributes() {
            Map<String, Map<String, Object>> ret       = new HashMap<>();
            Map<String, String>              valueMap  = new HashMap<>();
            Map<String, List<String>>        valuesMap = new HashMap<>();

            ret.put("sVal", (Map) valueMap);
            ret.put("mVal", (Map) valuesMap);

            if (groupNames != null && groupAttributes != null) {
                for (String groupName : groupNames) {
                    Map<String, String> attributes = groupAttributes.get(groupName);

                    if (attributes != null) {
                        for (Map.Entry<String, String> entry : attributes.entrySet()) {
                            String attrName  = entry.getKey();
                            String attrValue = entry.getValue();

                            if (!valueMap.containsKey(attrName)) {
                                valueMap.put(attrName, attrValue);
                            }

                            List<String> values = valuesMap.computeIfAbsent(attrName, k -> new ArrayList<>());

                            values.add(attrValue);
                        }
                    }
                }
            }

            return ret;
        }
    }

    static {
        init(null);
    }
}
