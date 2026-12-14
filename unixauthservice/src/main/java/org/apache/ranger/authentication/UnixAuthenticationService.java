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

package org.apache.ranger.authentication;

import org.apache.ranger.credentialapi.CredentialReader;
import org.apache.ranger.plugin.util.XMLUtils;
import org.apache.ranger.unixusersync.config.UserGroupSyncConfig;
import org.apache.ranger.unixusersync.ha.UserSyncHAInitializerImpl;
import org.apache.ranger.usergroupsync.UserGroupSync;
import org.apache.ranger.usergroupsync.UserSyncMetricsProducer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLServerSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;

public class UnixAuthenticationService {
    private static final Logger LOG = LoggerFactory.getLogger(UnixAuthenticationService.class);

    private static final String serviceName                          = "UnixAuthenticationService";
    private static final String SSL_ALGORITHM                        = "TLSv1.2";
    private static final String REMOTE_LOGIN_AUTH_SERVICE_PORT_PARAM = "ranger.usersync.port";
    private static final String SSL_KEYSTORE_PATH_PARAM              = "ranger.usersync.keystore.file";
    private static final String SSL_TRUSTSTORE_PATH_PARAM            = "ranger.usersync.truststore.file";
    private static final String SSL_KEYSTORE_FILE_TYPE_PARAM         = "ranger.keystore.file.type";
    private static final String SSL_TRUSTSTORE_FILE_TYPE_PARAM       = "ranger.truststore.file.type";
    private static final String SSL_KEYSTORE_PATH_PASSWORD_ALIAS     = "usersync.ssl.key.password";
    private static final String SSL_TRUSTSTORE_PATH_PASSWORD_ALIAS   = "usersync.ssl.truststore.password";
    private static final String CRED_VALIDATOR_PROG                  = "ranger.usersync.passwordvalidator.path";
    private static final String ADMIN_USER_LIST_PARAM                = "admin.users";
    private static final String ADMIN_ROLE_LIST_PARAM                = "admin.roleNames";
    private static final String SSL_ENABLED_PARAM                    = "ranger.usersync.ssl";
    private static final String CREDSTORE_FILENAME_PARAM             = "ranger.usersync.credstore.filename";
    private static final String[] UGSYNC_CONFIG_XML_FILES            = {"ranger-ugsync-default.xml", "ranger-ugsync-site.xml"};
    private static final String UNIXAUTH_MAX_FAILED_ATTEMPTS_PARAM   = "ranger.usersync.unixauth.max.failed.attempts";
    private static final String UNIXAUTH_ATTEMPT_WINDOW_MS_PARAM     = "ranger.usersync.unixauth.attempt.window.ms";
    private static final String UNIXAUTH_LOCKOUT_DURATION_MS_PARAM   = "ranger.usersync.unixauth.lockout.duration.ms";
    private static final String UNIXAUTH_REQUIRE_CLIENT_AUTH_PARAM   = "ranger.usersync.unixauth.require.client.auth";
    private static final String UNIXAUTH_SOCKET_TIMEOUT_MS_PARAM     = "ranger.usersync.unixauth.socket.timeout.ms";
    private static final String UNIXAUTH_ACCOUNT_FANOUT_ENABLED_PARAM        = "ranger.usersync.unixauth.account.fanout.enabled";
    private static final String UNIXAUTH_ACCOUNT_DISTINCT_IP_THRESHOLD_PARAM = "ranger.usersync.unixauth.account.distinct.ip.threshold";
    private static final String UNIXAUTH_ACCOUNT_WINDOW_MS_PARAM             = "ranger.usersync.unixauth.account.window.ms";
    private static final String UNIXAUTH_ACCOUNT_BASE_DELAY_MS_PARAM         = "ranger.usersync.unixauth.account.base.delay.ms";
    private static final String UNIXAUTH_ACCOUNT_MAX_DELAY_MS_PARAM          = "ranger.usersync.unixauth.account.max.delay.ms";

    private static boolean enableUnixAuth;
    private static String unixBackend;

    private final List<String> adminUserList = new ArrayList<>();

    private String adminRoleNames;
    private String keyStorePath;
    private String keyStorePathPassword;
    private String keyStoreType;
    private String trustStorePath;
    private String trustStorePathPassword;
    private String trustStoreType;
    private List<String> enabledProtocolsList;
    private List<String> enabledCipherSuiteList;
    private UserSyncHAInitializerImpl userSyncHAInitializerImpl;
    private int portNum;
    private boolean sslEnabled;
    private boolean requireClientAuth;
    private LoginAttemptTracker loginAttemptTracker;
    private int socketTimeoutMs;

    public UnixAuthenticationService() {
    }

    public static void main(String[] args) {
        UnixAuthenticationService service = new UnixAuthenticationService();
        service.userSyncHAInitializerImpl = UserSyncHAInitializerImpl.getInstance(UserGroupSyncConfig.getInstance().getUserGroupConfig());
        service.run();
    }

    public void run() {
        boolean unixAuthServiceStarted = false;
        try {
            UserGroupSyncConfig config = UserGroupSyncConfig.getInstance();
            enableUnixAuth = config.getUserSyncUnixAuth();
            unixBackend = config.getUnixBackend();

            LOG.info("Starting User Sync Service!");
            startUnixUserGroupSyncProcess();
            Thread.sleep(5000);
            if (enableUnixAuth && "passwd".equalsIgnoreCase(unixBackend)) {
                LOG.info("Enabling Unix Auth Service!");
                init();
                unixAuthServiceStarted = true;
                startService();
            } else {
                LOG.info("Unix Auth Service Disabled!");
            }
        } catch (Throwable t) {
            LOG.error("ERROR: Service: {}", serviceName, t);
        } finally {
            /*
             * Stop Curator leader election only when the Unix Auth listener is shutting down.
             * When Unix Auth is disabled, this main thread returns but UserGroupSync keeps running
             * and still depends on HA; stopping the leader latch here would mark every node active.
             */
            if (unixAuthServiceStarted) {
                LOG.info("Service: {} - STOPPED", serviceName);
                if (this.userSyncHAInitializerImpl != null) {
                    LOG.info("Stopping curator leader latch service as Unix Auth service is closing");
                    this.userSyncHAInitializerImpl.stop();
                }
            }
        }
    }

    public void startService() throws Throwable {
        SSLContext context = SSLContext.getInstance(SSL_ALGORITHM);

        KeyManager[] km = null;

        if (keyStorePath != null && !keyStorePath.isEmpty()) {
            KeyStore ks = KeyStore.getInstance(keyStoreType);

            try (InputStream in = getFileInputStream(keyStorePath)) {
                if (keyStorePathPassword == null) {
                    keyStorePathPassword = "";
                }
                ks.load(in, keyStorePathPassword.toCharArray());
            }

            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, keyStorePathPassword.toCharArray());
            km = kmf.getKeyManagers();
        }

        TrustManagerFactory trustManagerFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());

        KeyStore trustStoreKeyStore = null;

        if (trustStorePath != null && !trustStorePath.isEmpty()) {
            trustStoreKeyStore = KeyStore.getInstance(trustStoreType);

            try (InputStream in = getFileInputStream(trustStorePath)) {
                if (trustStorePathPassword == null) {
                    trustStorePathPassword = "";
                }
                trustStoreKeyStore.load(in, trustStorePathPassword.toCharArray());
            }
        }

        trustManagerFactory.init(trustStoreKeyStore);

        TrustManager[] tm = trustManagerFactory.getTrustManagers();

        SecureRandom random = new SecureRandom();

        context.init(km, tm, random);

        SSLServerSocketFactory sf = context.getServerSocketFactory();

        try (ServerSocket socket = (sslEnabled ? sf.createServerSocket(portNum) : new ServerSocket(portNum))) {
            if (sslEnabled) {
                SSLServerSocket secureSocket     = (SSLServerSocket) socket;
                String[]        protocols        = secureSocket.getEnabledProtocols();
                Set<String>     allowedProtocols = new HashSet<>();
                for (String ep : protocols) {
                    if (enabledProtocolsList.contains(ep.toUpperCase())) {
                        LOG.info("Enabling Protocol: [{}]", ep);
                        allowedProtocols.add(ep);
                    } else {
                        LOG.info("Disabling Protocol: [{}]", ep);
                    }
                }

                if (!allowedProtocols.isEmpty()) {
                    secureSocket.setEnabledProtocols(allowedProtocols.toArray(new String[0]));
                }
                String[]    enabledCipherSuites = secureSocket.getEnabledCipherSuites();
                Set<String> allowedCipherSuites = new HashSet<>();
                for (String enabledCipherSuite : enabledCipherSuites) {
                    if (enabledCipherSuiteList.contains(enabledCipherSuite)) {
                        LOG.debug("Enabling CipherSuite : [{}]", enabledCipherSuite);
                        allowedCipherSuites.add(enabledCipherSuite);
                    } else {
                        LOG.debug("Disabling CipherSuite : [{}]", enabledCipherSuite);
                    }
                }
                if (requireClientAuth) {
                    if (trustStoreKeyStore == null) {
                        throw new RuntimeException("[" + UNIXAUTH_REQUIRE_CLIENT_AUTH_PARAM + "] is enabled but [" + SSL_TRUSTSTORE_PATH_PARAM + "] is not configured - a truststore is required to validate client certificates.");
                    }
                    LOG.info("Enabling TLS client certificate authentication for UnixAuth listener.");
                    secureSocket.setNeedClientAuth(true);
                }
                if (!allowedCipherSuites.isEmpty()) {
                    secureSocket.setEnabledCipherSuites(allowedCipherSuites.toArray(new String[0]));
                }
            }

            Socket client;

            try {
                while ((client = socket.accept()) != null) {
                    try {
                        client.setSoTimeout(socketTimeoutMs);
                    } catch (java.net.SocketException se) {
                        LOG.warn("Failed to set socket timeout for connection from [{}]: {}", client.getInetAddress(), se.getMessage());
                    }
                    Thread clientValidatorThread = new Thread(new PasswordValidator(client, loginAttemptTracker));
                    clientValidatorThread.start();
                }
            } catch (IOException e) {
                socket.close();
                throw (e);
            }
        }
    }

    private void startUnixUserGroupSyncProcess() {
        //  Start user group synchronization service
        LOG.info("Start : startUnixUserGroupSyncProcess ");
        UserGroupSync syncProc          = new UserGroupSync();
        Thread        newSyncProcThread = new Thread(syncProc);
        newSyncProcThread.setName("UnixUserSyncThread");

        /* If this thread is set as daemon, then the entire process will terminate if enableUnixAuth is false
           Therefore this is marked as non-daemon thread. Don't change the following line
         */
        newSyncProcThread.setDaemon(false);
        newSyncProcThread.start();
        LOG.info("UnixUserSyncThread started");
        LOG.info("creating UserSyncMetricsProducer thread with default metrics location : {}", System.getProperty("logdir"));

        //Start the user sync metrics
        boolean isUserSyncMetricsEnabled = UserGroupSyncConfig.getInstance().isUserSyncMetricsEnabled();
        if (isUserSyncMetricsEnabled) {
            UserSyncMetricsProducer userSyncMetricsProducer       = new UserSyncMetricsProducer();
            Thread                  userSyncMetricsProducerThread = new Thread(userSyncMetricsProducer);
            userSyncMetricsProducerThread.setName("UserSyncMetricsProducerThread");
            userSyncMetricsProducerThread.setDaemon(false);
            userSyncMetricsProducerThread.start();
            LOG.info("UserSyncMetricsProducer started");
        } else {
            LOG.info(" Ranger userSync metrics is not enabled");
        }
    }

    //TODO: add more validation code
    private void init() {
        Properties prop = new Properties();

        for (String fn : UGSYNC_CONFIG_XML_FILES) {
            XMLUtils.loadConfig(fn, prop);
        }

        String credStoreFileName = prop.getProperty(CREDSTORE_FILENAME_PARAM);
        keyStorePath   = prop.getProperty(SSL_KEYSTORE_PATH_PARAM);
        trustStorePath = prop.getProperty(SSL_TRUSTSTORE_PATH_PARAM);
        keyStoreType   = prop.getProperty(SSL_KEYSTORE_FILE_TYPE_PARAM, KeyStore.getDefaultType());
        trustStoreType = prop.getProperty(SSL_TRUSTSTORE_FILE_TYPE_PARAM, KeyStore.getDefaultType());

        if (credStoreFileName == null) {
            throw new RuntimeException("Credential file is not defined. param = [" + CREDSTORE_FILENAME_PARAM + "]");
        }

        File credFile = new File(credStoreFileName);

        if (!credFile.exists()) {
            throw new RuntimeException("Credential file [" + credStoreFileName + "]: does not exists.");
        }

        if (!credFile.canRead()) {
            throw new RuntimeException("Credential file [" + credStoreFileName + "]: can not be read.");
        }

        if ("bcfks".equalsIgnoreCase(keyStoreType)) {
            String crendentialProviderPrefixBcfks = "bcfks://file";
            credStoreFileName = crendentialProviderPrefixBcfks + credStoreFileName;
        }

        keyStorePathPassword   = CredentialReader.getDecryptedString(credStoreFileName, SSL_KEYSTORE_PATH_PASSWORD_ALIAS, keyStoreType);
        trustStorePathPassword = CredentialReader.getDecryptedString(credStoreFileName, SSL_TRUSTSTORE_PATH_PASSWORD_ALIAS, trustStoreType);
        portNum                = Integer.parseInt(prop.getProperty(REMOTE_LOGIN_AUTH_SERVICE_PORT_PARAM));
        String validatorProg   = prop.getProperty(CRED_VALIDATOR_PROG);

        if (validatorProg != null) {
            PasswordValidator.setValidatorProgram(validatorProg);
        }

        String adminUsers = prop.getProperty(ADMIN_USER_LIST_PARAM);

        if (adminUsers != null && !adminUsers.trim().isEmpty()) {
            for (String u : adminUsers.split(",")) {
                LOG.info("Adding Admin User: {}", u.trim());
                adminUserList.add(u.trim());
            }
            PasswordValidator.setAdminUserList(adminUserList);
        }

        adminRoleNames = prop.getProperty(ADMIN_ROLE_LIST_PARAM);

        if (adminRoleNames != null) {
            LOG.info("Adding Admin Group: {}", adminRoleNames);
            PasswordValidator.setAdminRoleNames(adminRoleNames);
        }

        String sslEnabledProp = prop.getProperty(SSL_ENABLED_PARAM);

        sslEnabled = (sslEnabledProp != null && (sslEnabledProp.equalsIgnoreCase("true")));
        String defaultEnabledProtocols = "TLSv1.2";
        String enabledProtocols        = prop.getProperty("ranger.usersync.https.ssl.enabled.protocols", defaultEnabledProtocols);
        String enabledCipherSuites     = prop.getProperty("ranger.usersync.https.ssl.enabled.cipher.suites", "");
        enabledProtocolsList           = new ArrayList<>(Arrays.asList(enabledProtocols.toUpperCase().trim().split("\\s*,\\s*")));
        enabledCipherSuiteList         = new ArrayList<>(Arrays.asList(enabledCipherSuites.toUpperCase().trim().split("\\s*,\\s*")));
        int  maxFailedAttempts = Integer.parseInt(prop.getProperty(UNIXAUTH_MAX_FAILED_ATTEMPTS_PARAM, "5"));
        long attemptWindowMs   = Long.parseLong(prop.getProperty(UNIXAUTH_ATTEMPT_WINDOW_MS_PARAM, "60000"));
        long lockoutDurationMs = Long.parseLong(prop.getProperty(UNIXAUTH_LOCKOUT_DURATION_MS_PARAM, "30000"));
        socketTimeoutMs = Integer.parseInt(prop.getProperty(UNIXAUTH_SOCKET_TIMEOUT_MS_PARAM, "10000"));

        boolean accountFanoutEnabled       = Boolean.parseBoolean(prop.getProperty(UNIXAUTH_ACCOUNT_FANOUT_ENABLED_PARAM, "true"));
        int     accountDistinctIpThreshold = Integer.parseInt(prop.getProperty(UNIXAUTH_ACCOUNT_DISTINCT_IP_THRESHOLD_PARAM, "3"));
        long    accountWindowMs            = Long.parseLong(prop.getProperty(UNIXAUTH_ACCOUNT_WINDOW_MS_PARAM, "60000"));
        long    accountBaseDelayMs         = Long.parseLong(prop.getProperty(UNIXAUTH_ACCOUNT_BASE_DELAY_MS_PARAM, "200"));
        long    accountMaxDelayMs          = Long.parseLong(prop.getProperty(UNIXAUTH_ACCOUNT_MAX_DELAY_MS_PARAM, "2000"));

        loginAttemptTracker = new LoginAttemptTracker(maxFailedAttempts, attemptWindowMs, lockoutDurationMs, accountFanoutEnabled,
                accountDistinctIpThreshold, accountWindowMs, accountBaseDelayMs, accountMaxDelayMs);

        String requireClientAuthProp = prop.getProperty(UNIXAUTH_REQUIRE_CLIENT_AUTH_PARAM, "false");
        requireClientAuth = requireClientAuthProp.trim().equalsIgnoreCase("true");
    }

    private InputStream getFileInputStream(String path) throws FileNotFoundException {
        InputStream ret;

        File f = new File(path);

        if (f.exists()) {
            ret = new FileInputStream(f);
        } else {
            ret = getClass().getResourceAsStream(path);
            if (ret == null) {
                ret = getClass().getResourceAsStream(File.separator + path);
            }
        }

        return ret;
    }
}
