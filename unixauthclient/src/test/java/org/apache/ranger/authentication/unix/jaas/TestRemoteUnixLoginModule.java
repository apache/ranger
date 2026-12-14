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
package org.apache.ranger.authentication.unix.jaas;

import org.junit.jupiter.api.Test;

import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLServerSocketFactory;
import javax.security.auth.Subject;
import javax.security.auth.callback.Callback;
import javax.security.auth.callback.CallbackHandler;
import javax.security.auth.callback.NameCallback;
import javax.security.auth.callback.PasswordCallback;
import javax.security.auth.login.LoginException;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestRemoteUnixLoginModule {
    @Test
    public void test12_ssl_validation_matchingHostname_loginSucceeds() throws Exception {
        try (SslOneShotAuthServer server = new SslOneShotAuthServer("OK: g1", "CN=localhost", "dns:localhost")) {
            RemoteUnixLoginModule m    = new RemoteUnixLoginModule();
            Map<String, Object>   opts = sslValidationOptions("localhost", server);
            m.initialize(new Subject(), fixedCredentials("alice", "secret"), new HashMap<>(), opts);

            assertTrue(m.login());
            assertTrue(server.awaitFinished());
            assertEquals("LOGIN:alice secret", server.getReceivedRequest());
        }
    }

    @Test
    public void test13_ssl_validation_mismatchedHostname_rejectsBeforeRequest() throws Exception {
        try (SslOneShotAuthServer server = new SslOneShotAuthServer("OK: g1", "CN=other.example", "dns:other.example")) {
            RemoteUnixLoginModule m       = new RemoteUnixLoginModule();
            Subject               subject = new Subject();
            Map<String, Object>   opts    = sslValidationOptions("localhost", server);
            m.initialize(subject, fixedCredentials("alice", "secret"), new HashMap<>(), opts);

            assertThrows(LoginException.class, m::login);
            assertFalse(m.commit());
            assertTrue(subject.getPrincipals().isEmpty());
            assertTrue(server.awaitFinished());
            assertNull(server.getReceivedRequest());
        }
    }

    @Test
    public void test14_ssl_validation_ipNotInCertificate_rejectsBeforeRequest() throws Exception {
        try (SslOneShotAuthServer server = new SslOneShotAuthServer("OK: g1", "CN=localhost", "dns:localhost")) {
            RemoteUnixLoginModule m    = new RemoteUnixLoginModule();
            Map<String, Object>   opts = sslValidationOptions("127.0.0.1", server);
            m.initialize(new Subject(), fixedCredentials("alice", "secret"), new HashMap<>(), opts);

            assertThrows(LoginException.class, m::login);
            assertTrue(server.awaitFinished());
            assertNull(server.getReceivedRequest());
        }
    }

    @Test
    public void test15_ssl_validation_matchingIp_loginSucceeds() throws Exception {
        try (SslOneShotAuthServer server = new SslOneShotAuthServer("OK: g1", "CN=localhost", "ip:127.0.0.1")) {
            RemoteUnixLoginModule m    = new RemoteUnixLoginModule();
            Map<String, Object>   opts = sslValidationOptions("127.0.0.1", server);
            m.initialize(new Subject(), fixedCredentials("alice", "secret"), new HashMap<>(), opts);

            assertTrue(m.login());
            assertTrue(server.awaitFinished());
            assertEquals("LOGIN:alice secret", server.getReceivedRequest());
        }
    }

    private static Map<String, Object> sslValidationOptions(String host, SslOneShotAuthServer server) {
        Map<String, Object> opts = new HashMap<>();
        opts.put("ranger.unixauth.remote.login.enabled", "true");
        opts.put("ranger.unixauth.service.hostname", host);
        opts.put("ranger.unixauth.service.port", String.valueOf(server.getPort()));
        opts.put("ranger.unixauth.ssl.enabled", "true");
        opts.put("ranger.unixauth.server.cert.validation", "true");
        opts.put("ranger.unixauth.truststore", server.getTrustStorePath());
        opts.put("ranger.unixauth.truststore.password", SslOneShotAuthServer.TRUSTSTORE_PASSWORD);
        opts.put("ranger.unixauth.debug", "false");
        return opts;
    }

    private static CallbackHandler fixedCredentials(String user, String pass) {
        return new CallbackHandler() {
            @Override
            public void handle(Callback[] callbacks) {
                for (Callback cb : callbacks) {
                    if (cb instanceof NameCallback) {
                        ((NameCallback) cb).setName(user);
                    } else if (cb instanceof PasswordCallback) {
                        ((PasswordCallback) cb).setPassword(pass.toCharArray());
                    }
                }
            }
        };
    }

    private static class SslOneShotAuthServer implements AutoCloseable {
        static final String TRUSTSTORE_PASSWORD = "changeit";
        private static final char[] PASSWORD = TRUSTSTORE_PASSWORD.toCharArray();

        private final SSLServerSocket server;
        private final Thread          thread;
        private final CountDownLatch  ready    = new CountDownLatch(1);
        private final CountDownLatch  finished = new CountDownLatch(1);
        private final String          reply;
        private final File            keyStoreFile;
        private final File            trustStoreFile;
        private volatile String       receivedRequest;

        SslOneShotAuthServer(String reply, String dname, String subjectAltName) throws Exception {
            this.reply = reply;
            this.keyStoreFile = generateKeyStore(dname, subjectAltName);

            KeyStore ks = KeyStore.getInstance("PKCS12");
            try (FileInputStream in = new FileInputStream(keyStoreFile)) {
                ks.load(in, PASSWORD);
            }
            Certificate cert = ks.getCertificate("server");

            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(ks, PASSWORD);
            KeyManager[] kms = kmf.getKeyManagers();

            SSLContext ctx = SSLContext.getInstance("TLSv1.2");
            ctx.init(kms, null, new SecureRandom());
            SSLServerSocketFactory ssf = ctx.getServerSocketFactory();
            this.server = (SSLServerSocket) ssf.createServerSocket(0);
            this.trustStoreFile = writeTrustStore(cert);

            this.thread = new Thread(() -> {
                ready.countDown();
                try (Socket s = server.accept()) {
                    BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.UTF_8));
                    receivedRequest = in.readLine();
                    if (reply != null && receivedRequest != null) {
                        try (OutputStreamWriter out = new OutputStreamWriter(s.getOutputStream(), StandardCharsets.UTF_8)) {
                            out.write(reply + "\n");
                            out.flush();
                        }
                    }
                } catch (IOException ignored) {
                } finally {
                    finished.countDown();
                    try {
                        server.close();
                    } catch (IOException ignored) {
                    }
                }
            });
            this.thread.setDaemon(true);
            this.thread.start();
            try {
                ready.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException ignored) {
            }
        }

        @Override
        public void close() {
            try {
                server.close();
            } catch (IOException ignored) {
            }
            if (keyStoreFile != null) {
                keyStoreFile.delete();
            }
            if (trustStoreFile != null) {
                trustStoreFile.delete();
            }
        }

        int getPort() {
            return server.getLocalPort();
        }

        String getTrustStorePath() {
            return trustStoreFile.getAbsolutePath();
        }

        String getReceivedRequest() {
            return receivedRequest;
        }

        boolean awaitFinished() throws InterruptedException {
            return finished.await(10, TimeUnit.SECONDS);
        }

        private static File generateKeyStore(String dname, String subjectAltName) throws Exception {
            File keyStoreFile = File.createTempFile("unixauth-server-", ".p12");
            if (!keyStoreFile.delete()) {
                throw new IOException("Could not remove empty keystore " + keyStoreFile);
            }
            keyStoreFile.deleteOnExit();
            ProcessBuilder builder = new ProcessBuilder(
                    keytoolPath().toString(),
                    "-genkeypair",
                    "-alias", "server",
                    "-keyalg", "RSA",
                    "-keysize", "2048",
                    "-validity", "1",
                    "-storetype", "PKCS12",
                    "-keystore", keyStoreFile.getAbsolutePath(),
                    "-storepass", TRUSTSTORE_PASSWORD,
                    "-keypass", TRUSTSTORE_PASSWORD,
                    "-dname", dname,
                    "-ext", "SAN=" + subjectAltName,
                    "-noprompt");
            builder.redirectErrorStream(true);
            Process process = builder.start();
            String output = readProcessOutput(process);
            if (process.waitFor() != 0) {
                throw new IOException("keytool failed: " + output);
            }
            return keyStoreFile;
        }

        private static Path keytoolPath() {
            String executable = System.getProperty("os.name", "").toLowerCase().contains("win") ? "keytool.exe" : "keytool";
            Path javaHome = Paths.get(System.getProperty("java.home"));
            Path direct = javaHome.resolve("bin").resolve(executable);
            if (Files.isExecutable(direct)) {
                return direct;
            }
            Path parent = javaHome.getParent();
            if (parent != null) {
                Path sibling = parent.resolve("bin").resolve(executable);
                if (Files.isExecutable(sibling)) {
                    return sibling;
                }
            }
            throw new IllegalStateException("keytool not found under " + javaHome);
        }

        private static String readProcessOutput(Process process) throws IOException {
            StringBuilder output = new StringBuilder();
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    output.append(line).append('\n');
                }
            }
            return output.toString();
        }

        private static File writeTrustStore(Certificate cert) throws Exception {
            File trustStoreFile = File.createTempFile("unixauth-trust-", ".keystore");
            trustStoreFile.deleteOnExit();
            KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
            trustStore.load(null, null);
            trustStore.setCertificateEntry("server", cert);
            try (FileOutputStream out = new FileOutputStream(trustStoreFile)) {
                trustStore.store(out, PASSWORD);
            }
            return trustStoreFile;
        }
    }
}
