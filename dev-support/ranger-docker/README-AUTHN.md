<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Authentication

- [Kafka client authentication](#kafka-client-authentication): audit ingestor, audit dispatchers and tagsync to Kafka
- [JWT bearer-token authentication](#jwt-bearer-token-authentication): REST clients to Ranger Admin, Ranger PDP and the audit ingestor

## Kafka client authentication

The audit ingestor, the audit dispatchers and tagsync authenticate to Kafka through the shared module `ranger-kafka-client-auth`

### Mechanisms

| `kafka.security.protocol` | `kafka.sasl.mechanism` | Credential |
|---|---|---|
| `PLAINTEXT` (default), `SSL` | none | none |
| `SASL_PLAINTEXT`, `SASL_SSL` | `GSSAPI` (default when empty) | `service.kerberos.principal` and `service.kerberos.keytab` |
| `SASL_PLAINTEXT`, `SASL_SSL` | `OAUTHBEARER` | JWT from `kafka.sasl.oauthbearer.token.endpoint.url` |
| `SASL_PLAINTEXT`, `SASL_SSL` | other (`PLAIN`, `SCRAM-*`) | `kafka.sasl.jaas.loginModuleName` and `kafka.sasl.jaas.option.*`, or `kafka.sasl.jaas.config` |

- OAUTHBEARER with a `file://` URL uses `RangerKafkaOAuthBearerLoginCallbackHandler`, which re-reads the
  token on every login and refresh, so a token rotated in place (for example a Kubernetes projected
  service-account token) is picked up without a restart. An `http(s)://` URL uses Kafka's own
  client-credentials handler. The broker validates the token; its `sub` is the Kafka principal.
- JAAS is built from `kafka.sasl.jaas.loginModuleName`, `kafka.sasl.jaas.loginModuleControlFlag` and any
  `kafka.sasl.jaas.option.<name>` under the service prefix. For GSSAPI the service principal and keytab are passed
  as `principal` and `keyTab`; every other Krb5LoginModule option comes from configuration, and the shipped site
  XML sets `useKeyTab=true`, `storeKey=true`, `useTicketCache=false`.
- Any `kafka.sasl.*` or `kafka.ssl.*` property under the service prefix is passed to the Kafka client as is.

### Docker Setup

With `KERBEROS_ENABLED=true` the broker accepts both GSSAPI and OAUTHBEARER, and the clients use OAUTHBEARER:
`ranger-kafka` runs `scripts/kafka/kafka-oauth-token-minter.sh`, which writes unsigned dev JWTs for
`rangerauditserver` and `rangertagsync` to the `ranger-kafka-oauth-tokens` volume (`/etc/kafka-oauth`) and
rewrites them every two minutes with a ten minute lifetime; the broker accepts them with Kafka's unsecured
validator. Dev only, never use this outside docker.

To switch a client to GSSAPI set its mechanism to `GSSAPI` in `scripts/audit-ingestor/configs/ranger-audit-ingestor-site.yaml`,
`scripts/audit-dispatcher/ranger-audit-dispatcher-<type>-site.xml` or `scripts/tagsync/ranger-tagsync-install.properties`;
the service keytabs are already configured.

## JWT bearer-token authentication

Ranger Admin, Ranger PDP and the audit ingestor accept `Authorization: Bearer <jwt>`, validated by the shared module `ranger-authn`.

- The signature is verified against the keys of the configured JWKS URL; RSA (`RS*`, `PS*`) and EC (`ES*`) algorithms are accepted.
- `exp` and `sub` are required, `iss` must match the configured issuer and `aud` must contain one of the configured audiences.
  Audiences and issuer are mandatory: JWT authentication fails to initialize when either is unset.
- The token subject is the Ranger user. Ranger Admin records these logins with login type `JWT` under Audits > Login Sessions.

| Service | JWKS URL | Issuer | Audiences |
|---|---|---|---|
| Ranger Admin | `ranger.sso.providerurl` | `ranger.sso.issuer` | `ranger.sso.audiences` |
| Ranger PDP | `ranger.pdp.authn.jwt.provider.url` | `ranger.pdp.authn.jwt.issuer` | `ranger.pdp.authn.jwt.audiences` |
| Audit ingestor | `ranger.audit.jwt.auth.provider-url` | `ranger.audit.jwt.auth.issuer` | `ranger.audit.jwt.auth.audiences` |

In Ranger Admin, `ranger.sso.publicKey` is used only by the Knox SSO filter; JWT bearer authentication uses the JWKS URL.

### Docker Setup

The shipped configuration of Ranger Admin and Ranger PDP points at [jwkserve.com](https://jwkserve.com), a public development
service that signs any claims posted to it, so a test token is one request away (never use it outside development):
~~~
TOKEN=$(curl -s -X POST https://jwkserve.com/sign/RS256 -H 'Content-Type: application/json' \
  -d "{\"sub\":\"admin\",\"aud\":[\"ranger-admin\",\"ranger-pdp\"],\"exp\":$(( $(date +%s) + 3600 ))}" | sed 's/.*"token":"\([^"]*\)".*/\1/')
curl -H "Authorization: Bearer ${TOKEN}" http://localhost:6080/service/public/v2/api/service
~~~
To use your own provider, change `ranger.sso.providerurl`, `ranger.sso.issuer` and `ranger.sso.audiences` in
`scripts/admin/configs/ranger-admin-site-<db>.yaml` for Ranger Admin, and `ranger.pdp.authn.jwt.provider.url`,
`ranger.pdp.authn.jwt.issuer` and `ranger.pdp.authn.jwt.audiences` in `scripts/pdp/ranger-pdp-site.xml` for Ranger PDP.
