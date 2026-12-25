<!---
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

## Overview

Use Dockerfiles in this directory to create docker images and run them to build Apache Ranger, deploy Apache Ranger and dependent services in containers.

### Environment Setup

- Ensure that you have recent version of Docker installed from [docker.io](http://www.docker.io) (as of this writing: Engine v24.0.5, Compose v2.20.2).
   Make sure to configure docker with at least 4gb of memory for the full stack (Ranger core services default to 256 MB JVM heap each; see `.env`).

- Update environment variables in ```.env``` file, if necessary. JVM heap per service is controlled by `RANGER_*_MAX_HEAP` variables; docker compose passes them into each container and upstream start scripts read them when building `JAVA_OPTS`. Non-docker installs keep upstream defaults (typically `1g`) when these variables are unset.

- Set ```dev-support/ranger-docker``` as your working directory.

- Execute following command to download necessary archives to setup Ranger/HDFS/Hive/HBase/Kafka/Knox/Ozone/OpenSearch services:
   ~~~
   chmod +x download-archives.sh
   # use a subset of the below to download specific services
   ./download-archives.sh hadoop hive hbase kafka knox ozone opensearch elasticsearch
   ~~~

- Execute following commands to set environment variables to build Apache Ranger docker containers:
   ~~~
   export RANGER_DB_TYPE=postgres
  
  # valid values for RANGER_DB_TYPE: mysql/postgres/oracle
   ~~~

- Ranger Admin container is configured at runtime from files in `scripts/admin/configs`, mounted at `/opt/ranger/admin/configs`:
  - `ranger-admin-site.xml`, when mounted at `/opt/ranger/admin/configs`, is used as it is.
  - if `ranger-admin-site.xml` is not present, then `ranger-admin-site-${RANGER_DB_TYPE}.yaml` is the complete Ranger Admin configuration, as a flat map of property name to value. On start, `scripts/admin/dba.py` renders `conf/ranger-admin-site.xml` from it, without using the configuration shipped in the admin distribution; update this file to change Ranger Admin configuration.
  - any other file in this directory (for example, `logback.xml`) is copied to `conf/` as-is.
  - passwords of the database user and built-in users (admin, rangerusersync, rangertagsync, keyadmin) are read from `RANGER_*_PASSWORD` variables in `.env`.
  - container logs (`docker logs ranger`) consist of logs from `dba.py` (with progress of database/java patches), `create-ranger-services.py`, `catalina.out` and Ranger Admin log (`ranger-admin-<hostname>-<user>.log`), which continues to be written to `/var/log/ranger` as well. A log line marks the moment Ranger Admin is ready. Logs are colored when the container has a TTY (as with docker compose); set `NO_COLOR` to disable colors.
  - trusted header authentication (`X-Forwarded-User`) is enabled, so that the readiness endpoint `/service/actuator/health/readiness` can be queried as `healthcheck` user; any client reaching Ranger Admin can use this header, so enable it only behind a trusted proxy outside of this development setup.

### Apache Ranger Build

#### In containers using docker compose

Execute following command to build Apache Ranger:
~~~

chmod +x scripts/**/*.sh

# optional step: a fresh build ensures that the correct jdk version is used
docker compose -f docker-compose.ranger-build.yml build

docker compose -f docker-compose.ranger-build.yml up
~~~
Time taken to complete the build might vary (upto an hour), depending on status of ```${HOME}/.m2``` directory cache.  


#### OR
#### Regular build

~~~
cd ./../../
mvn clean package -DskipTests
cp target/ranger-* dev-support/ranger-docker/dist/
cp target/version dev-support/ranger-docker/dist/
cd dev-support/ranger-docker
~~~

### Run Ranger Services in Containers

#### Bring up ranger-core services: ranger, usersync, tagsync, pdp, kms and audit in containers
~~~
# To enable file based sync source for usersync do:
export ENABLE_FILE_SYNC_SOURCE=true

# valid values for RANGER_DB_TYPE: mysql/postgres/oracle
export RANGER_DB_TYPE=postgres

# valid values for AUDIT_INDEX_STORE: opensearch (default) | solr
# overrides ranger.audit.source.type of Ranger Admin (via ranger.sh); set matching profile for compose:
export AUDIT_INDEX_STORE=opensearch
export AUDIT_DESTINATIONS=audit-store-${AUDIT_INDEX_STORE}
docker compose --profile ${AUDIT_DESTINATIONS} -f docker-compose.ranger.yml -f docker-compose.ranger-audit-service.yml -f docker-compose.ranger-usersync.yml -f docker-compose.ranger-tagsync.yml -f docker-compose.ranger-pdp.yml -f docker-compose.ranger-kms.yml up -d

# Ranger Admin can be accessed at http://localhost:6080 (admin/rangerR0cks!)
~~~

#### Kafka client authentication for the audit pipeline and tagsync
See [README-KAFKA-CLIENT-AUTH.md](README-KAFKA-CLIENT-AUTH.md) for the supported mechanisms (GSSAPI by default, OAUTHBEARER used here) and how this setup exercises them.

#### Bring up local LDAP for UserSync testing (optional)

Prerequisites:
- Ensure that the `ranger` and `ranger-usersync` containers are running, started as in "Bring up ranger-core services" above. They share the `rangernw` network with `local-ldap`.
- Ensure that UserSync initial setup has completed: `docker exec ranger-usersync test -f /opt/ranger/.setupDone` succeeds.
- Optional: install `jq` on the host to parse the Ranger Admin REST output.

Start the LDAP service and apply the UserSync configuration:

~~~
docker compose -f docker-compose.local-ldap.yml up -d

chmod +x scripts/ldap/ldap-connect.sh
./scripts/ldap/ldap-connect.sh apply
~~~

`apply` seeds `ldapuser1` through `ldapuser5` and group `ldapgroup1` (member `ldapuser1`), then points UserSync at `ldap://local-ldap:389` with delta sync. phpLDAPadmin is available at `http://localhost:8080`.

After a UserSync sync cycle, verify that `ldapuser1` was synced from LDAP. The expected value is `LDAP/AD`:

~~~
curl -s -u 'admin:rangerR0cks!' \
  'http://localhost:6080/service/xusers/users?name=ldapuser1' \
  | jq '.vXUsers[] | {name, syncSource}'
~~~

To revert UserSync to the configuration saved before `apply`:

~~~
./scripts/ldap/ldap-connect.sh revert
~~~

#### Bring up hive container
~~~
docker compose --profile ${AUDIT_DESTINATIONS} -f docker-compose.ranger.yml -f docker-compose.ranger-audit-service.yml -f docker-compose.ranger-hadoop.yml -f docker-compose.ranger-hive.yml up -d
~~~
#### Bring up hbase container
~~~
docker compose --profile ${AUDIT_DESTINATIONS} -f docker-compose.ranger.yml -f docker-compose.ranger-audit-service.yml -f docker-compose.ranger-hadoop.yml -f docker-compose.ranger-hbase.yml up -d
~~~
#### Bring up ozone containers
~~~
./scripts/ozone/ozone-plugin-docker-setup.sh
docker compose --profile ${AUDIT_DESTINATIONS} -f docker-compose.ranger.yml -f docker-compose.ranger-audit-service.yml -f docker-compose.ranger-ozone.yml up -d
~~~

#### Bring up trino container (requires docker build with jdk 11):
~~~
docker compose --profile ${AUDIT_DESTINATIONS} -f docker-compose.ranger.yml -f docker-compose.ranger-audit-service.yml -f docker-compose.ranger-trino.yml up -d
~~~

#### Bring up elasticsearch container (authorization plugin testing):
~~~
# Prerequisites: build Ranger artifacts and download the Elasticsearch archive
mvn clean package -pl distro -am -DskipTests
cp target/ranger-* dev-support/ranger-docker/dist/
cd dev-support/ranger-docker
./download-archives.sh elasticsearch

export RANGER_DB_TYPE=postgres

# Host port 9201 maps to container 9200 (avoids conflict with OpenSearch on 9200).
# On Linux, ensure vm.max_map_count >= 262144 (e.g. sudo sysctl -w vm.max_map_count=262144).
docker compose -f docker-compose.ranger.yml -f docker-compose.ranger-solr.yml \
  -f docker-compose.ranger-elasticsearch.yml up -d --build
~~~

Elasticsearch starts with X-Pack Security enabled (native realm). Default credentials:

- `elastic` / value of `ELASTICSEARCH_BOOTSTRAP_PASSWORD` in `.env` (default: `rangerR0cks!`)
- `testuser_2` / same password (created automatically for authorization testing)

Smoke tests after the container is healthy:

~~~
# Authenticated request (expect 200 or policy-based 403, not 401)
curl -u elastic:rangerR0cks! http://localhost:9201/test-index/_search

# Unauthenticated request (expect 401)
curl http://localhost:9201/test-index/_search
~~~

Ranger Admin registers the `dev_elasticsearch` service automatically on first startup.
The plugin polls policies from Ranger Admin; allow up to 30 seconds after startup for
policy refresh before running authorization tests.

#### OpenSearch audit flow (replace Solr for access audits)

OpenSearch can replace Solr for **audit storage and UI queries**. Ranger Admin reads audits via
`audit_store=opensearch` using a native low-level REST client (compatible with any OpenSearch version).

**Write path:** access audits flow through audit-server ingestor, Kafka, and the Java
`ranger-audit-dispatcher-opensearch` service into the OpenSearch `ranger_audits` index.
Ranger Admin policy/admin transaction audits remain DB-backed; this is the same boundary
used by the Solr audit path.

##### Setup

With the default `RANGER_DB_TYPE=postgres`, OpenSearch auditing is preconfigured and runs
out of the box — the commands below need no `install.properties` changes.

~~~
# Prerequisites: build Ranger artifacts (admin, audit ingestor/dispatcher, ...) and download archives
mvn clean package -DskipTests -pl distro -am
cp target/ranger-* dev-support/ranger-docker/dist/
cd dev-support/ranger-docker
./download-archives.sh kafka opensearch hadoop

export RANGER_DB_TYPE=postgres

# 1. Start OpenSearch first (Ranger Admin's bootstrapper needs it on startup)
docker compose -f docker-compose.ranger.yml -f docker-compose.ranger-opensearch.yml \
  -f docker-compose.ranger-kafka.yml -f docker-compose.ranger-hadoop.yml \
  -f docker-compose.ranger-audit-ingestor.yml \
  -f docker-compose.ranger-audit-dispatcher-opensearch.yml up -d ranger-opensearch

# 2. Start core stack (Ranger Admin, Kafka, Hadoop)
#    Kafka auto-creates the ranger_audits topic on startup.
#    Ranger Admin auto-creates the OpenSearch index via OpenSearchIndexBootStrapper.
docker compose -f docker-compose.ranger.yml -f docker-compose.ranger-opensearch.yml \
  -f docker-compose.ranger-kafka.yml -f docker-compose.ranger-hadoop.yml \
  -f docker-compose.ranger-audit-ingestor.yml \
  -f docker-compose.ranger-audit-dispatcher-opensearch.yml up -d ranger ranger-kafka ranger-hadoop

# 3. Start audit ingestor and OpenSearch dispatcher
docker compose -f docker-compose.ranger.yml -f docker-compose.ranger-opensearch.yml \
  -f docker-compose.ranger-kafka.yml -f docker-compose.ranger-hadoop.yml \
  -f docker-compose.ranger-audit-ingestor.yml \
  -f docker-compose.ranger-audit-dispatcher-opensearch.yml up -d ranger-audit-ingestor ranger-audit-dispatcher-opensearch
~~~

To use OpenSearch with **mysql or oracle** instead, enable the OpenSearch block in the matching
`scripts/admin/ranger-admin-install-${RANGER_DB_TYPE}.properties` (uncomment the `audit_store=opensearch`
and `audit_opensearch_*` lines and comment out the Solr block) before running the setup commands.

For **existing Solr-based installs**, switch stores by setting `audit_store=opensearch` (and the
`audit_opensearch_*` properties) in install.properties and restarting Ranger Admin.
Similarly, check the `depends` section of the `docker-compose.ranger-service.yaml` file and add docker-compose files for these services when trying to bring up the `service` container.

#### Bring up all containers
~~~
./scripts/ozone/ozone-plugin-docker-setup.sh
docker compose --profile ${AUDIT_DESTINATIONS} -f docker-compose.ranger.yml -f docker-compose.ranger-audit-service.yml -f docker-compose.ranger-usersync.yml -f docker-compose.ranger-tagsync.yml -f docker-compose.ranger-pdp.yml -f docker-compose.ranger-kms.yml -f docker-compose.ranger-hadoop.yml -f docker-compose.ranger-hbase.yml -f docker-compose.ranger-hive.yml -f docker-compose.ranger-knox.yml -f docker-compose.ranger-ozone.yml up -d
~~~
          
#### To rebuild specific images and start containers with the new image:
~~~
docker compose --profile ${AUDIT_DESTINATIONS} -f docker-compose.ranger.yml -f docker-compose.ranger-audit-service.yml -f docker-compose.ranger-usersync.yml -f docker-compose.ranger-tagsync.yml -f docker-compose.ranger-kms.yml -f docker-compose.ranger-hadoop.yml -f docker-compose.ranger-hbase.yml -f docker-compose.ranger-hive.yml -f docker-compose.ranger-trino.yml -f docker-compose.ranger-knox.yml up -d --no-deps --force-recreate --build <service-1> <service-2>
~~~

##### Also send audits to HDFS
Audits fan out to `AUDIT_INDEX_STORE` **and** HDFS when the `audit-store-hdfs` profile is enabled:
~~~
export AUDIT_DESTINATIONS=audit-store-${AUDIT_INDEX_STORE}
docker compose --profile ${AUDIT_DESTINATIONS} --profile audit-store-hdfs \
  -f docker-compose.ranger.yml \
  -f docker-compose.ranger-audit-service.yml \
  -f docker-compose.ranger-audit-destination-hdfs.yml up -d
~~~
