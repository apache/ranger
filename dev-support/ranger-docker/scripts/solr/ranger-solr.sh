#!/bin/bash

# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

SOLR_INSTALL_DIR=/opt/solr

export RANGER_SCRIPTS=/home/ranger/scripts

if [ "${KERBEROS_ENABLED}" == "true" ]
then
  ${RANGER_SCRIPTS}/wait_for_keytab.sh HTTP.keytab
  ${RANGER_SCRIPTS}/wait_for_keytab.sh solr.keytab
  ${RANGER_SCRIPTS}/wait_for_testusers_keytab.sh

  # Use KDC-generated keytabs from the volume mount (/etc/keytabs); do not copy into
  # /var/solr/data or they go stale after KDC restart (Checksum failed on login).
  JAAS_CONFIG="-Djava.security.auth.login.config=/var/solr/data/jaas.conf"
  JAAS_APPNAME="-Dsolr.kerberos.jaas.appname=Client"
  KRB5_CONF="-Djava.security.krb5.conf=/etc/krb5.conf"
  KERBEROS_KEYTAB="-Dsolr.kerberos.keytab=/etc/keytabs/HTTP.keytab"
  KERBEROS_PRINCIPAL="-Dsolr.kerberos.principal=HTTP/ranger-solr.rangernw@EXAMPLE.COM"
  COOKIE_DOMAIN="-Dsolr.kerberos.cookie.domain=ranger-solr.rangernw"
  # Name rules live in solr-security.json. Do not pass them on the Java command
  # line: the inner su shell expands $1/$2/$0, and newlines split the exec.

  export SOLR_AUTHENTICATION_OPTS="${JAAS_CONFIG} ${JAAS_APPNAME} ${KRB5_CONF} ${KERBEROS_KEYTAB} ${KERBEROS_PRINCIPAL} ${COOKIE_DOMAIN}"
  export SOLR_AUTH_TYPE=kerberos
  export HADOOP_CONF_DIR=/opt/solr/server/resources
  export SOLR_AUTHENTICATION_OPTS="${SOLR_AUTHENTICATION_OPTS} -Dhadoop.security.authentication=kerberos"
  export SOLR_OPTS="${SOLR_OPTS} ${SOLR_AUTHENTICATION_OPTS}"
fi

# Ranger policy cache, keytabs (Solr 9 SecurityManager; allowPaths used when SM is enabled)
export SOLR_OPTS="${SOLR_OPTS} -Dsolr.allowPaths=/etc/ranger,/etc/keytabs,/var/solr/data"
export SOLR_SECURITY_MANAGER_ENABLED="${SOLR_SECURITY_MANAGER_ENABLED:-false}"
# Solr 9.4+: KerberosPlugin lives in the hadoop-auth module
export SOLR_MODULES="${SOLR_MODULES:+$SOLR_MODULES,}hadoop-auth"

if [ ! -e ${SOLR_INSTALL_DIR}/.setupDone ]
then
  POLICY_CACHE_DIR=/etc/ranger/dev_solr/policycache
  mkdir -p "${POLICY_CACHE_DIR}"
  chmod a+rx /etc/ranger /etc/ranger/dev_solr "${POLICY_CACHE_DIR}" 2>/dev/null || true

  cd /opt/ranger/ranger-solr-plugin
  ./enable-solr-plugin.sh

  touch "${SOLR_INSTALL_DIR}"/.setupDone
fi

# conf/ is bind-mounted, so solr-precreate sees the core directory and skips creation.
# Write core.properties here. Do not bind-mount that path: if the source file is
# missing, Docker creates a directory and Solr then loads zero cores.
RANGER_AUDITS_CORE_DIR=/var/solr/data/ranger_audits
CORE_PROPS="${RANGER_AUDITS_CORE_DIR}/core.properties"
if [ -d "${RANGER_AUDITS_CORE_DIR}/conf" ]; then
  if [ -d "${CORE_PROPS}" ]; then
    rm -rf "${CORE_PROPS}"
  fi
  if [ ! -f "${CORE_PROPS}" ]; then
    printf '%s\n' 'name=ranger_audits' 'config=solrconfig.xml' 'schema=managed-schema' 'dataDir=data' > "${CORE_PROPS}"
    mkdir -p "${RANGER_AUDITS_CORE_DIR}/data"
  fi
  chown -R solr:solr "${RANGER_AUDITS_CORE_DIR}" 2>/dev/null || true
fi

# The official solr image keeps its entrypoint scripts in different places:
#   Solr 9+: /opt/solr/docker/scripts
#   Solr 8.x: /opt/docker-solr/scripts
if [ -x /opt/solr/docker/scripts/docker-entrypoint.sh ]; then
  SOLR_DOCKER_SCRIPTS=/opt/solr/docker/scripts
else
  SOLR_DOCKER_SCRIPTS=/opt/docker-solr/scripts
fi

export PATH="/opt/solr/bin:${SOLR_DOCKER_SCRIPTS}:/opt/solr/prometheus-exporter/bin:${PATH}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-/opt/solr/server/resources}"
su -p -c "export PATH=${PATH} HADOOP_CONF_DIR=${HADOOP_CONF_DIR} SOLR_SECURITY_MANAGER_ENABLED=${SOLR_SECURITY_MANAGER_ENABLED:-false} SOLR_OPTS=\"${SOLR_OPTS}\" SOLR_AUTHENTICATION_OPTS=\"${SOLR_AUTHENTICATION_OPTS}\" && ${SOLR_DOCKER_SCRIPTS}/docker-entrypoint.sh $*" solr
