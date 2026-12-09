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

if [ "${KERBEROS_ENABLED}" == "true" ]
then
  # This probe runs as root on the default cache (/tmp/krb5cc_0). kdestroy would
  # delete a ticket an interactive shell just obtained with kinit.
  export KRB5CCNAME=/tmp/krb5cc_ranger_hadoop_healthcheck
  kinit -kt /etc/keytabs/nn.keytab nn/`hostname -f`@EXAMPLE.COM
fi

${HADOOP_HOME}/bin/hdfs dfs -stat /hbase
ret=$?

if [ "${KERBEROS_ENABLED}" == "true" ]
then
  kdestroy
fi

exit ${ret}
