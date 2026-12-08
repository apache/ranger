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

CREATE_HDFS_DIR=false

# sshd must be running on every start, not only on first-time setup:
# start-dfs.sh and start-yarn.sh use pdsh over ssh to launch daemons.
# ssh-keygen -A only creates missing host keys, so it is safe to run each time.
ssh-keygen -A

if ! pgrep -x sshd > /dev/null 2>&1
then
  /usr/sbin/sshd -D &
fi

# pdsh is unavailable with microdnf in rhel based image.
echo "ssh" > /etc/pdsh/rcmd_default

# wait for sshd to listen on port 22
SSHD_READY=false
for i in $(seq 1 30)
do
  if (exec 3<>/dev/tcp/127.0.0.1/22) 2>/dev/null
  then
    SSHD_READY=true
    break
  fi
  sleep 1
done

if [ "${SSHD_READY}" != "true" ]
then
  echo "sshd is not listening on port 22, cannot start Hadoop daemons."
  exit 1
fi

if [ ! -e ${HADOOP_HOME}/.setupDone ]
then
  su -c "ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa" hdfs
  su -c "cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys" hdfs
  su -c "chmod 0600 ~/.ssh/authorized_keys" hdfs

  su -c "ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa" yarn
  su -c "cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys" yarn
  su -c "chmod 0600 ~/.ssh/authorized_keys" yarn

  if "${RANGER_SCRIPTS}"/ranger-hadoop-setup.sh;
  then
    su -c "${HADOOP_HOME}/bin/hdfs namenode -format" hdfs

    CREATE_HDFS_DIR=true

    touch "${HADOOP_HOME}"/.setupDone
  else
    echo "Ranger Hadoop Setup Script didn't complete proper execution."
  fi
fi

su -c "${HADOOP_HOME}/sbin/start-dfs.sh" hdfs
su -c "${HADOOP_HOME}/sbin/start-yarn.sh" yarn

if [ "${CREATE_HDFS_DIR}" == "true" ]
then
  su -c "${RANGER_SCRIPTS}/ranger-hadoop-mkdir.sh" hdfs
fi

NAMENODE_PID=`ps -ef  | grep -v grep | grep -i "org.apache.hadoop.hdfs.server.namenode.NameNode" | awk '{print $2}'`

# prevent the container from exiting
if [ -z "$NAMENODE_PID" ]
then
  echo "The NameNode process probably exited, no process id found!"
  exit 1
else
  tail --pid=$NAMENODE_PID -f /dev/null
fi
