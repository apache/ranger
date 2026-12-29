# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
Group write on /demo_<suffix>/data_<suffix> and read+execute on / and /demo_<suffix>
for group finance.

Ranger users and Kerberos keytabs for hrt_21 (finance) and hrt_22 (audit) are
created by the plugin session hook. This module only aligns Hadoop OS groups,
policies, and HDFS paths, then runs each case through ``HdfsPluginTest``.

Set ``AUDIT_INDEX_STORE`` to ``opensearch`` or ``solr`` when starting Docker so
the access-audit asserts can read indexed events.
"""

import pytest

from ranger_test_utils.hdfs_utils import HdfsPluginTest, HdfsPluginTestContext
from ranger_test_utils.plugin_enforcement_utils import (
    configure_test_logging,
    create_ranger_admin_session,
    logger,
)

pytestmark = pytest.mark.hdfs_policy

TEST_CASE = None


def setup_module():
    configure_test_logging(module_name=__name__)
    logger.info("=== setup_module: start ===")

    global TEST_CASE
    TEST_CASE = HdfsPluginTestContext()
    TEST_CASE.set_up_module(create_ranger_admin_session())
    logger.info(
        "Plugin users %s (finance) and %s (audit) ensured by functional-tests/conftest.py",
        HdfsPluginTestContext.USER_USER1,
        HdfsPluginTestContext.USER_USER2,
    )
    TEST_CASE.prepare_os_users()
    TEST_CASE.prepare_demo_paths()
    TEST_CASE.disable_existing_policies()
    TEST_CASE.create_hdfs_policy(
        "gp3-data-write-" + TEST_CASE.run_suffix,
        [TEST_CASE.demo_data],
        [
            {
                "groupList": [HdfsPluginTestContext.GROUP_FINANCE],
                "userList": [],
                "permList": ["write"],
            }
        ],
        description=TEST_CASE.demo_data + " Write for Group:Finance",
    )
    TEST_CASE.create_hdfs_policy(
        "gp3-root-demo-rx-" + TEST_CASE.run_suffix,
        ["/", TEST_CASE.demo_base],
        [
            {
                "groupList": [HdfsPluginTestContext.GROUP_FINANCE],
                "userList": [],
                "permList": ["read", "execute"],
            }
        ],
        description="/, " + TEST_CASE.demo_base + " RX for Group:Finance",
    )
    TEST_CASE.create_demo_data_dir()
    logger.info("=== setup_module: done ===")


def teardown_module():
    if TEST_CASE is None or TEST_CASE.admin_session is None:
        return

    logger.info("=== teardown_module: start ===")
    paths_to_cleanup = []
    if TEST_CASE.demo_data is not None:
        paths_to_cleanup.extend(
            [
                TEST_CASE.demo_data + "/findir_test_03_01",
                TEST_CASE.demo_data + "/filefinance_test_03_02.txt",
                TEST_CASE.demo_data + "/auditdir_test_03_03",
                TEST_CASE.demo_data + "/fileaudit_test_03_04.txt",
            ]
        )
    if TEST_CASE.demo_base is not None:
        paths_to_cleanup.append(TEST_CASE.demo_base)
    TEST_CASE.cleanup_paths(paths_to_cleanup)
    TEST_CASE.delete_created_policies()
    TEST_CASE.enable_existing_policies()
    logger.info("=== teardown_module: done ===")


def test_03_01_create_hdfs_directory_case3a():
    hdfsdir = TEST_CASE.demo_data + "/findir_test_03_01"
    HdfsPluginTest(
        "HDFS.test_03_01_CreateHDFSDirectory_case3A",
        TEST_CASE,
        "dfs -mkdir -p " + hdfsdir,
        HdfsPluginTestContext.USER_USER1,
        verifyCriteria=HdfsPluginTest.STDERR_NOT_CONTAINS,
        verifyStr=HdfsPluginTestContext.PERMISSION_DENIED_STR,
        newAuditLogMustExist=True,
        auditLogFilter={
            "accessType": TEST_CASE.access_type["MKDIRS"],
            "accessResult": TEST_CASE.result_allowed,
            "accessEnforcer": "ranger-acl",
            "resourceName": hdfsdir,
        },
    ).execute()


def test_03_02_create_hdfs_file_case3b():
    localfile = TEST_CASE.local_finance_file
    hdfsfile = TEST_CASE.demo_data + "/filefinance_test_03_02.txt"
    HdfsPluginTest(
        "HDFS.test_03_02_CreateHDFSFile_case3B",
        TEST_CASE,
        "dfs -copyFromLocal " + localfile + " " + hdfsfile,
        HdfsPluginTestContext.USER_USER1,
        verifyCriteria=HdfsPluginTest.STDERR_NOT_CONTAINS,
        verifyStr=HdfsPluginTestContext.PERMISSION_DENIED_STR,
        newAuditLogMustExist=True,
        auditLogFilter={
            "accessType": TEST_CASE.access_type["WRITE"],
            "accessResult": TEST_CASE.result_allowed,
            "accessEnforcer": "ranger-acl",
            "resourceName": hdfsfile,
        },
    ).execute()


def test_03_03_create_hdfs_directory_case3c():
    hdfsdir = TEST_CASE.demo_data + "/auditdir_test_03_03"
    HdfsPluginTest(
        "HDFS.test_03_03_CreateHDFSDirectory_case3C",
        TEST_CASE,
        "dfs -mkdir -p " + hdfsdir,
        HdfsPluginTestContext.USER_USER2,
        verifyCriteria=HdfsPluginTest.STDERR_CONTAINS,
        verifyStr=HdfsPluginTestContext.PERMISSION_DENIED_STR,
        newAuditLogMustExist=True,
        auditLogFilter={
            "accessType": TEST_CASE.access_type["MKDIRS"],
            "accessResult": TEST_CASE.result_denied,
            "accessEnforcer": "hadoop-acl",
            "resourceName": hdfsdir,
        },
    ).execute()


def test_03_04_create_hdfs_file_case3d():
    localfile = TEST_CASE.local_audit_file
    hdfsfile = TEST_CASE.demo_data + "/fileaudit_test_03_04.txt"
    HdfsPluginTest(
        "HDFS.test_03_04_CreateHDFSFile_case3D",
        TEST_CASE,
        "dfs -copyFromLocal " + localfile + " " + hdfsfile,
        HdfsPluginTestContext.USER_USER2,
        verifyCriteria=HdfsPluginTest.STDERR_CONTAINS,
        verifyStr=HdfsPluginTestContext.PERMISSION_DENIED_STR,
        newAuditLogMustExist=True,
        auditLogFilter={
            "accessType": TEST_CASE.access_type["WRITE"],
            "accessResult": TEST_CASE.result_denied,
            "accessEnforcer": "hadoop-acl",
            "resourceName": hdfsfile,
        },
    ).execute()
