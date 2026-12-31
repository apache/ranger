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

"""HDFS Docker helpers and declarative plugin scenarios (dfs, policies, ``HdfsPluginTest``)."""

import subprocess
import tempfile
import time

import pytest

from ranger_test_utils.plugin_enforcement_utils import (
    logger as plugin_enforcement_logger,
    normalize_audit_log_filter,
    set_all_policies_enabled,
)
from ranger_test_utils.utils import (
    POLICY_URL,
    assert_http_ok,
    delete_policies_by_id,
    get_test_logger,
    log_testcase_begin,
    perm_map_list_to_policy_items,
)
from ranger_test_utils.utils import unique_suffix
from ranger_test_utils.access_audit_utils import begin_access_audit_capture

logger = get_test_logger(__name__)

HDFS_SERVICE_NAME = "dev_hdfs"
HADOOP_CONTAINER = "ranger-hadoop"
KDC_CONTAINER = "ranger-kdc"
ADMIN_CONTAINER = "ranger"

KERBEROS_REALM = "EXAMPLE.COM"
HDFS_SERVICE_USER = "hdfs"
HDFS_SERVICE_PRINCIPAL = "hdfs/ranger-hadoop.rangernw@" + KERBEROS_REALM
HDFS_SERVICE_KEYTAB = "/etc/keytabs/hdfs.keytab"

USER_FINANCE = "hrt_21"
USER_AUDIT = "hrt_22"
GROUP_FINANCE = "finance"
GROUP_AUDIT = "audit"

HDFS_AUTHZ_DENIED_SUBSTR = "Permission denied"

POLICY_PROPAGATION_SLEEP_SEC = 15

_docker_client = None


def get_docker_client():
    global _docker_client
    if _docker_client is None:
        import docker

        _docker_client = docker.from_env()
    return _docker_client


def _container_running(name):
    client = get_docker_client()
    try:
        container = client.containers.get(name)
    except Exception:
        return False
    container.reload()
    return container.status == "running"


def _namenode_rpc_port_open(timeout=2.0):
    """NameNode RPC inside ranger-hadoop (fs.defaultFS hdfs://ranger-hadoop.rangernw:9000).

    Compose does not publish 9000 to the host. Plugin tests run ``hdfs`` in the
    container, and the NameNode listens on the container hostname, not 127.0.0.1.
    """
    try:
        hadoop = get_docker_client().containers.get(HADOOP_CONTAINER)
    except Exception:
        return False
    seconds = max(1, int(timeout))
    probe = (
        "timeout "
        + str(seconds)
        + " bash -c 'echo >/dev/tcp/ranger-hadoop.rangernw/9000'"
    )
    exit_code, _ = hadoop.exec_run(["bash", "-c", probe], user="root")
    return exit_code == 0


def preflight_hdfs_plugin_stack():
    """Skip tests when Ranger Admin, KDC, or ranger-hadoop are unavailable."""
    required = [ADMIN_CONTAINER, KDC_CONTAINER, HADOOP_CONTAINER]
    missing = [name for name in required if not _container_running(name)]
    if missing:
        pytest.skip(
            "HDFS plugin functional-tests need running containers: "
            + ", ".join(missing)
            + ". Run ./run-tests.sh postgres hdfs with SELECTED_CONTAINERS=hadoop."
        )

    if not _namenode_rpc_port_open():
        pytest.skip(
            "HDFS NameNode RPC is not accepting connections on "
            "ranger-hadoop.rangernw:9000 inside ranger-hadoop "
            "(is ranger-hadoop healthy? export SELECTED_CONTAINERS=hadoop)."
        )


def _user_principal(username):
    return username + "@" + KERBEROS_REALM


def _user_keytab_in_hadoop_container(username):
    return "/etc/keytabs/" + username + ".keytab"


def ensure_unix_user_with_primary_group(container, username, primary_group):
    """Create Linux user/group on ranger-hadoop for UGI group resolution."""
    container.exec_run("groupadd -f " + primary_group, user="root")
    exit_code, _ = container.exec_run("id -u " + username, user="root")
    if exit_code == 0:
        container.exec_run(
            "usermod -g " + primary_group + " " + username,
            user="root",
        )
        container.exec_run("usermod -aG hadoop " + username, user="root")
        return

    container.exec_run(
        "useradd -m -s /bin/bash -g "
        + primary_group
        + " -G hadoop "
        + username,
        user="root",
    )


def ensure_kerberos_user_on_hadoop(username):
    """Create user@REALM principal and install keytab on ranger-hadoop."""
    kdc = get_docker_client().containers.get(KDC_CONTAINER)
    hadoop = get_docker_client().containers.get(HADOOP_CONTAINER)
    principal = _user_principal(username)
    keytab_name = username + ".keytab"
    kdc_tmp = "/tmp/" + keytab_name
    dest_path = _user_keytab_in_hadoop_container(username)

    exit_code, output = kdc.exec_run(
        'kadmin.local -q "getprinc ' + principal + '"',
        user="root",
    )
    combined = (output or b"").decode()
    if exit_code != 0 or "does not exist" in combined:
        ec, out = kdc.exec_run(
            'kadmin.local -q "addprinc -randkey ' + principal + '"',
            user="root",
        )
        if ec != 0:
            raise RuntimeError(
                "addprinc failed for " + principal + ": " + (out or b"").decode()
            )

    kdc.exec_run("rm -f " + kdc_tmp, user="root")
    ec, out = kdc.exec_run(
        'kadmin.local -q "xst -k ' + kdc_tmp + " " + principal + '"',
        user="root",
    )
    if ec != 0:
        raise RuntimeError(
            "keytab export failed for " + principal + ": " + (out or b"").decode()
        )

    local = tempfile.NamedTemporaryFile(delete=False, suffix=".keytab")
    local.close()
    try:
        subprocess.check_call(
            ["docker", "cp", KDC_CONTAINER + ":" + kdc_tmp, local.name]
        )
        subprocess.check_call(
            ["docker", "cp", local.name, HADOOP_CONTAINER + ":" + dest_path]
        )
    finally:
        import os

        os.remove(local.name)

    hadoop.exec_run("chmod 444 " + dest_path, user="root")
    hadoop.exec_run("chown " + username + ":" + username + " " + dest_path, user="root")
    logger.info("Kerberos keytab installed for %s at %s", principal, dest_path)


def _log_hdfs_output(exit_code, stdout, stderr, cmd):
    logger.info("HDFS command exit_code=%s cmd=%s", exit_code, cmd)
    for label, text in (("stdout", stdout), ("stderr", stderr)):
        body = text if text else "(empty)"
        logger.info("HDFS %s:", label)
        for line in body.splitlines():
            logger.info("  %s", line)


def run_hdfs_dfs(
    username,
    dfs_subcommand,
    service_user=False,
    fail_on_error=True,
):
    """
    Run `hdfs dfs <dfs_subcommand>` inside ranger-hadoop.

    Returns (exit_code, combined_stdout_stderr).
    """
    hadoop = get_docker_client().containers.get(HADOOP_CONTAINER)
    if service_user:
        principal = HDFS_SERVICE_PRINCIPAL
        keytab = HDFS_SERVICE_KEYTAB
        exec_user = HDFS_SERVICE_USER
        ranger_user_label = HDFS_SERVICE_USER
    else:
        principal = _user_principal(username)
        keytab = _user_keytab_in_hadoop_container(username)
        exec_user = username
        ranger_user_label = username

    cmd = "hdfs dfs " + dfs_subcommand
    shell = (
        "kdestroy -A 2>/dev/null || true; "
        "kinit -kt "
        + keytab
        + " "
        + principal
        + "; "
        + 'kinit_rc=$?; if [ "$kinit_rc" -ne 0 ]; then exit "$kinit_rc"; fi; '
        + 'HADOOP_OPTS="-Dhadoop.security.authentication=kerberos" '
        + cmd
    )
    logger.info(
        "HDFS context: container=%s exec_user=%s ranger_user=%s",
        HADOOP_CONTAINER,
        exec_user,
        ranger_user_label,
    )
    exit_code, output = hadoop.exec_run(["bash", "-c", shell], user=exec_user, demux=True)
    stdout = (output[0] or b"").decode()
    stderr = (output[1] or b"").decode()
    combined = stdout + stderr
    _log_hdfs_output(exit_code, stdout, stderr, cmd)

    if fail_on_error and exit_code != 0:
        raise AssertionError(
            "HDFS command failed (exit "
            + str(exit_code)
            + "): "
            + cmd
            + "\n"
            + combined
        )
    return exit_code, combined


def cleanup_hdfs_paths(paths):
    """Remove HDFS paths if present (as hdfs service user)."""
    for path in paths:
        run_hdfs_dfs(
            HDFS_SERVICE_USER,
            "-rm -r -f " + path,
            service_user=True,
            fail_on_error=False,
        )


def build_hdfs_policy_payload(
    policy_name,
    path_values,
    perm_map_list,
    description="",
    is_recursive=False,
    is_audit_enabled=True,
    service_name=HDFS_SERVICE_NAME,
):
    """JSON body for POST/PUT on /public/v2/api/policy/ (HDFS path resource)."""
    return {
        "service": service_name,
        "name": policy_name,
        "description": description,
        "isEnabled": True,
        "isAuditEnabled": is_audit_enabled,
        "resources": {
            "path": {
                "values": path_values,
                "isExcludes": False,
                "isRecursive": is_recursive,
            }
        },
        "policyItems": perm_map_list_to_policy_items(perm_map_list),
    }


def create_hdfs_policy(session, payload):
    response = session.post(POLICY_URL, json=payload)
    assert_http_ok(response, (200, 201), "Create HDFS policy", POLICY_URL)
    body = response.json()
    policy_id = body.get("id")
    assert policy_id is not None, "Create policy response missing id: " + response.text
    return policy_id


def wait_for_hdfs_policy_propagation(seconds=POLICY_PROPAGATION_SLEEP_SEC):
    logger.info("Waiting %ss for HDFS plugin policy propagation", seconds)
    time.sleep(seconds)


def _dfs_subcommand(hdfs_cmd):
    """Accept ranger-qe ``dfs -mkdir ...`` or the subcommand ``-mkdir ...``."""
    cmd = hdfs_cmd.strip()
    if cmd.startswith("hdfs "):
        cmd = cmd[len("hdfs "):].strip()
    if cmd.startswith("dfs "):
        cmd = cmd[len("dfs "):].strip()
    if not cmd:
        raise ValueError("HDFS command is empty: " + str(hdfs_cmd))
    return cmd


def execute_hdfs_test(
    hdfs_cmd,
    username,
    *,
    admin_session=None,
    verify_output_contains=None,
    verify_output_not_contains=None,
    audit_filter=None,
    expect_audit_event=True,
    repo_name=HDFS_SERVICE_NAME,
    service_user=False,
):
    """
    Run ``hdfs dfs`` as ``username``, assert on CLI output, optionally validate access audits.

    Authorization denials are non-zero exits, so the command is not failed before the
    output assertions. Audit capture follows Hive/HBase: only when ``audit_filter`` is set.
    """


    audit_capture = None
    if (
        audit_filter is not None
        and admin_session is not None
        and not service_user
    ):
        audit_capture = begin_access_audit_capture(
            admin_session,
            repo_name,
            username,
        )

    exit_code, output = run_hdfs_dfs(
        username,
        _dfs_subcommand(hdfs_cmd),
        service_user=service_user,
        fail_on_error=False,
    )

    if verify_output_contains is not None:
        assert verify_output_contains in output, (
            "Expected text not found in HDFS output; exit_code="
            + str(exit_code)
            + " output="
            + output
        )
    if verify_output_not_contains is not None:
        assert verify_output_not_contains not in output, (
            "Unexpected text in HDFS output; exit_code="
            + str(exit_code)
            + " output="
            + output
        )

    if audit_capture is not None:
        audit_capture.verify(
            audit_filter,
            expect_audit_event=expect_audit_event,
        )

    return exit_code, output


class HdfsPluginTestContext:
    """
    Per-module HDFS context, same role as ranger-qe ``XAHDFSTestCase``.

    ``USER_USER1`` is ``hrt_21`` (Ranger group finance). ``USER_USER2`` is ``hrt_22``
    (Ranger group audit). Ranger users and Hadoop keytabs come from the plugin session.
    Module setup calls the methods below instead of importing each helper.
    """

    USER_USER1 = USER_FINANCE
    USER_USER2 = USER_AUDIT
    USER_FINANCE = USER_FINANCE
    USER_AUDIT = USER_AUDIT
    GROUP_FINANCE = GROUP_FINANCE
    GROUP_AUDIT = GROUP_AUDIT
    PERMISSION_DENIED_STR = HDFS_AUTHZ_DENIED_SUBSTR

    result_denied = "0"
    result_allowed = "1"

    access_type = {
        "READ": "read",
        "WRITE": "write",
        "EXECUTE": "execute",
        "MKDIRS": "mkdirs",
        "CREATE": "create",
    }

    def __init__(self):
        self.admin_session = None
        self.repo_name = HDFS_SERVICE_NAME
        self.policy_ids = []
        self.run_suffix = None
        self.demo_base = None
        self.demo_data = None
        self.local_staging_root = "/tmp/ranger-ft/demo/data"
        self.local_finance_file = self.local_staging_root + "/filefinance.txt"
        self.local_audit_file = self.local_staging_root + "/fileaudit.txt"

    def set_up_module(self, admin_session):
        """Preflight the Hadoop stack and keep the Ranger admin session."""
        preflight_hdfs_plugin_stack()
        self.admin_session = admin_session

    def prepare_os_users(self):
        """Unix primary groups for UGI, plus local files for copyFromLocal."""
        hadoop = get_docker_client().containers.get(HADOOP_CONTAINER)
        logger.info("Aligning Hadoop OS primary groups for HDFS group mapping")
        ensure_unix_user_with_primary_group(hadoop, self.USER_USER1, self.GROUP_FINANCE)
        ensure_unix_user_with_primary_group(hadoop, self.USER_USER2, self.GROUP_AUDIT)

        logger.info("Staging local copyFromLocal sources under %s", self.local_staging_root)
        hadoop.exec_run("rm -rf /tmp/ranger-ft", user="root")
        hadoop.exec_run("mkdir -p " + self.local_staging_root, user="root")
        for filename in ("filefinance.txt", "fileaudit.txt"):
            path = self.local_staging_root + "/" + filename
            hadoop.exec_run(
                'bash -c "echo test content > ' + path + '"',
                user="root",
            )
            hadoop.exec_run("chmod a+r " + path, user="root")

    def prepare_demo_paths(self):
        self.run_suffix = unique_suffix(4)
        self.demo_base = "/demo_" + self.run_suffix
        self.demo_data = self.demo_base + "/data_" + self.run_suffix
        logger.info(
            "Test HDFS paths: demo_base=%s demo_data=%s",
            self.demo_base,
            self.demo_data,
        )
        return self.demo_base, self.demo_data

    def disable_existing_policies(self):
        logger.info("Disabling existing policies on %s", self.repo_name)
        set_all_policies_enabled(self.admin_session, False, self.repo_name)

    def enable_existing_policies(self):
        logger.info("Re-enabling all policies on %s", self.repo_name)
        set_all_policies_enabled(self.admin_session, True, self.repo_name)
        wait_for_hdfs_policy_propagation()

    def create_hdfs_policy(
        self,
        policy_name,
        path_values,
        perm_map_list,
        description="",
        is_recursive=False,
    ):
        payload = build_hdfs_policy_payload(
            policy_name=policy_name,
            path_values=path_values,
            perm_map_list=perm_map_list,
            description=description,
            is_recursive=is_recursive,
            service_name=self.repo_name,
        )
        policy_id = create_hdfs_policy(self.admin_session, payload)
        self.policy_ids.append(policy_id)
        logger.info("Created HDFS policy id=%s name=%s", policy_id, policy_name)
        return policy_id

    def create_demo_data_dir(self):
        """Recreate the data path with mode 000 — Ranger grants access, not POSIX."""
        logger.info(
            "Recreating %s with mode 000 — Ranger grants access, not POSIX",
            self.demo_data,
        )
        run_hdfs_dfs(
            HDFS_SERVICE_USER,
            "-rm -r -f " + self.demo_data,
            service_user=True,
        )
        run_hdfs_dfs(
            HDFS_SERVICE_USER,
            "-mkdir -p " + self.demo_data,
            service_user=True,
        )
        run_hdfs_dfs(
            HDFS_SERVICE_USER,
            "-chmod -R 000 " + self.demo_data,
            service_user=True,
        )
        wait_for_hdfs_policy_propagation()

    def cleanup_paths(self, paths):
        if paths:
            logger.info("Cleaning up HDFS paths: %s", paths)
            cleanup_hdfs_paths(paths)

    def delete_created_policies(self):
        if self.policy_ids:
            delete_policies_by_id(self.admin_session, self.policy_ids)
            self.policy_ids = []


class HdfsPluginTest:
    """One HDFS enforcement scenario: log id, dfs command, verify output, optional audit."""

    STDERR_CONTAINS = "stderr_contains"
    STDOUT_CONTAINS = "stdout_contains"
    STDERR_NOT_CONTAINS = "stderr_not_contains"
    STDOUT_NOT_CONTAINS = "stdout_not_contains"

    def __init__(
        self,
        test_id,
        test_case,
        hdfs_cmd=None,
        req_user=None,
        *,
        verify_criteria=STDERR_NOT_CONTAINS,
        verify_str=None,
        new_audit_log_must_exist=True,
        audit_log_filter=None,
        verifyCriteria=None,
        verifyStr=None,
        newAuditLogMustExist=None,
        auditLogFilter=None,
        hdfsCmd=None,
        reqUser=None,
    ):
        self.test_id = test_id
        self.test_case = test_case
        if hdfsCmd is not None:
            self.hdfs_cmd = hdfsCmd
        elif hdfs_cmd is not None:
            self.hdfs_cmd = hdfs_cmd
        else:
            raise ValueError("Provide hdfs_cmd or hdfsCmd")
        self.req_user = reqUser if reqUser is not None else req_user
        if self.req_user is None:
            raise ValueError("Provide req_user or reqUser")

        self.verify_criteria = (
            verifyCriteria if verifyCriteria is not None else verify_criteria
        )
        self.verify_str = (
            verifyStr
            if verifyStr is not None
            else (verify_str if verify_str is not None else HDFS_AUTHZ_DENIED_SUBSTR)
        )
        self.new_audit_log_must_exist = (
            newAuditLogMustExist
            if newAuditLogMustExist is not None
            else new_audit_log_must_exist
        )
        self.audit_log_filter = (
            auditLogFilter if auditLogFilter is not None else audit_log_filter
        )

    def execute(self):
        log_testcase_begin(plugin_enforcement_logger, self.test_id)

        verify_contains = None
        verify_not_contains = None
        if self.verify_criteria in (
            self.STDERR_CONTAINS,
            self.STDOUT_CONTAINS,
        ):
            verify_contains = self.verify_str
        elif self.verify_criteria in (
            self.STDERR_NOT_CONTAINS,
            self.STDOUT_NOT_CONTAINS,
        ):
            verify_not_contains = self.verify_str
        else:
            raise ValueError("Unsupported verify_criteria: " + str(self.verify_criteria))

        admin_session = getattr(self.test_case, "admin_session", None)
        repo_name = getattr(self.test_case, "repo_name", HDFS_SERVICE_NAME)
        audit_filter = normalize_audit_log_filter(self.audit_log_filter)

        execute_hdfs_test(
            self.hdfs_cmd,
            self.req_user,
            admin_session=admin_session,
            verify_output_contains=verify_contains,
            verify_output_not_contains=verify_not_contains,
            audit_filter=audit_filter,
            expect_audit_event=self.new_audit_log_must_exist,
            repo_name=repo_name,
        )
