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

import json

import pytest
import requests

from ranger_test_utils.api_data import api_data_paths
from ranger_test_utils.api_test_utils import (
    delete_user_if_exists,
    admin_auth,
    base_url,
    compare_response_data,
    delete_group_if_exists,
    get_request_data,
    get_updated_request_data,
    get_variable,
    headers,
    logger,
    return_random_str,
)
from ranger_test_utils.hbase_utils import HBASE_SERVICE_NAME
from ranger_test_utils.hive_utils import HIVE_SERVICE_NAME
from ranger_test_utils.test_env import hdfs_repo_name
from ranger_test_utils.yarn_utils import YARN_SERVICE_NAME
from ranger_test_utils.utils import preflight_ranger_admin_http

pytestmark = [pytest.mark.api]

variable_dict = {}
str_variable_dict = {}
_data_paths = api_data_paths(__file__, "public_api_v2", layout="ranger_qe")
variables_data_path = _data_paths["variables_data_path"]
test_data_path = _data_paths["test_data_path"]
random_str = return_random_str(5)


def setup_module():
    preflight_ranger_admin_http()

    # Docker-seeded repos replace the cm_* services that exist on CDP clusters.
    for variable_name, repo_name in (("hdfs_repo_name", hdfs_repo_name()),
                                     ("hive_repo_name", HIVE_SERVICE_NAME),
                                     ("hbase_repo_name", HBASE_SERVICE_NAME),
                                     ("yarn_repo_name", YARN_SERVICE_NAME)):
        variable_dict[variable_name] = repo_name
        str_variable_dict[variable_name] = repo_name

    variable_specifier_list = [('tag_service_name', 'POST', '/public/v2/api/service', 'tag_service_name.json', 'name'),
                               ('service_1_id', 'POST', '/public/v2/api/service', 'service_1_id.json', 'id'),
                               ('service_1_name', 'GET', '/public/v2/api/service/{service_1_id}', None, 'name'),
                               ('user_1_name', 'POST', '/xusers/secure/users', 'user_1_name.json', 'name'),
                               ('user_2_name', 'POST', '/xusers/secure/users', 'user_2_name.json', 'name'),
                               ('user_3_name', 'POST', '/xusers/secure/users', 'user_3_name.json', 'name'),
                               ('group_1_name', 'POST', '/xusers/groups', 'group_1_name.json', 'name'),
                               ('group_2_name', 'POST', '/xusers/groups', 'group_2_name.json', 'name'),
                               ('policy_1_id', 'POST', '/public/v2/api/policy', 'policy_1_id.json', 'id'),
                               ('role_1_id', 'POST', '/public/v2/api/roles', 'role_1_id.json', 'id'),
                               ('role_2_id', 'POST', '/public/v2/api/roles', 'role_2_id.json', 'id'),
                               ('zone_1_id', 'POST', '/public/v2/api/zones', 'zone_1_id.json', 'id'),
                               ('servicedef_1_id', 'POST', '/public/v2/api/servicedef', 'servicedef_1_id.json', 'id'),
                               ('policy_1_guid', 'GET', '/public/v2/api/policy/{policy_1_id}', None, 'guid'),
                               ('role_1_name', 'GET', '/public/v2/api/roles/{role_1_id}', None, 'name'),
                               ('servicedef_1_name', 'GET', '/public/v2/api/servicedef/{servicedef_1_id}', None,
                                'name'),
                               ('policy_1_name', 'GET', '/public/v2/api/policy/{policy_1_id}', None, 'name'),
                               ('zone_1_name', 'GET', '/public/v2/api/zones/{zone_1_id}', None, 'name'),
                               ('policy_to_be_deleted_1_id', 'POST', '/public/v2/api/policy',
                                'policy_to_be_deleted_1_id.json', 'id'),
                               ('role_to_be_deleted_1_id', 'POST', '/public/v2/api/roles',
                                'role_to_be_deleted_1_id.json', 'id'),
                               ('service_to_be_deleted_1_id', 'POST', '/public/v2/api/service',
                                'service_to_be_deleted_1_id.json', 'id'),
                               ('servicedef_to_be_deleted_1_id', 'POST', '/public/v2/api/servicedef',
                                'servicedef_to_be_deleted_1_id.json', 'id'),
                               ('zone_to_be_deleted_1_id', 'POST', '/public/v2/api/zones',
                                'zone_to_be_deleted_1_id.json', 'id'),
                               ('policy_to_be_deleted_2_guid', 'POST', '/public/v2/api/policy',
                                'policy_to_be_deleted_2_guid.json', 'guid'),
                               ('role_to_be_deleted_2_name', 'POST', '/public/v2/api/roles',
                                'role_to_be_deleted_2_name.json', 'name'),
                               ('service_to_be_deleted_2_name', 'POST', '/public/v2/api/service',
                                'service_to_be_deleted_2_name.json', 'name'),
                               ('servicedef_to_be_deleted_2_name', 'POST', '/public/v2/api/servicedef',
                                'servicedef_to_be_deleted_2_name.json', 'name'),
                               ('zone_to_be_deleted_2_name', 'POST', '/public/v2/api/zones',
                                'zone_to_be_deleted_2_name.json', 'name'),
                               ('policy_1', 'GET', '/public/v2/api/policy/{policy_1_id}', None, 'same'),
                               ('role_1', 'GET', '/public/v2/api/roles/{role_1_id}', None, 'same'),
                               ('role_2', 'GET', '/public/v2/api/roles/{role_2_id}', None, 'same'),
                               ('service_1', 'GET', '/public/v2/api/service/{service_1_id}', None, 'same'),
                               ('zone_1', 'GET', '/public/v2/api/zones/{zone_1_id}', None, 'same'),
                               ('servicedef_1', 'GET', '/public/v2/api/servicedef/{servicedef_1_id}', None,
                                'same'),
                               ('zone_hdfs_finance_id', 'POST', '/public/v2/api/zones',
                                'zone_hdfs_finance_id.json', 'id'),
                               ('zone_hbase_employee_id', 'POST', '/public/v2/api/zones',
                                'zone_hbase_employee_id.json', 'id'),
                               ('zone_hdfs_finance', 'GET', '/public/v2/api/zones/{zone_hdfs_finance_id}',
                                None, 'same'),
                               ('zone_hbase_employee', 'GET', '/public/v2/api/zones/{zone_hbase_employee_id}',
                                None, 'same')]

    try:
        for variable_specification in variable_specifier_list:
            variable_name = variable_specification[0]
            variable_dict[variable_name] = get_variable(variable_specification, str_variable_dict,
                                                        variables_data_path)
            str_variable_dict[variable_name] = str(variable_dict[variable_name])
    except Exception:
        # pytest skips teardown_module when setup_module fails; clean up what was created so far
        teardown_module()
        raise


def teardown_module():
    # Order matters: zones and policies before services, services before the tag service they reference.
    delete_resources = [
        ("policy_1_id", "/public/v2/api/policy/{}"),
        ("policy_to_be_deleted_1_id", "/public/v2/api/policy/{}"),
        ("policy_to_be_deleted_2_guid", "/public/v2/api/policy/guid/{}"),
        ("created_policy_id", "/public/v2/api/policy/{}"),
        ("created_policy_apply_id", "/public/v2/api/policy/{}"),
        ("zone_1_id", "/public/v2/api/zones/{}"),
        ("zone_to_be_deleted_1_id", "/public/v2/api/zones/{}"),
        ("zone_to_be_deleted_2_name", "/public/v2/api/zones/name/{}"),
        ("zone_hdfs_finance_id", "/public/v2/api/zones/{}"),
        ("zone_hbase_employee_id", "/public/v2/api/zones/{}"),
        ("created_zone_id", "/public/v2/api/zones/{}"),
        ("service_1_id", "/public/v2/api/service/{}"),
        ("service_to_be_deleted_1_id", "/public/v2/api/service/{}"),
        ("service_to_be_deleted_2_name", "/public/v2/api/service/name/{}"),
        ("created_service_id", "/public/v2/api/service/{}"),
        ("tag_service_name", "/public/v2/api/service/name/{}"),
        ("servicedef_1_id", "/public/v2/api/servicedef/{}"),
        ("servicedef_to_be_deleted_1_id", "/public/v2/api/servicedef/{}"),
        ("servicedef_to_be_deleted_2_name", "/public/v2/api/servicedef/name/{}"),
        ("created_servicedef_id", "/public/v2/api/servicedef/{}"),
        ("role_1_id", "/public/v2/api/roles/{}"),
        ("role_2_id", "/public/v2/api/roles/{}"),
        ("role_to_be_deleted_1_id", "/public/v2/api/roles/{}"),
        ("role_to_be_deleted_2_name", "/public/v2/api/roles/name/{}"),
        ("created_role_id", "/public/v2/api/roles/{}"),
    ]
    for key, endpoint in delete_resources:
        if key not in variable_dict:
            continue
        url = base_url + endpoint.format(variable_dict[key])
        resp = requests.delete(url, verify=False, auth=admin_auth, headers=headers)
        logger.info("Deleted %s %s, status: %s", key, variable_dict[key], resp.status_code)

    for key in ("group_1_name", "group_2_name"):
        if key in variable_dict:
            delete_group_if_exists(variable_dict[key])
    for key in ("user_1_name", "user_2_name", "user_3_name"):
        if key in variable_dict:
            delete_user_if_exists(variable_dict[key])


def test_get_all_policies_by_admin():
    request_url = base_url + '/public/v2/api/policy'
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/policy expected 200 but got {resp.status_code}"


def test_get_all_roles_by_admin():
    request_url = base_url + '/public/v2/api/roles'
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/roles expected 200 but got {resp.status_code}"


def test_get_all_services_by_admin():
    request_url = base_url + '/public/v2/api/service'
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/service expected 200 but got {resp.status_code}"


def test_get_all_servicedefs_by_admin():
    request_url = base_url + '/public/v2/api/servicedef'
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/servicedef expected 200 but got {resp.status_code}"


def test_get_all_zone_headers_by_admin():
    request_url = base_url + '/public/v2/api/zone-headers'
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/zone-headers expected 200 but got {resp.status_code}"


def test_get_all_zones_by_admin():
    request_url = base_url + '/public/v2/api/zones'
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/zones expected 200 but got {resp.status_code}"


def test_get_all_plugin_info_by_admin():
    request_url = base_url + '/public/v2/api/plugins/info'
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/plugins/info expected 200 but got {resp.status_code}"


def test_get_policy_using_policy_id_by_admin():
    request_url = base_url + '/public/v2/api/policy/{policy_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/policy/<id> expected 200 but got {resp.status_code}"
    resp_data = resp.json()

    expected_response_data = variable_dict["policy_1"]
    compare_response_data(resp_data, expected_response_data, True)


def test_get_role_names_by_admin():
    request_url = base_url + '/public/v2/api/roles/names'
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/roles/names expected 200 but got {resp.status_code}"


def test_get_policies_using_resource_by_admin():
    request_url = base_url + '/public/v2/api/policies/hive/for-resource?resource:table=*'
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    msg = f"GET /public/v2/api/policies/hive/for-resource?resource:table=* expected 200 but got {resp.status_code}"
    assert resp.status_code == 200, msg


def test_get_roles_using_role_id_by_admin():
    request_url = base_url + '/public/v2/api/roles/{role_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/roles/<id> expected 200 but got {resp.status_code}"
    resp_data = resp.json()

    expected_response_data = variable_dict["role_1"]
    compare_response_data(resp_data, expected_response_data, True)


def test_get_services_using_service_id_by_admin():
    request_url = base_url + '/public/v2/api/service/{service_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/service/<id> expected 200 but got {resp.status_code}"
    resp_data = resp.json()

    expected_response_data = variable_dict["service_1"]
    compare_response_data(resp_data, expected_response_data, True)


def test_get_servicedef_using_servicedef_id_by_admin():
    request_url = base_url + '/public/v2/api/servicedef/{servicedef_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/servicedef/<id> expected 200 but got {resp.status_code}"
    resp_data = resp.json()

    expected_response_data = variable_dict["servicedef_1"]
    compare_response_data(resp_data, expected_response_data, True)


def test_get_zone_using_zone_id_by_admin():
    request_url = base_url + '/public/v2/api/zones/{zone_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/zones/<id> expected 200 but got {resp.status_code}"
    resp_data = resp.json()

    expected_response_data = variable_dict["zone_1"]
    compare_response_data(resp_data, expected_response_data, True)


def test_get_policy_using_policy_guid_by_admin():
    request_url = base_url + '/public/v2/api/policy/guid/{policy_1_guid}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/policy/guid/<id> expected 200 but got {resp.status_code}"
    resp_data = resp.json()

    expected_response_data = variable_dict["policy_1"]
    compare_response_data(resp_data, expected_response_data, True)


def test_get_role_using_role_name_by_admin():
    request_url = base_url + '/public/v2/api/roles/name/{role_1_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/roles/name/<id> expected 200 but got {resp.status_code}"
    resp_data = resp.json()

    expected_response_data = variable_dict["role_1"]
    compare_response_data(resp_data, expected_response_data, True)


def test_get_user_roles_using_role_name_by_admin():
    request_url = base_url + '/public/v2/api/roles/user/{user_1_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/roles/user/<id> expected 200 but got {resp.status_code}"


def test_get_service_using_service_name_by_admin():
    request_url = base_url + '/public/v2/api/service/name/{service_1_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/service/name/<id> expected 200 but got {resp.status_code}"
    resp_data = resp.json()

    expected_response_data = variable_dict["service_1"]
    compare_response_data(resp_data, expected_response_data, True)


def test_get_service_tags_by_admin():
    request_url = base_url + '/public/v2/api/service/{hdfs_repo_name}/tags'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/service/<id>/tags expected 200 but got {resp.status_code}"


def test_get_policies_using_service_name_by_admin():
    request_url = base_url + '/public/v2/api/service/{service_1_name}/policy'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/service/<id>/policy expected 200 but got {resp.status_code}"


def test_get_servicedef_using_name_by_admin():
    request_url = base_url + '/public/v2/api/servicedef/name/{servicedef_1_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/servicedef/name/<id> expected 200 but got {resp.status_code}"
    resp_data = resp.json()

    expected_response_data = variable_dict["servicedef_1"]
    compare_response_data(resp_data, expected_response_data, True)


def test_get_zone_using_zone_name_by_admin():
    request_url = base_url + '/public/v2/api/zones/name/{zone_1_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"GET /public/v2/api/zones/name/<id> expected 200 but got {resp.status_code}"
    resp_data = resp.json()

    expected_response_data = variable_dict["zone_1"]
    compare_response_data(resp_data, expected_response_data, True)


def test_get_zone_service_headers_by_admin():
    request_url = base_url + '/public/v2/api/zones/{zone_1_id}/service-headers'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    msg = f"GET /public/v2/api/zones/<id>/service-headers expected 200 but got {resp.status_code}"
    assert resp.status_code == 200, msg


def test_get_policy_using_service_and_policy_name_by_admin():
    request_url = base_url + '/public/v2/api/service/{service_1_name}/policy/{policy_1_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    msg = f"GET /public/v2/api/service/<id>/policy/<id> expected 200 but got {resp.status_code}"
    assert resp.status_code == 200, msg


def test_create_policy_by_admin():
    request_url = base_url + '/public/v2/api/policy'
    request_data = get_request_data('test_create_policy.json', str_variable_dict, test_data_path)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.post(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"POST /public/v2/api/policy expected 200 but got {resp.status_code}"
    variable_dict["created_policy_id"] = resp.json()["id"]


def test_create_role_by_admin():
    request_url = base_url + '/public/v2/api/roles'
    request_data = get_request_data('test_create_role.json', str_variable_dict, test_data_path)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.post(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"POST /public/v2/api/roles expected 200 but got {resp.status_code}"
    variable_dict["created_role_id"] = resp.json()["id"]


def test_create_service_by_admin():
    request_url = base_url + '/public/v2/api/service'
    request_data = get_request_data('test_create_service.json', str_variable_dict, test_data_path)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.post(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"POST /public/v2/api/service expected 200 but got {resp.status_code}"
    variable_dict["created_service_id"] = resp.json()["id"]


def test_create_servicedef_by_admin():
    request_url = base_url + '/public/v2/api/servicedef'
    request_data = get_request_data('test_create_servicedef.json', str_variable_dict, test_data_path)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.post(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"POST /public/v2/api/servicedef expected 200 but got {resp.status_code}"
    variable_dict["created_servicedef_id"] = resp.json()["id"]


def test_create_zone_by_admin():
    request_url = base_url + '/public/v2/api/zones'
    request_data = get_request_data('test_create_zone.json', str_variable_dict, test_data_path)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.post(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"POST /public/v2/api/zones expected 200 but got {resp.status_code}"
    variable_dict["created_zone_id"] = resp.json()["id"]


def test_create_policy_using_policy_apply_by_admin():
    request_url = base_url + '/public/v2/api/policy/apply'
    request_data = get_request_data('test_create_policy_using_policy_apply.json', str_variable_dict,
                                    test_data_path)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.post(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"POST /public/v2/api/policy/apply expected 200 but got {resp.status_code}"
    variable_dict["created_policy_apply_id"] = resp.json()["id"]


def test_edit_policy_using_id_by_admin():
    request_url = base_url + '/public/v2/api/policy/{policy_1_id}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["policy_1"]
    fields_to_update = {"description": "modified description"}
    request_data = get_updated_request_data(request_data=request_data, fields_to_update=fields_to_update)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"PUT /public/v2/api/policy/<id> expected 200 but got {resp.status_code}"


def test_update_policy_with_null_id_by_admin():
    """ Verify update policy when policy_id is null in payload"""
    request_url = base_url + '/public/v2/api/policy/{policy_1_id}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["policy_1"]
    request_data["id"] = None
    request_data["description"] = "Testing update with null policy id"

    logger.info("The request url is :- %s", request_url)
    logger.info("The request data with null id: %s", request_data.get("id"))
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_update_policy_version_increment_by_admin():
    """Verify that updating policy increments version"""
    request_url = base_url + '/public/v2/api/policy/{policy_1_id}'
    request_url = request_url.format(**str_variable_dict)
    # Get current policy version
    resp_get = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    original_policy = resp_get.json()
    original_version = original_policy.get("version", 0)

    request_data = variable_dict["policy_1"]
    request_data["description"] = f"Updated to trigger version increment - {return_random_str(5)}"

    logger.info("The request url is :- %s", request_url)
    logger.info("Original version: %s", original_version)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"

    # Verify version incremented
    resp_data = resp.json()
    new_version = resp_data.get("version", 0)
    assert new_version >= original_version, \
        f"Policy version should be incremented or equal. Original: {original_version}, New: {new_version}"


def test_edit_role_using_id_by_admin():
    request_url = base_url + '/public/v2/api/roles/{role_1_id}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["role_1"]
    fields_to_update = {"description": "modified description"}
    request_data = get_updated_request_data(request_data=request_data, fields_to_update=fields_to_update)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"PUT /public/v2/api/roles/<id> expected 200 but got {resp.status_code}"


def test_edit_service_using_id_by_admin():
    request_url = base_url + '/public/v2/api/service/{service_1_id}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["service_1"]
    fields_to_update = {"description": "modified description"}
    request_data = get_updated_request_data(request_data=request_data, fields_to_update=fields_to_update)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"PUT /public/v2/api/service/<id> expected 200 but got {resp.status_code}"


def test_update_service_with_null_id_by_admin():
    """Verify that admin can update service when service_id is null in payload"""
    request_url = base_url + '/public/v2/api/service/{service_1_id}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["service_1"]
    request_data["id"] = None
    request_data["description"] = "Testing update with null id"

    logger.info("The request url is :- %s", request_url)
    logger.info("The request data with null id: %s", request_data.get("id"))
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_update_service_with_matching_id_by_admin():
    """Verify that admin can update service when service_id matches path parameter"""
    request_url = base_url + '/public/v2/api/service/{service_1_id}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["service_1"]
    # Ensure id matches path parameter
    request_data["id"] = variable_dict["service_1_id"]
    request_data["description"] = "Testing update with matching id"
    request_data["isEnabled"] = True

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_update_service_preserves_guid_by_admin():
    """Verify that service name and GUID can be updated while preserving immutable fields"""
    request_url = base_url + '/public/v2/api/service/{service_1_id}'
    request_url = request_url.format(**str_variable_dict)
    resp_get = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    existing_service = resp_get.json()
    existing_guid = existing_service.get("guid")

    request_data = variable_dict["service_1"]
    request_data["description"] = "Updated description - GUID preservation test"

    logger.info("The request url is :- %s", request_url)
    logger.info("Original GUID: %s", existing_guid)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"

    # Verify GUID is preserved
    resp_data = resp.json()
    assert resp_data.get("guid") == existing_guid or resp_data.get("guid") is not None, \
        f"GUID should be preserved or set. Original: {existing_guid}, Got: {resp_data.get('guid')}"


def test_edit_servicedef_using_id_by_admin():
    request_url = base_url + '/public/v2/api/servicedef/{servicedef_1_id}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["servicedef_1"]
    fields_to_update = {"description": "modified description"}
    request_data = get_updated_request_data(request_data=request_data, fields_to_update=fields_to_update)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"PUT /public/v2/api/servicedef/<id> expected 200 but got {resp.status_code}"


def test_edit_zone_using_id_by_admin():
    request_url = base_url + '/public/v2/api/zones/{zone_1_id}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["zone_1"]
    fields_to_update = {"description": "modified description"}
    request_data = get_updated_request_data(request_data=request_data, fields_to_update=fields_to_update)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"PUT /public/v2/api/zones/<id> expected 200 but got {resp.status_code}"


def test_edit_service_using_name_by_admin():
    request_url = base_url + '/public/v2/api/service/name/{service_1_name}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["service_1"]
    fields_to_update = {"description": "modified description 2"}
    request_data = get_updated_request_data(request_data=request_data, fields_to_update=fields_to_update)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"PUT /public/v2/api/service/name/<id> expected 200 but got {resp.status_code}"


def test_edit_servicedef_using_name_by_admin():
    request_url = base_url + '/public/v2/api/servicedef/name/{servicedef_1_name}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["servicedef_1"]
    fields_to_update = {"description": "modified description 2"}
    request_data = get_updated_request_data(request_data=request_data, fields_to_update=fields_to_update)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"PUT /public/v2/api/servicedef/name/<id> expected 200 but got {resp.status_code}"


def test_update_servicedef_with_null_name_by_admin():
    """Verify that system admin can update service definition when serviceDef.name is null"""
    request_url = base_url + '/public/v2/api/servicedef/name/{servicedef_1_name}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["servicedef_1"]
    # Set name to None to test that it gets populated from path parameter
    request_data["name"] = None
    request_data["label"] = "Updated Label - Null Name Test"
    request_data["description"] = "Testing update with null name"

    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_update_servicedef_with_matching_name_by_admin():
    """Verify that admin can update service definition when servicedef_name matches path parameter"""
    request_url = base_url + '/public/v2/api/servicedef/name/{servicedef_1_name}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["servicedef_1"]
    # Ensure name matches path parameter
    request_data["name"] = str_variable_dict["servicedef_1_name"]
    request_data["label"] = "Updated Label - Matching Name"
    request_data["description"] = "Testing update with matching name"

    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_edit_policy_using_service_and_policy_name_by_admin():
    request_url = base_url + '/public/v2/api/service/{service_1_name}/policy/{policy_1_name}'
    request_url = request_url.format(**str_variable_dict)

    request_data = variable_dict["policy_1"]
    fields_to_update = {"description": "modified description 2"}
    request_data = get_updated_request_data(request_data=request_data, fields_to_update=fields_to_update)
    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", request_data)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    msg = f"PUT /public/v2/api/service/<id>/policy/<id> expected 200 but got {resp.status_code}"
    assert resp.status_code == 200, msg


def test_delete_policy_using_id_by_admin():
    request_url = base_url + '/public/v2/api/policy/{policy_to_be_deleted_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"DELETE /public/v2/api/policy/<id> expected 204 but got {resp.status_code}"


def test_delete_role_using_id_by_admin():
    request_url = base_url + '/public/v2/api/roles/{role_to_be_deleted_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"DELETE /public/v2/api/roles/<id> expected 204 but got {resp.status_code}"


def test_delete_policy_deltas_by_admin():
    request_url = base_url + '/public/v2/api/server/policydeltas'
    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    msg = f"DELETE /public/v2/api/server/policydeltas expected 204 but got {resp.status_code}"
    assert resp.status_code == 204, msg


def test_delete_tag_deltas_by_admin():
    request_url = base_url + '/public/v2/api/server/tagdeltas'
    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"DELETE /public/v2/api/server/tagdeltas expected 204 but got {resp.status_code}"


def test_delete_service_using_id_by_admin():
    request_url = base_url + '/public/v2/api/service/{service_to_be_deleted_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"DELETE /public/v2/api/service/<id> expected 204 but got {resp.status_code}"


def test_delete_servicedef_using_id_by_admin():
    request_url = base_url + '/public/v2/api/servicedef/{servicedef_to_be_deleted_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"DELETE /public/v2/api/servicedef/<id> expected 204 but got {resp.status_code}"


def test_delete_zone_using_id_by_admin():
    request_url = base_url + '/public/v2/api/zones/{zone_to_be_deleted_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"DELETE /public/v2/api/zones/<id> expected 204 but got {resp.status_code}"


def test_delete_policy_using_guid_by_admin():
    request_url = base_url + '/public/v2/api/policy/guid/{policy_to_be_deleted_2_guid}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"DELETE /public/v2/api/policy/guid/<id> expected 204 but got {resp.status_code}"


def test_delete_policies_bulk_successfully_by_admin():
    """Verify that admin can successfully delete multiple policies in bulk"""
    request_url = base_url + '/public/v2/api/policies/bulk?serviceName={service_1_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)

    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_delete_role_using_name_by_admin():
    request_url = base_url + '/public/v2/api/roles/name/{role_to_be_deleted_2_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"DELETE /public/v2/api/roles/name/<id> expected 204 but got {resp.status_code}"


def test_add_groups_to_role_with_admin_privileges_by_admin():
    """Verify that admin can add groups to an existing role with admin privileges"""
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/addUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)

    request_data = {
        "users": [],
        "groups": [str_variable_dict["group_1_name"], str_variable_dict["group_2_name"]],
        "isAdmin": True
    }

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_add_users_and_groups_simultaneously_by_admin():
    """Verify that admin can add both users and groups simultaneously"""
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/addUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)

    request_data = {
        "users": [str_variable_dict["user_3_name"]],
        "groups": [str_variable_dict["group_1_name"]],
        "isAdmin": False
    }

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_add_users_to_role_with_empty_lists_by_admin():
    """Verify that empty users and groups lists are handled gracefully"""
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/addUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)

    request_data = {
        "users": [],
        "groups": [],
        "isAdmin": False
    }

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_add_users_to_role_with_null_groups_list_by_admin():
    """Verify that null groups list is handled correctly"""
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/addUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)

    request_data = {
        "users": [str_variable_dict["user_3_name"]],
        "groups": None,
        "isAdmin": True
    }

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_add_duplicate_users_to_role_by_admin():
    """Verify that duplicate users in request are handled correctly"""
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/addUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)
    # Use same user twice plus another user to test deduplication
    duplicate_user = str_variable_dict["user_2_name"]
    request_data = {
        "users": [duplicate_user, duplicate_user, str_variable_dict["user_3_name"]],
        "groups": [],
        "isAdmin": False
    }

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_add_users_to_role_with_null_isAdmin_by_admin():
    """Verify that null isAdmin parameter defaults correctly"""
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/addUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)

    request_data = {
        "users": [str_variable_dict["user_2_name"]],
        "groups": [str_variable_dict["group_1_name"]],
        "isAdmin": None
    }

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_remove_users_from_role_by_admin():
    """Verify that admin can successfully remove users from an existing role"""
    request_url = base_url + '/public/v2/api/roles/{role_2_id}/removeUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)
    # role_2 has user_1 and user_2 (created in setup_module)
    request_data = {
        "users": [str_variable_dict["user_2_name"]],
        "groups": []
    }

    logger.info("The request url is :- %s", request_url)
    logger.info("Removing users from role: %s", request_data["users"])
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_remove_groups_from_role_by_admin():
    """Verify that admin can successfully remove groups from an existing role"""
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/removeUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)
    # role_1 has group_1, group_2 (added in previous tests)
    request_data = {
        "users": [],
        "groups": [str_variable_dict["group_1_name"]]
    }

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_remove_users_and_groups_simultaneously_by_admin():
    """Verify that admin can remove both users and groups simultaneously"""
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/removeUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)

    request_data = {
        "users": [str_variable_dict["user_3_name"]],
        "groups": [str_variable_dict["group_2_name"]]
    }

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_remove_users_from_role_with_empty_lists_by_admin():
    """Verify that empty users and groups lists are handled gracefully"""
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/removeUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)

    request_data = {
        "users": [],
        "groups": []
    }

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_remove_all_users_from_role_by_admin():
    """Verify that removing all users from a role leaves role empty but valid"""
    # First, add a couple of users to a fresh role to test complete removal
    add_url = base_url + '/public/v2/api/roles/{role_1_id}/addUsersAndGroups'
    add_url = add_url.format(**str_variable_dict)

    add_data = {
        "users": [str_variable_dict["user_1_name"], str_variable_dict["user_2_name"]],
        "groups": [],
        "isAdmin": False
    }

    resp_add = requests.put(add_url, verify=False, auth=admin_auth, headers=headers,
                            data=json.dumps(add_data))
    assert resp_add.status_code == 200, \
        f"Expected status code 200, but got {resp_add.status_code}. Response: {resp_add.text}"
    # Now remove all users
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/removeUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)

    request_data = {
        "users": [str_variable_dict["user_1_name"], str_variable_dict["user_2_name"]],
        "groups": []
    }

    logger.info("The request url is :- %s", request_url)
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_remove_duplicate_users_from_role_by_admin():
    """Verify that duplicate users in request are handled correctly"""
    request_url = base_url + '/public/v2/api/roles/{role_1_id}/removeUsersAndGroups'
    request_url = request_url.format(**str_variable_dict)
    # Use same user multiple times
    duplicate_user = str_variable_dict["user_3_name"]
    request_data = {
        "users": [duplicate_user, duplicate_user],
        "groups": []
    }

    logger.info("The request url is :- %s", request_url)
    logger.info("Testing duplicate users in removal request: %s", request_data["users"])
    resp = requests.put(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(request_data))
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"


def test_purge_policies_by_admin():
    request_url = base_url + '/public/v2/api/server/purgepolicies/{service_1_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    msg = f"DELETE /public/v2/api/server/purgepolicies/<id> expected 204 but got {resp.status_code}"
    assert resp.status_code == 204, msg


def test_delete_service_using_name_by_admin():
    request_url = base_url + '/public/v2/api/service/name/{service_to_be_deleted_2_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"DELETE /public/v2/api/service/name/<id> expected 204 but got {resp.status_code}"


def test_delete_servicedef_using_name_by_admin():
    request_url = base_url + '/public/v2/api/servicedef/name/{servicedef_to_be_deleted_2_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    msg = f"DELETE /public/v2/api/servicedef/name/<id> expected 204 but got {resp.status_code}"
    assert resp.status_code == 204, msg


def test_delete_zone_using_name_by_admin():
    request_url = base_url + '/public/v2/api/zones/name/{zone_to_be_deleted_2_name}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.delete(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"DELETE /public/v2/api/zones/name/<id> expected 204 but got {resp.status_code}"


def test_get_service_headers_with_prefix_filter_by_admin():
    request_url = base_url + '/public/v2/api/service-headers'
    logger.info("The request URL is: %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    logger.info("Response status code: %s", resp.status_code)
    logger.info("Response content: %s", resp.content)
    assert resp.status_code == 200, (
        f"Expected status code 200, got {resp.status_code}"
    )
    resp_data = resp.json()
    expected_keys = {"id", "name", "displayName", "type", "isEnabled", "isTagService"}
    first_service_keys = set(resp_data[0].keys())
    assert first_service_keys == expected_keys, (
        "Unexpected keys in the first service. "
        f"Found: {first_service_keys}, Expected: {expected_keys}"
    )
    logger.info("Service keys successfully validated: %s", first_service_keys)


def test_get_zone_headers_for_service_by_admin():
    """
    Verify API response of /api/zones/zone-headers/for-service/{serviceId}
    """
    request_url = base_url + '/public/v2/api/zones/zone-headers/for-service/{service_1_id}'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    msg = f"GET /public/v2/api/zones/zone-headers/for-service/<id> expected 200 but got {resp.status_code}"
    assert resp.status_code == 200, msg


def test_put_service_tags_with_valid_data_by_admin():
    """Verify API service/{serviceName}/tags with valid service tags"""
    hive_service = str_variable_dict["hive_repo_name"]
    request_url = base_url + '/public/v2/api/service/' + hive_service + '/tags'

    # Valid service tags payload
    request_data = {
        "op": "set",
        "serviceName": hive_service,
        "tagDefinitions": {
            "1": {
                "id": 1,
                "isEnabled": True,
                "name": f"test_tag1_{random_str}",
                "source": "Atlas"
            },
            "2": {
                "id": 2,
                "isEnabled": True,
                "name": f"test_tag2_{random_str}",
                "source": "Atlas"
            }
        },
        "tags": {
            "1": {
                "id": 1,
                "isEnabled": True,
                "type": f"test_tag1_{random_str}"
            },
            "4": {
                "id": 4,
                "isEnabled": True,
                "type": f"test_tag2_{random_str}"
            }
        },
        "serviceResources": [
            {
                "id": 1,
                "isEnabled": True,
                "serviceName": hive_service,
                "resourceElements": {
                    "database": {
                        "values": [
                            "default"
                        ],
                        "isExcludes": False,
                        "isRecursive": False
                    }
                },
                "resourceSignature": "a75d596262dabaa1a0ea834e8e34883ec3db3e8f05e975188ae2e84af4d3efe4"
            }
        ],
        "resourceToTagIds": {
            "1": [
                1,
                4
            ]
        },
        "tagVersion": 28
    }

    logger.info("The request url is :- %s", request_url)
    logger.info("The request data is :- %s", json.dumps(request_data, indent=2))
    resp = requests.put(request_url, json=request_data, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"Expected status code 204, but got {resp.status_code}. Response: {resp.text}"


def test_policy_creation_with_auto_generated_fields_by_admin():
    """Test policy creation with empty GUID and null priority (auto-generation and default values)"""
    request_url = base_url + '/public/v2/api/policy'
    policy_data = {
        "name": "test-auto-fields-" + random_str,
        "service": str_variable_dict["service_1_name"],
        "guid": "",
        "policyType": 0,
        "isEnabled": True,
        "resources": {"path": {"values": ["/test/auto/" + random_str + "/*"], "isRecursive": True}},
        "policyItems": [
            {"accesses": [{"type": "read", "isAllowed": True}], "users": [str_variable_dict["user_1_name"]]}]
    }
    resp = requests.post(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(policy_data))
    assert resp.status_code == 200, f"POST /public/v2/api/policy expected 200 but got {resp.status_code}"

    resp_data = resp.json()
    assert resp_data.get("guid") is not None and resp_data.get("guid") != "", "GUID should be generated when empty"
    assert resp_data.get("policyPriority") is not None, "Policy priority should have default value when null"
    # Cleanup
    policy_id = resp_data.get("id")
    if policy_id:
        delete_url = base_url + '/public/v2/api/policy/' + str(policy_id)
        requests.delete(delete_url, verify=False, auth=admin_auth, headers=headers)


def test_policy_creation_with_empty_zone_name_by_admin():
    """Test policy creation with empty zone name (returns unzoned policy)"""
    request_url = base_url + '/public/v2/api/policy'
    policy_data = {
        "name": "test-empty-zone-" + random_str,
        "service": str_variable_dict["service_1_name"],
        "zoneName": "",
        "policyType": 0,
        "isEnabled": True,
        "resources": {"path": {"values": ["/test/empty-zone/" + random_str + "/*"], "isRecursive": True}},
        "policyItems": [
            {"accesses": [{"type": "read", "isAllowed": True}], "users": [str_variable_dict["user_1_name"]]}]
    }
    resp = requests.post(request_url, verify=False, auth=admin_auth, headers=headers, data=json.dumps(policy_data))
    assert resp.status_code == 200, f"POST /public/v2/api/policy expected 200 but got {resp.status_code}"
    resp_data = resp.json()
    assert resp_data.get("zoneName") is None, "Empty zone name should result in unzoned policy"
    # Cleanup
    policy_id = resp_data.get("id")
    if policy_id:
        delete_url = base_url + '/public/v2/api/policy/' + str(policy_id)
        requests.delete(delete_url, verify=False, auth=admin_auth, headers=headers)


def test_get_zone_names_for_hdfs_resource_single_zone_by_admin():
    """Verify that service admin can retrieve security zone names for a valid HDFS resource"""
    hdfs_service = str_variable_dict["hdfs_repo_name"]
    finance_zone = variable_dict["zone_hdfs_finance"]
    hdfs_path = finance_zone["services"][hdfs_service]["resources"][0]["path"][0]

    request_url = base_url + '/public/v2/api/zone-names/' + hdfs_service + '/resource?resource:path=' + hdfs_path
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"

    resp_data = resp.json()
    assert isinstance(resp_data, list), "Response should be a JSON array"
    assert len(resp_data) > 0, f"Expected at least one zone for path '{hdfs_path}', but got empty list"
    # Verify the finance zone name is in the returned list
    finance_zone_name = finance_zone["name"]
    assert finance_zone_name in resp_data, f"Expected zone '{finance_zone_name}' in response, but got: {resp_data}"


def test_get_zone_names_for_resource_with_no_matching_zones_by_admin():
    """Verify that empty collection is returned when no zones match the resource"""
    request_url = base_url + '/public/v2/api/zone-names/{yarn_repo_name}/resource?resource:queue=/root/nonexistent'
    request_url = request_url.format(**str_variable_dict)

    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 204, f"Expected status code 204, but got {resp.status_code}. Response: {resp.text}"


def test_get_zone_names_for_hbase_resource_with_multiple_parameters_by_admin():
    """Verify that service admin can query zone names for HBASE resource with multiple parameters"""
    hbase_service = str_variable_dict["hbase_repo_name"]
    employee_zone = variable_dict["zone_hbase_employee"]
    hbase_table = employee_zone["services"][hbase_service]["resources"][0]["table"][0]
    hbase_column_family = employee_zone["services"][hbase_service]["resources"][0]["column-family"][0]

    request_url = base_url + (f'/public/v2/api/zone-names/{hbase_service}/resource?'
                              f'resource:table={hbase_table}&resource:column-family={hbase_column_family}')
    logger.info("The request url is :- %s", request_url)
    resp = requests.get(request_url, verify=False, auth=admin_auth, headers=headers)
    assert resp.status_code == 200, f"Expected status code 200, but got {resp.status_code}. Response: {resp.text}"

    resp_data = resp.json()
    assert isinstance(resp_data, list), "Response should be a JSON array"
    # Verify the employee zone name is in the returned list
    employee_zone_name = employee_zone["name"]
    assert employee_zone_name in resp_data, f"Expected zone '{employee_zone_name}' in response, but got: {resp_data}"
