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
Access audit paging with OpenSearch as the audit store.

Creates more than 10,000 audits for a unique user, then checks the Audits >
Access API (/assets/accessAudit): exact total count, a page beyond 10,000, and
the error returned for a page beyond index.max_result_window (1,000,000).
"""

import pytest

from audit_opensearch.opensearch_utils import (
    build_audit_docs,
    bulk_index_audits,
    delete_audits_by_user,
    opensearch_audit_store_enabled,
)
from ranger_test_utils.utils import (
    RANGER_ADMIN_BASE_URL,
    assert_http_ok,
    create_ranger_admin_session,
    unique_suffix,
)

pytestmark = [
    pytest.mark.audit_opensearch,
    pytest.mark.skipif(
        not opensearch_audit_store_enabled(),
        reason="Requires AUDIT_INDEX_STORE=opensearch",
    ),
]

ACCESS_AUDIT_URL = RANGER_ADMIN_BASE_URL + "/assets/accessAudit"
TOTAL_AUDITS = 10030
PAGE_SIZE = 25
MAX_RESULT_WINDOW = 1000000


@pytest.fixture(scope="module")
def request_user():
    user = "auditpage-" + unique_suffix(8).lower()

    bulk_index_audits(build_audit_docs(user, TOTAL_AUDITS))

    try:
        yield user
    finally:
        delete_audits_by_user(user)


@pytest.fixture(scope="module")
def admin():
    session = create_ranger_admin_session()

    yield session

    session.close()


def get_audit_page(admin, request_user, start_index):
    return admin.get(
        ACCESS_AUDIT_URL,
        params={
            "requestUser": request_user,
            "pageSize": PAGE_SIZE,
            "startIndex": start_index,
            "sortBy": "eventTime",
            "sortType": "desc",
        },
        timeout=60,
    )


def test_total_count_is_exact_beyond_10000(admin, request_user):
    response = get_audit_page(admin, request_user, 0)

    assert_http_ok(response, 200, "Get first audit page", ACCESS_AUDIT_URL)

    body = response.json()

    print("\n[Audit OpenSearch] totalCount=" + str(body.get("totalCount")))

    assert body["totalCount"] == TOTAL_AUDITS
    assert len(body["vXAccessAudits"]) == PAGE_SIZE


def test_page_beyond_10000_returns_rows(admin, request_user):
    response = get_audit_page(admin, request_user, 10000)

    assert_http_ok(response, 200, "Get audit page at 10000", ACCESS_AUDIT_URL)
    assert len(response.json()["vXAccessAudits"]) == PAGE_SIZE

    last_start = (TOTAL_AUDITS // PAGE_SIZE) * PAGE_SIZE
    last_page = get_audit_page(admin, request_user, last_start)

    assert_http_ok(last_page, 200, "Get last audit page", ACCESS_AUDIT_URL)
    print("\n[Audit OpenSearch] page at 10000 returned " + str(len(response.json()["vXAccessAudits"]))
          + " rows, last page returned " + str(len(last_page.json()["vXAccessAudits"])))
    assert len(last_page.json()["vXAccessAudits"]) == TOTAL_AUDITS - last_start


def test_page_beyond_max_result_window_returns_clear_message(admin, request_user):
    response = get_audit_page(admin, request_user, MAX_RESULT_WINDOW)

    print("\n[Audit OpenSearch] page beyond the window returned HTTP " + str(response.status_code))

    assert response.status_code == 400, (
        "Expected HTTP 400 for a page beyond index.max_result_window, got "
        + str(response.status_code) + ": " + response.text[:400]
    )
    assert "index.max_result_window" in response.text
    assert str(MAX_RESULT_WINDOW + PAGE_SIZE) in response.text
