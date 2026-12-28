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
OpenSearch helpers for Ranger audit functional-tests (Docker).

The Docker OpenSearch (``ranger-opensearch``) listens on localhost:9200 without
authentication. Audits are written straight to the audit index so a test can
create more than 10,000 documents quickly, without going through Kafka.
"""

import json
import os
from datetime import datetime, timedelta, timezone

import requests

OPENSEARCH_BASE_URL = os.environ.get(
    "RANGER_OPENSEARCH_BASE_URL", "http://localhost:9200"
).rstrip("/")
AUDIT_INDEX = os.environ.get("RANGER_OPENSEARCH_AUDIT_INDEX", "ranger_audits")
BULK_CHUNK_SIZE = 2000
REQUEST_TIMEOUT_SEC = 120


def opensearch_audit_store_enabled():
    """True when Docker was started with OpenSearch as the audit store."""
    return os.environ.get("AUDIT_INDEX_STORE", "opensearch").lower() == "opensearch"


def build_audit_docs(request_user, count):
    """
    Build ``count`` access audit documents for one user. Each document has a
    unique id and a distinct evtTime (1 ms apart), so paging order is stable.
    """
    start = datetime.now(timezone.utc)
    docs = []

    for i in range(count):
        event_time = start - timedelta(milliseconds=i)

        docs.append({
            "id": request_user + "-" + str(i),
            "evtTime": event_time.strftime("%Y-%m-%dT%H:%M:%S.")
            + "{:03d}".format(event_time.microsecond // 1000) + "Z",
            "reqUser": request_user,
            "access": "select",
            "action": "select",
            "result": 1,
            "agent": "audit-search-test",
        })

    return docs


def bulk_index_audits(docs, index=AUDIT_INDEX):
    """Index the documents with a refresh, so they are searchable immediately."""
    for offset in range(0, len(docs), BULK_CHUNK_SIZE):
        lines = []

        for doc in docs[offset:offset + BULK_CHUNK_SIZE]:
            lines.append(json.dumps({"index": {"_index": index, "_id": doc["id"]}}))
            lines.append(json.dumps(doc))

        response = requests.post(
            OPENSEARCH_BASE_URL + "/_bulk",
            params={"refresh": "true"},
            data="\n".join(lines) + "\n",
            headers={"Content-Type": "application/x-ndjson"},
            timeout=REQUEST_TIMEOUT_SEC,
        )

        assert response.status_code == 200, (
            "OpenSearch bulk index failed: HTTP " + str(response.status_code) + " " + response.text[:400]
        )
        assert not response.json().get("errors"), (
            "OpenSearch bulk index reported item errors: " + response.text[:400]
        )


def delete_audits_by_user(request_user, index=AUDIT_INDEX):
    """Remove the audits created for a test user."""
    response = requests.post(
        OPENSEARCH_BASE_URL + "/" + index + "/_delete_by_query",
        params={"refresh": "true"},
        json={"query": {"term": {"reqUser": request_user}}},
        timeout=REQUEST_TIMEOUT_SEC,
    )

    return response.status_code == 200
