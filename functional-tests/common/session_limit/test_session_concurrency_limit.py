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
Docker functional coverage for ranger.session.limit.concurrency.

Requires Ranger Admin at BASE_URL (default http://localhost:6080) with
ranger.session.limit.concurrency=2 for the eviction test.
"""

import os
import time

import pytest
import requests

BASE_URL = os.environ.get("RANGER_ADMIN_URL", "http://localhost:6080").rstrip("/")
USERNAME = os.environ.get("RANGER_ADMIN_USER", "admin")
PASSWORD = os.environ.get("RANGER_ADMIN_PASSWORD", "rangerR0cks!")

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
}

AJAX_HEADERS = {
    **BROWSER_HEADERS,
    "X-Requested-With": "XMLHttpRequest",
}


def ui_login():
    """Create a browser-like UI session via POST /login."""
    session = requests.Session()
    session.headers.update(BROWSER_HEADERS)
    resp = session.post(
        f"{BASE_URL}/login",
        data={"username": USERNAME, "password": PASSWORD},
        headers={"X-Requested-With": "XMLHttpRequest"},
        timeout=30,
    )
    assert resp.status_code == 200, f"login HTTP {resp.status_code}: {resp.text[:300]}"
    body = resp.json()
    assert body.get("statusCode") == 200, f"login failed: {body}"
    assert session.cookies, "expected session cookie after UI login"
    return session


def call_authed_api(session):
    """Hit an authenticated Admin API as AJAX."""
    return session.get(
        f"{BASE_URL}/service/xusers/authSessions",
        headers=AJAX_HEADERS,
        allow_redirects=False,
        timeout=30,
    )


def establish_ui_session():
    """
    Login and make one authenticated call so Ranger registers this HttpSession
    as an active UI session (AKA security context + UserSessionBase).
    """
    session = ui_login()
    resp = call_authed_api(session)
    assert resp.status_code == 200, (
        f"failed to establish UI session, got {resp.status_code}: {resp.text[:300]}"
    )
    return session


def test_concurrent_session_limit_expires_oldest_ui_session():
    """
    With limit=2: establish 3 UI sessions for the same user (API call after each login).
    The oldest session should no longer be usable; the newest should still work.
    """
    s1 = establish_ui_session()
    time.sleep(1)
    s2 = establish_ui_session()
    time.sleep(1)
    s3 = establish_ui_session()

    r1 = call_authed_api(s1)
    r3 = call_authed_api(s3)

    # After invalidate, AJAX may see 419 (concurrent expiry) or 401/302 (unauthenticated).
    assert r1.status_code in (419, 401, 302), (
        f"oldest session should be expired/unusable, got {r1.status_code}; "
        f"headers={dict(r1.headers)}"
    )
    assert r3.status_code == 200, (
        f"newest session should succeed, got {r3.status_code}: {r3.text[:300]}"
    )


def test_non_browser_basic_auth_does_not_count_as_ui_session():
    """
    Non-browser Basic-auth clients are marked non-UI and should not be
    kicked by the concurrent UI session limit.
    """
    establish_ui_session()
    time.sleep(1)
    establish_ui_session()

    api = requests.Session()
    api.auth = (USERNAME, PASSWORD)
    api.headers.update({"Accept": "application/json", "User-Agent": "RangerFunctionalTest/1.0"})
    resp = api.get(f"{BASE_URL}/service/xusers/authSessions", timeout=30)
    assert resp.status_code == 200, (
        f"non-browser API client should not be limited, got {resp.status_code}: {resp.text[:300]}"
    )
