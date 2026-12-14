<!---
Licensed to the Apache Software Foundation (ASF) under one or more
contributor license agreements.  See the NOTICE file distributed with
this work for additional information regarding copyright ownership.
The ASF licenses this file to You under the Apache License, Version 2.0
(the "License"); you may not use this file except in compliance with
the License.  You may obtain a copy of the License at

http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Session concurrency limit functional tests

Docker-based pytest coverage for `ranger.session.limit.concurrency`.

## Prerequisites

1. Ranger Admin running (see `dev-support/ranger-docker/README.md`), e.g. http://localhost:6080
2. Set in Admin config (`ranger-admin-site.xml`):

```xml
<property>
  <name>ranger.session.limit.concurrency</name>
  <value>2</value>
</property>
```

3. Restart Ranger Admin after changing the property.

## Run

```powershell
cd functional-tests
python -m venv myenv
.\myenv\Scripts\activate
pip install -r requirements.txt
pytest -v session_limit\test_session_concurrency_limit.py
```

Optional env overrides: `RANGER_ADMIN_URL`, `RANGER_ADMIN_USER`, `RANGER_ADMIN_PASSWORD`.
