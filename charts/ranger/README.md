<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Apache Ranger Helm chart

Apache Ranger Admin, the policy and audit server for Apache Ranger, backed by an external PostgreSQL or MySQL database

This chart deploys **Ranger Admin**, the policy and audit server, on Kubernetes. It uses the official
`apache/ranger` image and an external PostgreSQL or MySQL database. Ranger plugins (Hive, Spark, Trino and others)
and their service definitions are not part of this chart.

## Compatibility

A Helm chart version and a Ranger version are separate. `Chart.yaml` `version` changes with the chart, and
`appVersion` is the default Ranger image. The chart does not work with every Ranger version. It depends on the
startup contract of the image, meaning how the image reads its configuration on first boot.

| Ranger image | Status | What was tested |
| --- | --- | --- |
| `2.8.0` (default) | Supported | Fresh install on PostgreSQL 16 (kind), login, `helm test`. |
| `2.9.0` | Supported | In-place upgrade of a 2.8.0 database to 2.9.0 (the image applied its schema patches), login, `helm test`. |
| `3.0` (upstream `master`) | Not supported | Upstream `master` reads a `configs/` directory of YAML and XML files and runs `dba.py`. It no longer uses `install.properties`, so this chart needs a second configuration path before it can run 3.0. |

The 2.8.x and 2.9.x images use the same `ranger.sh` (checked by diffing the script in both images) and the same
first-boot flow, which is why one chart covers both. Set `image.tag` to choose a version. When you upgrade the
image, read the Ranger release notes for schema patches, and run `helm test` afterwards.

## Requirements

- Kubernetes 1.25 or later, and Helm 3 or 4.
- A PostgreSQL or MySQL database. Create the database and the user before the first boot, and give the user
  ownership of the database (or CREATE on its schema). Ranger runs the schema migration itself on first boot.

## Quick start

Keep your environment's settings in an overlay file. Do not edit `values.yaml`.

```yaml
# values-prod.yaml
database:
  host: ranger-db.example.internal
  name: ranger
  user: ranger
  existingSecret: ranger-db        # Secret with key DB_PASSWORD

externalUrl: https://ranger.example.com

ingress:
  enabled: true
  className: nginx
  hosts:
    - host: ranger.example.com
  tls:
    - secretName: ranger-tls
      hosts:
        - ranger.example.com
```

```bash
kubectl -n ranger create secret generic ranger-db --from-literal=DB_PASSWORD='...'

helm upgrade --install ranger ./charts/ranger -n ranger -f values-prod.yaml
helm test ranger -n ranger
```

`database.password` also accepts a plain value. Use it only for a quick test, because the value ends up in the Helm
release history.

## How the configuration works

1. The chart renders `install.properties` into a ConfigMap, using the values you set.
2. An init container fills in the database password from the Secret, and writes the file to an emptyDir volume.
   Password values are never written to the ConfigMap.
3. The volume is mounted at `/home/ranger/scripts/ranger-admin-install.properties`. The image's `ranger.sh` copies
   that file into place and runs `setup.sh` on first boot. It also unconditionally appends `db_root_password` from
   `POSTGRES_PASSWORD`, plus `db_user`/`db_password` and initial user passwords from `RANGER_DB_USER` and
   `RANGER_DB_PASSWORD`. Because `setup.sh` and `dba_script.py` use the last occurrence of each key, the chart sets
   `RANGER_DB_*` for all flavors and sets `POSTGRES_PASSWORD` for `POSTGRES` and for `MYSQL` unless
   `database.setupMode` is `SeparateDBA` (which skips `dba_script.py`).

## Admin password (important)

On the 2.8 and 2.9 images, `admin`, `rangertagsync`, `rangerusersync` and `keyadmin` get the **database password**
on first boot. This comes from the image's `ranger.sh`, which appends `rangerAdmin_password=${RANGER_DB_PASSWORD}`.
Log in with the database password and change it in the UI straight away.

Upstream 3.0 uses its own bootstrap path, which will be added when a 3.0 image is available.

## Health checks

Ranger's `ranger.sh` starts the server even when first-boot setup fails. An HTTP check alone can therefore pass on a
broken install. The chart's startup probe also requires the `/opt/ranger/.setupDone` marker, which the image writes only
after `setup.sh` succeeds. A pod with a wrong database password stays `Ready=0/1`, and its logs show
`Ranger Admin Setup Script didn't complete proper execution`.

## Exposing the UI

The chart can render an Ingress, an HTTPRoute (Gateway API), both, or neither. Enable one or both in your overlay:

- `ingress.enabled` for an ingress controller such as ingress-nginx.
- `httpRoute.enabled` with `httpRoute.parentRefs` for a Gateway API controller. Requires the Gateway API CRDs.

With `externalUrl` set, the chart writes that URL to `policymgr_external_url`. Otherwise it derives the URL from the
first Ingress host, then the first HTTPRoute hostname, then the in-cluster Service.

## Scaling

Ranger Admin keeps web sessions in pod memory. With `replicaCount` above 1, a browser must always reach the same pod.
Either:

- Turn on cookie affinity at your ingress controller. For ingress-nginx:

  ```yaml
  ingress:
    annotations:
      nginx.ingress.kubernetes.io/affinity: cookie
      nginx.ingress.kubernetes.io/session-cookie-name: ranger-affinity
  ```

- Or set `service.sessionAffinity: ClientIP`. This helps in-cluster callers only.

Use `strategy: {type: RollingUpdate, rollingUpdate: {maxUnavailable: 0, maxSurge: 1}}` and enable
`podDisruptionBudget` when you run more than one replica. Keep `Recreate` for one replica. Multi-replica
deployments are not yet tested in this chart.

## Demo services

`demoServices.enabled` is `false` by default. The image's `ranger.sh` always runs `create-ranger-services.py` after
first boot, and that script creates demo services with default passwords. With the default, the chart replaces the
script with a no-op. This is a workaround for the image, not a standard pattern. The Ranger project could make this
step configurable, and that would remove the workaround.

To create your own services on first boot, set `demoServices.enabled: true` and mount your script:

```yaml
extraVolumes:
  - name: ranger-services
    configMap:
      name: my-ranger-services
extraVolumeMounts:
  - name: ranger-services
    mountPath: /home/ranger/scripts/create-ranger-services.py
    subPath: create-ranger-services.py
```

## Extending without patching the chart

- **Environment and files.** `extraEnv`, `extraEnvFrom`, `extraVolumes`, `extraVolumeMounts`, `extraInitContainers`
  and the scheduling fields cover container-level extensions.
- **Config files.** To replace a file in the image, such as `ranger-admin-site.xml` (for example, to enable policy
  deltas), mount it with `extraVolumeMounts`.
- **Companion resources.** Deploy resources such as `ExternalSecret`, `NetworkPolicy`, `ServiceMonitor` or Gateway
  policies alongside the chart release in your overlay or GitOps setup.

## Known limits

- Only the 2.8 and 2.9 startup path is implemented. Ranger 3.0 needs a separate configuration path.
- `jvm.maxHeap` rewrites `ranger-admin-services.sh` inside the image when the container starts. It is best-effort
  and logs a warning if the image layout differs.
- The `[E] 'setup_mode' not found` line in the logs comes from the image. It is harmless, and the image logs it on
  a stock install too.
- Only PostgreSQL and MySQL are supported.
- Multi-replica behavior, a PodDisruptionBudget, and a NetworkPolicy have not been tested.

## Testing

```bash
helm lint --strict charts/ranger
helm template ranger charts/ranger -f values-prod.yaml > /dev/null
helm install ranger charts/ranger -n ranger --create-namespace -f values-test.yaml
helm test ranger -n ranger
```

## Values

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| affinity | object | `{}` | Affinity rules for the pods. |
| database.existingSecret | string | `""` | Name of an existing Secret in the release namespace that holds the database password under the key DB_PASSWORD. Preferred over password. |
| database.flavor | string | `"POSTGRES"` | Database flavor: POSTGRES or MYSQL. The database and user must exist before the first boot. |
| database.host | string | `""` | Database host name. |
| database.name | string | `""` | Database name. |
| database.password | string | `""` | Database password, stored in a chart-managed Secret. Use existingSecret in production, because this value ends up in the Helm release history. |
| database.port | string | `""` | Database port. Empty uses 5432 for POSTGRES and 3306 for MYSQL. |
| database.setupMode | string | `""` | Set to SeparateDBA when a DBA has already created the database and its schema objects, so that Ranger skips its own DBA steps. Empty keeps the default behavior. |
| database.user | string | `""` | Database user. The user needs to own the database, or hold CREATE on its schema, so that Ranger can run the schema migration on first boot. |
| demoServices.enabled | bool | `false` | Let the image create its demo services (dev_hdfs, dev_hive, ...) on first boot. They use default passwords. Keep this false outside a local test. When false, the chart replaces the image's create-ranger-services.py with a no-op. |
| externalUrl | string | `""` | Public base URL of Ranger Admin, written to install.properties as policymgr_external_url and used in links and notifications. Empty derives it from the first ingress host (https when TLS is set), else from the first HTTPRoute hostname (https), else from the in-cluster Service. |
| extraEnv | list | `[]` | Extra environment variables for the Ranger Admin container. |
| extraEnvFrom | list | `[]` | Extra envFrom sources for the Ranger Admin container. |
| extraInitContainers | list | `[]` | Extra init containers. They run after the install.properties render step. |
| extraVolumeMounts | list | `[]` | Extra volume mounts for the Ranger Admin container. A common use is mounting your own create-ranger-services.py over /home/ranger/scripts/create-ranger-services.py (with demoServices.enabled=true), or a full ranger-admin-site.xml over the one in the image. |
| extraVolumes | list | `[]` | Extra volumes for the pods. Combine with extraVolumeMounts. |
| fullnameOverride | string | `""` | Overrides the full resource name. Use it when the release name must not appear in the names. |
| httpRoute.annotations | object | `{}` | Annotations added to the HTTPRoute. |
| httpRoute.enabled | bool | `false` | Create a Gateway API HTTPRoute for the UI. Needs the Gateway API CRDs and a Gateway controller. Can be used with or instead of the Ingress. |
| httpRoute.hostnames | list | `[]` | Hostnames the route answers for. Optional in the Gateway API. |
| httpRoute.parentRefs | list | `[]` | Gateways the route attaches to. Required when httpRoute.enabled is true. |
| image.digest | string | `""` | Image digest, in the form sha256:... . When set, it is appended to the tag and pins the exact image. |
| image.pullPolicy | string | `"IfNotPresent"` | Image pull policy. |
| image.repository | string | `"apache/ranger"` | Image repository. The official image is published by the Apache Ranger project on Docker Hub. |
| image.tag | string | `"2.8.0"` | Image tag. Ranger 2.8.x and 2.9.x use the same startup contract, which this chart targets. See the README for the compatibility matrix. |
| imagePullSecrets | list | `[]` | Secrets used to pull the image from a private registry. |
| ingress.annotations | object | `{}` | Annotations added to the Ingress. For ingress-nginx cookie affinity, use nginx.ingress.kubernetes.io/affinity: cookie. |
| ingress.className | string | `""` | IngressClass name, for example nginx. Empty uses the cluster default. |
| ingress.enabled | bool | `false` | Create an Ingress for the UI. Requires an ingress controller. |
| ingress.hosts | list | `[]` | Hosts served by the Ingress. Required when ingress.enabled is true. Each host gets a "/" path to the Ranger Service. |
| ingress.tls | list | `[]` | TLS settings for the Ingress. |
| jvm.maxHeap | string | `""` | Maximum heap for Ranger Admin, such as 3g. Empty keeps the image default (1g). The 2.8 and 2.9 images hardcode this value in ranger-admin-services.sh, and the chart rewrites that line at container start. Keep resources.limits.memory well above this value. |
| nameOverride | string | `""` | Overrides the chart name used in resource names. |
| nodeSelector | object | `{}` | Node selector for the pods. |
| podAnnotations | object | `{}` | Annotations added to the pods. |
| podDisruptionBudget.enabled | bool | `false` | Create a PodDisruptionBudget. Only useful with replicaCount > 1. |
| podDisruptionBudget.minAvailable | int | `1` | Minimum available pods. Must be lower than replicaCount. |
| podLabels | object | `{}` | Labels added to the pods. |
| podSecurityContext | object | `{}` | Pod-level security context. |
| probes.liveness | object | `{"failureThreshold":5,"periodSeconds":30,"timeoutSeconds":5}` | Liveness probe timings. It checks the login page. |
| probes.readiness | object | `{"failureThreshold":3,"periodSeconds":10,"timeoutSeconds":5}` | Readiness probe timings. It checks the login page. |
| probes.startup | object | `{"failureThreshold":60,"periodSeconds":10,"timeoutSeconds":5}` | Startup probe timings. The probe passes only after the first-boot setup has completed and the login page answers. 60 x 10s allows about 10 minutes. |
| replicaCount | int | `1` | Number of Ranger Admin pods. Ranger keeps UI sessions in pod memory, so with more than one replica each browser must reach the same pod: enable cookie affinity on the ingress or HTTPRoute, or set service.sessionAffinity. |
| resources | object | `{"limits":{"cpu":"2","memory":"4Gi"},"requests":{"cpu":"500m","memory":"2Gi"}}` | Resource requests and limits for the Ranger Admin container. Keep memory limits above jvm.maxHeap. |
| securityContext | object | `{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}` | Container-level security context, applied to the init and Ranger Admin containers. |
| service.annotations | object | `{}` | Annotations added to the Service. |
| service.port | int | `6080` | Service port. It must match the port Ranger Admin listens on inside the container (6080). |
| service.sessionAffinity | string | `"None"` | Session affinity: None or ClientIP. ClientIP pins one caller IP to one pod. It helps in-cluster callers only, because browsers behind an ingress or gateway need cookie affinity there. |
| service.sessionAffinityConfig | object | `{}` | Session affinity settings, used with sessionAffinity: ClientIP. |
| service.type | string | `"ClusterIP"` | Service type. |
| serviceAccount.annotations | object | `{}` | Annotations for the ServiceAccount, such as a cloud identity role. |
| serviceAccount.create | bool | `true` | Create a ServiceAccount for the pods. |
| serviceAccount.name | string | `""` | ServiceAccount name. Empty uses the release's full name. |
| strategy | object | `{"type":"Recreate"}` | Deployment strategy. Recreate suits one replica, because first boot runs the schema migration and two pods must not run it at once. With replicaCount > 1 use RollingUpdate with maxUnavailable 0. |
| tolerations | list | `[]` | Tolerations for the pods. |
| topologySpreadConstraints | list | `[]` | Topology spread constraints for the pods. Useful with replicaCount > 1. |
