{{- /*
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
*/ -}}

{{/* Chart name, limited to the 63-character DNS label length. */}}
{{- define "ranger.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Fully qualified app name. Avoids repeating the chart name when the release name already contains it. */}}
{{- define "ranger.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/* Chart name and version, as used in the helm.sh/chart label. */}}
{{- define "ranger.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/* Selector labels. These must stay stable across upgrades, so keep version information out of them. */}}
{{- define "ranger.selectorLabels" -}}
app.kubernetes.io/name: {{ include "ranger.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* Standard labels for every object. */}}
{{- define "ranger.labels" -}}
helm.sh/chart: {{ include "ranger.chart" . }}
{{ include "ranger.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/* Service account the pod runs as. */}}
{{- define "ranger.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "ranger.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/* Image reference. */}}
{{- define "ranger.image" -}}
{{- if .Values.image.digest -}}
{{- printf "%s:%s@%s" .Values.image.repository (toString .Values.image.tag) .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository (toString .Values.image.tag) -}}
{{- end -}}
{{- end -}}

{{/* Name of the chart-managed Secret, used when no existingSecret is given. */}}
{{- define "ranger.credentialsSecret" -}}
{{- printf "%s-credentials" (include "ranger.fullname" .) -}}
{{- end -}}

{{/* Secret that holds DB_PASSWORD. */}}
{{- define "ranger.dbSecretName" -}}
{{- if .Values.database.existingSecret -}}
{{- .Values.database.existingSecret -}}
{{- else -}}
{{- include "ranger.credentialsSecret" . -}}
{{- end -}}
{{- end -}}

{{/* Database port: explicit value, or the default for the flavor. */}}
{{- define "ranger.dbPort" -}}
{{- if .Values.database.port -}}
{{- .Values.database.port -}}
{{- else if eq .Values.database.flavor "MYSQL" -}}
{{- 3306 -}}
{{- else -}}
{{- 5432 -}}
{{- end -}}
{{- end -}}

{{/* JDBC driver path inside the image, matching the image's /usr/share/java layout. */}}
{{- define "ranger.connectorJar" -}}
{{- if eq .Values.database.flavor "MYSQL" -}}
/usr/share/java/mysql-connector.jar
{{- else -}}
/usr/share/java/postgresql.jar
{{- end -}}
{{- end -}}

{{/* Public URL of Ranger Admin. */}}
{{- define "ranger.externalUrl" -}}
{{- if .Values.externalUrl -}}
{{- .Values.externalUrl -}}
{{- else if .Values.ingress.enabled -}}
{{- $scheme := "http" -}}
{{- if .Values.ingress.tls -}}
{{- $scheme = "https" -}}
{{- end -}}
{{- printf "%s://%s" $scheme (index .Values.ingress.hosts 0).host -}}
{{- else if and .Values.httpRoute.enabled (first .Values.httpRoute.hostnames) -}}
{{- printf "https://%s" (first .Values.httpRoute.hostnames) -}}
{{- else -}}
{{- printf "http://%s:%v" (include "ranger.fullname" .) .Values.service.port -}}
{{- end -}}
{{- end -}}

{{/* Fails early on values that would produce a broken install. Renders nothing. */}}
{{- define "ranger.validate" -}}
{{- if lt (int .Values.replicaCount) 1 -}}
{{- fail (printf "replicaCount must be at least 1, got %v" .Values.replicaCount) -}}
{{- end -}}
{{- if not .Values.image.repository -}}
{{- fail "image.repository is required" -}}
{{- end -}}
{{- if not .Values.image.tag -}}
{{- fail "image.tag is required" -}}
{{- end -}}
{{- if and .Values.image.digest (not (regexMatch "^sha256:[a-f0-9]{64}$" .Values.image.digest)) -}}
{{- fail (printf "image.digest %q must match sha256:<64 hex chars>" .Values.image.digest) -}}
{{- end -}}
{{- if not (has .Values.image.pullPolicy (list "Always" "IfNotPresent" "Never")) -}}
{{- fail (printf "image.pullPolicy must be Always, IfNotPresent or Never, got %q" .Values.image.pullPolicy) -}}
{{- end -}}
{{- if not (has .Values.service.type (list "ClusterIP" "NodePort" "LoadBalancer")) -}}
{{- fail (printf "service.type must be ClusterIP, NodePort or LoadBalancer, got %q" .Values.service.type) -}}
{{- end -}}
{{- if or (lt (int .Values.service.port) 1) (gt (int .Values.service.port) 65535) -}}
{{- fail (printf "service.port must be between 1 and 65535, got %v" .Values.service.port) -}}
{{- end -}}
{{- if not (has .Values.service.sessionAffinity (list "None" "ClientIP")) -}}
{{- fail (printf "service.sessionAffinity must be None or ClientIP, got %q" .Values.service.sessionAffinity) -}}
{{- end -}}
{{- if not (has .Values.database.flavor (list "POSTGRES" "MYSQL")) -}}
{{- fail (printf "database.flavor must be POSTGRES or MYSQL, got %q" .Values.database.flavor) -}}
{{- end -}}
{{- if not .Values.database.host -}}
{{- fail "database.host is required" -}}
{{- end -}}
{{- if and .Values.database.port (or (lt (int .Values.database.port) 1) (gt (int .Values.database.port) 65535)) -}}
{{- fail (printf "database.port must be between 1 and 65535, got %v" .Values.database.port) -}}
{{- end -}}
{{- if not .Values.database.name -}}
{{- fail "database.name is required" -}}
{{- end -}}
{{- if not .Values.database.user -}}
{{- fail "database.user is required" -}}
{{- end -}}
{{- if not (has .Values.database.setupMode (list "" "SeparateDBA")) -}}
{{- fail (printf "database.setupMode must be empty or SeparateDBA, got %q" .Values.database.setupMode) -}}
{{- end -}}
{{- if not (or .Values.database.existingSecret .Values.database.password) -}}
{{- fail "set database.existingSecret (key DB_PASSWORD) or database.password" -}}
{{- end -}}
{{- if .Values.ingress.enabled -}}
{{- if not .Values.ingress.hosts -}}
{{- fail "ingress.enabled needs at least one entry in ingress.hosts" -}}
{{- end -}}
{{- range .Values.ingress.hosts -}}
{{- if not .host -}}
{{- fail "each entry in ingress.hosts must set host" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if .Values.httpRoute.enabled -}}
{{- if not .Values.httpRoute.parentRefs -}}
{{- fail "httpRoute.enabled needs at least one entry in httpRoute.parentRefs" -}}
{{- end -}}
{{- range .Values.httpRoute.parentRefs -}}
{{- if not .name -}}
{{- fail "each entry in httpRoute.parentRefs must set name" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if and .Values.podDisruptionBudget.enabled (le (int .Values.replicaCount) (int .Values.podDisruptionBudget.minAvailable)) -}}
{{- fail "podDisruptionBudget.minAvailable must be lower than replicaCount, or node drains are blocked" -}}
{{- end -}}
{{- if and .Values.jvm.maxHeap (not (regexMatch "^[0-9]+[mMgG]$" (toString .Values.jvm.maxHeap))) -}}
{{- fail (printf "jvm.maxHeap %q must look like 512m or 3g" (toString .Values.jvm.maxHeap)) -}}
{{- end -}}
{{- end -}}
