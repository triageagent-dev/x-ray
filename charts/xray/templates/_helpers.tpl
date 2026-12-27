{{/*
xray container args — a plain list driven from .Values.args: add/remove/reorder
flags by editing values.yaml. The only conditionals are the switches below
(dev, voice.sessionResumption, voice.contextTriggerTokens and
voice.contextTargetTokens), each appending one flag.
*/}}
{{/* More than one replica of the memory server, the only one with --leader-elect and the mesh (ADR-068); `xray graph …` (serve, serve-snapshots) defines neither, so `args` must not contain the element `graph`. */}}
{{- define "xray.replicated" -}}
{{- if and (gt (int (.Values.replicaCount | default 1)) 1) (not (has "graph" .Values.args)) }}true{{- end -}}
{{- end -}}

{{/* `xray graph serve-snapshots` whose replicas share the tenants (ADR-073). */}}
{{- define "xray.sharded" -}}
{{- if (.Values.shards | default dict).enabled -}}
{{- $args := join " " .Values.args -}}
{{- if not (and (has "serve-snapshots" .Values.args) (regexMatch "(^| )--?store[= ]cells( |$)" $args) (regexMatch "(^| )--?require-token( |$|=true)" $args)) -}}
{{- fail "shards.enabled is for `xray graph serve-snapshots` with -store=cells and -require-token" -}}
{{- end -}}
true
{{- end -}}
{{- end -}}

{{/* `xray graph serve-snapshots` that takes notes (a store, or -writable) keeps them in one process unless its replicas share them: a second one would answer from an old copy (ADR-071). */}}
{{- define "xray.oneReplicaOnly" -}}
{{- if and (gt (int (.Values.replicaCount | default 1)) 1) (not (include "xray.sharded" .)) (has "graph" .Values.args) (regexMatch "(^| )--?(store(-path)?[= ]|writable( |$|=true))" (join " " .Values.args)) -}}
{{- fail "replicaCount must be 1: `xray graph serve-snapshots` with -store, -store-path or -writable keeps the notes in the memory of one process. For more than one, set shards.enabled (with -store=cells). Otherwise a second replica answers from an old copy; set strategy.type to Recreate too, so that an update runs no two at once." -}}
{{- end -}}
{{- end -}}

{{- define "xray.meshPort" -}}
{{- if include "xray.sharded" . -}}{{ (.Values.shards | default dict).meshPort | default 8087 }}{{- else -}}{{ (.Values.mesh | default dict).port | default 8085 }}{{- end -}}
{{- end -}}

{{/* The replica mesh (ADR-068): on by itself above one replica, or with mesh.enabled. dig-safe: an upgrade with --reuse-values may carry values that predate the key. */}}
{{- define "xray.mesh" -}}
{{- $mesh := .Values.mesh | default dict -}}
{{- if or $mesh.enabled (include "xray.replicated" .) (include "xray.sharded" .) }}true{{- end -}}
{{- end -}}

{{/* HTTPS on the main port of `xray graph serve-snapshots`, the only server with -tls-dir. */}}
{{- define "xray.serverTLS" -}}
{{- $tls := .Values.serverTLS | default dict -}}
{{- if $tls.secretName -}}
{{- if not (has "serve-snapshots" .Values.args) }}{{ fail "serverTLS.secretName is for `xray graph serve-snapshots`; put TLS in front of `xray serve` with the ingress or a gateway" }}{{ end -}}
true
{{- end -}}
{{- end -}}

{{- define "xray.containerArgs" -}}
{{- toYaml .Values.args }}
{{- if include "xray.serverTLS" . }}
- -tls-dir=/etc/xray/tls
- -health-addr=:{{ .Values.serverTLS.healthPort | default 8086 }}
{{- if .Values.serverTLS.requireClientCert }}
- -tls-require-client-cert
{{- end }}
{{- end }}
{{- if .Values.dev }}
- --dev
{{- end }}
{{- if or .Values.leaderElect (include "xray.replicated" .) }}
- --leader-elect
{{- end }}
{{- if include "xray.sharded" . }}
- -shards
- -shard-readers={{ .Values.shards.readers | default 1 }}
- -tenant-maps=0
{{- end }}
{{- if include "xray.mesh" . }}
- --mesh-tls-dir=/etc/xray/mesh-tls
- --mesh-address=:{{ include "xray.meshPort" . }}
- --mesh-port={{ include "xray.meshPort" . }}
- --mesh-service={{ .Release.Name }}-mesh.{{ .Values.namespace }}.svc
{{- end }}
{{- if .Values.voice.sessionResumption }}
- --voice-session-resumption
{{- end }}
{{- if .Values.voice.contextTriggerTokens }}
- --voice-context-trigger-tokens={{ .Values.voice.contextTriggerTokens | int }}
{{- end }}
{{- if .Values.voice.contextTargetTokens }}
- --voice-context-target-tokens={{ .Values.voice.contextTargetTokens | int }}
{{- end }}
{{- end -}}

{{/*
xray container env, generated from values.
*/}}
{{- define "xray.containerEnv" -}}
# The Lease identity of --leader-elect: a pod's own name.
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: POD_NAMESPACE
  valueFrom:
    fieldRef:
      fieldPath: metadata.namespace
{{- if .Values.github.secretName }}
- name: GITHUB_CLIENT_ID
  valueFrom:
    secretKeyRef:
      name: {{ .Values.github.secretName }}
      key: GITHUB_CLIENT_ID
- name: GITHUB_CLIENT_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ .Values.github.secretName }}
      key: GITHUB_CLIENT_SECRET
{{- end }}
{{- if .Values.azure.secretName }}
- name: AZURE_CLIENT_ID
  valueFrom:
    secretKeyRef:
      name: {{ .Values.azure.secretName }}
      key: AZURE_CLIENT_ID
- name: AZURE_CLIENT_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ .Values.azure.secretName }}
      key: AZURE_CLIENT_SECRET
- name: AZURE_TENANT_ID
  valueFrom:
    secretKeyRef:
      name: {{ .Values.azure.secretName }}
      key: AZURE_TENANT_ID
{{- end }}
{{- if .Values.google.secretName }}
- name: GOOGLE_CLIENT_ID
  valueFrom:
    secretKeyRef:
      name: {{ .Values.google.secretName }}
      key: GOOGLE_CLIENT_ID
- name: GOOGLE_CLIENT_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ .Values.google.secretName }}
      key: GOOGLE_CLIENT_SECRET
- name: GOOGLE_DOMAIN
  valueFrom:
    secretKeyRef:
      name: {{ .Values.google.secretName }}
      key: GOOGLE_DOMAIN
      optional: true
{{- end }}
{{- if .Values.oidc.secretName }}
- name: OIDC_CLIENT_ID
  valueFrom:
    secretKeyRef:
      name: {{ .Values.oidc.secretName }}
      key: OIDC_CLIENT_ID
- name: OIDC_CLIENT_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ .Values.oidc.secretName }}
      key: OIDC_CLIENT_SECRET
- name: OIDC_ISSUER
  valueFrom:
    secretKeyRef:
      name: {{ .Values.oidc.secretName }}
      key: OIDC_ISSUER
{{- end }}
{{- if .Values.embedding.secretName }}
- name: EMBEDDING_API_KEY
  valueFrom:
    secretKeyRef:
      name: {{ .Values.embedding.secretName }}
      key: EMBEDDING_API_KEY
      optional: true
- name: EMBEDDING_HEADERS
  valueFrom:
    secretKeyRef:
      name: {{ .Values.embedding.secretName }}
      key: EMBEDDING_HEADERS
      optional: true
{{- end }}
{{- end -}}

{{/*
Container ports for the xray container, generated from values.
- http: always
- mcp (8083): only when MCP is enabled AND not served over OAuth on the main port
- metrics: only when metrics are enabled
*/}}
{{- define "xray.containerPorts" -}}
- name: http
  containerPort: {{ .Values.service.targetPort }}
{{- if include "xray.serverTLS" . }}
- name: health
  containerPort: {{ .Values.serverTLS.healthPort | default 8086 }}
{{- end }}
{{- if and .Values.mcp.enabled (not .Values.mcp.oauth.enabled) }}
- name: mcp
  containerPort: 8083
{{- end }}
{{- if .Values.metrics.enabled }}
- name: metrics
  containerPort: {{ .Values.metrics.port }}
{{- end }}
{{- if include "xray.mesh" . }}
- name: mesh
  containerPort: {{ include "xray.meshPort" . }}
{{- end }}
{{- end -}}

{{/*
llama.cpp embedder args — a plain list driven entirely from
.Values.embedding.sidecar.args. No conditionals: edit values.yaml.
*/}}
{{- define "xray.embedderArgs" -}}
{{- toYaml .Values.embedding.sidecar.args }}
{{- if .Values.embedding.sidecar.podOnly }}
- --host
- 127.0.0.1
{{- end }}
{{- /* As many threads as the CPU limit. By itself llama.cpp takes one for every second core of the node, and is throttled under a smaller limit: seconds for a text instead of a tenth. */}}
{{- $cpu := toString (((.Values.embedding.sidecar.resources | default dict).limits | default dict).cpu | default "") }}
{{- if and $cpu (not (has "--threads" .Values.embedding.sidecar.args)) }}
{{- $n := 1 }}
{{- if hasSuffix "m" $cpu }}{{ $n = max 1 (ceil (divf (float64 (trimSuffix "m" $cpu)) 1000.0) | int) }}{{ else }}{{ $n = max 1 (ceil (float64 $cpu) | int) }}{{ end }}
- --threads
- {{ $n | quote }}
{{- if not (has "--threads-batch" .Values.embedding.sidecar.args) }}
- --threads-batch
- {{ $n | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/* The embedder's probe. With podOnly it does not answer the kubelet, so the probe runs inside the container. */}}
{{- define "xray.embedderProbe" -}}
{{- if .Values.embedding.sidecar.podOnly -}}
exec:
  command: ["curl", "-sf", "-o", "/dev/null", "http://127.0.0.1:{{ .Values.embedding.sidecar.port }}/health"]
{{- else -}}
httpGet:
  path: /health
  port: embed
{{- end -}}
{{- end -}}
