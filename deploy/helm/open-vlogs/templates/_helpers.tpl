{{- define "ov.name" -}}
{{- $base := .Release.Name -}}
{{- if not (contains .Chart.Name $base) }}{{ $base = printf "%s-%s" $base .Chart.Name }}{{ end -}}
{{- if gt (len $base) 40 }}{{ printf "%s-%s" ($base | trunc 31 | trimSuffix "-") ($base | sha256sum | trunc 8) }}{{ else }}{{ $base }}{{ end -}}
{{- end -}}

{{- define "ov.roleName" -}}
{{- include "ov.name" .root -}}{{ if ne .role "single" }}-{{ .role }}{{ end }}
{{- end -}}

{{- define "ov.selector" -}}
app.kubernetes.io/name: open-vlogs
app.kubernetes.io/instance: {{ .root.Release.Name | quote }}
app.kubernetes.io/component: {{ .role | quote }}
{{- end -}}

{{- define "ov.labels" -}}
{{ include "ov.selector" . }}
app.kubernetes.io/managed-by: {{ .root.Release.Service | quote }}
app.kubernetes.io/version: {{ .root.Chart.AppVersion | quote }}
helm.sh/chart: {{ printf "%s-%s" .root.Chart.Name .root.Chart.Version | quote }}
{{- end -}}

{{- define "ov.image" -}}
{{- if .digest }}{{ printf "%s@%s" .repository .digest }}{{ else }}{{ printf "%s:%s" .repository .tag }}{{ end -}}
{{- end -}}

{{- define "ov.nodes" -}}
{{- $root := . -}}
{{- $name := include "ov.name" . -}}
{{- $nodes := list -}}
{{- range $i := until (int .Values.cluster.storageReplicas) -}}
{{- $nodes = append $nodes (printf "%s-storage-%d.%s-peer:9428" $name $i $name) -}}
{{- end -}}
{{- join "," $nodes -}}
{{- end -}}

{{- define "ov.claim" -}}
- metadata:
    name: data
  spec:
    accessModes: ["ReadWriteOnce"]
    {{- if .storageClassName }}
    storageClassName: {{ if eq .storageClassName "-" }}""{{ else }}{{ .storageClassName | quote }}{{ end }}
    {{- end }}
    resources:
      requests:
        storage: {{ .size | quote }}
{{- end -}}

{{- define "ov.pod" -}}
automountServiceAccountToken: {{ .discovery }}
{{- if .discovery }}
serviceAccountName: {{ include "ov.name" .root }}-agent
{{- end }}
terminationGracePeriodSeconds: 35
securityContext:
  runAsNonRoot: true
  runAsUser: 65532
  runAsGroup: 65532
  fsGroup: 65532
  fsGroupChangePolicy: OnRootMismatch
  seccompProfile:
    type: RuntimeDefault
nodeSelector:
  {{- merge (dict "kubernetes.io/os" "linux") .root.Values.nodeSelector | toYaml | nindent 2 }}
{{- with .root.Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with .root.Values.tolerations }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{- define "ov.container" -}}
securityContext:
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities:
    drop: ["ALL"]
resources:
  {{- .resources | toYaml | nindent 2 }}
{{- end -}}

{{- define "ov.probes" -}}
{{- $ctx := . -}}
{{- range $kind := list "startup" "liveness" "readiness" }}
{{ $kind }}Probe:
  {{- if $ctx.local }}
  exec:
    command:
      - /usr/local/bin/ovagent
      - -healthcheck
      - -httpListenAddr=127.0.0.1:9429
      {{- if ne $kind "readiness" }}
      - -healthcheck.liveness
      {{- end }}
  {{- else }}
  httpGet:
    path: {{ if eq $kind "readiness" }}/ready{{ else }}/health{{ end }}
    port: http
    scheme: {{ if $ctx.tls }}HTTPS{{ else }}HTTP{{ end }}
  {{- end }}
  periodSeconds: {{ if eq $kind "liveness" }}15{{ else }}5{{ end }}
  timeoutSeconds: 5
  failureThreshold: {{ if eq $kind "startup" }}60{{ else }}3{{ end }}
{{- end }}
{{- end -}}

{{- define "ov.tlsArgs" -}}
- -tls
- -tlsCertFile=/etc/open-vlogs/tls/tls.crt
- -tlsKeyFile=/etc/open-vlogs/tls/tls.key
{{- end -}}

{{- define "ov.tmpVolume" -}}
- name: tmp
  emptyDir:
    sizeLimit: 64Mi
{{- end -}}

{{- define "ov.mounts" -}}
- name: tmp
  mountPath: /tmp
{{- if .Values.security.tlsSecret }}
- name: tls
  mountPath: /etc/open-vlogs/tls
  readOnly: true
{{- end }}
{{- if .Values.security.tokenSecret }}
- name: tokens
  mountPath: /etc/open-vlogs/tokens
  readOnly: true
{{- end }}
{{- end -}}

{{- define "ov.secret" -}}
- name: {{ .volume }}
  secret:
    secretName: {{ .secret | quote }}
    defaultMode: 0440
    items:
      {{- range .keys }}
      - key: {{ . }}
        path: {{ . }}
      {{- end }}
{{- end -}}
