{{- define "bt.labels" -}}
app.kubernetes.io/part-of: bus-tracker
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "bt.image" -}}
{{ .Values.image.repository }}:{{ .Values.image.tag }}
{{- end }}

{{/* Env every pipeline container gets. */}}
{{- define "bt.env" -}}
- name: KAFKA_BOOTSTRAP
  value: {{ .Values.kafkaBootstrap | quote }}
- name: REDIS_URL
  value: redis://redis:6379/0
- name: METRICS_PORT
  value: "9100"
{{- if .Values.dynamodbEndpoint }}
- name: DYNAMODB_ENDPOINT
  value: {{ .Values.dynamodbEndpoint | quote }}
{{- end }}
{{- range $k, $v := .Values.extraEnv }}
- name: {{ $k }}
  value: {{ $v | quote }}
{{- end }}
{{- end }}

{{- define "bt.envFrom" -}}
{{- if .Values.awsConfigMap }}
envFrom:
  - configMapRef:
      name: {{ .Values.awsConfigMap }}
{{- end }}
{{- end }}

{{/* Liveness and readiness hit the metrics server, which only answers once the
     service loop has started (see busdelay/metrics.py). */}}
{{- define "bt.probes" -}}
ports:
  - name: metrics
    containerPort: 9100
readinessProbe:
  httpGet: {path: /healthz, port: metrics}
  periodSeconds: 10
livenessProbe:
  httpGet: {path: /healthz, port: metrics}
  initialDelaySeconds: 30
  periodSeconds: 20
  failureThreshold: 3
{{- end }}

{{- define "bt.securityContext" -}}
securityContext:
  runAsNonRoot: true
  runAsUser: 10001
  allowPrivilegeEscalation: false
  readOnlyRootFilesystem: true
  capabilities: {drop: [ALL]}
{{- end }}

{{- define "bt.loaderPod" -}}
restartPolicy: OnFailure
containers:
  - name: load-schedule
    image: {{ include "bt.image" . }}
    imagePullPolicy: {{ .Values.image.pullPolicy }}
    command: ["python", "-m", "busdelay.load_schedule", "--url", {{ .Values.gtfsStaticUrl | quote }}]
    env:
      {{- include "bt.env" . | nindent 6 }}
    resources:
      requests: {cpu: 200m, memory: 512Mi}
      limits: {memory: 2Gi}
    {{- include "bt.securityContext" . | nindent 4 }}
    volumeMounts:
      - {name: tmp, mountPath: /tmp}
volumes:
  - name: tmp
    emptyDir: {}
{{- end }}
