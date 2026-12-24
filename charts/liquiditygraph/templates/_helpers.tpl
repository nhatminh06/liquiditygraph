{{- define "lg.labels" -}}
app.kubernetes.io/name: liquiditygraph
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/managed-by: Helm
{{- end -}}
{{- define "lg.selector" -}}
app.kubernetes.io/name: liquiditygraph
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}
{{- define "lg.security" -}}
allowPrivilegeEscalation: false
capabilities:
  drop: [ALL]
seccompProfile:
  type: RuntimeDefault
runAsNonRoot: true
readOnlyRootFilesystem: true
{{- end -}}
