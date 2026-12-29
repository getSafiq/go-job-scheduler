package api

import (
	"encoding/json"
	"errors"
	"html/template"
	"net/http"
	"time"

	"github.com/getSafiq/go-job-scheduler/internal/scheduler"
)

var statusPageTmpl = template.Must(template.New("status").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <meta http-equiv="refresh" content="10">
  <title>Go Job Scheduler — Status</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; margin: 2rem; background: #0f172a; color: #e2e8f0; }
    h1, h2 { color: #f8fafc; }
    .badge { display: inline-block; padding: 0.25rem 0.65rem; border-radius: 9999px; font-size: 0.85rem; font-weight: 600; }
    .leader { background: #16a34a; color: #fff; }
    .standby { background: #475569; color: #fff; }
    .ok { color: #4ade80; font-weight: 600; }
    .fail { color: #f87171; font-weight: 600; }
    table { width: 100%; border-collapse: collapse; margin: 1rem 0 2rem; background: #1e293b; border-radius: 8px; overflow: hidden; }
    th, td { text-align: left; padding: 0.7rem 0.9rem; border-bottom: 1px solid #334155; font-size: 0.92rem; }
    th { background: #0f172a; color: #94a3b8; text-transform: uppercase; font-size: 0.78rem; letter-spacing: 0.04em; }
    code { background: #334155; padding: 0.15rem 0.35rem; border-radius: 4px; }
  </style>
</head>
<body>
  <h1>Distributed Job Scheduler</h1>
  <p>
    Node: <code>{{.Leader.NodeID}}</code> &nbsp;
    {{if .Leader.IsLeader}}<span class="badge leader">LEADER</span>{{else}}<span class="badge standby">STANDBY (Leader: {{.Leader.LeaderID}})</span>{{end}}
  </p>

  <h2>Scheduled Jobs ({{len .Jobs}})</h2>
  <table>
    <thead><tr><th>ID</th><th>Name</th><th>Schedule</th><th>Webhook</th><th>Retries</th><th>Next Run (UTC)</th><th>Last Status</th></tr></thead>
    <tbody>
      {{range .Jobs}}
      <tr>
        <td><code>{{.ID}}</code></td>
        <td>{{.Name}}</td>
        <td><code>{{.Schedule}}</code>{{if .Timezone}} ({{.Timezone}}){{end}}</td>
        <td>{{.WebhookURL}}</td>
        <td>{{.MaxRetries}}</td>
        <td>{{.NextRun.Format "2006-01-02 15:04:05"}}</td>
        <td class="{{if eq .LastStatus "succeeded"}}ok{{else if eq .LastStatus "failed"}}fail{{end}}">{{.LastStatus}}</td>
      </tr>
      {{else}}
      <tr><td colspan="7">No jobs registered yet. POST to <code>/api/v1/jobs</code> to create one.</td></tr>
      {{end}}
    </tbody>
  </table>

  <h2>Recent Executions ({{len .Runs}})</h2>
  <table>
    <thead><tr><th>Run ID</th><th>Job</th><th>Node</th><th>Attempt</th><th>Status</th><th>Duration</th><th>Finished (UTC)</th></tr></thead>
    <tbody>
      {{range .Runs}}
      <tr>
        <td><code>{{.RunID}}</code></td>
        <td>{{.JobName}}</td>
        <td><code>{{.NodeID}}</code></td>
        <td>{{.Attempt}}</td>
        <td class="{{if eq .Status "succeeded"}}ok{{else}}fail{{end}}">{{.Status}}</td>
        <td>{{.DurationMs}} ms</td>
        <td>{{.FinishedAt.Format "2006-01-02 15:04:05"}}</td>
      </tr>
      {{else}}
      <tr><td colspan="7">No executions recorded yet.</td></tr>
      {{end}}
    </tbody>
  </table>
</body>
</html>`))

// NewRouter creates the REST API and web status page handler.
func NewRouter(sched *scheduler.Scheduler) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		data := struct {
			Leader scheduler.LeaderInfo
			Jobs   []scheduler.Job
			Runs   []scheduler.RunRecord
		}{
			Leader: sched.LeaderStatus(r.Context()),
			Jobs:   sched.ListJobs(),
			Runs:   sched.ListRuns("", 25),
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_ = statusPageTmpl.Execute(w, data)
	})

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("GET /api/v1/leader", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, sched.LeaderStatus(r.Context()))
	})

	mux.HandleFunc("GET /api/v1/jobs", func(w http.ResponseWriter, _ *http.Request) {
		jobs := sched.ListJobs()
		writeJSON(w, http.StatusOK, map[string]any{"jobs": jobs, "count": len(jobs)})
	})

	mux.HandleFunc("POST /api/v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Name           string `json:"name"`
			Schedule       string `json:"schedule"`
			Timezone       string `json:"timezone"`
			WebhookURL     string `json:"webhook_url"`
			Payload        string `json:"payload"`
			MaxRetries     int    `json:"max_retries"`
			RetryBackoffMs int64  `json:"retry_backoff_ms"`
			TimeoutMs      int64  `json:"timeout_ms"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
			return
		}
		created, err := sched.AddJob(scheduler.Job{
			Name:         body.Name,
			Schedule:     body.Schedule,
			Timezone:     body.Timezone,
			WebhookURL:   body.WebhookURL,
			Payload:      body.Payload,
			MaxRetries:   body.MaxRetries,
			RetryBackoff: time.Duration(body.RetryBackoffMs) * time.Millisecond,
			Timeout:      time.Duration(body.TimeoutMs) * time.Millisecond,
		})
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusCreated, created)
	})

	mux.HandleFunc("GET /api/v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		job, err := sched.GetJob(id)
		if errors.Is(err, scheduler.ErrJobNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"job":  job,
			"runs": sched.ListRuns(id, 20),
		})
	})

	mux.HandleFunc("DELETE /api/v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		if err := sched.DeleteJob(r.PathValue("id")); errors.Is(err, scheduler.ErrJobNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("POST /api/v1/jobs/{id}/trigger", func(w http.ResponseWriter, r *http.Request) {
		rec, err := sched.TriggerNow(r.Context(), r.PathValue("id"))
		if errors.Is(err, scheduler.ErrJobNotFound) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, rec)
	})

	mux.HandleFunc("GET /api/v1/runs", func(w http.ResponseWriter, _ *http.Request) {
		runs := sched.ListRuns("", 50)
		writeJSON(w, http.StatusOK, map[string]any{"runs": runs, "count": len(runs)})
	})

	return mux
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
