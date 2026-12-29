package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getSafiq/go-job-scheduler/internal/lock"
	"github.com/getSafiq/go-job-scheduler/internal/scheduler"
)

func TestCreateJobTimezone(t *testing.T) {
	sched := scheduler.New(scheduler.Config{}, lock.NewMemoryLock(), nil)
	router := NewRouter(sched)
	create := func(zone string) *httptest.ResponseRecorder {
		body := `{"name":"report","schedule":"@daily","timezone":"` + zone + `","webhook_url":"https://example.com/report"}`
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/jobs", strings.NewReader(body)))
		return w
	}

	w := create("Asia/Dhaka")
	var job struct {
		Timezone string    `json:"timezone"`
		NextRun  time.Time `json:"next_run"`
	}
	if w.Code != http.StatusCreated || json.Unmarshal(w.Body.Bytes(), &job) != nil {
		t.Fatalf("create: %d %s", w.Code, w.Body)
	}
	if job.Timezone != "Asia/Dhaka" || job.NextRun.UTC().Format("15:04") != "18:00" {
		t.Fatalf("expected midnight in Dhaka, got %+v", job)
	}
	if w := create("Unknown/Zone"); w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "timezone") {
		t.Fatalf("invalid timezone: %d %s", w.Code, w.Body)
	}
	if len(sched.ListJobs()) != 1 {
		t.Fatal("invalid timezone should not register a job")
	}
}

func TestRESTAPIAndWebStatusPage(t *testing.T) {
	var webhookHits atomic.Int32
	webhook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		webhookHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer webhook.Close()

	sched := scheduler.New(scheduler.Config{NodeID: "api-node"}, lock.NewMemoryLock(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := httptest.NewServer(NewRouter(sched))
	defer srv.Close()

	// Create job
	body, _ := json.Marshal(map[string]any{
		"name":        "nightly-report",
		"schedule":    "0 2 * * *",
		"webhook_url": webhook.URL,
		"max_retries": 1,
	})
	resp, err := http.Post(srv.URL+"/api/v1/jobs", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	var created scheduler.Job
	_ = json.NewDecoder(resp.Body).Decode(&created)
	resp.Body.Close()
	if resp.StatusCode != http.StatusCreated || created.ID == "" {
		t.Fatalf("expected 201 with ID, got %d (%+v)", resp.StatusCode, created)
	}

	// Trigger immediately
	tResp, err := http.Post(srv.URL+"/api/v1/jobs/"+created.ID+"/trigger", "application/json", nil)
	if err != nil {
		t.Fatal(err)
	}
	tResp.Body.Close()
	if tResp.StatusCode != http.StatusOK || webhookHits.Load() != 1 {
		t.Fatalf("expected trigger 200 and 1 webhook hit, got %d / %d", tResp.StatusCode, webhookHits.Load())
	}

	// Check HTML status page
	htmlResp, err := http.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	htmlBytes, _ := io.ReadAll(htmlResp.Body)
	htmlResp.Body.Close()
	if htmlResp.StatusCode != http.StatusOK || !strings.Contains(string(htmlBytes), "nightly-report") {
		t.Fatalf("expected status page to render job name")
	}
}
