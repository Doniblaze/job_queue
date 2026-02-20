package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/doniblaze/distributed-job-queue/pkg/job"
	"github.com/doniblaze/distributed-job-queue/pkg/producer"
)

type Server struct {
	client *producer.Client
	logger *slog.Logger
	mux    *http.ServeMux
}

func NewServer(client *producer.Client, logger *slog.Logger) *Server {
	s := &Server{
		client: client,
		logger: logger,
		mux:    http.NewServeMux(),
	}
	s.routes()
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) routes() {
	s.mux.HandleFunc("POST /api/v1/jobs", s.handleEnqueue)
	s.mux.HandleFunc("GET /api/v1/jobs/{id}", s.handleGetJob)
	s.mux.HandleFunc("GET /api/v1/queues/{queue}/stats", s.handleStats)
	s.mux.HandleFunc("GET /api/v1/queues/{queue}/dead", s.handleDeadLetterJobs)
	s.mux.HandleFunc("POST /api/v1/queues/{queue}/dead/{id}/retry", s.handleRetryDeadJob)
	s.mux.HandleFunc("DELETE /api/v1/queues/{queue}/dead", s.handlePurgeDeadLetterQueue)
	s.mux.HandleFunc("GET /api/v1/health", s.handleHealth)
}

type enqueueRequest struct {
	Type        string          `json:"type"`
	Queue       string          `json:"queue"`
	Payload     json.RawMessage `json:"payload"`
	Priority    *int            `json:"priority,omitempty"`
	DelayMs     *int64          `json:"delay_ms,omitempty"`
	MaxRetries  *int            `json:"max_retries,omitempty"`
	DeadlineISO *string         `json:"deadline,omitempty"`
}

type enqueueResponse struct {
	ID        string    `json:"id"`
	Queue     string    `json:"queue"`
	Type      string    `json:"type"`
	State     string    `json:"state"`
	Priority  int       `json:"priority"`
	CreatedAt time.Time `json:"created_at"`
}

type errorResponse struct {
	Error string `json:"error"`
	Code  int    `json:"code"`
}

func (s *Server) handleEnqueue(w http.ResponseWriter, r *http.Request) {
	var req enqueueRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid request body: "+err.Error())
		return
	}

	if req.Type == "" {
		s.writeError(w, http.StatusBadRequest, "job type is required")
		return
	}

	var opts []job.Option
	if req.Queue != "" {
		opts = append(opts, job.WithQueue(req.Queue))
	}
	if req.Priority != nil {
		opts = append(opts, job.WithPriority(job.Priority(*req.Priority)))
	}
	if req.MaxRetries != nil {
		opts = append(opts, job.WithMaxRetries(*req.MaxRetries))
	}
	if req.DeadlineISO != nil {
		t, err := time.Parse(time.RFC3339, *req.DeadlineISO)
		if err != nil {
			s.writeError(w, http.StatusBadRequest, "invalid deadline format, use RFC3339")
			return
		}
		opts = append(opts, job.WithDeadline(t))
	}

	var j *job.Job
	var err error

	if req.DelayMs != nil && *req.DelayMs > 0 {
		opts = append(opts, job.WithDelay(time.Duration(*req.DelayMs)*time.Millisecond))
		j, err = s.client.EnqueueScheduled(r.Context(), req.Type, req.Payload, opts...)
	} else {
		j, err = s.client.Enqueue(r.Context(), req.Type, req.Payload, opts...)
	}

	if err != nil {
		s.logger.Error("failed to enqueue job", slog.String("error", err.Error()))
		s.writeError(w, http.StatusInternalServerError, "failed to enqueue job")
		return
	}

	s.writeJSON(w, http.StatusCreated, enqueueResponse{
		ID:        j.ID,
		Queue:     j.Queue,
		Type:      j.Type,
		State:     string(j.State),
		Priority:  int(j.Priority),
		CreatedAt: j.CreatedAt,
	})
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	j, err := s.client.GetJob(r.Context(), id)
	if err != nil {
		s.writeError(w, http.StatusNotFound, "job not found")
		return
	}
	s.writeJSON(w, http.StatusOK, j)
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	queue := r.PathValue("queue")
	stats, err := s.client.Stats(r.Context(), queue)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to get stats")
		return
	}
	s.writeJSON(w, http.StatusOK, stats)
}

func (s *Server) handleDeadLetterJobs(w http.ResponseWriter, r *http.Request) {
	queue := r.PathValue("queue")
	limit, _ := strconv.ParseInt(r.URL.Query().Get("limit"), 10, 64)
	offset, _ := strconv.ParseInt(r.URL.Query().Get("offset"), 10, 64)
	if limit == 0 {
		limit = 20
	}

	entries, err := s.client.DeadLetterJobs(r.Context(), queue, limit, offset)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to get dead letter jobs")
		return
	}
	s.writeJSON(w, http.StatusOK, entries)
}

func (s *Server) handleRetryDeadJob(w http.ResponseWriter, r *http.Request) {
	queue := r.PathValue("queue")
	id := r.PathValue("id")

	if err := s.client.RetryDeadJob(r.Context(), queue, id); err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to retry dead job: "+err.Error())
		return
	}

	s.writeJSON(w, http.StatusOK, map[string]string{"status": "retried", "job_id": id})
}

func (s *Server) handlePurgeDeadLetterQueue(w http.ResponseWriter, r *http.Request) {
	queue := r.PathValue("queue")
	count, err := s.client.PurgeDeadLetterQueue(r.Context(), queue)
	if err != nil {
		s.writeError(w, http.StatusInternalServerError, "failed to purge dead letter queue")
		return
	}
	s.writeJSON(w, http.StatusOK, map[string]int64{"purged": count})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	s.writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		s.logger.Error("failed to write response", slog.String("error", err.Error()))
	}
}

func (s *Server) writeError(w http.ResponseWriter, status int, message string) {
	s.writeJSON(w, status, errorResponse{Error: message, Code: status})
}
