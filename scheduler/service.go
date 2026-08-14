package scheduler

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

var (
	ErrQueueNotFound     = errors.New("queue not found")
	ErrJobNotFound       = errors.New("job not found")
	ErrDuplicateRequest  = errors.New("duplicate request")
	ErrNoReadyJob        = errors.New("no ready job")
	ErrInvalidTransition = errors.New("invalid job transition")
	ErrLeaseExpired      = errors.New("lease expired")
	ErrLeaseMismatch     = errors.New("lease token mismatch")
)

type Service struct {
	mu        sync.RWMutex
	queues    map[string]Queue
	jobs      map[string]Job
	keys      map[string]string
	audit     []AuditEntry
	nextJob   int64
	nextAudit int64
}

func NewService() *Service {
	return &Service{queues: make(map[string]Queue), jobs: make(map[string]Job), keys: make(map[string]string)}
}

func (s *Service) RegisterQueue(name string, leaseDuration time.Duration, maxAttempts int) (Queue, error) {
	name = strings.TrimSpace(name)
	if name == "" || leaseDuration <= 0 || maxAttempts < 1 {
		return Queue{}, errors.New("name, positive lease duration, and max attempts are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.queues[name]; exists {
		return Queue{}, ErrDuplicateRequest
	}
	queue := Queue{Name: name, LeaseDuration: leaseDuration, MaxAttempts: maxAttempts}
	s.queues[name] = queue
	s.recordLocked(name, "", "queue_registered", time.Now().UTC())
	return queue, nil
}

func (s *Service) Submit(request SubmitRequest, now time.Time) (Job, error) {
	now = now.UTC()
	request.Queue = strings.TrimSpace(request.Queue)
	request.IdempotencyKey = strings.TrimSpace(request.IdempotencyKey)
	if request.Queue == "" || request.IdempotencyKey == "" || len(request.Payload) == 0 {
		return Job{}, errors.New("queue, idempotency key, and payload are required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.queues[request.Queue]; !ok {
		return Job{}, ErrQueueNotFound
	}
	key := request.Queue + "\x00" + request.IdempotencyKey
	if id, exists := s.keys[key]; exists {
		return cloneJob(s.jobs[id]), ErrDuplicateRequest
	}
	s.nextJob++
	id := fmt.Sprintf("job_%06d", s.nextJob)
	scheduled := request.ScheduledAt.UTC()
	if request.ScheduledAt.IsZero() || scheduled.Before(now) {
		scheduled = now
	}
	job := Job{ID: id, Queue: request.Queue, IdempotencyKey: request.IdempotencyKey, Payload: append([]byte(nil), request.Payload...), Priority: request.Priority, State: "queued", ScheduledAt: scheduled, AvailableAt: scheduled, CreatedAt: now, UpdatedAt: now}
	s.jobs[id] = job
	s.keys[key] = id
	s.recordLocked(job.Queue, job.ID, "submitted", now)
	return cloneJob(job), nil
}

func (s *Service) Claim(queueName, worker string, now time.Time) (Job, error) {
	queueName = strings.TrimSpace(queueName)
	worker = strings.TrimSpace(worker)
	if queueName == "" || worker == "" {
		return Job{}, errors.New("queue and worker are required")
	}
	now = now.UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	queue, ok := s.queues[queueName]
	if !ok {
		return Job{}, ErrQueueNotFound
	}
	s.reapExpiredLocked(now)
	ready := make([]Job, 0)
	for _, job := range s.jobs {
		if job.Queue == queueName && job.State == "queued" && !job.AvailableAt.After(now) {
			ready = append(ready, job)
		}
	}
	if len(ready) == 0 {
		return Job{}, ErrNoReadyJob
	}
	sort.Slice(ready, func(i, j int) bool {
		if ready[i].Priority != ready[j].Priority {
			return ready[i].Priority > ready[j].Priority
		}
		if !ready[i].AvailableAt.Equal(ready[j].AvailableAt) {
			return ready[i].AvailableAt.Before(ready[j].AvailableAt)
		}
		return ready[i].ID < ready[j].ID
	})
	job := ready[0]
	job.State = "leased"
	job.Attempts++
	job.LeaseOwner = worker
	job.LeaseToken = newToken()
	job.LeaseExpiresAt = now.Add(queue.LeaseDuration)
	job.UpdatedAt = now
	s.jobs[job.ID] = job
	s.recordLocked(job.Queue, job.ID, "claimed", now)
	return cloneJob(job), nil
}

func (s *Service) Heartbeat(id, token string, now time.Time, extension time.Duration) (Job, error) {
	if extension <= 0 {
		return Job{}, errors.New("positive extension is required")
	}
	now = now.UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	job, err := s.leasedJobLocked(id, token, now)
	if err != nil {
		return Job{}, err
	}
	base := job.LeaseExpiresAt
	if base.Before(now) {
		base = now
	}
	job.LeaseExpiresAt = base.Add(extension)
	job.UpdatedAt = now
	s.jobs[id] = job
	s.recordLocked(job.Queue, id, "heartbeat", now)
	return cloneJob(job), nil
}

func (s *Service) Complete(id, token string, now time.Time) (Job, error) {
	now = now.UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	if job.State == "succeeded" {
		return cloneJob(job), nil
	}
	job, err := s.validateLeaseLocked(job, token, now)
	if err != nil {
		return Job{}, err
	}
	job.State = "succeeded"
	clearLease(&job)
	job.UpdatedAt = now
	s.jobs[id] = job
	s.recordLocked(job.Queue, id, "completed", now)
	return cloneJob(job), nil
}

func (s *Service) Fail(id, token string, now time.Time, retryDelay time.Duration) (Job, error) {
	if retryDelay < 0 {
		return Job{}, errors.New("retry delay cannot be negative")
	}
	now = now.UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	job, err := s.validateLeaseLocked(job, token, now)
	if err != nil {
		return Job{}, err
	}
	queue := s.queues[job.Queue]
	if job.Attempts >= queue.MaxAttempts {
		job.State = "failed"
	} else {
		job.State = "queued"
		job.AvailableAt = now.Add(retryDelay)
	}
	clearLease(&job)
	job.UpdatedAt = now
	s.jobs[id] = job
	s.recordLocked(job.Queue, id, "failed", now)
	return cloneJob(job), nil
}

func (s *Service) Cancel(id string, now time.Time) (Job, error) {
	now = now.UTC()
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	if job.State == "cancelled" {
		return cloneJob(job), nil
	}
	if job.State == "succeeded" || job.State == "failed" {
		return Job{}, ErrInvalidTransition
	}
	job.State = "cancelled"
	clearLease(&job)
	job.UpdatedAt = now
	s.jobs[id] = job
	delete(s.keys, job.Queue+"\x00"+job.IdempotencyKey)
	s.recordLocked(job.Queue, id, "cancelled", now)
	return cloneJob(job), nil
}

func (s *Service) ReapExpired(now time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reapExpiredLocked(now.UTC())
}

func (s *Service) reapExpiredLocked(now time.Time) int {
	count := 0
	for id, job := range s.jobs {
		if job.State != "leased" || now.Before(job.LeaseExpiresAt) {
			continue
		}
		queue := s.queues[job.Queue]
		if job.Attempts >= queue.MaxAttempts {
			job.State = "failed"
		} else {
			job.State = "queued"
			job.AvailableAt = now
		}
		clearLease(&job)
		job.UpdatedAt = now
		s.jobs[id] = job
		s.recordLocked(job.Queue, id, "lease_expired", now)
		count++
	}
	return count
}

func (s *Service) Job(id string) (Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	return cloneJob(job), nil
}

func (s *Service) List(queueName, state, afterID string, limit int) []Job {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if limit < 1 || limit > 100 {
		limit = 50
	}
	result := make([]Job, 0, limit)
	for _, job := range s.jobs {
		if (queueName == "" || job.Queue == queueName) && (state == "" || job.State == state) && (afterID == "" || job.ID > afterID) {
			result = append(result, cloneJob(job))
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	if len(result) > limit {
		result = result[:limit]
	}
	return result
}

func (s *Service) Audit(queueName, action string, limit int) []AuditEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if limit < 1 || limit > 100 {
		limit = 50
	}
	result := make([]AuditEntry, 0, limit)
	for i := len(s.audit) - 1; i >= 0; i-- {
		entry := s.audit[i]
		if (queueName == "" || entry.Queue == queueName) && (action == "" || entry.Action == action) {
			result = append(result, entry)
			if len(result) == limit {
				break
			}
		}
	}
	return result
}

func (s *Service) leasedJobLocked(id, token string, now time.Time) (Job, error) {
	job, ok := s.jobs[id]
	if !ok {
		return Job{}, ErrJobNotFound
	}
	return s.validateLeaseLocked(job, token, now)
}

func (s *Service) validateLeaseLocked(job Job, token string, now time.Time) (Job, error) {
	if job.State != "leased" {
		return Job{}, ErrInvalidTransition
	}
	if job.LeaseToken == "" || job.LeaseToken != token {
		return Job{}, ErrLeaseMismatch
	}
	if !now.Before(job.LeaseExpiresAt) {
		return Job{}, ErrLeaseExpired
	}
	return job, nil
}

func (s *Service) recordLocked(queue, jobID, action string, at time.Time) {
	s.nextAudit++
	s.audit = append(s.audit, AuditEntry{Sequence: s.nextAudit, Queue: queue, JobID: jobID, Action: action, At: at.UTC()})
}

func cloneJob(job Job) Job {
	job.Payload = append([]byte(nil), job.Payload...)
	return job
}

func clearLease(job *Job) {
	job.LeaseOwner = ""
	job.LeaseToken = ""
	job.LeaseExpiresAt = time.Time{}
}

func newToken() string {
	var value [16]byte
	if _, err := rand.Read(value[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(value[:])
}
