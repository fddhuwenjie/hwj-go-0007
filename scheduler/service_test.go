package scheduler

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestPriorityLeaseLifecycleAndIdempotency(t *testing.T) {
	s := NewService()
	if _, err := s.RegisterQueue("mail", 10*time.Second, 3); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(100, 0)
	low, err := s.Submit(SubmitRequest{Queue: "mail", IdempotencyKey: "low", Payload: []byte("a"), Priority: 1}, now)
	if err != nil {
		t.Fatal(err)
	}
	high, _ := s.Submit(SubmitRequest{Queue: "mail", IdempotencyKey: "high", Payload: []byte("b"), Priority: 9}, now)
	claimed, err := s.Claim("mail", "worker-1", now)
	if err != nil || claimed.ID != high.ID {
		t.Fatalf("claimed=%+v err=%v", claimed, err)
	}
	if _, err := s.Complete(claimed.ID, claimed.LeaseToken, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	claimed, err = s.Claim("mail", "worker-2", now.Add(time.Second))
	if err != nil || claimed.ID != low.ID {
		t.Fatalf("claimed=%+v err=%v", claimed, err)
	}
	duplicate, err := s.Submit(SubmitRequest{Queue: "mail", IdempotencyKey: "low", Payload: []byte("changed")}, now)
	if !errors.Is(err, ErrDuplicateRequest) || duplicate.ID != low.ID {
		t.Fatalf("duplicate=%+v err=%v", duplicate, err)
	}
}

func TestExpiryRetryAndPayloadIsolation(t *testing.T) {
	s := NewService()
	_, _ = s.RegisterQueue("jobs", 5*time.Second, 2)
	now := time.Unix(200, 0)
	payload := []byte("original")
	job, _ := s.Submit(SubmitRequest{Queue: "jobs", IdempotencyKey: "one", Payload: payload}, now)
	payload[0] = 'X'
	stored, _ := s.Job(job.ID)
	if string(stored.Payload) != "original" {
		t.Fatalf("payload=%q", stored.Payload)
	}
	claimed, _ := s.Claim("jobs", "worker", now)
	if count := s.ReapExpired(claimed.LeaseExpiresAt); count != 1 {
		t.Fatalf("reaped=%d", count)
	}
	retry, err := s.Claim("jobs", "worker-2", claimed.LeaseExpiresAt)
	if err != nil || retry.Attempts != 2 {
		t.Fatalf("retry=%+v err=%v", retry, err)
	}
	failed, err := s.Fail(retry.ID, retry.LeaseToken, claimed.LeaseExpiresAt.Add(time.Second), 0)
	if err != nil || failed.State != "failed" {
		t.Fatalf("failed=%+v err=%v", failed, err)
	}
}

func TestConcurrentClaimHasSingleWinner(t *testing.T) {
	s := NewService()
	_, _ = s.RegisterQueue("once", time.Minute, 2)
	now := time.Unix(300, 0)
	_, _ = s.Submit(SubmitRequest{Queue: "once", IdempotencyKey: "job", Payload: []byte("x")}, now)
	var wg sync.WaitGroup
	winners := make(chan Job, 20)
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if job, err := s.Claim("once", "worker", now); err == nil {
				winners <- job
			}
		}()
	}
	wg.Wait()
	close(winners)
	if len(winners) != 1 {
		t.Fatalf("winners=%d", len(winners))
	}
}
