# Lease Queue

Lease Queue is an in-memory task scheduler for services that need delayed jobs, priority claims, renewable worker leases, retries, cancellation, idempotent submission, and audit history.

Run the HTTP service with `go run ./cmd/leasequeue`. Set `LEASE_QUEUE_ADDR` to change the default address `127.0.0.1:8090`.

The project uses only the Go standard library. Verify it with `go test ./...`, `go test -race ./...`, `go vet ./...`, and `go build ./...`.
