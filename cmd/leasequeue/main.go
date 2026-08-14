package main

import (
	"log"
	"net/http"
	"os"

	"github.com/fddhuwenjie/hwj-go-0007/scheduler"
)

func main() {
	addr := os.Getenv("LEASE_QUEUE_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8090"
	}
	log.Printf("lease queue listening on %s", addr)
	log.Fatal(http.ListenAndServe(addr, scheduler.NewServer(scheduler.NewService())))
}
