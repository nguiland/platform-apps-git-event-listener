package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/nguiland/platform-apps-git-event-listener/internal/server"
)

func main() {
	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	server, err := server.NewServer(ctx)
	if err != nil {
		log.Fatalf("failed to create server: %v", err)
	}

	if err := server.Start(ctx); err != nil {
		log.Fatalf("server failed: %v", err)
	}
}
