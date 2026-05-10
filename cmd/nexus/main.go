package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/primelpj/nexus/internal/api"
	"github.com/primelpj/nexus/internal/models"
	"github.com/primelpj/nexus/internal/queue"
	"github.com/primelpj/nexus/internal/storage"
	"github.com/primelpj/nexus/internal/worker"
)

func main() {
	log.SetFlags(log.LstdFlags | log.Lshortfile)

	dbPath := getEnv("NEXUS_DB", "nexus.db")
	port   := getEnv("PORT", "8080")

	store, err := storage.NewSQLiteStore(dbPath)
	if err != nil {
		log.Fatalf("storage init: %v", err)
	}
	defer store.Close()

	mgr := queue.NewManager(store)

	// Built-in echo handler — real applications register their own
	mgr.Register("echo", func(ctx context.Context, job *models.Job) ([]byte, error) {
		log.Printf("[echo] job=%s", job.ID)
		time.Sleep(50 * time.Millisecond)
		return job.Payload, nil
	})

	pool := worker.NewPool(mgr, 10)
	pool.Start()
	defer pool.Stop()

	router := api.NewRouter(mgr, pool)
	srv := &http.Server{
		Addr:         ":" + port,
		Handler:      router,
		ReadTimeout:  15 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout:  60 * time.Second,
	}

	go func() {
		log.Printf("Nexus listening on :%s", port)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
	log.Println("Nexus stopped")
}

func getEnv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
