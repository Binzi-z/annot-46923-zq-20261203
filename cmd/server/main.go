// Command server runs the ticket pager HTTP service with local-file state.
//
// Defaults keep state inside the workspace under ./local-state (already
// git-ignored). Example:
//
//	go run ./cmd/server -addr 127.0.0.1:8080 -data local-state -retain 64
//
// Environment overrides (flags win when explicitly set is not tracked; env
// supplies the flag default):
//
//	TICKETPAGER_ADDR, TICKETPAGER_DATA_DIR, TICKETPAGER_RETAIN_VERSIONS
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"example.com/service-pilot/s04/internal/engine"
	"example.com/service-pilot/s04/internal/httpx"
)

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	fs := flag.NewFlagSet("ticketpager-server", flag.ExitOnError)
	addr := fs.String("addr", envOr("TICKETPAGER_ADDR", "127.0.0.1:8080"), "listen address")
	dataDir := fs.String("data", envOr("TICKETPAGER_DATA_DIR", "local-state"), "local state directory")
	retain := fs.Int("retain", func() int {
		if v := os.Getenv("TICKETPAGER_RETAIN_VERSIONS"); v != "" {
			if n, err := strconv.Atoi(v); err == nil && n > 0 {
				return n
			}
		}
		return 64
	}(), "retention window in committed logical versions")
	autoCompact := fs.Bool("auto-compact", os.Getenv("TICKETPAGER_AUTO_COMPACT") == "1", "enable hysteresis auto-compaction on commits")
	_ = fs.Parse(os.Args[1:])

	store, err := engine.Open(engine.Config{
		DataDir:        *dataDir,
		RetainVersions: *retain,
		AutoCompact:    *autoCompact,
	})
	if err != nil {
		log.Fatalf("open store: %v", err)
	}
	st := store.Stats()
	log.Printf("ticketpager store ready: dir=%s version=v%d oldest=v%d retain=%d live=%d index_entries=%d autoCompact=%v",
		st.DataDir, st.Version, st.OldestVersion, st.RetainVersions, st.LiveTickets, st.IndexEntries, *autoCompact)

	srv := &http.Server{
		Addr:              *addr,
		Handler:           httpx.LogMiddleware(httpx.New(store).Handler()),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("HTTP listening on http://%s", *addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("http server: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("shutdown signal received, draining...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	if err := store.Close(); err != nil {
		log.Printf("store close: %v", err)
	}
	log.Printf("stopped cleanly")
}
