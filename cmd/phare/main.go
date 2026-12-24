// Command phare serves the ingest contract.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/b-rine/phare/internal/api"
	"github.com/b-rine/phare/internal/store"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dsn := env("DATABASE_URL", "postgres://phare:phare@localhost:5438/phare")
	apiKey := env("API_KEY", "phare-dev-key")
	addr := env("ADDR", "127.0.0.1:8090")
	// Parsed at the width of the field it fills, so the value can never need a
	// narrowing conversion the compiler cannot see is safe.
	maxConns, err := intEnv("DB_MAX_CONNS", 16, 32)
	if err != nil {
		return err
	}
	maxBody, err := intEnv("MAX_BODY_BYTES", api.DefaultMaxBodyBytes, 64)
	if err != nil {
		return err
	}

	st, err := store.Open(ctx, dsn, int32(maxConns)) //nolint:gosec // parsed at 32 bits above
	if err != nil {
		return err
	}
	defer st.Close()

	if err := st.ApplySchema(ctx); err != nil {
		return err
	}

	srv := &http.Server{
		Addr: addr,
		Handler: (&api.Server{
			Store: st, APIKey: apiKey, Log: log, MaxBodyBytes: maxBody,
		}).Handler(),
		// ReadHeaderTimeout alone leaves the body phase unbounded: a client that
		// completes its headers and then dribbles the body pins a goroutine and a
		// socket for as long as it likes. ReadTimeout is generous because a
		// legitimate multi-megabyte batch over a slow uplink is a real client.
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       2 * time.Minute,
		WriteTimeout:      2 * time.Minute,
		IdleTimeout:       2 * time.Minute,
		MaxHeaderBytes:    1 << 20,
	}

	errc := make(chan error, 1)
	go func() {
		log.Info("listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errc <- err
		}
	}()

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
	}

	log.Info("shutting down, draining in-flight requests")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	log.Info("shutdown complete")
	return nil
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// intEnv reads a numeric setting, refusing a malformed one at boot rather than
// silently falling back to a value the operator did not choose.
func intEnv(name string, def int64, bits int) (int64, error) {
	raw, ok := os.LookupEnv(name)
	if !ok || raw == "" {
		return def, nil
	}
	v, err := strconv.ParseInt(raw, 10, bits)
	if err != nil || v <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer that fits in %d bits, got %q", name, bits, raw)
	}
	return v, nil
}
