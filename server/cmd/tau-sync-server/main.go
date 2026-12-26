package main

import (
	"context"
	"fmt"
	"github.com/taunote/tau-sync-server/internal/api"
	"github.com/taunote/tau-sync-server/internal/auth"
	"github.com/taunote/tau-sync-server/internal/config"
	metadata "github.com/taunote/tau-sync-server/internal/index"
	"github.com/taunote/tau-sync-server/internal/notify"
	"github.com/taunote/tau-sync-server/internal/store"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	if len(os.Args) == 2 && os.Args[1] == "-healthcheck" {
		client := http.Client{Timeout: 2 * time.Second}
		address := os.Getenv("TAU_SYNC_ADDR")
		if address == "" {
			address = ":8080"
		}
		_, port, err := net.SplitHostPort(address)
		if err != nil {
			os.Exit(1)
		}
		response, err := client.Get("http://" + net.JoinHostPort("127.0.0.1", port) + "/readyz")
		if err != nil {
			os.Exit(1)
		}
		response.Body.Close()
		if response.StatusCode != 200 {
			os.Exit(1)
		}
		return
	}
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "tau-sync-server:", err)
		os.Exit(1)
	}
}
func run() error {
	configuration, err := config.Load()
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if os.MkdirAll(configuration.DataDir, 0700) != nil {
		return fmt.Errorf("data_directory_unavailable")
	}
	blobs, err := store.NewLocalFSStore(filepath.Join(configuration.DataDir, "blobs"))
	if err != nil {
		return fmt.Errorf("storage_unavailable")
	}
	defer blobs.Close()
	index, err := metadata.NewSQLiteIndex(filepath.Join(configuration.DataDir, "index.db"))
	if err != nil {
		return fmt.Errorf("index_unavailable")
	}
	defer index.Close()
	authentication, err := auth.NewStaticTokenAuth(configuration.Tokens)
	if err != nil {
		return err
	}
	handler := api.New(configuration, blobs, index, notify.NewMemoryHub(), authentication, logger)
	if handler.ArchiveError() != nil {
		return fmt.Errorf("archive_configuration_unavailable")
	}
	server := &http.Server{Addr: configuration.Address, Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 60 * time.Second, WriteTimeout: 60 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 * 1024}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)
	go func() {
		err := server.ListenAndServe()
		if err == http.ErrServerClosed {
			err = nil
		}
		done <- err
	}()
	logger.Info("server_started")
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			if err != nil {
				return fmt.Errorf("listen_failed")
			}
			return nil
		case <-ticker.C:
			if handler.Maintain(ctx) != nil {
				logger.Warn("maintenance_failed")
			}
		case <-ctx.Done():
			shutdown, finish := context.WithTimeout(context.Background(), 10*time.Second)
			defer finish()
			drained := make(chan error, 1)
			go func() { drained <- server.Shutdown(shutdown) }()
			socketErr := handler.Shutdown(shutdown)
			httpErr := <-drained
			if socketErr != nil || httpErr != nil {
				return fmt.Errorf("shutdown_timeout")
			}
			logger.Info("server_stopped")
			return nil
		}
	}
}
