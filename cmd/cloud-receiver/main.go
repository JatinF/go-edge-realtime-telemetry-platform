// Command cloud-receiver is the simulated cloud ingestion API.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/cloudapi"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/config"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/security"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	addr := flag.String("http", config.Env("CLOUD_HTTP_ADDR", config.DefaultCloudListen), "listen address")
	dbPath := flag.String("db", config.Env("CLOUD_DB", "cloud.db"), "sqlite path")
	cert := flag.String("tls-cert", config.Env("CLOUD_TLS_CERT", ""), "server certificate")
	key := flag.String("tls-key", config.Env("CLOUD_TLS_KEY", ""), "server key")
	clientCA := flag.String("client-ca", config.Env("CLOUD_CLIENT_CA", ""), "client CA")
	flag.Parse()
	log.Print("notice " + config.Notice)
	store, err := cloudapi.Open(*dbPath)
	if err != nil {
		log.Fatal(err)
	}
	defer store.Close()
	reg := prometheus.NewRegistry()
	srv := &cloudapi.Server{Store: store, Metrics: reg, Ready: store.Ping}
	httpServer := &http.Server{Addr: *addr, Handler: srv.Handler(), ReadHeaderTimeout: 5 * time.Second}
	if *cert != "" {
		cfg, err := security.ServerTLS(*cert, *key, *clientCA)
		if err != nil {
			log.Fatal(err)
		}
		httpServer.TLSConfig = cfg
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shut)
	}()
	if *cert != "" {
		err = httpServer.ListenAndServeTLS("", "")
	} else {
		err = httpServer.ListenAndServe()
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
