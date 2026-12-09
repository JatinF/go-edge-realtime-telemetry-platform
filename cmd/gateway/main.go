// Command gateway commits synthetic telemetry locally and forwards it to the cloud.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/config"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/delivery"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/gateway"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/health"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/mqtt"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/security"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/tcp"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/udp"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	tcpAddr := flag.String("tcp", config.Env("EDGE_TCP_ADDR", config.DefaultTCPAddr), "TCP listen address")
	udpAddr := flag.String("udp", config.Env("EDGE_UDP_ADDR", config.DefaultUDPAddr), "UDP listen address")
	httpAddr := flag.String("http", config.Env("EDGE_HTTP_ADDR", config.DefaultHTTPAddr), "health and metrics address")
	cloudURL := flag.String("cloud", config.Env("EDGE_CLOUD_URL", config.DefaultCloudURL), "cloud origin")
	dbPath := flag.String("db", config.Env("EDGE_DB", "edge.db"), "sqlite path")
	queueN := flag.Int("queue", config.DefaultQueue, "bounded ingestion queue")
	maxPending := flag.Int("max-pending", config.DefaultMaxPending, "pending row limit")
	mqttURL := flag.String("mqtt", config.Env("EDGE_MQTT_URL", ""), "mqtt broker URL, empty skips MQTT")
	hmacSecret := flag.String("udp-hmac", config.Env("EDGE_UDP_HMAC_SECRET", ""), "optional UDP HMAC secret")
	tlsCert := flag.String("tls-cert", config.Env("EDGE_TLS_CERT", ""), "TCP server certificate")
	tlsKey := flag.String("tls-key", config.Env("EDGE_TLS_KEY", ""), "TCP server key")
	clientCA := flag.String("tls-client-ca", config.Env("EDGE_TLS_CLIENT_CA", ""), "TCP client CA")
	clientCert := flag.String("client-cert", config.Env("EDGE_CLIENT_CERT", ""), "cloud client certificate")
	clientKey := flag.String("client-key", config.Env("EDGE_CLIENT_KEY", ""), "cloud client key")
	cloudCA := flag.String("cloud-ca", config.Env("EDGE_CLOUD_CA", ""), "cloud server CA")
	mqttCA := flag.String("mqtt-ca", config.Env("EDGE_MQTT_CA", ""), "MQTT server CA")
	mqttCert := flag.String("mqtt-cert", config.Env("EDGE_MQTT_CERT", ""), "MQTT client certificate")
	mqttKey := flag.String("mqtt-key", config.Env("EDGE_MQTT_KEY", ""), "MQTT client key")
	mqttName := flag.String("mqtt-server-name", config.Env("EDGE_MQTT_SERVER_NAME", ""), "MQTT server name")
	flag.Parse()

	log.Print("notice " + config.Notice)
	log.Print("tcp ack means a local sqlite commit, not a cloud delivery")
	log.Print("opentelemetry tracer is in-process only; no collector is configured")

	shutdownTrace, _ := observe.InstallTracer(256)
	defer func() {
		c, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = shutdownTrace(c)
	}()

	store, err := storage.Open(*dbPath, *maxPending)
	if err != nil {
		return err
	}
	defer store.Close()
	metrics := observe.New()
	root, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	gwCtx, cancelGW := context.WithCancel(context.Background())
	defer cancelGW()
	gw := gateway.New(gwCtx, store, metrics, 4, *queueN)
	defer gw.Wait()

	var clientTLS *tls.Config
	if *clientCert != "" || *cloudCA != "" {
		if *clientCert == "" || *cloudCA == "" {
			return fmt.Errorf("cloud mTLS needs EDGE_CLIENT_CERT, EDGE_CLIENT_KEY, and EDGE_CLOUD_CA")
		}
		clientTLS, err = security.ClientTLS(*clientCert, *clientKey, *cloudCA, "")
		if err != nil {
			return err
		}
	}
	httpClient := &http.Client{Timeout: 5 * time.Second}
	if clientTLS != nil {
		httpClient = delivery.TLSClient(clientTLS)
	}
	worker := &delivery.Worker{Store: store, Metrics: metrics, URL: *cloudURL, Client: httpClient}
	go func() { _ = worker.Run(root) }()

	var tlsWrap func(net.Conn) net.Conn
	if *tlsCert != "" {
		cfg, err := security.ServerTLS(*tlsCert, *tlsKey, *clientCA)
		if err != nil {
			return err
		}
		tlsWrap = func(conn net.Conn) net.Conn { return tls.Server(conn, cfg) }
	}
	tcpServer := &tcp.Server{Addr: *tcpAddr, Ingest: gw, Metrics: metrics, TLS: tlsWrap}
	udpServer := &udp.Server{Addr: *udpAddr, Ingest: gw, Metrics: metrics}
	if *hmacSecret != "" {
		udpServer.HMAC = security.NewDatagramAuth([]byte(*hmacSecret), 30*time.Second)
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	defer cancelServe()
	errCh := make(chan error, 4)
	go func() { errCh <- tcpServer.ListenAndServe(serveCtx) }()
	go func() { errCh <- udpServer.ListenAndServe(serveCtx) }()
	if *mqttURL != "" {
		var mqttTLS *tls.Config
		if *mqttCA != "" {
			mqttTLS, err = security.ClientTLS(*mqttCert, *mqttKey, *mqttCA, *mqttName)
			if err != nil {
				return err
			}
		}
		go func() {
			errCh <- mqtt.Run(serveCtx, mqtt.Config{Broker: *mqttURL, TLS: mqttTLS, Metrics: metrics}, gw)
		}()
	}
	httpServer := &http.Server{
		Addr:              *httpAddr,
		Handler:           health.Handler(metrics.Gatherer, store.Ping),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() { errCh <- httpServer.ListenAndServe() }()
	go func() {
		<-root.Done()
		cancelServe()
		shut, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(shut)
		cancelGW()
	}()
	err = <-errCh
	if errors.Is(err, http.ErrServerClosed) || errors.Is(err, context.Canceled) || err == nil {
		return nil
	}
	return err
}
