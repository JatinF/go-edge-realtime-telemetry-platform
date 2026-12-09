// Package mqtt subscribes to device topics. QoS 1 is not a cloud delivery guarantee.
package mqtt

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/ingest"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/observe"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/storage"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/telemetry"
	pahomqtt "github.com/eclipse/paho.mqtt.golang"
)

// Topics are the lab subscriptions.
var Topics = []string{
	"devices/+/telemetry",
	"devices/+/health",
	"devices/+/events",
}

// Config is the broker connection.
type Config struct {
	Broker   string
	ClientID string
	TLS      *tls.Config
	Metrics  *observe.Metrics
}

// ShouldAck reports whether the broker may drop its copy.
// A durable commit, a duplicate of one, and a payload that cannot become valid are acked.
// A full queue or a full local store is not acked, so a QoS 1 broker can redeliver.
func ShouldAck(err error) bool {
	return err == nil || errors.Is(err, storage.ErrDuplicate) || errors.Is(err, telemetry.ErrInvalid)
}

// Run subscribes until ctx is cancelled.
// MQTT QoS 1 means the broker keeps the message until this client acks it.
// The gateway acks only after its own local commit decision in ShouldAck.
// Neither QoS 1 nor that ack means the cloud has the event.
func Run(ctx context.Context, cfg Config, gw ingest.Accepter) error {
	if cfg.ClientID == "" {
		cfg.ClientID = "edge-gateway"
	}
	opts := pahomqtt.NewClientOptions().
		AddBroker(cfg.Broker).
		SetClientID(cfg.ClientID).
		SetAutoReconnect(true).
		SetConnectRetry(false).
		SetOrderMatters(false).
		SetAutoAckDisabled(true).
		SetCleanSession(false)
	if cfg.TLS != nil {
		opts.SetTLSConfig(cfg.TLS)
	}
	client := pahomqtt.NewClient(opts)
	token := client.Connect()
	if !token.WaitTimeout(10 * time.Second) {
		client.Disconnect(100)
		return fmt.Errorf("mqtt connect timeout")
	}
	if err := token.Error(); err != nil {
		client.Disconnect(100)
		return err
	}
	defer client.Disconnect(250)
	for _, topic := range Topics {
		sub := client.Subscribe(topic, 1, func(_ pahomqtt.Client, msg pahomqtt.Message) {
			if cfg.Metrics != nil {
				cfg.Metrics.Received.WithLabelValues("mqtt").Inc()
			}
			err := handle(ctx, gw, msg.Topic(), msg.Payload())
			if cfg.Metrics != nil && errors.Is(err, telemetry.ErrInvalid) {
				cfg.Metrics.Dropped.WithLabelValues("mqtt", "invalid").Inc()
			}
			if ShouldAck(err) {
				msg.Ack()
			}
		})
		if !sub.WaitTimeout(5 * time.Second) {
			return fmt.Errorf("mqtt subscribe timeout %s", topic)
		}
		if err := sub.Error(); err != nil {
			return err
		}
	}
	<-ctx.Done()
	return nil
}

func handle(ctx context.Context, gw ingest.Accepter, topic string, payload []byte) error {
	ev, err := telemetry.Parse(payload)
	if err != nil {
		return err
	}
	parts := strings.Split(topic, "/")
	if len(parts) >= 2 && parts[1] != ev.DeviceID {
		return fmt.Errorf("%w: topic device", telemetry.ErrInvalid)
	}
	return gw.Accept(ctx, "mqtt", ev)
}
