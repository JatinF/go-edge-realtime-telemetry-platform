// Command device-simulator emits synthetic readings. It does not talk to field equipment.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/config"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/frame"
	"github.com/JatinF/go-edge-realtime-telemetry-platform/internal/sim"
	pahomqtt "github.com/eclipse/paho.mqtt.golang"
)

func main() {
	transport := flag.String("transport", "tcp", "tcp, udp, or mqtt")
	tcpAddr := flag.String("tcp", config.DefaultTCPAddr, "gateway TCP address")
	udpAddr := flag.String("udp", config.DefaultUDPAddr, "gateway UDP address")
	mqttURL := flag.String("mqtt", "tcp://127.0.0.1:1883", "MQTT broker URL")
	devices := flag.Int("devices", 10, "synthetic device count")
	count := flag.Int("count", 100, "readings to send, 0 means until interrupted")
	rate := flag.Float64("per-second", 20, "attempted send rate")
	dupEvery := flag.Int("duplicate-every", 0, "resend the previous payload every N readings")
	badEvery := flag.Int("invalid-every", 0, "send a broken payload every N readings")
	delayEvery := flag.Int("delay-every", 0, "pause every N readings")
	delay := flag.Duration("delay", 0, "pause duration")
	spikeEvery := flag.Int("spike-every", 0, "burst every N readings")
	spikeN := flag.Int("spike-multiplier", 1, "readings in a burst")
	disconnectEvery := flag.Int("disconnect-every", 0, "close the TCP connection every N readings")
	disconnectChance := flag.Float64("disconnect-chance", 0, "probability of a TCP close after a reading")
	flag.Parse()
	log.Print("notice " + config.Notice)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var sender sim.Sender
	var closeFn func()
	var disconnect func()
	switch *transport {
	case "tcp":
		client := newTCPClient(*tcpAddr)
		sender = client
		closeFn = client.Close
		disconnect = client.Close
	case "udp":
		sender, closeFn = udpSender(*udpAddr)
	case "mqtt":
		sender, closeFn = mqttSender(*mqttURL)
	default:
		log.Fatal("transport must be tcp, udp, or mqtt")
	}
	defer closeFn()
	opt := sim.Options{
		Devices: *devices, Count: *count, PerSecond: *rate,
		DuplicateEvery: *dupEvery, InvalidEvery: *badEvery,
		DelayEvery: *delayEvery, Delay: *delay,
		SpikeEvery: *spikeEvery, SpikeMultiplier: *spikeN,
		DisconnectEvery: *disconnectEvery, DisconnectChance: *disconnectChance,
		OnDisconnect: disconnect,
	}
	if err := sim.Run(ctx, opt, sender); err != nil && ctx.Err() == nil {
		log.Fatal(err)
	}
}

type tcpClient struct {
	addr string
	mu   sync.Mutex
	conn net.Conn
}

func newTCPClient(addr string) *tcpClient { return &tcpClient{addr: addr} }

func (c *tcpClient) Send(ctx context.Context, payload []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil {
		dialer := net.Dialer{Timeout: 3 * time.Second}
		conn, err := dialer.DialContext(ctx, "tcp", c.addr)
		if err != nil {
			return err
		}
		c.conn = conn
	}
	framed, err := frame.Encode(payload)
	if err != nil {
		return err
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := c.conn.Write(framed); err != nil {
		_ = c.conn.Close()
		c.conn = nil
		return err
	}
	_ = c.conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := frame.Read(c.conn, 64*1024); err != nil {
		_ = c.conn.Close()
		c.conn = nil
		return err
	}
	return nil
}

func (c *tcpClient) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn != nil {
		_ = c.conn.Close()
		c.conn = nil
	}
}

func udpSender(addr string) (sim.Sender, func()) {
	conn, err := net.Dial("udp", addr)
	if err != nil {
		log.Fatal(err)
	}
	return senderFunc(func(ctx context.Context, payload []byte) error {
		_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
		_, err := conn.Write(payload)
		return err
	}), func() { _ = conn.Close() }
}

func mqttSender(url string) (sim.Sender, func()) {
	opts := pahomqtt.NewClientOptions().AddBroker(url).SetClientID("sim-lab")
	client := pahomqtt.NewClient(opts)
	token := client.Connect()
	token.Wait()
	if err := token.Error(); err != nil {
		log.Fatal(err)
	}
	return senderFunc(func(ctx context.Context, payload []byte) error {
		var probe struct {
			DeviceID string `json:"device_id"`
		}
		_ = json.Unmarshal(payload, &probe)
		if probe.DeviceID == "" {
			probe.DeviceID = "SYN-PU-000"
		}
		pub := client.Publish("devices/"+probe.DeviceID+"/telemetry", 1, false, payload)
		if !pub.WaitTimeout(3 * time.Second) {
			return context.DeadlineExceeded
		}
		return pub.Error()
	}), func() { client.Disconnect(250) }
}

type senderFunc func(context.Context, []byte) error

func (f senderFunc) Send(ctx context.Context, payload []byte) error { return f(ctx, payload) }
