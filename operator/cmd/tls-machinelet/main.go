package main

import (
	"crypto/tls"
	"crypto/x509"
	"flag"
	"log"
	"os"
	"time"

	"github.com/nats-io/nats.go"
)

// get natsURL, machineName, certFile, keyFile, caFile from flags
var (
	natsURL    string
	machineName string
	certFile string
	keyFile  string
	caFile   string
)

func main() {
	flag.StringVar(&natsURL, "nats-url", "nats://localhost:30422", "NATS server URL")
	flag.StringVar(&machineName, "machine-name", "tls-machinelet", "Machine name")
	flag.StringVar(&certFile, "client-cert", "certs/client-cert.pem", "Client certificate file")
	flag.StringVar(&keyFile, "client-key", "certs/client-key.pem", "Client key file")
	flag.StringVar(&caFile, "ca-cert", "certs/ca-cert.pem", "CA certificate file")
	flag.Parse()

	tlsConfig, err := buildTLSConfig(certFile, keyFile, caFile)
	if err != nil {
		log.Fatalf("failed to build TLS config: %v", err)
	}

	// NodePort exposed by Traefik on your kind cluster
	nc, err := nats.Connect(
		natsURL,
		nats.Secure(tlsConfig),
		nats.Timeout(5*time.Second),
		nats.Name(machineName), // optional: sets client name visible in NATS monitoring
	)
	if err != nil {
		log.Fatalf("failed to connect: %v", err)
	}
	defer nc.Drain()

	log.Printf("Connected to NATS as: %s", nc.ConnectedUrl())

	// Publish
	if err := nc.Publish("hello.world", []byte("mTLS works!")); err != nil {
		log.Fatalf("publish error: %v", err)
	}
	nc.Flush()

	// Subscribe
	sub, err := nc.SubscribeSync("hello.world")
	if err != nil {
		log.Fatalf("subscribe error: %v", err)
	}

	msg, err := sub.NextMsg(2 * time.Second)
	if err != nil {
		log.Fatalf("receive error: %v", err)
	}
	log.Printf("Received: %s", string(msg.Data))
}

func buildTLSConfig(certFile, keyFile, caFile string) (*tls.Config, error) {
	// Client certificate (proves identity to NATS)
	clientCert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}

	// CA cert (verifies the NATS server certificate)
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caPEM) {
		return nil, err
	}

	return &tls.Config{
		Certificates: []tls.Certificate{clientCert},
		RootCAs:      caPool,
		MinVersion:   tls.VersionTLS12,
	}, nil
}