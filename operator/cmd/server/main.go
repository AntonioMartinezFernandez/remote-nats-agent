package main

import (
	"log"
	"time"

	"github.com/nats-io/nats.go"
)

func main() {
	nc, js := connect()
	defer nc.Drain()

	setup(js)

	go controlPlane(js)

	select {}
}

func controlPlane(js nats.JetStreamContext) {
	kv, _ := js.KeyValue("DESIRED_STATE")

	// Set desired state
	_, err := kv.Put("agent123", []byte(`{"version":"1.0","enabled":true}`))
	if err != nil {
		log.Fatal(err)
	}

	// Consumer: Health
	_, _ = js.Subscribe("agent.health.*", func(msg *nats.Msg) {
		log.Printf("HEALTH [%s]: %s\n", msg.Subject, string(msg.Data))
	}, nats.DeliverNew())

	// Consumer: Logs
	_, _ = js.Subscribe("agent.logs.>", func(msg *nats.Msg) {
		log.Printf("LOG [%s]: %s\n", msg.Subject, string(msg.Data))
	}, nats.DeliverNew())
}

func setup(js nats.JetStreamContext) {
	// KV: Desired State
	_, _ = js.CreateKeyValue(&nats.KeyValueConfig{
		Bucket:  "DESIRED_STATE",
		Storage: nats.FileStorage,
	})

	// KV: Reported State
	_, _ = js.CreateKeyValue(&nats.KeyValueConfig{
		Bucket:  "REPORTED_STATE",
		Storage: nats.FileStorage,
	})

	// Stream: Health
	_, err := js.AddStream(&nats.StreamConfig{
		Name:     "HEALTH",
		Subjects: []string{"agent.health.*"},
		MaxAge:   1 * time.Minute,
		Storage:  nats.FileStorage,
	})
	if err != nil {
		log.Printf("Error creating HEALTH stream: %v", err)
		log.Fatal(err)
	}

	// Stream: Logs
	_, err = js.AddStream(&nats.StreamConfig{
		Name:     "LOGS",
		Subjects: []string{"agent.logs.>"},
		MaxAge:   1 * time.Minute,
		Storage:  nats.FileStorage,
	})
	if err != nil {
		log.Printf("Error creating LOGS stream: %v", err)
		log.Fatal(err)
	}
}

func connect() (*nats.Conn, nats.JetStreamContext) {
	nc, err := nats.Connect(
		nats.DefaultURL,
		nats.Name("example"),
		nats.ReconnectWait(2*time.Second),
		nats.MaxReconnects(-1),
	)
	if err != nil {
		log.Fatal(err)
	}

	js, err := nc.JetStream()
	if err != nil {
		log.Fatal(err)
	}

	return nc, js
}
