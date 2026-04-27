package main

import (
	"log"
	"time"

	"github.com/nats-io/nats.go"
)

func main() {
	nc, js := connect()
	defer nc.Drain()

	go agent(js, "agent123")

	select {}
}

func agent(js nats.JetStreamContext, agentID string) {
	desiredKV, _ := js.KeyValue("DESIRED_STATE")
	reportedKV, _ := js.KeyValue("REPORTED_STATE")

	// --- WATCH DESIRED STATE ---
	go func() {
		watcher, err := desiredKV.Watch(agentID)
		if err != nil {
			log.Fatal(err)
		}

		for update := range watcher.Updates() {
			if update == nil {
				continue
			}

			log.Printf("[Agent %s] New desired state: %s\n", agentID, string(update.Value()))

			// Simulate reconcile
			applyConfig(update.Value())

			// Update reported state
			_, _ = reportedKV.Put(agentID, update.Value())
		}
	}()

	// --- HEALTH LOOP ---
	go func() {
		ticker := time.NewTicker(30 * time.Second)
		for range ticker.C {
			msg := []byte(`{"status":"ok"}`)
			subject := "agent.health." + agentID

			_, err := js.Publish(subject, msg)
			if err != nil {
				log.Println("health publish error:", err)
			}
		}
	}()

	// --- LOG LOOP (simulated) ---
	go func() {
		for {
			time.Sleep(10 * time.Second)

			subject := "agent.logs." + agentID + ".info"
			msg := []byte(`"something happened"`)

			_, err := js.Publish(subject, msg)
			if err != nil {
				log.Println("log publish error:", err)
			}
		}
	}()
}

func applyConfig(cfg []byte) {
	log.Println("Applying config:", string(cfg))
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
