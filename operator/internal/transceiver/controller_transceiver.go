package transceiver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var _ ControllerTransceiver = (*NATSControllerTransceiver)(nil)

type ControllerTransceiver interface {
	// SendSpecs sends the given MachineSpec to the machine with the given name
	SendSpecs(context.Context, string, []byte) error

	// StartReceivingEvents starts receiving events from the remote machines and calls the given callback function whenever a new event is received
	StartReceivingEvents(context.Context, MachineEventHandler) error
}

type NATSControllerTransceiver struct {
	natsJetstream jetstream.JetStream
}

func NewNATSControllerTransceiver(ctx context.Context, natsHost string) (*NATSControllerTransceiver, error) {
	natsConn, err := nats.Connect(natsHost)
	if err != nil {
		return nil, err
	}

	natsJetstream, err := jetstream.New(natsConn)
	if err != nil {
		return nil, err
	}

	// Ensure the machine-specs stream
	_, err = natsJetstream.CreateStream(ctx, jetstream.StreamConfig{
		Name:     machineSpecsStreamName,
		Subjects: []string{machinesSpecsSubject},
	})
	if err != nil {
		return nil, fmt.Errorf("creating machine-specs stream: %w", err)
	}

	// Ensure the machine-events stream
	_, err = natsJetstream.CreateStream(ctx, jetstream.StreamConfig{
		Name:     machineEventsStreamName,
		Subjects: []string{machinesEventsSubject},
	})
	if err != nil {
		return nil, fmt.Errorf("creating machine-events stream: %w", err)
	}

	return &NATSControllerTransceiver{
		natsJetstream: natsJetstream,
	}, nil
}

func (t *NATSControllerTransceiver) SendSpecs(ctx context.Context, machineName string, specs []byte) error {
	ack, err := t.natsJetstream.Publish(ctx, fmt.Sprintf("machines.%s.specs", machineName), specs)
	if err != nil {
		return err
	}

	fmt.Printf("stored in stream %s, seq %d\n", ack.Stream, ack.Sequence)

	return err
}

func (t *NATSControllerTransceiver) StartReceivingEvents(ctx context.Context, eventHandler MachineEventHandler) error {
	// Ensure stream exists
	if _, err := t.natsJetstream.Stream(ctx, machineEventsStreamName); err != nil {
		if !errors.Is(err, jetstream.ErrStreamNotFound) {
			return err
		}
		_, err = t.natsJetstream.CreateStream(ctx, jetstream.StreamConfig{
			Name:     machineEventsStreamName,
			Subjects: []string{machinesEventsSubject},
			Storage:  jetstream.FileStorage,
		})
		if err != nil {
			return err
		}
	}

	// Create / obtain durable consumer
	cons, err := t.natsJetstream.Consumer(ctx, machineEventsStreamName, eventsConsumerName)
	if err != nil {
		if !errors.Is(err, jetstream.ErrConsumerNotFound) {
			return err
		}

		cons, err = t.natsJetstream.CreateConsumer(ctx, machineEventsStreamName, jetstream.ConsumerConfig{
			Name:          eventsConsumerName,
			Durable:       eventsConsumerName,
			FilterSubject: machinesEventsSubject,
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       30 * time.Second,
			MaxAckPending: 100,
		})
		if err != nil {
			return err
		}
	}

	// Execute receiving loop in background goroutine
	go func() {
		defer func() {
			// optional: cleanup consumer on exit
		}()

		for {
			// Check if context has been cancelled to allow graceful shutdown
			if ctx.Err() != nil {
				return
			}

			// Fetch batch (pull)
			msgs, err := cons.Fetch(fetchBatch, jetstream.FetchMaxWait(fetchWait))
			if err != nil {
				// Normal timeout -> just continue to the next iteration to check for context cancellation
				fmt.Printf("error fetching messages from NATS stream %s: %v\n", machineEventsStreamName, err)
				time.Sleep(retryDelay)
				continue
			}

			for msg := range msgs.Messages() {
				subj := msg.Subject()
				machineName := extractMachineNameFromEventSubject(subj)
				if machineName == "" {
					// Invalid subject format, just ack to discard the message
					fmt.Printf("received message with invalid subject %s, discarding\n", subj)
					_ = msg.Ack()
					continue
				}

				// Process the event with the provided event handler callback
				if err := eventHandler(machineName, msg.Data()); err != nil {
					// no ack → will be redelivered after AckWait duration. Optionally, we could also use msg.Nak() to trigger redelivery with backoff immediately
					_ = msg.Nak()
					continue
				}

				_ = msg.Ack()
			}
		}
	}()

	return nil
}
