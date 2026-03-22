package transceiver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

var _ RemoteMachineTransceiver = (*NATSRemoteMachineTransceiver)(nil)

type RemoteMachineTransceiver interface {
	// SendEvent sends the given MachineEvent to the controller
	SendEvent(context.Context, string, []byte) error

	// StartReceivingSpecs starts receiving MachineSpec updates from the controller and calls the given callback function whenever a new MachineSpec is received
	StartReceivingSpecs(context.Context, int, string, MachineSpecsReceivedHandler) error
}

type NATSRemoteMachineTransceiver struct {
	natsJetstream jetstream.JetStream
}

func NewNATSRemoteMachineTransceiver(
	ctx context.Context,
	natsHost string,
) (*NATSRemoteMachineTransceiver, error) {
	natsConn, err := nats.Connect(natsHost)
	if err != nil {
		return nil, err
	}

	natsJetstream, err := jetstream.New(natsConn)
	if err != nil {
		return nil, err
	}

	return &NATSRemoteMachineTransceiver{
		natsJetstream: natsJetstream,
	}, nil
}

func (t *NATSRemoteMachineTransceiver) SendEvent(
	ctx context.Context,
	machineName string,
	event []byte,
) error {
	ack, err := t.natsJetstream.Publish(ctx, fmt.Sprintf("machines.%s.events", machineName), event)
	if err != nil {
		return err
	}

	fmt.Printf("stored in stream %s, seq %d\n", ack.Stream, ack.Sequence)

	return err
}

func (t *NATSRemoteMachineTransceiver) StartReceivingSpecs(
	ctx context.Context,
	batchSize int,
	machineName string,
	eventHandler MachineSpecsReceivedHandler,
) error {
	if batchSize <= 0 {
		batchSize = 10
	}

	machineSpecsSubject := machineSpecsSubject(machineName)
	consumerName := machineName + "-specs-consumer"

	// _ = t.natsJetstream.DeleteConsumer(ctx, machineSpecsStreamName, consumerName) //! IMPORTANT for testing purposes, we delete the consumer every time we start receiving specs to ensure we receive only the latest specs

	// Create / obtain durable consumer
	cons, err := t.natsJetstream.Consumer(ctx, machineSpecsStreamName, specsConsumerName)
	if err != nil {
		if !errors.Is(err, jetstream.ErrConsumerNotFound) {
			return err
		}

		cons, err = t.natsJetstream.CreateConsumer(ctx, machineSpecsStreamName, jetstream.ConsumerConfig{
			DeliverPolicy: jetstream.DeliverLastPolicy,   //! IMPORTANT we only care about the latest spec, so we can start consuming from the end of the stream
			AckPolicy:     jetstream.AckExplicitPolicy,   //! IMPORTANT we want to have control over when a message is considered processed (acknowledged) to ensure we don't lose updates in case of errors processing the specs
			ReplayPolicy:  jetstream.ReplayInstantPolicy, //! IMPORTANT we want to receive messages as fast as possible, so we choose instant replay (no delay between messages)
			// Durable:       consumerName, //! IMPORTANT we don't want a durable consumer, because we want to receive only the latest specs and not all the specs that have been published while the machinelet was offline

			Name:          consumerName,
			FilterSubject: machineSpecsSubject,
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
			msgs, err := cons.Fetch(batchSize, jetstream.FetchMaxWait(fetchWait))
			if err != nil {
				// Normal timeout -> just continue to the next iteration to check for context cancellation
				fmt.Printf("error fetching messages from NATS stream %s: %v\n", machineEventsStreamName, err)
				time.Sleep(retryDelay)
				continue
			}

			for msg := range msgs.Messages() {
				// Process the event with the provided event handler callback
				if err := eventHandler(msg.Data()); err != nil {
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
