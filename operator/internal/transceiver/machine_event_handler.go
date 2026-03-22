package transceiver

import (
	"fmt"
	"time"
)

var _ MachineEventHandler = EventPrinterHandler

type MachineEventHandler func(machineName string, event []byte) error

func EventPrinterHandler(machineName string, event []byte) error {
	fmt.Printf("Received event from machine %s: %s\n", machineName, string(event))

	<-time.After(2 * time.Second) // Simulate some processing time

	fmt.Printf("Processed event from machine %s: %s\n", machineName, string(event))

	return nil
}
