package transceiver

import (
	"fmt"
	"time"
)

var _ MachineSpecsReceivedHandler = SpecsPrinterHandler

type MachineSpecsReceivedHandler func(event []byte) error

func SpecsPrinterHandler(event []byte) error {
	fmt.Printf("Received specs: %s\n", string(event))

	<-time.After(500 * time.Millisecond) // Simulate some processing time

	fmt.Printf("Processed specs: %s\n", string(event))

	return nil
}
