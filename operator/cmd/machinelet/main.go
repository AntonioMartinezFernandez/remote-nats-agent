// Usage: NUM_MACHINES=100 go run cmd/machinelet/main.go

package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	transceiver "github.com/AntonioMartinezFernandez/remote-nats-agent/operator/internal/transceiver"
)

var (
	//! IMPORTANT - Is running in the host machine, so we use the URL to access the NATS server through Traefik
	natsURL = "nats://localhost:30422"

	machineNameBase = "b8ed5b99-63a7-44a1-a3b4-90b8e1655db6"

	eventsPeriod = 45 * time.Second
)

func main() {
	machinesCounter, err := strconv.Atoi(os.Getenv("NUM_MACHINES"))
	if err != nil {
		fmt.Printf("Invalid number of machines: %v", err)
		os.Exit(1)
	}

	rootCtx, cancel := context.WithCancel(context.Background())

	fmt.Printf("Running multiple (%d) Machinelets...\n", machinesCounter)

	for i := range machinesCounter {
		// convert i to string with 4 digits, padded with zeros if necessary
		machineName := machineNameBase + fmt.Sprintf("-%04d", i+1)
		fmt.Printf("Machine: %s\n", machineName)

		//! IMPORTANT
		machineTransceiver, err := transceiver.NewNATSRemoteMachineTransceiver(rootCtx, natsURL)
		if err != nil {
			fmt.Printf("unable to create machine transceiver %v", err)
			os.Exit(1)
		}

		err = machineTransceiver.StartReceivingSpecs(rootCtx, 10, machineName, transceiver.SpecsPrinterHandler)
		if err != nil {
			fmt.Printf("unable to start receiving specs %v", err)
			os.Exit(1)
		}

		go func(machineName string) {
			ticker := time.NewTicker(eventsPeriod)
			defer ticker.Stop()

			for {
				select {
				case <-ticker.C:
					event := fmt.Sprintf("{\"message\":\"hello from machine %s at %d\"}", machineName, time.Now().UnixMilli())
					err := machineTransceiver.SendEvent(rootCtx, machineName, []byte(event))
					if err != nil {
						fmt.Printf("unable to send event: %v", err)
					} else {
						fmt.Printf("Sent event: %s\n", event)
					}
				case <-rootCtx.Done():
					fmt.Printf("Stopping event sender for machine %s...\n", machineName)
					return
				}
			}
		}(machineName)
	}

	// wait until signal to stop is received
	ch := make(chan os.Signal, 1)
	signal.Notify(ch, os.Interrupt, syscall.SIGTERM)
	<-ch

	fmt.Println("Stopping Machinelet...", time.Now().UnixMilli())
	cancel()

	// wait a bit to ensure all cleanup is done before exiting
	time.Sleep(2 * time.Second)
}
