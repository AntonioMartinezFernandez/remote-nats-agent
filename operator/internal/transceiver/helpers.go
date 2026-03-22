package transceiver

import (
	"fmt"
	"strings"
	"time"
)

const (
	machineSpecsStreamName  = "machine-specs"
	machineEventsStreamName = "machine-events"
	machinesSpecsSubject    = "machines.*.specs"
	machinesEventsSubject   = "machines.*.events"
	eventsConsumerName      = "machines-events-consumer"
	specsConsumerName       = "machines-specs-consumer"
	fetchBatch              = 10
	fetchWait               = 5 * time.Second
	retryDelay              = 2 * time.Second
)

func machineSpecsSubject(machineName string) string {
	return fmt.Sprintf("machines.%s.specs", machineName)
}

func extractMachineNameFromEventSubject(subject string) string {
	parts := strings.Split(subject, ".")
	if len(parts) != 3 {
		return ""
	}

	if parts[0] != "machines" || parts[2] != "events" {
		return ""
	}

	return parts[1]
}
