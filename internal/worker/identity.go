package worker

import (
	"fmt"
	"os"

	"github.com/google/uuid"
)

func GenerateWorkerID() string {

	hostname, err := os.Hostname()

	if err != nil || hostname == "" {
		hostname = "unknown-host"
	}

	return fmt.Sprintf(
		"%s-%d-%s",
		hostname,
		os.Getpid(),
		uuid.NewString(),
	)
}
