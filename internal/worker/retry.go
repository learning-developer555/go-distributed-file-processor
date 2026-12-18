package worker

import (
	"time"

	"github.com/learning-developer555/go-distributed-file-processor/internal/retry"
)

const (
	DefaultRetryDelay = retry.DefaultDelay
	MaxRetryDelay     = retry.MaxDelay
)

func CalculateRetryDelay(attempt int) time.Duration {
	return retry.CalculateDelay(attempt)
}
