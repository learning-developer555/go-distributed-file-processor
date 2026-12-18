package retry

import "time"

const (
	DefaultDelay = 5 * time.Second
	MaxDelay     = 60 * time.Second
)

func CalculateDelay(attempt int) time.Duration {

	if attempt <= 1 {
		return DefaultDelay
	}

	delay := DefaultDelay

	for i := 1; i < attempt; i++ {

		if delay >= MaxDelay/2 {
			return MaxDelay
		}

		delay *= 2
	}

	return delay
}
