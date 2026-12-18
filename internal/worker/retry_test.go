package worker

import (
	"testing"
	"time"
)

func TestCalculateRetryDelay(t *testing.T) {

	tests := []struct {
		name     string
		attempt  int
		expected time.Duration
	}{
		{
			name:     "first attempt",
			attempt:  1,
			expected: 5 * time.Second,
		},
		{
			name:     "second attempt",
			attempt:  2,
			expected: 10 * time.Second,
		},
		{
			name:     "third attempt",
			attempt:  3,
			expected: 20 * time.Second,
		},
		{
			name:     "fourth attempt",
			attempt:  4,
			expected: 40 * time.Second,
		},
		{
			name:     "maximum delay",
			attempt:  5,
			expected: 60 * time.Second,
		},
		{
			name:     "large attempt count",
			attempt:  1000,
			expected: 60 * time.Second,
		},
		{
			name:     "zero attempt",
			attempt:  0,
			expected: 5 * time.Second,
		},
		{
			name:     "negative attempt",
			attempt:  -1,
			expected: 5 * time.Second,
		},
	}

	for _, tt := range tests {

		t.Run(tt.name, func(t *testing.T) {

			actual := CalculateRetryDelay(
				tt.attempt,
			)

			if actual != tt.expected {

				t.Errorf(
					"expected %s, got %s",
					tt.expected,
					actual,
				)
			}
		})
	}
}
