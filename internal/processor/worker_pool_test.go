package processor

import (
	"context"
	"testing"
	"time"

	"github.com/learning-developer555/go-distributed-file-processor/internal/validator"
)

func TestWorkerPool(t *testing.T) {

	v, err := validator.NewTransactionValidator(
		"../../schemas/transaction.schema.json",
	)

	if err != nil {
		t.Fatal(err)
	}

	pool := NewWorkerPool(4, 10, v)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)

	defer cancel()

	jobs := make(chan RecordJob, 10)

	results := pool.Start(ctx, jobs)

	validData := []byte(`{
		"transaction_id":"TXN001",
		"customer_id":"CUST001",
		"amount":250.50,
		"currency":"USD"
	}`)

	invalidData := []byte(`{
		"transaction_id":"TXN002",
		"customer_id":"CUST002",
		"amount":-100,
		"currency":"USD"
	}`)

	go func() {

		defer close(jobs)

		for i := 0; i < 100; i++ {

			data := validData

			if i%2 == 0 {
				data = invalidData
			}

			job := RecordJob{
				SourceFile: "test.jsonl",
				LineNumber: int64(i + 1),
				Data:       data,
			}

			select {
			case <-ctx.Done():
				return
			case jobs <- job:
			}
		}
	}()

	validCount := 0
	invalidCount := 0

	seen := make(map[int64]bool)

	for result := range results {

		if seen[result.Job.LineNumber] {
			t.Errorf(
				"duplicate result for line %d",
				result.Job.LineNumber,
			)
		}

		seen[result.Job.LineNumber] = true

		if result.Err != nil {
			invalidCount++
		} else {
			validCount++
		}
	}

	if ctx.Err() != nil {
		t.Fatal(ctx.Err())
	}

	if validCount != 50 {
		t.Errorf(
			"expected 50 valid records, got %d",
			validCount,
		)
	}

	if invalidCount != 50 {
		t.Errorf(
			"expected 50 invalid records, got %d",
			invalidCount,
		)
	}

	if len(seen) != 100 {
		t.Errorf(
			"expected 100 unique results, got %d",
			len(seen),
		)
	}
}
