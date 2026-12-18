package processor

import (
	"context"
	"sync"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

const (
	DefaultWorkerCount = 4
	DefaultChannelSize = 100
)

type RecordJob struct {
	SourceFile string
	LineNumber int64
	Data       []byte
}

type RecordResult struct {
	Job         RecordJob
	Transaction *models.Transaction
	Err         error
}

type WorkerPool struct {
	workerCount int
	channelSize int
	validator   RecordValidator
}

func NewWorkerPool(
	workerCount int,
	channelSize int,
	validator RecordValidator,
) *WorkerPool {

	if workerCount <= 0 {
		workerCount = DefaultWorkerCount
	}

	if channelSize <= 0 {
		channelSize = DefaultChannelSize
	}

	return &WorkerPool{
		workerCount: workerCount,
		channelSize: channelSize,
		validator:   validator,
	}
}

func (p *WorkerPool) Start(
	ctx context.Context,
	jobs <-chan RecordJob,
) <-chan RecordResult {

	results := make(
		chan RecordResult,
		p.channelSize,
	)

	var wg sync.WaitGroup

	for i := 0; i < p.workerCount; i++ {

		wg.Add(1)

		go func() {

			defer wg.Done()

			for {

				select {

				case <-ctx.Done():
					return

				case job, ok := <-jobs:

					if !ok {
						return
					}

					transaction, err :=
						p.validator.Validate(job.Data)

					result := RecordResult{
						Job:         job,
						Transaction: transaction,
						Err:         err,
					}

					select {

					case <-ctx.Done():
						return

					case results <- result:
					}
				}
			}
		}()
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	return results
}
