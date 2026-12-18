package processor

import (
	"archive/zip"
	"bufio"
	"context"
	"errors"
	"fmt"
	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"unicode/utf8"
)

const (
	MaxRecordSize       = 1 << 20
	MaxArchiveEntries   = 10000
	MaxUncompressedSize = 10 << 30
)

type ObjectStorage interface {
	Download(
		ctx context.Context,
		objectName string,
		destination io.Writer,
	) error
}

type RecordValidator interface {
	Validate(data []byte) (*models.Transaction, error)
}

type ZipProcessor struct {
	storage    ObjectStorage
	workerPool *WorkerPool
	repository TransactionRepository
}

func NewZipProcessor(
	storage ObjectStorage,
	validator RecordValidator,
	repository TransactionRepository,
	workerCount int,
	channelSize int,
) *ZipProcessor {

	return &ZipProcessor{
		storage: storage,

		workerPool: NewWorkerPool(
			workerCount,
			channelSize,
			validator,
		),

		repository: repository,
	}
}

func (p *ZipProcessor) Process(
	ctx context.Context,
	job *models.Job,
) (models.ProcessingStats, error) {

	if job == nil ||
		job.LeaseToken == nil {

		return models.ProcessingStats{},
			fmt.Errorf("processing requires a job lease")
	}

	writer := NewBatchWriter(
		p.repository,
		DefaultBatchSize,
		job.ID,
		*job.LeaseToken,
	)

	tempFile, err := os.CreateTemp(
		"",
		"fileprocessor-*.zip",
	)

	if err != nil {
		return writer.Stats(), fmt.Errorf(
			"create temporary file: %w", err,
		)
	}

	defer os.Remove(tempFile.Name())
	defer tempFile.Close()

	log.Println("Downloading ZIP file")

	err = p.storage.Download(
		ctx,
		job.StoragePath,
		tempFile,
	)

	if err != nil {
		return writer.Stats(), fmt.Errorf(
			"download ZIP: %w", err,
		)
	}

	fileInfo, err := tempFile.Stat()

	if err != nil {
		return writer.Stats(), err
	}

	log.Printf(
		"ZIP downloaded: %d bytes",
		fileInfo.Size(),
	)

	if fileInfo.Size() != job.FileSize {
		return writer.Stats(), fmt.Errorf(
			"downloaded file size mismatch",
		)
	}

	zipReader, err := zip.NewReader(
		tempFile,
		fileInfo.Size(),
	)

	if err != nil {

		if errors.Is(err, zip.ErrFormat) {
			return writer.Stats(), PermanentError(err)
		}

		return writer.Stats(), fmt.Errorf(
			"open ZIP archive: %w",
			err,
		)
	}

	if len(zipReader.File) > MaxArchiveEntries {
		return writer.Stats(), PermanentError(
			fmt.Errorf("too many ZIP entries"),
		)
	}

	var totalSize uint64

	for _, file := range zipReader.File {

		if file.UncompressedSize64 >
			uint64(MaxUncompressedSize)-totalSize {

			return writer.Stats(), PermanentError(
				fmt.Errorf("archive exceeds size limit"),
			)
		}

		totalSize += file.UncompressedSize64
	}

	log.Printf(
		"ZIP contains %d entries",
		len(zipReader.File),
	)

	var remaining int64 = MaxUncompressedSize

	seen := make(map[string]bool)

	for _, file := range zipReader.File {

		if err := ctx.Err(); err != nil {
			return writer.Stats(), err
		}

		if file.FileInfo().IsDir() {
			continue
		}

		if strings.ToLower(
			filepath.Ext(file.Name),
		) != ".jsonl" {

			log.Printf(
				"Skipping unsupported file: %s",
				file.Name,
			)

			continue
		}

		if !utf8.ValidString(file.Name) ||
			strings.ContainsRune(file.Name, '\x00') {

			return writer.Stats(), PermanentError(
				fmt.Errorf("invalid ZIP entry name"),
			)
		}

		if seen[file.Name] {

			return writer.Stats(), PermanentError(
				fmt.Errorf("duplicate ZIP entry"),
			)
		}

		seen[file.Name] = true

		err := p.processEntry(
			ctx,
			file,
			&remaining,
			writer,
		)

		if err != nil {

			if errors.Is(err, zip.ErrChecksum) ||
				errors.Is(err, zip.ErrAlgorithm) ||
				errors.Is(err, zip.ErrFormat) {

				return writer.Stats(), PermanentError(err)
			}

			return writer.Stats(), fmt.Errorf(
				"process ZIP entry: %w",
				err,
			)
		}
	}

	if len(seen) == 0 {

		return writer.Stats(), PermanentError(
			fmt.Errorf("archive contains no JSONL files"),
		)
	}

	// Persist the final partial batch.
	if err := writer.Flush(ctx); err != nil {
		return writer.Stats(), err
	}

	stats := writer.Stats()

	log.Printf(
		"Processing finished: total=%d valid=%d invalid=%d",
		stats.TotalRecords,
		stats.ProcessedRecords,
		stats.FailedRecords,
	)

	return stats, nil
}

func (p *ZipProcessor) processEntry(
	ctx context.Context,
	file *zip.File,
	remaining *int64,
	writer *BatchWriter,
) error {

	reader, err := file.Open()

	if err != nil {
		return err
	}

	defer reader.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	log.Printf("Reading file: %s", file.Name)

	limited := &io.LimitedReader{
		R: reader,
		N: *remaining + 1,
	}

	initialLimit := limited.N

	scanner := bufio.NewScanner(limited)

	scanner.Buffer(
		make([]byte, 64*1024),
		MaxRecordSize,
	)

	jobs := make(
		chan RecordJob,
		p.workerPool.channelSize,
	)

	results := p.workerPool.Start(ctx, jobs)

	type scanResult struct {
		lineCount int64
		bytesRead int64
		err       error
	}

	scanDone := make(chan scanResult, 1)

	// Producer goroutine.
	go func() {

		var outcome scanResult

		defer func() {
			close(jobs)
			scanDone <- outcome
		}()

		for scanner.Scan() {

			if err := ctx.Err(); err != nil {
				outcome.err = err
				return
			}

			if limited.N == 0 {
				outcome.err = PermanentError(
					fmt.Errorf("uncompressed size limit exceeded"),
				)
				return
			}

			outcome.lineCount++

			data := append(
				[]byte(nil),
				scanner.Bytes()...,
			)

			job := RecordJob{
				SourceFile: file.Name,
				LineNumber: outcome.lineCount,
				Data:       data,
			}

			select {
			case <-ctx.Done():
				outcome.err = ctx.Err()
				return

			case jobs <- job:
			}
		}

		if err := scanner.Err(); err != nil {
			outcome.err = err
			return
		}

		if limited.N == 0 {
			outcome.err = PermanentError(
				fmt.Errorf("uncompressed size limit exceeded"),
			)
			return
		}

		outcome.bytesRead =
			initialLimit - limited.N
	}()

	var validRecords int64
	var invalidRecords int64
	var writeErr error

	// Results collector and batch writer.
	for result := range results {

		if writeErr != nil {
			continue
		}

		err := writer.Add(ctx, result)

		if err != nil {
			writeErr = err

			// Stop the producer and workers.
			cancel()

			// Continue draining results until
			// all workers have exited.
			continue
		}

		if result.Err != nil {
			invalidRecords++
		} else {
			validRecords++
		}
	}

	outcome := <-scanDone

	if writeErr != nil {
		return writeErr
	}

	if outcome.err != nil {
		return outcome.err
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	if validRecords+invalidRecords != outcome.lineCount {
		return fmt.Errorf("record count mismatch")
	}

	*remaining -= outcome.bytesRead

	log.Printf(
		"Validation summary: file=%s total=%d valid=%d invalid=%d workers=%d",
		file.Name,
		outcome.lineCount,
		validRecords,
		invalidRecords,
		p.workerPool.workerCount,
	)

	return nil
}
