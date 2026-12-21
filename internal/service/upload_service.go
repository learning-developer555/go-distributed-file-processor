package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

var ErrInvalidFile = errors.New("invalid ZIP file")

type JobRepository interface {
	CreateWithOutbox(ctx context.Context, job *models.Job, topic string) error
	GetByID(ctx context.Context, id uuid.UUID) (*models.Job, error)
}

type ObjectStorage interface {
	Upload(
		ctx context.Context,
		objectName string,
		reader io.Reader,
		size int64,
	) error

	Delete(ctx context.Context, objectName string) error
}

type UploadService struct {
	repository           JobRepository
	storage              ObjectStorage
	maxSize              int64
	jobsTopic            string
	requireKafkaDispatch bool
}

func NewUploadService(
	repository JobRepository,
	storage ObjectStorage,
	maxSize int64,
	jobsTopic string,
	requireKafkaDispatch bool,
) *UploadService {

	return &UploadService{
		repository:           repository,
		storage:              storage,
		maxSize:              maxSize,
		jobsTopic:            jobsTopic,
		requireKafkaDispatch: requireKafkaDispatch,
	}
}

func (s *UploadService) Upload(
	ctx context.Context,
	filename string,
	reader io.Reader,
	size int64,
) (*models.Job, error) {

	if size <= 0 || size > s.maxSize {
		return nil, ErrInvalidFile
	}

	if strings.ToLower(filepath.Ext(filename)) != ".zip" {
		return nil, ErrInvalidFile
	}

	jobID := uuid.New()

	objectName := fmt.Sprintf(
		"uploads/%s.zip",
		jobID.String(),
	)

	err := s.storage.Upload(
		ctx,
		objectName,
		reader,
		size,
	)

	if err != nil {
		return nil, fmt.Errorf("store ZIP file: %w", err)
	}

	job := &models.Job{
		ID:                    jobID,
		Filename:              filepath.Base(filename),
		StoragePath:           objectName,
		FileSize:              size,
		Status:                models.JobPending,
		RequiresKafkaDispatch: s.requireKafkaDispatch,
	}

	err = s.repository.CreateWithOutbox(ctx, job, s.jobsTopic)

	if err != nil {
		// The database operation may have succeeded even if
		// its response was lost. Check before deleting the object.
		cleanupCtx, cancel := context.WithTimeout(
			context.Background(),
			10*time.Second,
		)
		defer cancel()

		existing, checkErr := s.repository.GetByID(cleanupCtx, jobID)
		if checkErr == nil {
			return existing, nil
		}

		// Leave the object for later reconciliation when the
		// database outcome cannot be determined safely.
		log.Printf("job %s requires reconciliation: %v", jobID, checkErr)

		return nil, fmt.Errorf("persist job and outbox event: %w", err)
	}

	return job, nil
}

func (s *UploadService) GetJob(
	ctx context.Context,
	id uuid.UUID,
) (*models.Job, error) {

	return s.repository.GetByID(ctx, id)
}
