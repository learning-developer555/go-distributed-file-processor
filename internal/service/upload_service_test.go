package service

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

type uploadRepoStub struct {
	job       *models.Job
	topic     string
	createErr error
	lookupErr error
	storage   *uploadStorageStub
}

func (r *uploadRepoStub) CreateWithOutbox(_ context.Context, job *models.Job, topic string) error {
	if r.storage.uploaded != job.StoragePath {
		return errors.New("job created before object was uploaded")
	}
	r.job, r.topic = job, topic
	return r.createErr
}

func (r *uploadRepoStub) GetByID(_ context.Context, id uuid.UUID) (*models.Job, error) {
	if r.lookupErr != nil {
		return nil, r.lookupErr
	}
	if r.job == nil || r.job.ID != id {
		return nil, errors.New("unknown job")
	}
	return r.job, nil
}

type uploadStorageStub struct {
	uploaded string
	err      error
	deleted  bool
}

func (s *uploadStorageStub) Upload(_ context.Context, name string, reader io.Reader, size int64) error {
	if s.err != nil {
		return s.err
	}
	s.uploaded = name
	return nil
}

func (s *uploadStorageStub) Delete(context.Context, string) error {
	s.deleted = true
	return nil
}

func TestUploadCreatesJobAndOutbox(t *testing.T) {
	for _, tc := range []struct {
		name       string
		storageErr error
		createErr  error
		lookupErr  error
		wantErr    bool
	}{
		{name: "success"},
		{name: "storage failure", storageErr: errors.New("storage failure"), wantErr: true},
		{name: "commit response lost", createErr: errors.New("connection lost")},
		{name: "commit not confirmed", createErr: errors.New("connection lost"), lookupErr: errors.New("database unavailable"), wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &uploadStorageStub{err: tc.storageErr}
			repo := &uploadRepoStub{storage: store, createErr: tc.createErr, lookupErr: tc.lookupErr}
			svc := NewUploadService(repo, store, 100, "jobs-topic", false)
			job, err := svc.Upload(context.Background(), "example.zip", strings.NewReader("test"), 4)
			if (err != nil) != tc.wantErr {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.storageErr != nil && repo.job != nil {
				t.Fatal("job created despite storage failure")
			}
			if err == nil && (job == nil || job.ID == uuid.Nil || repo.topic != "jobs-topic" ||
				job.Status != models.JobPending || job.StoragePath != store.uploaded) {
				t.Fatal("unexpected job or outbox routing")
			}
			if store.deleted {
				t.Fatal("object deleted despite possibly committed job")
			}
		})
	}
}
