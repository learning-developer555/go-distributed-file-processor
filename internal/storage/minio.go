package storage

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/learning-developer555/go-distributed-file-processor/internal/config"
)

type MinioStorage struct {
	client *minio.Client
	bucket string
}

func NewMinioStorage(
	cfg *config.Config,
) (*MinioStorage, error) {

	client, err := minio.New(
		cfg.MinioEndpoint,
		&minio.Options{
			Creds: credentials.NewStaticV4(
				cfg.MinioAccessKey,
				cfg.MinioSecretKey,
				"",
			),
			Secure: cfg.MinioUseSSL,
		},
	)

	if err != nil {
		return nil, fmt.Errorf("create storage client: %w", err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	exists, err := client.BucketExists(ctx, cfg.MinioBucket)
	if err != nil {
		return nil, fmt.Errorf("check bucket: %w", err)
	}

	if !exists {
		err = client.MakeBucket(
			ctx,
			cfg.MinioBucket,
			minio.MakeBucketOptions{},
		)

		if err != nil {
			return nil, fmt.Errorf("create bucket: %w", err)
		}
	}

	return &MinioStorage{
		client: client,
		bucket: cfg.MinioBucket,
	}, nil
}

func (s *MinioStorage) Upload(
	ctx context.Context,
	objectName string,
	reader io.Reader,
	size int64,
) error {

	_, err := s.client.PutObject(
		ctx,
		s.bucket,
		objectName,
		reader,
		size,
		minio.PutObjectOptions{
			ContentType: "application/zip",
		},
	)

	if err != nil {
		return fmt.Errorf("upload object: %w", err)
	}

	return nil
}

func (s *MinioStorage) Delete(
	ctx context.Context,
	objectName string,
) error {

	return s.client.RemoveObject(
		ctx,
		s.bucket,
		objectName,
		minio.RemoveObjectOptions{},
	)
}

func (s *MinioStorage) Download(
	ctx context.Context,
	objectName string,
	destination io.Writer,
) error {

	object, err := s.client.GetObject(
		ctx,
		s.bucket,
		objectName,
		minio.GetObjectOptions{},
	)

	if err != nil {
		return fmt.Errorf("get object: %w", err)
	}

	defer object.Close()

	_, err = io.Copy(destination, object)

	if err != nil {
		return fmt.Errorf("download object: %w", err)
	}

	return nil
}
