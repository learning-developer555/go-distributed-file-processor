package api

import (
	"github.com/gin-gonic/gin"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/learning-developer555/go-distributed-file-processor/internal/service"
)

func SetupRoutes(
	router *gin.Engine,
	postgres *pgxpool.Pool,
	redisClient *redis.Client,
	uploadService *service.UploadService,
	maxUploadSize int64,
) {

	healthHandler := &HealthHandler{
		Postgres: postgres,
		Redis:    redisClient,
	}

	router.GET("/health", healthHandler.APIHealth)
	router.GET("/health/db", healthHandler.DatabaseHealth)
	router.GET("/health/redis", healthHandler.RedisHealth)

	uploadHandler := NewUploadHandler(
		uploadService,
		maxUploadSize,
	)

	v1 := router.Group("/api/v1")

	v1.POST("/files/upload", uploadHandler.UploadFile)
	v1.GET("/jobs/:id", uploadHandler.GetJob)
}
