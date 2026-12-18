package api

import (
	"archive/zip"
	"errors"
	"log"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/learning-developer555/go-distributed-file-processor/internal/repository"
	"github.com/learning-developer555/go-distributed-file-processor/internal/service"
)

type UploadHandler struct {
	service *service.UploadService
	maxSize int64
}

func NewUploadHandler(
	service *service.UploadService,
	maxSize int64,
) *UploadHandler {

	return &UploadHandler{
		service: service,
		maxSize: maxSize,
	}
}

func (h *UploadHandler) UploadFile(c *gin.Context) {

	// Limit the entire request, including multipart overhead.
	c.Request.Body = http.MaxBytesReader(
		c.Writer,
		c.Request.Body,
		h.maxSize+(1<<20),
	)

	err := c.Request.ParseMultipartForm(8 << 20)
	if c.Request.MultipartForm != nil {
		defer c.Request.MultipartForm.RemoveAll()
	}

	if err != nil {
		var sizeErr *http.MaxBytesError

		if errors.As(err, &sizeErr) {
			c.JSON(http.StatusRequestEntityTooLarge, gin.H{
				"error": "file too large",
			})
			return
		}

		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid multipart request",
		})
		return
	}

	fileHeader, err := c.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "ZIP file is required",
		})
		return
	}

	if fileHeader.Size > h.maxSize {
		c.JSON(http.StatusRequestEntityTooLarge, gin.H{
			"error": "file too large",
		})
		return
	}

	file, err := fileHeader.Open()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "unable to open file",
		})
		return
	}
	defer file.Close()

	// Validate that the file is a readable ZIP archive.
	_, err = zip.NewReader(file, fileHeader.Size)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid ZIP archive",
		})
		return
	}

	if _, err := file.Seek(0, 0); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "unable to read file",
		})
		return
	}

	job, err := h.service.Upload(
		c.Request.Context(),
		fileHeader.Filename,
		file,
		fileHeader.Size,
	)

	if errors.Is(err, service.ErrInvalidFile) {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid ZIP file",
		})
		return
	}

	if err != nil {
		log.Printf("upload failed: %v", err)

		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "file upload failed",
		})
		return
	}

	c.JSON(http.StatusAccepted, gin.H{
		"message": "File uploaded successfully",
		"job":     job,
	})
}

func (h *UploadHandler) GetJob(c *gin.Context) {

	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid job ID",
		})
		return
	}

	job, err := h.service.GetJob(
		c.Request.Context(),
		id,
	)

	if errors.Is(err, repository.ErrJobNotFound) {
		c.JSON(http.StatusNotFound, gin.H{
			"error": "job not found",
		})
		return
	}

	if err != nil {
		log.Printf("get job failed: %v", err)

		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "unable to retrieve job",
		})
		return
	}

	c.JSON(http.StatusOK, job)
}
