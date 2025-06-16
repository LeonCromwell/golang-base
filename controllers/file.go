package controllers

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"spax-rag/forms"
	"time"

	"spax-rag/db"
	"spax-rag/dto"
	"spax-rag/helper"
	"spax-rag/models"
	"spax-rag/services"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/gin-gonic/gin"
	"github.com/qdrant/go-client/qdrant"
)

type FileController struct{}

var fileModel = new(models.FileModel)

// Upload File godoc
// @Summary Upload File example
// @Schemes
// @Description Upload File example
// @Tags File
// @Accept multipart/form-data
// @Produce json
// @Param file formData file true "File"
// @Success 	 200  {object}  models.MessageResponse
// @Failure      406  {object}  models.MessageResponse
// @Router /file/upload [POST]
func (ctrl FileController) Upload(c *gin.Context) {
	// Get the file from the form
	file, err := c.FormFile("file")
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "No file uploaded",
		})
		return
	}

	// Create uploads directory if it doesn't exist
	uploadDir := "uploads"
	if err := os.MkdirAll(uploadDir, 0755); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to create upload directory",
		})
		return
	}

	// Generate unique filename
	ext := filepath.Ext(file.Filename)
	filename := fmt.Sprintf("%d%s", time.Now().UnixNano(), ext)
	filepath := filepath.Join(uploadDir, filename)

	// Save the file
	if err := c.SaveUploadedFile(file, filepath); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to save file",
		})
		return
	}
	env := helper.GetAppConfig()

	p, err := services.NewKafkaProducer()
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to create Kafka producer",
		})
		return
	}
	// Create a new file model instance
	fileModel := dto.FileDTO{
		FileName: file.Filename,
		FileSize: file.Size,
		FileType: file.Header.Get("Content-Type"),
		FilePath: env.ImagePrefixUrl + filepath,
		Uploaded: time.Now().Format(time.RFC3339),
	}
	// Send the file information to Kafka
	value, err := json.Marshal(fileModel)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to marshal file data",
		})
		return

	}
	topic := services.KafkaFileTopic
	err = p.Produce(&kafka.Message{
		TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
		Value:          value,
	}, nil)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to send file data to Kafka",
		})
		return
	}

	// Return success response
	c.JSON(http.StatusOK, gin.H{
		"message": "File uploaded successfully",
		"file": gin.H{
			"name":     file.Filename,
			"size":     file.Size,
			"type":     file.Header.Get("Content-Type"),
			"path":     filepath,
			"uploaded": time.Now(),
		},
	})
}

// Create Collection godoc
// @Summary Create Collection example
// @Schemes
// @Description Create Collection example
// @Tags File
// @Accept json
// @Produce json
// @Param createCollectionForm body forms.CreateCollection true "Create Collection"
// @Success 	 200  {object}  models.MessageResponse
// @Failure      406  {object}  models.MessageResponse
// @Router /file/create-collection [POST]
func (ctrl FileController) CreateCollection(c *gin.Context) {
	var createCollectionForm forms.CreateCollection

	if err := c.ShouldBindJSON(&createCollectionForm); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": err.Error(),
		})
		return
	}
	qdrantClient := db.GetQdrant()
	collection := qdrantClient.CreateCollection(context.Background(), &qdrant.CreateCollection{
		CollectionName: createCollectionForm.CollectionName,
		VectorsConfig: qdrant.NewVectorsConfig(&qdrant.VectorParams{
			Size:     4,
			Distance: qdrant.Distance_Cosine,
		}),
	})

	c.JSON(http.StatusOK, gin.H{
		"message":    "Collection created successfully",
		"collection": collection,
	})
}
