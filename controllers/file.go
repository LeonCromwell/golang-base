package controllers

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"spax-rag/dto"
	"spax-rag/forms"
	"spax-rag/services"
	"time"

	"spax-rag/db"
	"spax-rag/helper"
	"spax-rag/models"
	"spax-rag/services/qdrant"

	"github.com/confluentinc/confluent-kafka-go/kafka"
	"github.com/gin-gonic/gin"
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
// @Param collection_name query string false "Collection Name"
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
	collectionName := c.Query("collection_name")
	log.Printf("Collection Name: %s", collectionName)
	if collectionName != "" {
		p, err := services.NewKafkaProducer()
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{
				"error": "Failed to create Kafka producer",
			})
			return
		}
		// Create a new file model instance
		fileModel := dto.FileDTO{
			FileName:       file.Filename,
			FileSize:       file.Size,
			FileType:       file.Header.Get("Content-Type"),
			FilePath:       env.ImagePrefixUrl + filepath,
			Uploaded:       time.Now().Format(time.RFC3339),
			CollectionName: c.Query("collection_name"),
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
	}

	// Return success response
	c.JSON(http.StatusOK, gin.H{
		"message": "File uploaded successfully",
		"fileUrl": env.ImagePrefixUrl + filepath,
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
	if qdrantClient == nil {
		log.Println("Qdrant client is not initialized")
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Qdrant client is not available",
		})
		return
	}

	qdrantService := qdrant.NewQdrantService(qdrantClient)

	err := qdrantService.CreateCollection(c, createCollectionForm.CollectionName)
	if err != nil {
		log.Printf("Error creating collection: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to create collection",
		})
		return
	}

	log.Printf("Collection %s created successfully", createCollectionForm.CollectionName)
	c.JSON(http.StatusOK, gin.H{
		"message":    "Collection created successfully",
		"collection": createCollectionForm.CollectionName,
	})
}

// List Collection godoc
// @Summary List Collection example
// @Schemes
// @Description List Collection example
// @Tags File
// @Accept json
// @Produce json
// @Success 	 200  {object}  models.MessageResponse
// @Failure      406  {object}  models.MessageResponse
// @Router /file/list-collection [GET]
func (ctrl FileController) ListCollections(c *gin.Context) {
	qdrantClient := db.GetQdrant()
	if qdrantClient == nil {
		log.Println("Qdrant client is not initialized")
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Qdrant client is not available",
		})
		return
	}

	qdrantService := qdrant.NewQdrantService(qdrantClient)

	collections, err := qdrantService.ListCollections(c)
	if err != nil {
		log.Printf("Error listing collections: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to list collections",
		})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"collections": collections,
	})
}

// CollectionInfo godoc
// @Summary      Get Qdrant Collection Info
// @Description  Trả về thông tin chi tiết về collection trong Qdrant
// @Tags         File
// @Accept       json
// @Produce      json
// @Param        collection_name path string true "Collection name"
// @Success      200 {object} models.MessageResponse
// @Failure      406 {object} models.MessageResponse
// @Router       /file/collection-info/{collection_name} [get]
func (ctrl FileController) CollectionInfo(c *gin.Context) {
	qdrantClient := db.GetQdrant()
	if qdrantClient == nil {
		log.Println("Qdrant client is not initialized")
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Qdrant client is not available",
		})
		return
	}

	qdrantService := qdrant.NewQdrantService(qdrantClient)

	collectionInfo, err := qdrantService.CollectionInfo(c, c.Param("collection_name"))
	if err != nil {
		log.Printf("Error getting collection info: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to get collection info",
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"collection_info": collectionInfo,
	})
}

// Embedding godoc
// @Summary      Embed text using Qdrant
// @Description  Trả về embedding của văn bản sử dụng Qdrant
// @Tags         File
// @Accept       json
// @Produce      json
// @Param        text query string true "Text to embed"
// @Success      200 {object} models.MessageResponse
// @Failure      400 {object} models.MessageResponse
// @Failure      500 {object} models.MessageResponse
// @Router       /file/embedding [POST]
// Embedding handles the embedding of text using Qdrant
func (ctrl FileController) Embedding(c *gin.Context) {
	text := c.Query("text")
	if text == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "Text query parameter is required",
		})
		return
	}

	qdrantClient := db.GetQdrant()
	if qdrantClient == nil {
		log.Println("Qdrant client is not initialized")
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Qdrant client is not available",
		})
		return
	}

	qdrantService := qdrant.NewQdrantService(qdrantClient)

	embeddingResult, err := qdrantService.EmbedText(c, text)
	if err != nil {
		log.Printf("Error embedding text: %v", err)
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "Failed to embed text",
		})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"embedding": embeddingResult,
	})
}
