package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"spax-rag/db"
	"spax-rag/dto"
	"spax-rag/services"
	"spax-rag/services/qdrant"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

// FileConsumer implements the KafkaConsumerInterface for file processing
type FileConsumer struct {
	*services.BaseKafkaConsumer
}

// NewFileConsumer creates a new file consumer
func NewFileConsumer(groupID string) *FileConsumer {
	base := services.NewBaseKafkaConsumer(
		"File Processing Consumer",
		services.KafkaFileTopic,
		groupID,
		services.KafkaServer,
	)

	return &FileConsumer{
		BaseKafkaConsumer: base,
	}
}

// ProcessMessage processes incoming file messages
func (fc *FileConsumer) ProcessMessage(msg *kafka.Message) error {
	var fileDTO dto.FileDTO
	if err := json.Unmarshal(msg.Value, &fileDTO); err != nil {
		return fmt.Errorf("error unmarshalling message: %v", err)
	}

	log.Printf("📁 Processing file: %+v", fileDTO)
	// Process the file using the Qdrant service
	qdrantClient := db.GetQdrant()
	qdrantService := qdrant.NewQdrantService(qdrantClient)
	context := context.Background()
	result, err := qdrantService.EmbedFile(context, fileDTO.FilePath, fileDTO.CollectionName)
	if err != nil {
		return fmt.Errorf("error embedding file: %v", err)
	}
	log.Printf("✅ File processed successfully: %s, Result: %+v", fileDTO.FilePath, result)

	return nil
}

// Start starts the file consumer
func (fc *FileConsumer) Start() error {
	db.InitQdrant()
	return fc.BaseKafkaConsumer.Start(fc)
}

func main() {
	groupID := "file-consumer-group"
	fileConsumer := NewFileConsumer(groupID)

	if err := fileConsumer.Start(); err != nil {
		log.Fatalf("Failed to start file consumer: %v", err)
	}

	log.Println("File consumer started successfully")
	defer fileConsumer.Stop()

	// Keep the consumer running
	select {}
}
