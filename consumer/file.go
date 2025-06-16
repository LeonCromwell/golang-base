package main

import (
	"encoding/json"
	"fmt"
	"os"
	"spax-rag/dto"
	"spax-rag/services"
)

func main() {
	// Create a new Kafka consumer
	consumer, err := services.NewKafkaFileConsumer("file-consumer-group")
	if err != nil {
		fmt.Printf("Failed to create consumer: %v\n", err)
		return
	}
	defer consumer.Close()

	for {
		msg, err := consumer.ReadMessage(-1)
		if err != nil {
			fmt.Printf("Error reading message: %v\n", err)
			continue
		}

		var fileDTO dto.FileDTO
		if err := json.Unmarshal(msg.Value, &fileDTO); err != nil {
			fmt.Printf("Error unmarshalling message: %v\n", err)
			continue
		}

		fmt.Printf("Received file: %+v\n", fileDTO)

		// Here you can process the fileDTO as needed, e.g., save to database or file system
	}
}
func init() {
	// Ensure the uploads directory exists
	if err := os.MkdirAll("uploads", 0755); err != nil {
		fmt.Printf("Failed to create uploads directory: %v\n", err)
	}
}
