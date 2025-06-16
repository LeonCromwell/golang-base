package services

import (
	"fmt"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

const (
	KafkaServer    = "localhost:9092"
	KafkaFileTopic = "file-v1-topic"
)

func NewKafkaProducer() (*kafka.Producer, error) {
	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": KafkaServer,
	})
	if err != nil {
		return nil, err
	}
	fmt.Println("Kafka producer created successfully")

	// Wait for the producer to be ready
	// for e := range producer.Events() {
	// 	switch ev := e.(type) {
	// 	case *kafka.Message:
	// 		if ev.TopicPartition.Error != nil {
	// 			return nil, ev.TopicPartition.Error
	// 		}
	// 	default:
	// 		continue
	// 	}
	// }
	fmt.Println("Kafka producer is ready")

	return producer, nil
}

func NewKafkaFileConsumer(groupID string) (*kafka.Consumer, error) {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": KafkaServer,
		"group.id":          groupID,
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		return nil, err
	}

	err = consumer.Subscribe(KafkaFileTopic, nil)
	if err != nil {
		return nil, err
	}

	return consumer, nil
}
