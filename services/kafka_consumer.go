package services

import (
	"fmt"
	"log"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

// KafkaConsumerInterface defines the interface for Kafka consumers
type KafkaConsumerInterface interface {
	Name() string
	Topic() string
	GroupID() string
	ProcessMessage(msg *kafka.Message) error
	Start() error
	Stop() error
}

// BaseKafkaConsumer is the abstract base struct for Kafka consumers
type BaseKafkaConsumer struct {
	consumer *kafka.Consumer
	name     string
	topic    string
	groupID  string
	server   string
	running  bool
}

// NewBaseKafkaConsumer creates a new base Kafka consumer
func NewBaseKafkaConsumer(name, topic, groupID, server string) *BaseKafkaConsumer {
	return &BaseKafkaConsumer{
		name:    name,
		topic:   topic,
		groupID: groupID,
		server:  server,
		running: false,
	}
}

// Name returns the consumer name
func (b *BaseKafkaConsumer) Name() string {
	return b.name
}

// Topic returns the topic name
func (b *BaseKafkaConsumer) Topic() string {
	return b.topic
}

// GroupID returns the group ID
func (b *BaseKafkaConsumer) GroupID() string {
	return b.groupID
}

// Server returns the Kafka server
func (b *BaseKafkaConsumer) Server() string {
	return b.server
}

// Initialize sets up the Kafka consumer
func (b *BaseKafkaConsumer) Initialize() error {
	consumer, err := kafka.NewConsumer(&kafka.ConfigMap{
		"bootstrap.servers": b.server,
		"group.id":          b.groupID,
		"auto.offset.reset": "earliest",
	})
	if err != nil {
		return fmt.Errorf("failed to create consumer: %v", err)
	}

	err = consumer.Subscribe(b.topic, nil)
	if err != nil {
		consumer.Close()
		return fmt.Errorf("failed to subscribe to topic: %v", err)
	}

	b.consumer = consumer
	return nil
}

// LogStartup prints the ASCII art and consumer information
func (b *BaseKafkaConsumer) LogStartup() {
	fmt.Printf(`
                    
              ░█████╗░░█████╗░███╗░░██╗░██████╗██╗░░░██╗███╗░░░███╗███████╗██████╗░
              ██╔══██╗██╔══██╗████╗░██║██╔════╝██║░░░██║████╗░████║██╔════╝██╔══██╗
              ██║░░╚═╝██║░░██║██╔██╗██║╚█████╗░██║░░░██║██╔████╔██║█████╗░░██████╔╝
              ██║░░██╗██║░░██║██║╚████║░╚═══██╗██║░░░██║██║╚██╔╝██║██╔══╝░░██╔══██╗
              ╚█████╔╝╚█████╔╝██║░╚███║██████╔╝╚██████╔╝██║░╚═╝░██║███████╗██║░░██║
              ░╚════╝░░╚════╝░╚═╝░░╚══╝╚═════╝░░╚═════╝░╚═╝░░░░░╚═╝╚══════╝╚═╝░░╚═╝
                    
              - Name: %s
              - Topic: %s
              - Brokers: %s
              - GroupId: %s

`, b.Name(), b.Topic(), b.Server(), b.GroupID())
}

// Start begins consuming messages
func (b *BaseKafkaConsumer) Start(processor KafkaConsumerInterface) error {
	if err := b.Initialize(); err != nil {
		return err
	}

	b.LogStartup()
	b.running = true

	log.Printf("🚀 Starting Kafka consumer: %s", b.Name())

	for b.running {
		msg, err := b.consumer.ReadMessage(-1)
		if err != nil {
			log.Printf("❌ Error reading message: %v", err)
			continue
		}

		if err := processor.ProcessMessage(msg); err != nil {
			log.Printf("❌ Error processing message: %v", err)
		}
	}

	return nil
}

// Stop stops the consumer
func (b *BaseKafkaConsumer) Stop() error {
	b.running = false
	if b.consumer != nil {
		return b.consumer.Close()
	}
	return nil
}
