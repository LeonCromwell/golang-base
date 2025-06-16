package db

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	_redis "github.com/go-redis/redis/v7"
	"github.com/qdrant/go-client/qdrant"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// DB ...
type DB struct {
	*mongo.Client
}

var db *mongo.Client

// Init ...
func Init() {
	uri := fmt.Sprintf("mongodb://%s/%s",
		os.Getenv("DB_HOST"),
		os.Getenv("DB_NAME"))

	var err error
	db, err = ConnectDB(uri)
	if err != nil {
		log.Fatal(err)
	}
}

// ConnectDB ...
func ConnectDB(uri string) (*mongo.Client, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, err := mongo.Connect(ctx, options.Client().ApplyURI(uri))
	if err != nil {
		return nil, err
	}

	// Ping the database
	err = client.Ping(ctx, nil)
	if err != nil {
		return nil, err
	}

	return client, nil
}

// GetDB ...
func GetDB() *mongo.Client {
	return db
}

// RedisClient ...
var RedisClient *_redis.Client

// InitRedis ...
func InitRedis(selectDB ...int) {
	var redisHost = os.Getenv("REDIS_HOST")
	var redisPassword = os.Getenv("REDIS_PASSWORD")

	RedisClient = _redis.NewClient(&_redis.Options{
		Addr:     redisHost,
		Password: redisPassword,
		DB:       selectDB[0],
	})
}

// GetRedis ...
func GetRedis() *_redis.Client {
	return RedisClient
}

var QdrantClient *qdrant.Client

// InitQdrant ...
func InitQdrant() {
	client, err := qdrant.NewClient(&qdrant.Config{
		Host: "localhost",
		Port: 6334,
	})
	if err != nil {
		log.Fatal(err)
	}
	QdrantClient = client
}

// GetQdrant ...
func GetQdrant() *qdrant.Client {
	return QdrantClient
}
