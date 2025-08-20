package helper

import "sync"

// AppConfig holds the application configuration
type AppConfig struct {
	KafkaServer              string
	ImagePrefixUrl           string
	PORT                     string
	MODE                     string
	SSL                      string
	API_VERSION              string
	HOST                     string
	QDRANT_REST_URL          string
	HUGGINGFACEHUB_API_TOKEN string
}

var (
	instance *AppConfig
	once     sync.Once
)

// GetAppConfig returns the singleton instance of AppConfig
func GetAppConfig() *AppConfig {
	once.Do(func() {
		instance = &AppConfig{
			KafkaServer:              GetEnv("KAFKA_SERVER", "localhost:9092"),
			ImagePrefixUrl:           GetEnv("IMAGE_PREFIX_URL", "https://localhost:9000/"),
			PORT:                     GetEnv("PORT", "9000"),
			MODE:                     GetEnv("ENV", "DEVELOPMENT"),
			SSL:                      GetEnv("SSL", "TRUE"),
			API_VERSION:              GetEnv("API_VERSION", "1.0"),
			HOST:                     GetEnv("HOST", "https://localhost:9000"),
			QDRANT_REST_URL:          GetEnv("QDRANT_REST_URL", "http://localhost:6333"),
			HUGGINGFACEHUB_API_TOKEN: GetEnv("HUGGINGFACEHUB_API_TOKEN", ""),
		}
	})
	return instance
}

// NewAppConfig is deprecated, use GetAppConfig() instead
func NewAppConfig() *AppConfig {
	return GetAppConfig()
}
