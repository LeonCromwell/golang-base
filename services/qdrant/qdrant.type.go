package qdrant

import (
	"context"

	"spax-rag/shared/types"

	"github.com/qdrant/go-client/qdrant"
)

// QdrantPoint represents a point in Qdrant with vector and metadata
type QdrantPoint struct {
	ID            string                 `json:"id"`
	DenseVector   []float32              `json:"dense_vector,omitempty"`
	SparseVector  []float32              `json:"sparse_vector,omitempty"`
	ColbertVector []float32              `json:"colbert_vector,omitempty"`
	Metadata      map[string]interface{} `json:"payload,omitempty"`
}

// SearchResult represents a search result from Qdrant
type SearchResult struct {
	ID       string                 `json:"id"`
	Score    float64                `json:"score"`
	Metadata map[string]interface{} `json:"payload,omitempty"`
}

// CollectionInfo represents collection information
type CollectionInfo struct {
	Name        string `json:"name"`
	VectorSize  int    `json:"vector_size"`
	PointsCount int64  `json:"points_count"`
	Status      string `json:"status"`
}

// QdrantServiceImpl implements the QdrantService interface
type QdrantServiceImpl struct {
	qdrantClient *qdrant.Client
	chunkSize    int // Maximum characters per chunk
	chunkOverlap int // Overlap between chunks
}

type QdrantService interface {
	// Collection management
	CreateCollection(ctx context.Context, collectionName string) error
	DeleteCollection(ctx context.Context, collectionName string) error
	ListCollections(ctx context.Context) ([]CollectionInfo, error)
	CollectionInfo(ctx context.Context, collectionName string) (*qdrant.CollectionInfo, error)

	// Vector operations
	UpsertPoints(ctx context.Context, collectionName string, points []QdrantPoint) error
	UpsertPoint(ctx context.Context, collectionName string, point QdrantPoint) error
	// DeletePoints(ctx context.Context, collectionName string, pointIDs []string) error
	GetPoint(ctx context.Context, collectionName string, pointID string) (*QdrantPoint, error)

	// Search operations
	SearchSimilar(ctx context.Context, collectionName string, queryVector []float32, limit int, threshold float32) ([]SearchResult, error)
	SearchByID(ctx context.Context, collectionName string, pointID string, limit int) ([]SearchResult, error)
	SearchWithFilter(ctx context.Context, collectionName string, queryVector []float32, filter map[string]interface{}, limit int) ([]SearchResult, error)

	// Embedding operations
	EmbedText(ctx context.Context, text string) (*types.EmbeddingResult, error)
	EmbedFile(ctx context.Context, fileURL string, collectionName string) ([]string, error) // Returns chunk IDs
	BatchEmbedTexts(ctx context.Context, texts []string) ([][]float32, error)

	// Utility operations
	HealthCheck(ctx context.Context) error
}
