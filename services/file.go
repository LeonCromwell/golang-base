package services

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/google/uuid"
	"github.com/qdrant/go-client/qdrant"
)

type EmbeddingService struct {
	qdrantClient *qdrant.Client
	embeddingAPI string // URL for embedding API (e.g., OpenAI, local model)
	apiKey       string
}

type EmbeddingRequest struct {
	Input string `json:"input"`
	Model string `json:"model"`
}

type EmbeddingResponse struct {
	Data []struct {
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
}

type Document struct {
	ID       string                 `json:"id"`
	Content  string                 `json:"content"`
	Metadata map[string]interface{} `json:"metadata"`
}

func NewEmbeddingService(qdrantURL, embeddingAPI, apiKey string) (*EmbeddingService, error) {
	client, err := qdrant.NewClient(&qdrant.Config{
		Host: qdrantURL,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create Qdrant client: %w", err)
	}

	return &EmbeddingService{
		qdrantClient: client,
		embeddingAPI: embeddingAPI,
		apiKey:       apiKey,
	}, nil
}

// CreateEmbedding creates vector embedding from text
func (s *EmbeddingService) CreateEmbedding(ctx context.Context, text string) ([]float32, error) {
	reqBody := EmbeddingRequest{
		Input: text,
		Model: "text-embedding-ada-002", // or your preferred model
	}

	jsonData, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", s.embeddingAPI, bytes.NewBuffer(jsonData))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.apiKey)

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to make request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("embedding API returned status: %d", resp.StatusCode)
	}

	var embeddingResp EmbeddingResponse
	if err := json.NewDecoder(resp.Body).Decode(&embeddingResp); err != nil {
		return nil, fmt.Errorf("failed to decode response: %w", err)
	}

	if len(embeddingResp.Data) == 0 {
		return nil, fmt.Errorf("no embedding data received")
	}

	return embeddingResp.Data[0].Embedding, nil
}

// CreateCollection creates a new collection in Qdrant
func (s *EmbeddingService) CreateCollection(ctx context.Context, collectionName string, vectorSize uint64) error {
	return s.qdrantClient.CreateCollection(ctx, &qdrant.CreateCollection{
		CollectionName: collectionName,
		VectorsConfig: qdrant.NewVectorsConfig(&qdrant.VectorParams{
			Size:     vectorSize,
			Distance: qdrant.Distance_Cosine,
		}),
	})
}

// SaveVector saves a document with its vector embedding to Qdrant
func (s *EmbeddingService) SaveVector(ctx context.Context, collectionName string, doc Document) error {
	// Create embedding for the document content
	embedding, err := s.CreateEmbedding(ctx, doc.Content)
	if err != nil {
		return fmt.Errorf("failed to create embedding: %w", err)
	}

	// Generate ID if not provided
	if doc.ID == "" {
		doc.ID = uuid.New().String()
	}

	// Prepare payload
	payload := make(map[string]*qdrant.Value)
	payload["content"] = qdrant.NewValueString(doc.Content)

	for key, value := range doc.Metadata {
		switch v := value.(type) {
		case string:
			payload[key] = qdrant.NewValueString(v)
		case int:
			payload[key] = qdrant.NewValueInt(int64(v))
		case float64:
			payload[key] = qdrant.NewValueDouble(v)
		case bool:
			payload[key] = qdrant.NewValueBool(v)
		}
	}

	// Create point
	point := &qdrant.PointStruct{
		Id:      &qdrant.PointId{PointIdOptions: &qdrant.PointId_Uuid{}},
		Vectors: qdrant.NewVectorsDense(embedding),
		Payload: payload,
	}

	// Upsert point to collection
	_, err = s.qdrantClient.Upsert(ctx, &qdrant.UpsertPoints{
		CollectionName: collectionName,
		Points:         []*qdrant.PointStruct{point},
	})

	if err != nil {
		return fmt.Errorf("failed to upsert point: %w", err)
	}

	return nil
}

// SearchSimilar searches for similar vectors in Qdrant
func (s *EmbeddingService) SearchSimilar(ctx context.Context, collectionName string, query string, limit uint64) ([]*qdrant.ScoredPoint, error) {
	// Create embedding for the query
	queryEmbedding, err := s.CreateEmbedding(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("failed to create query embedding: %w", err)
	}

	// Search similar vectors
	searchResult, err := s.qdrantClient.Query(ctx, &qdrant.QueryPoints{
		CollectionName: collectionName,
		Query: &qdrant.Query{
			Variant: &qdrant.Query_Nearest{
				Nearest: &qdrant.VectorInput{
					Variant: &qdrant.VectorInput_Dense{
						Dense: &qdrant.DenseVector{
							Data: queryEmbedding,
						},
					},
				},
			},
		},
		Limit:       &limit,
		WithPayload: &qdrant.WithPayloadSelector{SelectorOptions: &qdrant.WithPayloadSelector_Enable{Enable: true}},
	})

	if err != nil {
		return nil, fmt.Errorf("failed to search: %w", err)
	}

	return searchResult, nil
}

// DeleteCollection deletes a collection from Qdrant
func (s *EmbeddingService) DeleteCollection(ctx context.Context, collectionName string) error {
	return s.qdrantClient.DeleteCollection(ctx, collectionName)
}

// BatchSaveVectors saves multiple documents with their embeddings
func (s *EmbeddingService) BatchSaveVectors(ctx context.Context, collectionName string, docs []Document) error {
	points := make([]*qdrant.PointStruct, len(docs))

	for i, doc := range docs {
		// Create embedding for each document
		embedding, err := s.CreateEmbedding(ctx, doc.Content)
		if err != nil {
			return fmt.Errorf("failed to create embedding for doc %d: %w", i, err)
		}

		// Generate ID if not provided
		if doc.ID == "" {
			doc.ID = uuid.New().String()
		}

		// Prepare payload
		payload := make(map[string]*qdrant.Value)
		payload["content"] = qdrant.NewValueString(doc.Content)

		for key, value := range doc.Metadata {
			switch v := value.(type) {
			case string:
				payload[key] = qdrant.NewValueString(v)
			case int:
				payload[key] = qdrant.NewValueInt(int64(v))
			case float64:
				payload[key] = qdrant.NewValueDouble(v)
			case bool:
				payload[key] = qdrant.NewValueBool(v)
			}
		}

		points[i] = &qdrant.PointStruct{
			Id:      &qdrant.PointId{PointIdOptions: &qdrant.PointId_Uuid{}},
			Vectors: qdrant.NewVectorsDense(embedding),
			Payload: payload,
		}

	}

	// Batch upsert
	_, err := s.qdrantClient.Upsert(ctx, &qdrant.UpsertPoints{
		CollectionName: collectionName,
		Points:         points,
	})

	if err != nil {
		return fmt.Errorf("failed to batch upsert points: %w", err)
	}

	return nil
}
