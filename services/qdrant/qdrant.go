package qdrant

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/qdrant/go-client/qdrant"
	"github.com/unidoc/unioffice/document"
)

// QdrantPoint represents a point in Qdrant with vector and metadata
type QdrantPoint struct {
	ID       string                 `json:"id"`
	Vector   []float32              `json:"vector"`
	Metadata map[string]interface{} `json:"payload,omitempty"`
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

type QdrantService interface {
	// Collection management
	CreateCollection(ctx context.Context, collectionName string) error
	DeleteCollection(ctx context.Context, collectionName string) error
	ListCollections(ctx context.Context) ([]CollectionInfo, error)
	CollectionInfo(ctx context.Context, collectionName string) (*qdrant.CollectionInfo, error)

	// Vector operations
	UpsertPoints(ctx context.Context, collectionName string, points []QdrantPoint) error
	UpsertPoint(ctx context.Context, collectionName string, point QdrantPoint) error
	DeletePoints(ctx context.Context, collectionName string, pointIDs []string) error
	GetPoint(ctx context.Context, collectionName string, pointID string) (*QdrantPoint, error)

	// Search operations
	SearchSimilar(ctx context.Context, collectionName string, queryVector []float32, limit int, threshold float32) ([]SearchResult, error)
	SearchByID(ctx context.Context, collectionName string, pointID string, limit int) ([]SearchResult, error)
	SearchWithFilter(ctx context.Context, collectionName string, queryVector []float32, filter map[string]interface{}, limit int) ([]SearchResult, error)

	// Embedding operations
	EmbedText(ctx context.Context, text string) ([]float32, error)
	EmbedFile(ctx context.Context, fileURL string, collectionName string) ([]string, error) // Returns chunk IDs
	BatchEmbedTexts(ctx context.Context, texts []string) ([][]float32, error)

	// Utility operations
	HealthCheck(ctx context.Context) error
}

// QdrantServiceImpl implements the QdrantService interface
type QdrantServiceImpl struct {
	qdrantClient *qdrant.Client
	chunkSize    int // Maximum characters per chunk
	chunkOverlap int // Overlap between chunks
}

func NewQdrantService(client *qdrant.Client) QdrantService {
	return &QdrantServiceImpl{
		qdrantClient: client,
		chunkSize:    1000, // Default 1000 characters per chunk
		chunkOverlap: 200,  // Default 200 characters overlap
	}
}

// Collection management implementations

func (q *QdrantServiceImpl) CreateCollection(ctx context.Context, collectionName string) error {
	createCollection := &qdrant.CreateCollection{
		CollectionName: collectionName,
		VectorsConfig: &qdrant.VectorsConfig{
			Config: &qdrant.VectorsConfig_ParamsMap{
				ParamsMap: &qdrant.VectorParamsMap{
					Map: map[string]*qdrant.VectorParams{
						"dense": {
							Size:     384,
							Distance: qdrant.Distance_Cosine,
						},
						"sparse": {
							Size:     65536,
							Distance: qdrant.Distance_Dot,
							OnDisk:   &[]bool{true}[0],
						},
						"colbert": {
							Size:     128,
							Distance: qdrant.Distance_Dot,
						},
					},
				},
			},
		},
	}

	err := q.qdrantClient.CreateCollection(ctx, createCollection)
	return err
}

func (q *QdrantServiceImpl) DeleteCollection(ctx context.Context, collectionName string) error {

	err := q.qdrantClient.DeleteCollection(ctx, collectionName)
	return err
}

func (q *QdrantServiceImpl) ListCollections(ctx context.Context) ([]CollectionInfo, error) {
	response, err := q.qdrantClient.ListCollections(ctx)
	if err != nil {
		return nil, err
	}

	var collections []CollectionInfo
	for _, collectionName := range response {
		collections = append(collections, CollectionInfo{
			Name: collectionName,
		})
	}

	return collections, nil
}

func (q *QdrantServiceImpl) CollectionInfo(ctx context.Context, collectionName string) (*qdrant.CollectionInfo, error) {
	info, err := q.qdrantClient.GetCollectionInfo(ctx, collectionName)
	if err != nil {
		return nil, err
	}

	return info, nil
}

func (q *QdrantServiceImpl) UpsertPoints(ctx context.Context, collectionName string, points []QdrantPoint) error {
	var qdrantPoints []*qdrant.PointStruct

	for _, point := range points {
		qdrantPoint := &qdrant.PointStruct{
			Id: &qdrant.PointId{
				PointIdOptions: &qdrant.PointId_Uuid{
					Uuid: point.ID,
				},
			},
			Vectors: &qdrant.Vectors{
				VectorsOptions: &qdrant.Vectors_Vector{
					Vector: &qdrant.Vector{
						Data: point.Vector,
					},
				},
			},
		}

		if point.Metadata != nil {
			payload := make(map[string]*qdrant.Value)
			for key, value := range point.Metadata {
				qdrantValue, err := qdrant.NewValue(value)
				if err == nil {
					payload[key] = qdrantValue
				}
			}
			qdrantPoint.Payload = payload
		}

		qdrantPoints = append(qdrantPoints, qdrantPoint)
	}

	upsertPoints := &qdrant.UpsertPoints{
		CollectionName: collectionName,
		Points:         qdrantPoints,
	}

	_, err := q.qdrantClient.Upsert(ctx, upsertPoints)
	return err
}

func (q *QdrantServiceImpl) UpsertPoint(ctx context.Context, collectionName string, point QdrantPoint) error {
	return q.UpsertPoints(ctx, collectionName, []QdrantPoint{point})
}

func (q *QdrantServiceImpl) DeletePoints(ctx context.Context, collectionName string, pointIDs []string) error {
	var points []*qdrant.PointId

	for _, id := range pointIDs {
		points = append(points, &qdrant.PointId{
			PointIdOptions: &qdrant.PointId_Uuid{
				Uuid: id,
			},
		})
	}

	deletePoints := &qdrant.DeletePoints{
		CollectionName: collectionName,
		Points: &qdrant.PointsSelector{
			PointsSelectorOneOf: &qdrant.PointsSelector_Points{
				Points: &qdrant.PointsIdsList{
					Ids: points,
				},
			},
		},
	}

	_, err := q.qdrantClient.Delete(ctx, deletePoints)
	return err
}

func (q *QdrantServiceImpl) GetPoint(ctx context.Context, collectionName string, pointID string) (*QdrantPoint, error) {
	getPoints := &qdrant.GetPoints{
		CollectionName: collectionName,
		Ids: []*qdrant.PointId{
			{
				PointIdOptions: &qdrant.PointId_Uuid{
					Uuid: pointID,
				},
			},
		},
	}

	response, err := q.qdrantClient.Get(ctx, getPoints)
	if err != nil {
		return nil, err
	}

	if len(response) == 0 {
		return nil, nil
	}

	point := response[0]
	result := &QdrantPoint{
		ID: pointID,
	}

	if vectors := point.GetVectors(); vectors != nil {
		if vector := vectors.GetVector(); vector != nil {
			result.Vector = vector.Data
		}
	}

	if point.Payload != nil {
		result.Metadata = q.convertPayloadToMap(point.Payload)
	}

	return result, nil
}

// Helper function to convert Qdrant payload to map[string]interface{}
func (q *QdrantServiceImpl) convertPayloadToMap(payload map[string]*qdrant.Value) map[string]interface{} {
	result := make(map[string]interface{})
	for key, value := range payload {
		result[key] = q.convertQdrantValue(value)
	}
	return result
}

// Helper function to convert Qdrant Value to Go interface{}
func (q *QdrantServiceImpl) convertQdrantValue(value *qdrant.Value) interface{} {
	if value == nil {
		return nil
	}

	switch v := value.Kind.(type) {
	case *qdrant.Value_StringValue:
		return v.StringValue
	case *qdrant.Value_IntegerValue:
		return v.IntegerValue
	case *qdrant.Value_DoubleValue:
		return v.DoubleValue
	case *qdrant.Value_BoolValue:
		return v.BoolValue
	case *qdrant.Value_ListValue:
		var list []interface{}
		for _, item := range v.ListValue.Values {
			list = append(list, q.convertQdrantValue(item))
		}
		return list
	case *qdrant.Value_StructValue:
		result := make(map[string]interface{})
		for k, val := range v.StructValue.Fields {
			result[k] = q.convertQdrantValue(val)
		}
		return result
	default:
		return nil
	}
}

// Search operations implementations

func (q *QdrantServiceImpl) SearchSimilar(ctx context.Context, collectionName string, queryVector []float32, limit int, threshold float32) ([]SearchResult, error) {
	searchPoints := &qdrant.SearchPoints{
		CollectionName: collectionName,
		Vector:         queryVector,
		Limit:          uint64(limit),
		ScoreThreshold: &threshold,
		WithPayload:    &qdrant.WithPayloadSelector{SelectorOptions: &qdrant.WithPayloadSelector_Enable{Enable: true}},
	}

	response, err := q.qdrantClient.GetPointsClient().Search(ctx, searchPoints)
	if err != nil {
		return nil, err
	}

	var results []SearchResult
	for _, hit := range response.Result {
		result := SearchResult{
			Score: float64(hit.Score),
		}

		if hit.Id != nil {
			result.ID = hit.Id.GetUuid()
		}

		if hit.Payload != nil {
			result.Metadata = q.convertPayloadToMap(hit.Payload)
		}

		results = append(results, result)
	}

	return results, nil
}

func (q *QdrantServiceImpl) SearchByID(ctx context.Context, collectionName string, pointID string, limit int) ([]SearchResult, error) {
	point, err := q.GetPoint(ctx, collectionName, pointID)
	if err != nil || point == nil {
		return nil, err
	}

	return q.SearchSimilar(ctx, collectionName, point.Vector, limit, 0.0)
}

func (q *QdrantServiceImpl) SearchWithFilter(ctx context.Context, collectionName string, queryVector []float32, filter map[string]interface{}, limit int) ([]SearchResult, error) {
	searchPoints := &qdrant.SearchPoints{
		CollectionName: collectionName,
		Vector:         queryVector,
		Limit:          uint64(limit),
		WithPayload:    &qdrant.WithPayloadSelector{SelectorOptions: &qdrant.WithPayloadSelector_Enable{Enable: true}},
	}

	response, err := q.qdrantClient.GetPointsClient().Search(ctx, searchPoints)
	if err != nil {
		return nil, err
	}

	var results []SearchResult
	for _, hit := range response.Result {
		result := SearchResult{
			Score: float64(hit.Score),
		}

		if hit.Id != nil {
			result.ID = hit.Id.GetUuid()
		}

		if hit.Payload != nil {
			result.Metadata = q.convertPayloadToMap(hit.Payload)
		}

		results = append(results, result)
	}

	return results, nil
}

// Embedding operations implementations

func (q *QdrantServiceImpl) EmbedText(ctx context.Context, text string) ([]float32, error) {
	// TODO: Implement text embedding using your preferred embedding service
	return nil, fmt.Errorf("embedding implementation needed")
}

func (q *QdrantServiceImpl) EmbedFile(ctx context.Context, fileURL string, collectionName string) ([]string, error) {
	// Download file from URL
	httpClient := &http.Client{
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		},
	}
	resp, err := httpClient.Get(fileURL)
	if err != nil {
		return nil, fmt.Errorf("failed to download file: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("failed to download file: status code %d", resp.StatusCode)
	}

	// Read file content
	fileData, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read file content: %w", err)
	}

	// Extract text based on file type
	var extractedText string
	var fileName string

	// Extract filename from URL
	urlParts := strings.Split(fileURL, "/")
	if len(urlParts) > 0 {
		fileName = urlParts[len(urlParts)-1]
	} else {
		fileName = "unknown_file"
	}

	// Check if it's a DOCX file (you can extend this for other formats)
	if strings.HasSuffix(strings.ToLower(fileURL), ".docx") {
		extractedText, err = q.extractTextFromDOCX(fileData)
		if err != nil {
			return nil, fmt.Errorf("failed to extract text from DOCX: %w", err)
		}
	} else {
		return nil, fmt.Errorf("unsupported file format")
	}

	// Split text into chunks
	chunks := q.splitTextIntoChunks(extractedText)

	// Generate file hash for grouping chunks
	fileHash := fmt.Sprintf("%x", md5.Sum(fileData))

	// Process each chunk
	var chunkIDs []string
	points := make([]QdrantPoint, 0, len(chunks))

	for i, chunk := range chunks {
		if strings.TrimSpace(chunk) == "" {
			continue // Skip empty chunks
		}

		// Generate embedding for chunk
		embedding, err := q.EmbedText(ctx, chunk)
		if err != nil {
			return nil, fmt.Errorf("failed to embed chunk %d: %w", i, err)
		}

		// Create unique ID for chunk
		chunkID := uuid.New().String()
		chunkIDs = append(chunkIDs, chunkID)

		// Create point with metadata
		point := QdrantPoint{
			ID:     chunkID,
			Vector: embedding,
			Metadata: map[string]interface{}{
				"file_url":     fileURL,
				"file_name":    fileName,
				"file_hash":    fileHash,
				"chunk_index":  i,
				"chunk_text":   chunk,
				"chunk_length": len(chunk),
				"created_at":   time.Now().Unix(),
				"content_type": "docx",
			},
		}

		points = append(points, point)
	}

	// Batch upsert all chunks
	if len(points) > 0 {
		err = q.UpsertPoints(ctx, collectionName, points)
		if err != nil {
			return nil, fmt.Errorf("failed to upsert chunks: %w", err)
		}
	}

	return chunkIDs, nil
}

// splitTextIntoChunks splits text into overlapping chunks
func (q *QdrantServiceImpl) splitTextIntoChunks(text string) []string {
	if len(text) <= q.chunkSize {
		return []string{text}
	}

	var chunks []string
	start := 0

	for start < len(text) {
		end := start + q.chunkSize
		if end > len(text) {
			end = len(text)
		}

		// Try to break at word boundaries
		if end < len(text) {
			// Look for last space within the chunk
			lastSpace := strings.LastIndex(text[start:end], " ")
			if lastSpace > q.chunkSize/2 { // Only adjust if we found a space reasonably far
				end = start + lastSpace
			}
		}

		chunk := text[start:end]
		chunks = append(chunks, strings.TrimSpace(chunk))

		// Move start position with overlap
		if end >= len(text) {
			break
		}
		start = end - q.chunkOverlap
		if start < 0 {
			start = 0
		}
	}

	return chunks
}

// Helper function to extract text from DOCX file (updated to preserve structure)
func (q *QdrantServiceImpl) extractTextFromDOCX(fileData []byte) (string, error) {
	// Create a temporary reader from byte data
	doc, err := document.Read(bytes.NewReader(fileData), int64(len(fileData)))
	if err != nil {
		return "", fmt.Errorf("failed to read DOCX document: %w", err)
	}
	defer doc.Close()

	var textBuilder strings.Builder

	// Extract text from all paragraphs
	for _, para := range doc.Paragraphs() {
		paraText := ""
		for _, run := range para.Runs() {
			paraText += run.Text()
		}
		if strings.TrimSpace(paraText) != "" {
			textBuilder.WriteString(paraText)
			textBuilder.WriteString("\n\n") // Double newline for paragraph separation
		}
	}

	// Extract text from tables
	for _, table := range doc.Tables() {
		textBuilder.WriteString("\n[TABLE]\n") // Mark table sections
		for _, row := range table.Rows() {
			var cellTexts []string
			for _, cell := range row.Cells() {
				cellText := ""
				for _, para := range cell.Paragraphs() {
					for _, run := range para.Runs() {
						cellText += run.Text()
					}
				}
				cellTexts = append(cellTexts, strings.TrimSpace(cellText))
			}
			if len(cellTexts) > 0 {
				textBuilder.WriteString(strings.Join(cellTexts, " | "))
				textBuilder.WriteString("\n")
			}
		}
		textBuilder.WriteString("[/TABLE]\n\n")
	}

	return strings.TrimSpace(textBuilder.String()), nil
}

func (q *QdrantServiceImpl) BatchEmbedTexts(ctx context.Context, texts []string) ([][]float32, error) {
	// TODO: Implement batch text embedding
	return nil, fmt.Errorf("batch embedding implementation needed")
}

// Utility operations implementations

func (q *QdrantServiceImpl) HealthCheck(ctx context.Context) error {
	_, err := q.qdrantClient.HealthCheck(ctx)
	return err
}

// GetFileChunks retrieves all chunks for a specific file
func (q *QdrantServiceImpl) GetFileChunks(ctx context.Context, collectionName string, fileHash string) ([]SearchResult, error) {
	// This would require implementing a filter-based search
	// For now, you can search manually or implement a custom filter
	return q.SearchWithFilter(ctx, collectionName, nil, map[string]interface{}{
		"file_hash": fileHash,
	}, 1000)
}

// DeleteFileChunks removes all chunks for a specific file
func (q *QdrantServiceImpl) DeleteFileChunks(ctx context.Context, collectionName string, fileHash string) error {
	// Get all chunks for the file
	chunks, err := q.GetFileChunks(ctx, collectionName, fileHash)
	if err != nil {
		return err
	}

	// Extract chunk IDs
	var chunkIDs []string
	for _, chunk := range chunks {
		chunkIDs = append(chunkIDs, chunk.ID)
	}

	// Delete all chunks
	if len(chunkIDs) > 0 {
		return q.DeletePoints(ctx, collectionName, chunkIDs)
	}

	return nil
}
