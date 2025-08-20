package embedding

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
)

// SpladeEmbedder implements embeddings.Embedder interface
type SpladeEmbedder struct {
	ModelName string
	APIKey    string
	BaseURL   string
	Client    *http.Client
	MaxLength int
}

// SpladeResponse represents the response from SPLADE API
type SpladeResponse struct {
	Data []SpladeData `json:"data,omitempty"`
	// Alternative response format
	Embeddings [][]SpladeToken `json:"embeddings,omitempty"`
	Error      string          `json:"error,omitempty"`
}

type SpladeData struct {
	Tokens []SpladeToken `json:"tokens"`
}

type SpladeToken struct {
	Token string  `json:"token"`
	Score float32 `json:"score"`
}

// SpladeRequest represents the request to SPLADE API
type SpladeRequest struct {
	Inputs     []string               `json:"inputs"`
	Parameters map[string]interface{} `json:"parameters,omitempty"`
	Options    RequestOptions         `json:"options"`
}

type RequestOptions struct {
	WaitForModel bool `json:"wait_for_model"`
	UseCache     bool `json:"use_cache"`
}

// NewSpladeEmbedder creates a new SPLADE embedder
func NewSpladeEmbedder(apiKey string) *SpladeEmbedder {
	return &SpladeEmbedder{
		ModelName: "naver/splade-cocondenser-ensembledistil",
		APIKey:    apiKey,
		BaseURL:   "https://api-inference.huggingface.co/models/",
		Client:    &http.Client{},
		MaxLength: 512,
	}
}

// preprocessText adds MASK tokens to text for SPLADE
func (s *SpladeEmbedder) preprocessText(text string) string {
	// Clean and normalize text
	text = strings.TrimSpace(text)
	text = regexp.MustCompile(`\s+`).ReplaceAllString(text, " ")

	// Split into sentences or chunks
	sentences := strings.Split(text, ".")
	var processedSentences []string

	for _, sentence := range sentences {
		sentence = strings.TrimSpace(sentence)
		if sentence == "" {
			continue
		}

		// Add MASK tokens strategically
		words := strings.Fields(sentence)
		if len(words) == 0 {
			continue
		}

		// Method 1: Add MASK at the end of each sentence
		processedSentence := sentence + " [MASK]"

		// Method 2: Insert MASK tokens between words (optional)
		if len(words) > 5 {
			// Insert MASK in the middle for longer sentences
			midPoint := len(words) / 2
			wordsWithMask := make([]string, 0, len(words)+1)
			wordsWithMask = append(wordsWithMask, words[:midPoint]...)
			wordsWithMask = append(wordsWithMask, "[MASK]")
			wordsWithMask = append(wordsWithMask, words[midPoint:]...)
			processedSentence = strings.Join(wordsWithMask, " ")
		}

		processedSentences = append(processedSentences, processedSentence)
	}

	result := strings.Join(processedSentences, ". ")

	// Ensure we have at least one MASK token
	if !strings.Contains(result, "[MASK]") {
		result += " [MASK]"
	}

	return result
}

// EmbedDocuments embeds multiple documents using SPLADE
func (s *SpladeEmbedder) EmbedDocuments(ctx context.Context, texts []string) ([][]float32, error) {
	// Preprocess texts to add MASK tokens
	processedTexts := make([]string, len(texts))
	for i, text := range texts {
		processedTexts[i] = s.preprocessText(text)
	}

	return s.embedTexts(ctx, processedTexts)
}

// EmbedQuery embeds a single query using SPLADE
func (s *SpladeEmbedder) EmbedQuery(ctx context.Context, text string) ([]float32, error) {
	processedText := s.preprocessText(text)
	embeddings, err := s.embedTexts(ctx, []string{processedText})
	if err != nil {
		return nil, err
	}
	if len(embeddings) == 0 {
		return nil, fmt.Errorf("no embeddings returned")
	}
	return embeddings[0], nil
}

// embedTexts is the core method that calls the SPLADE API
func (s *SpladeEmbedder) embedTexts(ctx context.Context, texts []string) ([][]float32, error) {
	// Prepare request with proper parameters for SPLADE
	request := SpladeRequest{
		Inputs: texts,
		Parameters: map[string]interface{}{
			"return_tensors": false,
			"truncation":     true,
			"max_length":     s.MaxLength,
		},
		Options: RequestOptions{
			WaitForModel: true,
			UseCache:     true,
		},
	}

	requestBody, err := json.Marshal(request)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	// Debug: Print request
	fmt.Printf("Request body: %s\n", string(requestBody))

	// Create HTTP request
	url := s.BaseURL + s.ModelName
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewBuffer(requestBody))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	// Set headers
	req.Header.Set("Authorization", "Bearer "+s.APIKey)
	req.Header.Set("Content-Type", "application/json")

	// Make request
	resp, err := s.Client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("failed to make request: %w", err)
	}
	defer resp.Body.Close()

	// Read response
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	// Debug: Print response
	fmt.Printf("Response status: %d\n", resp.StatusCode)
	fmt.Printf("Response body: %s\n", string(body))

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("API request failed with status %d: %s", resp.StatusCode, string(body))
	}

	// Parse response
	var spladeResp SpladeResponse
	if err := json.Unmarshal(body, &spladeResp); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %w", err)
	}

	if spladeResp.Error != "" {
		return nil, fmt.Errorf("API error: %s", spladeResp.Error)
	}

	// Convert SPLADE tokens to sparse embeddings
	return s.convertSpladeToEmbeddings(spladeResp), nil
}

// convertSpladeToEmbeddings converts SPLADE token scores to embeddings
func (s *SpladeEmbedder) convertSpladeToEmbeddings(response SpladeResponse) [][]float32 {
	var embeddings [][]float32

	// Handle different response formats
	if len(response.Data) > 0 {
		// Format 1: Data array
		for _, data := range response.Data {
			embedding := s.tokensToEmbedding(data.Tokens)
			embeddings = append(embeddings, embedding)
		}
	} else if len(response.Embeddings) > 0 {
		// Format 2: Direct embeddings array
		for _, tokens := range response.Embeddings {
			embedding := s.tokensToEmbedding(tokens)
			embeddings = append(embeddings, embedding)
		}
	}

	return embeddings
}

// tokensToEmbedding converts SPLADE tokens to sparse embedding
func (s *SpladeEmbedder) tokensToEmbedding(tokens []SpladeToken) []float32 {
	// Create a vocabulary map (simplified version)
	// In production, you should use the actual BERT vocabulary
	tokenToID := make(map[string]int)
	embedding := make([]float32, 30522) // BERT vocab size

	// Build vocabulary dynamically or load from file
	vocabIndex := 0
	for _, token := range tokens {
		if token.Token == "[MASK]" || token.Token == "[CLS]" || token.Token == "[SEP]" {
			continue // Skip special tokens
		}

		var tokenID int
		if id, exists := tokenToID[token.Token]; exists {
			tokenID = id
		} else {
			tokenID = s.hashToken(token.Token) % 30522
			tokenToID[token.Token] = tokenID
		}

		if tokenID < len(embedding) {
			embedding[tokenID] = token.Score
		}

		vocabIndex++
	}

	return embedding
}

// hashToken creates a hash for token to ID mapping
func (s *SpladeEmbedder) hashToken(token string) int {
	hash := 0
	for _, char := range token {
		hash = hash*31 + int(char)
	}
	if hash < 0 {
		hash = -hash
	}
	return hash
}
