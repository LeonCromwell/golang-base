package forms

type CreateCollection struct {
	CollectionName string `json:"collection_name"`
	// VectorsConfig  *qdrant.VectorsConfig `json:"vectors_config"`
}
