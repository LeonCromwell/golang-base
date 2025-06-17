package dto


type FileDTO struct {
	FileName string `json:"file_name" binding:"required"`
	FileSize int64  `json:"file_size" binding:"required"`
	FileType string `json:"file_type" binding:"required"`
	FilePath string `json:"file_path" binding:"required"`
	Uploaded string `json:"uploaded" binding:"required"`
	CollectionName string `json:"collection_name" binding:"required"`
}