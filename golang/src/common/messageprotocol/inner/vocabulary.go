package inner

import (
	"trabajo-final-distribuidos/common/middleware"
)

type VocabularyItem struct {
	Word     string `json:"word"`
	Language string `json:"language"`
}

type VocabularyMessage = RecordsMessage[VocabularyItem]

func SerializeVocabulary(clientID string, batchID uint64, records []VocabularyItem) (*middleware.Message, error) {
	return serializeBatchRecords(clientID, batchID, records)
}

func SerializeVocabularyEOF(clientID string, totalBatches uint64) (*middleware.Message, error) {
	return serializeRecordsEOFWithTotal[VocabularyItem](clientID, totalBatches)
}

func DeserializeVocabulary(message *middleware.Message) (*VocabularyMessage, error) {
	return deserializeRecords[VocabularyItem](message)
}
