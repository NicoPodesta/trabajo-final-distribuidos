package inner

import (
	"trabajo-final-distribuidos/common/middleware"
	"trabajo-final-distribuidos/common/result"
)

type Q3ResultsMessage = ResultsMessage[result.Q3Result]

func NewQ3ResultsMessage(clientID string, joinID int, batchID uint64, records []result.Q3Result) *Q3ResultsMessage {
	return &Q3ResultsMessage{
		ResultHeader: ResultHeader{
			Type:     MsgData,
			ClientID: clientID,
			QueryID:  Q3,
			BatchID:  batchID,
			JoinID:   &joinID,
		},
		Records: records,
	}
}

func NewQ3ResultsEOF(clientID string, joinID int) *Q3ResultsMessage {
	msg := NewResultsEOF[result.Q3Result](Q3, clientID)
	msg.JoinID = &joinID
	return msg
}

func SerializeQ3Results(clientID string, joinID int, batchID uint64, records []result.Q3Result) (*middleware.Message, error) {
	return NewQ3ResultsMessage(clientID, joinID, batchID, records).Serialize()
}

func SerializeQ3ResultsEOF(clientID string, joinID int) (*middleware.Message, error) {
	return NewQ3ResultsEOF(clientID, joinID).Serialize()
}

func DeserializeQ3Results(message *middleware.Message) (*Q3ResultsMessage, error) {
	return deserializeResults[result.Q3Result](message)
}
