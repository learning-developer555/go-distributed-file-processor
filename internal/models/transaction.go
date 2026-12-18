package models

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type Transaction struct {
	ID            uuid.UUID   `json:"id"`
	JobID         uuid.UUID   `json:"job_id"`
	TransactionID string      `json:"transaction_id"`
	CustomerID    string      `json:"customer_id"`
	Amount        json.Number `json:"amount"`
	Currency      string      `json:"currency"`
	SourceFile    string      `json:"source_file"`
	LineNumber    int64       `json:"line_number"`
	CreatedAt     time.Time   `json:"created_at"`
}

type FailedRecord struct {
	ID           uuid.UUID `json:"id"`
	JobID        uuid.UUID `json:"job_id"`
	SourceFile   string    `json:"source_file"`
	LineNumber   int64     `json:"line_number"`
	RawData      string    `json:"raw_data"`
	ErrorMessage string    `json:"error_message"`
	CreatedAt    time.Time `json:"created_at"`
}
