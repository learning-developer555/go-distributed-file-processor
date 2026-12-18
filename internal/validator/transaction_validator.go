package validator

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/xeipuuv/gojsonschema"

	"github.com/learning-developer555/go-distributed-file-processor/internal/models"
)

var amountPattern = regexp.MustCompile(
	`^(0|[1-9][0-9]{0,15})(\.[0-9]{1,2})?$`,
)

type TransactionValidator struct {
	schema *gojsonschema.Schema
}

func NewTransactionValidator(
	schemaPath string,
) (*TransactionValidator, error) {

	schemaData, err := os.ReadFile(schemaPath)

	if err != nil {
		return nil, fmt.Errorf(
			"read transaction schema: %w",
			err,
		)
	}

	schemaLoader := gojsonschema.NewBytesLoader(
		schemaData,
	)

	schema, err := gojsonschema.NewSchema(
		schemaLoader,
	)

	if err != nil {
		return nil, fmt.Errorf(
			"compile transaction schema: %w",
			err,
		)
	}

	return &TransactionValidator{
		schema: schema,
	}, nil
}

func (v *TransactionValidator) Validate(
	data []byte,
) (*models.Transaction, error) {

	if !utf8.Valid(data) {
		return nil, fmt.Errorf("invalid UTF-8 encoding")
	}

	if !json.Valid(data) {
		return nil, fmt.Errorf("malformed JSON")
	}

	documentLoader := gojsonschema.NewBytesLoader(
		data,
	)

	result, err := v.schema.Validate(
		documentLoader,
	)

	if err != nil {
		return nil, fmt.Errorf(
			"validate transaction: %w",
			err,
		)
	}

	if !result.Valid() {

		var validationErrors []string

		for _, validationErr := range result.Errors() {

			validationErrors = append(
				validationErrors,
				validationErr.String(),
			)
		}

		return nil, fmt.Errorf(
			"schema validation failed: %s",
			strings.Join(validationErrors, "; "),
		)
	}

	var transaction models.Transaction

	err = json.Unmarshal(
		data,
		&transaction,
	)

	if err != nil {
		return nil, fmt.Errorf(
			"decode transaction: %w",
			err,
		)
	}
	if !amountPattern.MatchString(transaction.Amount.String()) {
		return nil, fmt.Errorf("invalid monetary amount format")
	}

	if strings.ContainsRune(transaction.TransactionID, '\x00') ||
		strings.ContainsRune(transaction.CustomerID, '\x00') {

		return nil, fmt.Errorf("ID contains prohibited characters")
	}

	return &transaction, nil

}
