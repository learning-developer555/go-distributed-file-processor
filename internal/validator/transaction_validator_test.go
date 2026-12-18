package validator

import "testing"

func TestTransactionValidator(t *testing.T) {

	v, err := NewTransactionValidator(
		"../../schemas/transaction.schema.json",
	)

	if err != nil {
		t.Fatalf("initialize validator: %v", err)
	}

	tests := []struct {
		name    string
		data    string
		wantErr bool
	}{
		{
			name: "valid transaction",
			data: `{
				"transaction_id":"TXN001",
				"customer_id":"CUST001",
				"amount":250.50,
				"currency":"USD"
			}`,
			wantErr: false,
		},
		{
			name: "negative amount",
			data: `{
				"transaction_id":"TXN002",
				"customer_id":"CUST002",
				"amount":-500,
				"currency":"USD"
			}`,
			wantErr: true,
		},
		{
			name: "missing customer ID",
			data: `{
				"transaction_id":"TXN003",
				"amount":100,
				"currency":"USD"
			}`,
			wantErr: true,
		},
		{
			name: "invalid currency format",
			data: `{
				"transaction_id":"TXN004",
				"customer_id":"CUST004",
				"amount":100,
				"currency":"usd"
			}`,
			wantErr: true,
		},
		{
			name:    "malformed JSON",
			data:    `{"transaction_id":`,
			wantErr: true,
		},
		{
			name: "invalid amount precision",
			data: `{
				"transaction_id":"TXN005",
				"customer_id":"CUST005",
				"amount":10.123,
				"currency":"USD"
			}`,
			wantErr: true,
		},
	}

	for _, tt := range tests {

		t.Run(tt.name, func(t *testing.T) {

			transaction, err := v.Validate(
				[]byte(tt.data),
			)

			if (err != nil) != tt.wantErr {
				t.Fatalf(
					"Validate() error = %v, wantErr = %v",
					err,
					tt.wantErr,
				)
			}

			if !tt.wantErr && transaction == nil {
				t.Fatal("expected valid transaction")
			}
		})
	}
}
