package dto

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/ecommerce/payment-service/internal/model"
	"github.com/shopspring/decimal"
)

func TestPaymentResponseNumericAmountAndExplicitNull(t *testing.T) {
	resp := FromModel(model.Payment{
		ID:                42,
		OrderKey:          "ord-1",
		PaymentSequential: 1,
		Method:            model.MethodCreditCard,
		Installments:      1,
		Amount:            decimal.RequireFromString("59.90"),
		Status:            model.StatusCaptured,
		FailureReason:     nil,
		CreatedAt:         time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC),
	})

	b, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	s := string(b)
	if strings.Contains(s, `"amount":"`) {
		t.Fatalf("amount must serialize as a JSON number, got %s", s)
	}
	if !strings.Contains(s, `"amount":59.9`) {
		t.Fatalf("expected numeric amount 59.9, got %s", s)
	}
	if !strings.Contains(s, `"failureReason":null`) {
		t.Fatalf("expected explicit null failureReason, got %s", s)
	}
}

func TestErrorResponseOmitsEmptyFieldErrors(t *testing.T) {
	e := NewErrorResponse(404, "Not Found", "No payments for order x", "/api/payments/order/x")
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}
	if strings.Contains(string(b), "fieldErrors") {
		t.Fatalf("expected fieldErrors omitted when empty, got %s", string(b))
	}
}
