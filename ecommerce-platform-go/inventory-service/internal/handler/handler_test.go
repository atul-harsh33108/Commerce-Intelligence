package handler

import (
	"reflect"
	"testing"

	"github.com/ecommerce/inventory-service/internal/dto"
)

func TestParseProductKeys(t *testing.T) {
	got := parseProductKeys([]string{"a, b", "c", "b,d", ""})
	want := []string{"a", "b", "c", "d"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestValidateReserveRequest(t *testing.T) {
	errs := validateReserveRequest(dto.ReserveRequest{
		OrderKey: "  ",
		Lines: []dto.ReserveLine{
			{ProductKey: "", Quantity: 0},
		},
	})
	if errs["orderKey"] == "" {
		t.Fatalf("expected orderKey error, got %v", errs)
	}
	if errs["lines[0].productKey"] == "" {
		t.Fatalf("expected lines[0].productKey error, got %v", errs)
	}
	if errs["lines[0].quantity"] == "" {
		t.Fatalf("expected lines[0].quantity error, got %v", errs)
	}

	okErrs := validateReserveRequest(dto.ReserveRequest{
		OrderKey: "ord-1",
		Lines:    []dto.ReserveLine{{ProductKey: "sku-1", Quantity: 1}},
	})
	if len(okErrs) != 0 {
		t.Fatalf("expected no validation errors, got %v", okErrs)
	}
}
