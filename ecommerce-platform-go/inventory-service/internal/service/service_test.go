package service

import (
	"testing"

	"github.com/ecommerce/inventory-service/internal/dto"
)

func TestSortLinesAscendingByProductKey(t *testing.T) {
	in := []dto.ReserveLine{
		{ProductKey: "sku-z", Quantity: 2},
		{ProductKey: "sku-a", Quantity: 1},
		{ProductKey: "sku-m", Quantity: 5},
	}
	got := SortLines(in)
	if got[0].ProductKey != "sku-a" || got[1].ProductKey != "sku-m" || got[2].ProductKey != "sku-z" {
		t.Fatalf("expected ascending sort, got %+v", got)
	}
	// Original slice must not be mutated.
	if in[0].ProductKey != "sku-z" {
		t.Fatalf("SortLines mutated input slice: %+v", in)
	}
}

func TestInsufficientStockErrorMessage(t *testing.T) {
	err := &InsufficientStockError{ProductKey: "prod-1", Requested: 5, Available: 2}
	want := "Insufficient stock for prod-1: requested 5, available 2"
	if err.Error() != want {
		t.Fatalf("got %q, want %q", err.Error(), want)
	}
}
