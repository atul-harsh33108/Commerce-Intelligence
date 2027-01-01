package es

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/shopspring/decimal"
)

func init() {
	decimal.MarshalJSONWithoutQuotes = true
}

func ptr(s string) *string { return &s }

func TestBuildSearchText(t *testing.T) {
	got := BuildSearchText(ptr("health_beauty #1"), ptr("health_beauty"), ptr("beleza_saúde"))
	want := "health_beauty #1 health_beauty beleza_saúde"
	if got != want {
		t.Errorf("BuildSearchText = %q, want %q", got, want)
	}

	got = BuildSearchText(ptr("Widget"), nil, ptr("   "))
	if got != "Widget" {
		t.Errorf("BuildSearchText with nil/blank = %q, want %q", got, "Widget")
	}

	got = BuildSearchText(nil, ptr(""), ptr("  "))
	if got != "" {
		t.Errorf("BuildSearchText all blank = %q, want empty", got)
	}
}

func TestToDocumentValidationAndJSON(t *testing.T) {
	// Blank productKey is invalid.
	_, err := ToDocument(ProductUpdated{ProductKey: "   "}, time.Now())
	if !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("expected ErrInvalidEvent for blank productKey, got %v", err)
	}

	price := decimal.RequireFromString("59.90")
	id := int64(123)
	now := time.Date(2026, 5, 1, 12, 34, 56, 789000000, time.UTC)

	doc, err := ToDocument(ProductUpdated{
		ProductKey: "abc123",
		ProductID:  &id,
		Name:       ptr("health_beauty #abc123"),
		Category:   ptr("health_beauty"),
		CategoryPt: ptr("beleza_saude"),
		Price:      &price,
		Active:     false, // must be preserved
	}, now)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if doc.Active {
		t.Errorf("expected Active=false to be preserved")
	}
	if doc.IndexedAt != "2026-05-01T12:34:56.789Z" {
		t.Errorf("IndexedAt = %q, want 2026-05-01T12:34:56.789Z", doc.IndexedAt)
	}

	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	if !strings.Contains(s, `"price":59.9`) || strings.Contains(s, `"price":"`) {
		t.Errorf("expected unquoted numeric price 59.9 in JSON, got %s", s)
	}
	if !strings.Contains(s, `"weightGrams":null`) || !strings.Contains(s, `"photosQty":null`) {
		t.Errorf("expected explicit null fields in JSON, got %s", s)
	}
}

func TestBuildCreateIndexBody(t *testing.T) {
	body, err := BuildCreateIndexBody()
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatalf("invalid combined index body JSON: %v", err)
	}
	if !strings.Contains(string(body), `"product_analyzer"`) {
		t.Errorf("expected product_analyzer in settings")
	}
	if !strings.Contains(string(body), `"underscore_to_space"`) {
		t.Errorf("expected underscore_to_space char_filter in settings")
	}
	if !strings.Contains(string(body), `"scaled_float"`) || !strings.Contains(string(body), `"scaling_factor":100`) {
		t.Errorf("expected scaled_float price mapping with scaling_factor 100")
	}
	if !strings.Contains(string(body), `"uuuu-MM-dd'T'HH:mm:ss.SSSXXX"`) {
		t.Errorf("expected exact indexedAt date format")
	}
}
