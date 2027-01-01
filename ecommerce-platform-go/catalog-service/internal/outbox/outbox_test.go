package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ecommerce/catalog-service/internal/dto"
	"github.com/ecommerce/catalog-service/internal/model"
	"github.com/shopspring/decimal"
	"go.opentelemetry.io/otel/trace"
	"gorm.io/gorm"
)

func TestTraceparentRoundTrip(t *testing.T) {
	raw := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	sc, ok := ParseTraceparent(&raw)
	if !ok {
		t.Fatal("expected valid traceparent")
	}
	if !sc.IsSampled() || sc.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("unexpected span context: %+v", sc)
	}

	ctx := trace.ContextWithSpanContext(context.Background(), sc)
	formatted := CurrentTraceparent(ctx)
	if formatted == nil || *formatted != raw {
		t.Fatalf("CurrentTraceparent = %v, want %s", formatted, raw)
	}

	bad := "not-a-traceparent"
	if _, ok := ParseTraceparent(&bad); ok {
		t.Fatal("expected malformed traceparent to be rejected")
	}
}

func TestOutboxWriterRefusesNonTransaction(t *testing.T) {
	w := NewOutboxWriter(nil)
	// Nil tx.
	if _, err := w.Append(context.Background(), nil, "Product", "k", "ProductUpdated", "t", map[string]string{}); !errors.Is(err, ErrNoActiveTransaction) {
		t.Fatalf("expected ErrNoActiveTransaction for nil tx, got %v", err)
	}
	// Bare gorm.DB with no ConnPool transaction.
	db := &gorm.DB{Statement: &gorm.Statement{}}
	if _, err := w.Append(context.Background(), db, "Product", "k", "ProductUpdated", "t", map[string]string{}); !errors.Is(err, ErrNoActiveTransaction) {
		t.Fatalf("expected ErrNoActiveTransaction for non-tx db, got %v", err)
	}
}

func TestProductUpdatedJSONWireContract(t *testing.T) {
	cat := "health_beauty"
	catPt := "beleza_saude"
	price := decimal.RequireFromString("59.90")
	p := model.Product{
		ID:          1,
		ProductKey:  "aaa111",
		Name:        "health_beauty #aaa111",
		Category:    &cat,
		CategoryKey: &catPt,
		Price:       &price,
		Active:      true,
	}
	ev := dto.ProductUpdatedFromModel(p, time.Date(2026, 1, 1, 12, 0, 0, 123456000, time.UTC))
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	s := string(b)
	if strings.Contains(s, `"price":"`) {
		t.Fatalf("price must be JSON number, got: %s", s)
	}
	if !strings.Contains(s, `"categoryPt":"beleza_saude"`) {
		t.Fatalf("expected categoryPt from CategoryKey, got: %s", s)
	}
	if !strings.Contains(s, `"weightGrams":null`) || !strings.Contains(s, `"photosQty":null`) {
		t.Fatalf("expected explicit null fields, got: %s", s)
	}
}
