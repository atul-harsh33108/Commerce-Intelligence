package consumer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ecommerce/search-service/internal/es"
	"github.com/segmentio/kafka-go"
)

type stubIndexer struct {
	calls  int
	err    error
	events []es.ProductUpdated
}

func (s *stubIndexer) Index(_ context.Context, _ string, ev es.ProductUpdated) error {
	s.calls++
	if s.err != nil {
		return s.err
	}
	s.events = append(s.events, ev)
	return nil
}

type stubDLT struct {
	msgs []kafka.Message
	err  error
}

func (d *stubDLT) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	if d.err != nil {
		return d.err
	}
	d.msgs = append(d.msgs, msgs...)
	return nil
}
func (d *stubDLT) Close() error { return nil }

type stubReader struct {
	committed []kafka.Message
}

func (r *stubReader) FetchMessage(context.Context) (kafka.Message, error) { return kafka.Message{}, nil }
func (r *stubReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	r.committed = append(r.committed, msgs...)
	return nil
}
func (r *stubReader) Stats() kafka.ReaderStats { return kafka.ReaderStats{} }
func (r *stubReader) Close() error             { return nil }

func headerVal(headers []kafka.Header, key string) string {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func TestHandleMessageValidJSON(t *testing.T) {
	idx := &stubIndexer{}
	dlt := &stubDLT{}
	rdr := &stubReader{}
	c := New(Options{
		Topic:         "ecommerce.product.updated",
		GroupID:       "search-service",
		IndexName:     "products",
		Indexer:       idx,
		DLTWriter:     dlt,
		ReaderBuilder: func() MessageReader { return rdr },
		SleepFn:       func(context.Context, time.Duration) error { return nil },
	})

	msg := kafka.Message{
		Topic:     "ecommerce.product.updated",
		Partition: 2,
		Offset:    10,
		Key:       []byte("p1"),
		Value:     []byte(`{"productKey":"p1","productId":1,"name":"n","category":"health_beauty","price":19.99,"active":true}`),
	}
	if err := c.HandleMessage(context.Background(), msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if idx.calls != 1 || len(dlt.msgs) != 0 || len(rdr.committed) != 1 {
		t.Fatalf("unexpected state: calls=%d dlt=%d committed=%d", idx.calls, len(dlt.msgs), len(rdr.committed))
	}
}

func TestHandleMessageMalformedAndBlankKeyGoStraightToSamePartitionDLT(t *testing.T) {
	for _, tc := range []struct {
		name      string
		partition int
		value     string
	}{
		{"invalid json", 2, `{not-json`},
		{"blank key", 1, `{"productKey":"   ","name":"x"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx := &stubIndexer{}
			dlt := &stubDLT{}
			rdr := &stubReader{}
			c := New(Options{
				Topic:         "ecommerce.product.updated",
				GroupID:       "search-service",
				IndexName:     "products",
				Indexer:       idx,
				DLTWriter:     dlt,
				ReaderBuilder: func() MessageReader { return rdr },
				SleepFn:       func(context.Context, time.Duration) error { return nil },
			})

			msg := kafka.Message{
				Topic:     "ecommerce.product.updated",
				Partition: tc.partition,
				Offset:    5,
				Key:       []byte("bad"),
				Value:     []byte(tc.value),
			}
			if err := c.HandleMessage(context.Background(), msg); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if idx.calls != 0 {
				t.Errorf("non-retryable error should not invoke indexer, got %d", idx.calls)
			}
			if len(dlt.msgs) != 1 {
				t.Fatalf("expected 1 DLT message, got %d", len(dlt.msgs))
			}
			got := dlt.msgs[0]
			if got.Topic != "ecommerce.product.updated.search-service.DLT" || got.Partition != tc.partition {
				t.Errorf("unexpected DLT destination: %s p=%d", got.Topic, got.Partition)
			}
			if headerVal(got.Headers, "dlt-original-topic") != "ecommerce.product.updated" {
				t.Errorf("missing dlt-original-topic header")
			}
			if headerVal(got.Headers, "dlt-error") == "" {
				t.Errorf("missing dlt-error header")
			}
			if len(rdr.committed) != 1 {
				t.Errorf("expected source message committed after DLT write")
			}
		})
	}
}

func TestHandleMessageRetriesThenDLTAndNoCommitOnDLTFailure(t *testing.T) {
	var sleeps []time.Duration
	idx := &stubIndexer{err: errors.New("es timeout")}
	dlt := &stubDLT{}
	rdr := &stubReader{}
	c := New(Options{
		Topic:         "ecommerce.product.updated",
		GroupID:       "search-service",
		IndexName:     "products",
		Indexer:       idx,
		DLTWriter:     dlt,
		ReaderBuilder: func() MessageReader { return rdr },
		SleepFn: func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		},
	})

	msg := kafka.Message{
		Topic:     "ecommerce.product.updated",
		Partition: 0,
		Offset:    1,
		Key:       []byte("p1"),
		Value:     []byte(`{"productKey":"p1","active":true}`),
	}
	if err := c.HandleMessage(context.Background(), msg); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if idx.calls != 3 {
		t.Errorf("expected 3 attempts, got %d", idx.calls)
	}
	if len(sleeps) != 2 || sleeps[0] != 500*time.Millisecond || sleeps[1] != 1*time.Second {
		t.Errorf("unexpected backoff delays: %v", sleeps)
	}
	if len(dlt.msgs) != 1 || len(rdr.committed) != 1 {
		t.Errorf("expected DLT write and commit: dlt=%d committed=%d", len(dlt.msgs), len(rdr.committed))
	}

	// If DLT write fails, MUST NOT commit offset.
	dltFail := &stubDLT{err: errors.New("kafka down")}
	rdr2 := &stubReader{}
	c2 := New(Options{
		Topic:         "ecommerce.product.updated",
		GroupID:       "search-service",
		IndexName:     "products",
		Indexer:       &stubIndexer{err: errors.New("es timeout")},
		DLTWriter:     dltFail,
		ReaderBuilder: func() MessageReader { return rdr2 },
		SleepFn:       func(context.Context, time.Duration) error { return nil },
	})
	if err := c2.HandleMessage(context.Background(), msg); err == nil {
		t.Fatal("expected error when DLT write fails")
	}
	if len(rdr2.committed) != 0 {
		t.Errorf("must NOT commit offset when DLT write fails")
	}
}
