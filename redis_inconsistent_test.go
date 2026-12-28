package goripr

import (
	"context"
	"errors"
	"testing"
)

// initRDB6399 connects to the dedicated test Redis on port 6399 (see
// docker run --network host redis:7-alpine redis-server --port 6399 ...),
// so the existing suite's hard-coded localhost:6379 is not required.
func initRDB6399(t *testing.T) *Client {
	t.Helper()
	c, err := NewClient(context.TODO(), Options{Addr: "localhost:6399", DB: 0})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	if err := c.Reset(context.TODO()); err != nil {
		t.Fatalf("Reset: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// seedMismatchedPair writes a lower bound and an upper bound for the same
// IP interval but with different reasons, i.e. the inconsistent state
// reported in #18 (panic: reasons inconsistent in Find).
func seedMismatchedPair(t *testing.T, c *Client) {
	t.Helper()
	ctx := context.TODO()
	low := newBoundary("10.0.0.0", "reason-a", true, false)
	high := newBoundary("10.0.0.10", "reason-b", false, true)
	tx := c.rdb.TxPipeline()
	low.Insert(ctx, tx)
	high.Insert(ctx, tx)
	if _, err := tx.Exec(ctx); err != nil {
		t.Fatalf("seed mismatched pair: %v", err)
	}
}

func TestFind_MismatchedReasonsReturnsErrDatabaseInconsistent(t *testing.T) {
	c := initRDB6399(t)
	seedMismatchedPair(t, c)

	// Must return ErrDatabaseInconsistent (as documented on Find),
	// not panic.
	_, err := c.Find(context.TODO(), "10.0.0.5")
	if !errors.Is(err, ErrDatabaseInconsistent) {
		t.Fatalf("Find() error = %v, want ErrDatabaseInconsistent", err)
	}
}

func TestUpdateReasonOf_MismatchedReasonsReturnsErrDatabaseInconsistent(t *testing.T) {
	c := initRDB6399(t)
	seedMismatchedPair(t, c)

	err := c.UpdateReasonOf(context.TODO(), "10.0.0.5", func(old string) string { return old })
	if !errors.Is(err, ErrDatabaseInconsistent) {
		t.Fatalf("UpdateReasonOf() error = %v, want ErrDatabaseInconsistent", err)
	}
}

func TestFind_MatchedReasonsStillWorks(t *testing.T) {
	c := initRDB6399(t)
	if err := c.Insert(context.TODO(), "10.0.0.0 - 10.0.0.10", "ok"); err != nil {
		t.Fatalf("Insert: %v", err)
	}
	got, err := c.Find(context.TODO(), "10.0.0.5")
	if err != nil {
		t.Fatalf("Find: %v", err)
	}
	if got != "ok" {
		t.Fatalf("Find() = %q, want %q", got, "ok")
	}
}
