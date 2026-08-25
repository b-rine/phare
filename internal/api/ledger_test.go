package api_test

import (
	"fmt"
	"net/http"
	"sync"
	"testing"

	"github.com/google/uuid"
)

// The ledger's whole promise is that a client can blindly resend a batch it is
// not sure landed. These tests exercise that under real concurrency against
// real Postgres, because the guarantee is a unique-index guarantee.

func TestConcurrentDuplicateBatchInsertsExactlyOnce(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()

	const writers = 24
	const recordsPerBatch = 20
	body := map[string]any{"batch_id": uuid.NewString(), "records": poseRecords(recordsPerBatch)}

	var mu sync.Mutex
	outcomes := map[string]int{}

	var start sync.WaitGroup
	var done sync.WaitGroup
	start.Add(1)
	for i := 0; i < writers; i++ {
		done.Add(1)
		go func() {
			defer done.Done()
			start.Wait() // release every writer into the same instant
			code, raw := h.req("POST", fmt.Sprintf("/runs/%d/poses", runID), body)
			mu.Lock()
			defer mu.Unlock()
			if code != http.StatusAccepted {
				outcomes[fmt.Sprintf("http %d", code)]++
				return
			}
			outcomes[status(raw)]++
		}()
	}
	start.Done()
	done.Wait()

	if outcomes["accepted"] != 1 {
		t.Errorf("expected exactly 1 accepted, got %d (outcomes: %v)", outcomes["accepted"], outcomes)
	}
	if outcomes["duplicate"] != writers-1 {
		t.Errorf("expected %d duplicates, got %d (outcomes: %v)", writers-1, outcomes["duplicate"], outcomes)
	}
	if got := h.count("poses", runID); got != recordsPerBatch {
		t.Errorf("expected %d rows, got %d", recordsPerBatch, got)
	}
	if got := h.ledgerCount(runID, "poses"); got != 1 {
		t.Errorf("expected 1 ledger row, got %d", got)
	}
}

func TestConcurrentDistinctBatchesAllLand(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()

	const writers = 24
	const recordsPerBatch = 10

	var mu sync.Mutex
	accepted := 0

	var start sync.WaitGroup
	var done sync.WaitGroup
	start.Add(1)
	for i := 0; i < writers; i++ {
		done.Add(1)
		go func() {
			defer done.Done()
			body := map[string]any{"batch_id": uuid.NewString(), "records": poseRecords(recordsPerBatch)}
			start.Wait()
			code, raw := h.req("POST", fmt.Sprintf("/runs/%d/poses", runID), body)
			mu.Lock()
			defer mu.Unlock()
			if code == http.StatusAccepted && status(raw) == "accepted" {
				accepted++
			}
		}()
	}
	start.Done()
	done.Wait()

	if accepted != writers {
		t.Errorf("expected %d accepted, got %d", writers, accepted)
	}
	if got, want := h.count("poses", runID), writers*recordsPerBatch; got != want {
		t.Errorf("expected %d rows, got %d", want, got)
	}
	if got := h.ledgerCount(runID, "poses"); got != writers {
		t.Errorf("expected %d ledger rows, got %d", writers, got)
	}
}

func TestSequentialDuplicateIsANoOp(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	body := map[string]any{"batch_id": uuid.NewString(), "records": poseRecords(5)}
	path := fmt.Sprintf("/runs/%d/poses", runID)

	code, raw := h.req("POST", path, body)
	if code != http.StatusAccepted || status(raw) != "accepted" {
		t.Fatalf("first send: %d %s", code, raw)
	}
	code, raw = h.req("POST", path, body)
	if code != http.StatusAccepted || status(raw) != "duplicate" {
		t.Fatalf("resend: %d %s", code, raw)
	}
	if got := h.count("poses", runID); got != 5 {
		t.Errorf("resend changed row count: got %d, want 5", got)
	}
}

// The same batch_id in a different stream is a different batch — the ledger key
// is (run_id, stream, batch_id), not batch_id alone.
func TestSameBatchIDInAnotherStreamIsANewClaim(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	batchID := uuid.NewString()

	_, raw := h.req("POST", fmt.Sprintf("/runs/%d/poses", runID),
		map[string]any{"batch_id": batchID, "records": poseRecords(3)})
	if status(raw) != "accepted" {
		t.Fatalf("poses: %s", raw)
	}

	imu := []map[string]any{{"seq": 0, "t": 0.0, "ax": 1.0, "ay": 0.0, "az": 9.8, "gx": 0.0, "gy": 0.0, "gz": 0.0}}
	_, raw = h.req("POST", fmt.Sprintf("/runs/%d/imu", runID),
		map[string]any{"batch_id": batchID, "records": imu})
	if status(raw) != "accepted" {
		t.Errorf("same batch_id in imu should be a new claim, got %s", raw)
	}
}

// The same batch_id under a different run is likewise a different batch.
func TestSameBatchIDInAnotherRunIsANewClaim(t *testing.T) {
	h := newHarness(t)
	first, second := h.createRun(), h.createRun()
	batchID := uuid.NewString()
	body := map[string]any{"batch_id": batchID, "records": poseRecords(2)}

	if _, raw := h.req("POST", fmt.Sprintf("/runs/%d/poses", first), body); status(raw) != "accepted" {
		t.Fatalf("first run: %s", raw)
	}
	if _, raw := h.req("POST", fmt.Sprintf("/runs/%d/poses", second), body); status(raw) != "accepted" {
		t.Errorf("second run should be a new claim, got %s", raw)
	}
}

// A rejected batch must leave no trace at all — not one record and not the
// ledger claim — or a client that fixes its payload and resends with the same
// batch_id would be silently told "duplicate" and lose the whole batch.
func TestRejectedBatchLeavesNoLedgerClaim(t *testing.T) {
	h := newHarness(t)
	runID := h.createRun()
	batchID := uuid.NewString()
	path := fmt.Sprintf("/runs/%d/poses", runID)

	bad := poseRecords(4)
	bad[3]["x"] = "not a number"
	code, _ := h.req("POST", path, map[string]any{"batch_id": batchID, "records": bad})
	if code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for an invalid record, got %d", code)
	}
	if got := h.count("poses", runID); got != 0 {
		t.Errorf("a rejected batch inserted %d rows", got)
	}
	if got := h.ledgerCount(runID, "poses"); got != 0 {
		t.Errorf("a rejected batch left %d ledger rows", got)
	}

	_, raw := h.req("POST", path, map[string]any{"batch_id": batchID, "records": poseRecords(4)})
	if status(raw) != "accepted" {
		t.Errorf("corrected resend with the same batch_id should be accepted, got %s", raw)
	}
	if got := h.count("poses", runID); got != 4 {
		t.Errorf("corrected resend stored %d rows, want 4", got)
	}
}
