package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/google/uuid"
)

func newMockStore(t *testing.T) (*Store, sqlmock.Sqlmock) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("failed to create sqlmock: %v", err)
	}
	return &Store{db: db}, mock
}

func TestEnqueue_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	payload := json.RawMessage(`{"key": "value"}`)
	expectedQueueID := int64(42)
	visibleAfter := time.Now()

	mock.ExpectQuery(`INSERT INTO execution_queue`).
		WithArgs(executionID, payload, visibleAfter).
		WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(expectedQueueID))

	id, err := store.Enqueue(ctx, nil, executionID, payload, visibleAfter)
	if err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}
	if id != expectedQueueID {
		t.Errorf("got id %d, want %d", id, expectedQueueID)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestEnqueue_ExecutionNotFound(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	payload := json.RawMessage(`{}`)

	mock.ExpectQuery(`INSERT INTO execution_queue`).
		WithArgs(executionID, payload).
		WillReturnError(sql.ErrNoRows)

	_, err := store.Enqueue(ctx, nil, executionID, payload, time.Now())
	if err == nil {
		t.Error("expected error, got nil")
	}
}

// expectEmptyReap registers the automatic-recovery lookup that runs first
// inside every DequeueBatch transaction, returning no exhausted executions.
func expectEmptyReap(mock sqlmock.Sqlmock) {
	mock.ExpectQuery(`SELECT execution_id, attempt FROM execution_queue`).
		WithArgs(MaxRetries).
		WillReturnRows(sqlmock.NewRows([]string{"execution_id", "attempt"}))
}

// DequeueBatch Tests
func TestDequeueBatch_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	exec1 := uuid.New()
	exec2 := uuid.New()
	queueID1 := int64(1)
	queueID2 := int64(2)
	payload1 := json.RawMessage(`{"task": "test1"}`)
	payload2 := json.RawMessage(`{"task": "test2"}`)

	mock.ExpectBegin()

	// Automatic recovery runs first: nothing exhausted.
	expectEmptyReap(mock)

	// SELECT ... FOR UPDATE SKIP LOCKED LIMIT 3
	mock.ExpectQuery(`SELECT id, execution_id, payload FROM execution_queue`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload"}).
			AddRow(queueID1, exec1, payload1).
			AddRow(queueID2, exec2, payload2))

	// Bulk UPDATE visibility timeout
	mock.ExpectExec(`UPDATE execution_queue`).
		WillReturnResult(sqlmock.NewResult(0, 2))

	// Bulk UPDATE executions status
	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 2))

	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, nil, 3)
	if err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}
	if len(items) != 2 {
		t.Errorf("expected 2 items, got %d", len(items))
	}
	if items[0].ExecutionID != exec1 {
		t.Errorf("got executionID %v, want %v", items[0].ExecutionID, exec1)
	}
	if items[1].ExecutionID != exec2 {
		t.Errorf("got executionID %v, want %v", items[1].ExecutionID, exec2)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestDequeueBatch_PriorityQueryStructure(t *testing.T) {
	// We use sqlmock NOT to test sorting, but to test that we generated the correct SQL.
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	tenantID := uuid.New()

	mock.ExpectBegin()
	expectEmptyReap(mock)

	// Verify that the generated SQL explicitly includes "ORDER BY priority DESC"
	// and "created_at ASC", and that it never hands out exhausted items
	// (attempt <= MaxRetries guard). This catches regression if someone
	// deletes the sorting or the exhaustion guard.
	claimPattern := fmt.Sprintf(
		`SELECT id, execution_id, payload FROM execution_queue .* attempt <= %d .* ORDER BY priority DESC, created_at ASC FOR UPDATE SKIP LOCKED .*`,
		MaxRetries)
	mock.ExpectQuery(claimPattern).
		WithArgs(1, sqlmock.AnyArg()). // Limit, TenantID array
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload"}).
			AddRow(100, uuid.New(), []byte("{}"))) // Mock returns dummy data

	// Mock the subsequent updates (attempt count sync)
	mock.ExpectExec(`UPDATE execution_queue`).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectExec(`UPDATE executions`).WillReturnResult(sqlmock.NewResult(1, 1))
	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, []uuid.UUID{tenantID}, 1)

	if err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}
	if len(items) != 1 {
		t.Errorf("Expected 1 item, got %d", len(items))
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("Unfulfilled expectations: %v", err)
	}
}

func TestDequeueBatch_EmptyQueue(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()

	mock.ExpectBegin()
	expectEmptyReap(mock)
	mock.ExpectQuery(`SELECT id, execution_id, payload FROM execution_queue`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload"})) // Empty result
	mock.ExpectRollback()

	items, err := store.DequeueBatch(ctx, nil, 5)
	if err != nil {
		t.Errorf("expected no error for empty queue, got %v", err)
	}
	if len(items) != 0 {
		t.Errorf("expected 0 items, got %d", len(items))
	}
}

func TestDequeueBatch_WithTenantFilter(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	tenantIDs := []uuid.UUID{uuid.New(), uuid.New()}
	execID := uuid.New()
	queueID := int64(5)
	payload := json.RawMessage(`{}`)

	mock.ExpectBegin()

	// Automatic recovery runs first: nothing exhausted.
	expectEmptyReap(mock)

	// Should include tenant filter in query
	mock.ExpectQuery(`SELECT id, execution_id, payload FROM execution_queue`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload"}).
			AddRow(queueID, execID, payload))

	mock.ExpectExec(`UPDATE execution_queue`).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, tenantIDs, 10)
	if err != nil {
		t.Fatalf("DequeueBatch with tenant filter failed: %v", err)
	}
	if len(items) != 1 {
		t.Errorf("expected 1 item, got %d", len(items))
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestDequeueBatch_LimitDefaultsToOne(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()

	mock.ExpectBegin()
	expectEmptyReap(mock)
	mock.ExpectQuery(`SELECT id, execution_id, payload FROM execution_queue`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload"}))
	mock.ExpectRollback()

	// Limit of 0 should default to 1
	_, err := store.DequeueBatch(ctx, nil, 0)
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

func TestDequeueBatch_SingleItem(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	execID := uuid.New()
	queueID := int64(1)
	payload := json.RawMessage(`{"single": true}`)

	mock.ExpectBegin()

	expectEmptyReap(mock)

	mock.ExpectQuery(`SELECT id, execution_id, payload FROM execution_queue`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload"}).
			AddRow(queueID, execID, payload))

	mock.ExpectExec(`UPDATE execution_queue`).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectExec(`UPDATE executions`).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, nil, 1)
	if err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}
	if len(items) != 1 {
		t.Errorf("expected 1 item, got %d", len(items))
	}
	if string(items[0].Payload) != string(payload) {
		t.Errorf("got payload %s, want %s", items[0].Payload, payload)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

// TestDequeueBatch_ReapsLostExecutions covers the poison-pill scenario: the
// queue contains only an exhausted execution (claimed MaxRetries+1 times,
// never reported back). It must be dead-lettered, removed from the queue and
// marked FAILED — and crucially the recovery must be committed even though
// nothing remains to be claimed.
func TestDequeueBatch_ReapsLostExecutions(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	lostID := uuid.New()

	mock.ExpectBegin()

	// Recovery finds one exhausted lost execution.
	mock.ExpectQuery(`SELECT execution_id, attempt FROM execution_queue`).
		WithArgs(MaxRetries).
		WillReturnRows(sqlmock.NewRows([]string{"execution_id", "attempt"}).
			AddRow(lostID, MaxRetries+1))

	// DLQ insert (idempotent), queue cleanup, terminal state — one transaction.
	mock.ExpectExec(`INSERT INTO execution_dlq .* ON CONFLICT`).
		WithArgs(lostContactErrMsg, sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE executions`).
		WithArgs("FAILED", lostContactErrMsg, sqlmock.AnyArg(), "SUCCEEDED", "FAILED", "CANCELLED").
		WillReturnResult(sqlmock.NewResult(0, 1))

	// Nothing left to claim.
	mock.ExpectQuery(`SELECT id, execution_id, payload FROM execution_queue`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload"}))

	// Recovery must be committed even though nothing was claimable.
	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, nil, 5)
	if err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}
	if len(items) != 0 {
		t.Errorf("expected no items, got %d", len(items))
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

// TestDequeueBatch_ReapAndClaimInSameTransaction verifies that recovering an
// exhausted execution and claiming a healthy one happen in a single commit.
func TestDequeueBatch_ReapAndClaimInSameTransaction(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	lostID := uuid.New()
	healthyID := uuid.New()
	queueID := int64(7)
	payload := json.RawMessage(`{"task": "healthy"}`)

	mock.ExpectBegin()

	// Recovery: one exhausted lost execution.
	mock.ExpectQuery(`SELECT execution_id, attempt FROM execution_queue`).
		WithArgs(MaxRetries).
		WillReturnRows(sqlmock.NewRows([]string{"execution_id", "attempt"}).
			AddRow(lostID, MaxRetries+1))
	mock.ExpectExec(`INSERT INTO execution_dlq`).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`DELETE FROM execution_queue`).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE executions`).WillReturnResult(sqlmock.NewResult(0, 1))

	// Claim: one healthy item is still handed out normally.
	mock.ExpectQuery(`SELECT id, execution_id, payload FROM execution_queue`).
		WillReturnRows(sqlmock.NewRows([]string{"id", "execution_id", "payload"}).
			AddRow(queueID, healthyID, payload))
	mock.ExpectExec(`UPDATE execution_queue`).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(`UPDATE executions`).WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectCommit()

	items, err := store.DequeueBatch(ctx, nil, 5)
	if err != nil {
		t.Fatalf("DequeueBatch failed: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("expected 1 item, got %d", len(items))
	}
	if items[0].ExecutionID != healthyID {
		t.Errorf("got executionID %v, want %v", items[0].ExecutionID, healthyID)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestReapLostExecutions_NoExhaustedItems(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	// Nothing exhausted: no further statements must execute.
	mock.ExpectQuery(`SELECT execution_id, attempt FROM execution_queue`).
		WithArgs(MaxRetries).
		WillReturnRows(sqlmock.NewRows([]string{"execution_id", "attempt"}))

	reaped, err := reapLostExecutions(context.Background(), store.db)
	if err != nil {
		t.Fatalf("reapLostExecutions failed: %v", err)
	}
	if len(reaped) != 0 {
		t.Errorf("expected 0 reaped, got %d", len(reaped))
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestReapLostExecutions_MovesExhaustedToDLQ(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	lost1, lost2 := uuid.New(), uuid.New()

	// Only visibility-expired items past the retry budget are selected;
	// items with a live heartbeat (visible_after in the future) never match.
	mock.ExpectQuery(`SELECT execution_id, attempt FROM execution_queue .* visible_after <= NOW\(\) AND attempt >`).
		WithArgs(MaxRetries).
		WillReturnRows(sqlmock.NewRows([]string{"execution_id", "attempt"}).
			AddRow(lost1, MaxRetries+1).
			AddRow(lost2, MaxRetries+3))

	// 1. DLQ insert records the exhaustion reason and is idempotent.
	mock.ExpectExec(`INSERT INTO execution_dlq .* ON CONFLICT`).
		WithArgs(lostContactErrMsg, sqlmock.AnyArg()).
		WillReturnResult(sqlmock.NewResult(0, 2))

	// 2. Queue cleanup.
	mock.ExpectExec(`DELETE FROM execution_queue WHERE execution_id = ANY`).
		WillReturnResult(sqlmock.NewResult(0, 2))

	// 3. Terminal state, guarded against overwriting existing terminal states.
	mock.ExpectExec(`UPDATE executions`).
		WithArgs("FAILED", lostContactErrMsg, sqlmock.AnyArg(), "SUCCEEDED", "FAILED", "CANCELLED").
		WillReturnResult(sqlmock.NewResult(0, 2))

	reaped, err := reapLostExecutions(ctx, store.db)
	if err != nil {
		t.Fatalf("reapLostExecutions failed: %v", err)
	}
	if len(reaped) != 2 {
		t.Fatalf("expected 2 reaped, got %d", len(reaped))
	}
	if reaped[0].executionID != lost1 || reaped[0].attempt != MaxRetries+1 {
		t.Errorf("unexpected first reaped entry: %+v", reaped[0])
	}
	if reaped[1].executionID != lost2 || reaped[1].attempt != MaxRetries+3 {
		t.Errorf("unexpected second reaped entry: %+v", reaped[1])
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestReapLostExecutions_QueryError(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	mock.ExpectQuery(`SELECT execution_id, attempt FROM execution_queue`).
		WithArgs(MaxRetries).
		WillReturnError(errors.New("connection reset"))

	_, err := reapLostExecutions(context.Background(), store.db)
	if err == nil {
		t.Error("expected error, got nil")
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestComplete_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	exitCode := 0

	mock.ExpectExec(`DELETE FROM execution_queue`).
		WithArgs(executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	mock.ExpectExec(`UPDATE executions`).
		WithArgs("SUCCEEDED", exitCode, sqlmock.AnyArg(), executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.Complete(ctx, nil, executionID, exitCode, nil)
	if err != nil {
		t.Fatalf("Complete failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestFail_WithRetry(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	currentAttempt := 2 // Less than MaxRetries (5)

	// Query current attempt
	mock.ExpectQuery(`SELECT attempt FROM execution_queue`).
		WithArgs(executionID).
		WillReturnRows(sqlmock.NewRows([]string{"attempt"}).AddRow(currentAttempt))

	// Expect retry with exponential backoff: 10 * 2^2 = 40 seconds
	expectedBackoff := time.Duration(10*(1<<currentAttempt)) * time.Second
	mock.ExpectExec(`UPDATE execution_queue`).
		WithArgs(expectedBackoff.Seconds(), executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.Fail(ctx, nil, executionID, nil, "temporary error")
	if err != nil {
		t.Fatalf("Fail with retry failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestFail_PermanentFailure(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	errMsg := "max retries exceeded"

	// Query current attempt - exceeds MaxRetries
	mock.ExpectQuery(`SELECT attempt FROM execution_queue`).
		WithArgs(executionID).
		WillReturnRows(sqlmock.NewRows([]string{"attempt"}).AddRow(MaxRetries + 1))

	// Insert into DLQ first (idempotent: ON CONFLICT DO NOTHING)
	mock.ExpectExec(`INSERT INTO execution_dlq .* ON CONFLICT`).
		WithArgs(errMsg, executionID).
		WillReturnResult(sqlmock.NewResult(1, 1))

	// Then delete from queue
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WithArgs(executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	exitCode := -1
	mock.ExpectExec(`UPDATE executions`).
		WithArgs("FAILED", exitCode, errMsg, executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.Fail(ctx, nil, executionID, &exitCode, errMsg)
	if err != nil {
		t.Fatalf("Fail permanent failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestFail_JobNotInQueue(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	errMsg := "job vanished"

	// Job not found in queue
	mock.ExpectQuery(`SELECT attempt FROM execution_queue`).
		WithArgs(executionID).
		WillReturnError(sql.ErrNoRows)

	// Insert into DLQ first
	mock.ExpectExec(`INSERT INTO execution_dlq`).
		WithArgs(errMsg, executionID).
		WillReturnResult(sqlmock.NewResult(1, 1))

	// Treat as permanent failure - delete from queue
	mock.ExpectExec(`DELETE FROM execution_queue`).
		WithArgs(executionID).
		WillReturnResult(sqlmock.NewResult(0, 0))

	exitCode := 61
	mock.ExpectExec(`UPDATE executions`).
		WithArgs("FAILED", exitCode, errMsg, executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.Fail(ctx, nil, executionID, &exitCode, errMsg)
	if err != nil {
		t.Fatalf("Fail job not in queue failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}

func TestSetVisibleAfter_Success(t *testing.T) {
	store, mock := newMockStore(t)
	defer store.db.Close()

	ctx := context.Background()
	executionID := uuid.New()
	visibleAfter := time.Now().Add(10 * time.Minute)

	mock.ExpectExec(`UPDATE execution_queue`).
		WithArgs(visibleAfter, executionID).
		WillReturnResult(sqlmock.NewResult(0, 1))

	err := store.SetVisibleAfter(ctx, nil, executionID, visibleAfter)
	if err != nil {
		t.Fatalf("SetVisibleAfter failed: %v", err)
	}

	if err := mock.ExpectationsWereMet(); err != nil {
		t.Errorf("unfulfilled expectations: %v", err)
	}
}
