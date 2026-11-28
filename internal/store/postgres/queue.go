package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"jobplane/internal/store"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

// Default retry policy
const (
	MaxRetries        = 5
	VisibilityTimeout = 5 * time.Minute
)

// lostContactErrMsg is the terminal error recorded for executions that
// exhausted their retry budget without the claiming worker ever reporting
// a result (worker process exited or otherwise lost contact).
const lostContactErrMsg = "worker lost contact: retry budget exhausted by automatic recovery"

// Enqueue adds a job to the execution_queue.
func (s *Store) Enqueue(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, payload json.RawMessage, visibleAfter time.Time) (int64, error) {
	if visibleAfter.IsZero() {
		visibleAfter = time.Now()
	}

	query := `
		INSERT INTO execution_queue (execution_id, tenant_id, payload, priority, visible_after)
		SELECT $1, tenant_id, $2, priority, $3
		FROM executions 
		WHERE id = $1
		RETURNING id
	`

	var executor store.DBTransaction = s.db
	if tx != nil {
		executor = tx
	}

	var id int64
	err := executor.QueryRowContext(ctx, query, executionID, payload, visibleAfter).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("failed to enqueue execution %s: %w", executionID, err)
	}

	return id, nil
}

// DequeueBatch claims up to 'limit' available jobs atomically using SELECT ... FOR UPDATE SKIP LOCKED.
// Returns nil slice if no jobs are available.
//
// Before claiming, it recovers lost executions: queue items whose visibility
// expired more than MaxRetries times without a result report (the claiming
// worker crashed or lost contact) are moved to the DLQ in the same
// transaction instead of being claimed again.
func (s *Store) DequeueBatch(ctx context.Context, tenantIDs []uuid.UUID, limit int) ([]store.QueueItem, error) {
	if limit <= 0 {
		limit = 1
	}

	// Start a transaction for the batch dequeue operation
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// Automatic recovery of lost executions. Runs in the same transaction as
	// the claim below: either both take effect or neither does, so a
	// control-plane crash rolls everything back and the next dequeue retries.
	reaped, err := reapLostExecutions(ctx, tx)
	if err != nil {
		return nil, fmt.Errorf("lost-execution recovery failed: %w", err)
	}

	// Build WHERE clause and args.
	// The attempt guard is defense in depth: an exhausted item must never be
	// handed out again, even if recovery somehow missed it.
	args := []interface{}{limit}
	whereClause := fmt.Sprintf("WHERE visible_after <= NOW() AND attempt <= %d", MaxRetries)

	if len(tenantIDs) > 0 {
		whereClause += " AND tenant_id = ANY($2)"
		args = append(args, pq.Array(tenantIDs))
	}

	selectQuery := fmt.Sprintf(`
		SELECT id, execution_id, payload
		FROM execution_queue
		%s
		ORDER BY priority DESC, created_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT $1
	`, whereClause)

	rows, err := tx.QueryContext(ctx, selectQuery, args...)
	if err != nil {
		return nil, fmt.Errorf("batch dequeue query failed: %w", err)
	}
	defer rows.Close()

	var items []store.QueueItem
	var queueIDs []int64

	for rows.Next() {
		var queueID int64
		var item store.QueueItem
		if err := rows.Scan(&queueID, &item.ExecutionID, &item.Payload); err != nil {
			return nil, fmt.Errorf("batch dequeue scan failed: %w", err)
		}
		items = append(items, item)
		queueIDs = append(queueIDs, queueID)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("batch dequeue rows error: %w", err)
	}

	if len(items) > 0 {
		// Bulk update visibility timeout for all claimed jobs
		_, err = tx.ExecContext(ctx, `
			UPDATE execution_queue
			SET attempt = attempt + 1, visible_after = NOW() + ($1 * INTERVAL '1 second')
			WHERE id = ANY($2)
		`, VisibilityTimeout.Seconds(), pq.Array(queueIDs))
		if err != nil {
			return nil, fmt.Errorf("batch visibility update failed: %w", err)
		}

		_, err = tx.ExecContext(ctx, `
			UPDATE executions e
			SET
				status = $1,
				started_at = COALESCE(e.started_at, NOW()),
				attempt = eq.attempt
			FROM execution_queue eq
			WHERE eq.id = ANY($2)
			  AND e.id = eq.execution_id
		`, store.ExecutionStatusRunning, pq.Array(queueIDs))
		if err != nil {
			return nil, fmt.Errorf("batch status update failed: %w", err)
		}
	}

	// Commit whenever there is anything to persist: claimed items or
	// recovered ones. In particular, recovery must not be rolled back just
	// because nothing was claimable. An empty read-only transaction is
	// rolled back by the deferred call above.
	if len(items) > 0 || len(reaped) > 0 {
		if err := tx.Commit(); err != nil {
			return nil, err
		}
	}

	// Audit trail for recovered executions, logged only after a successful commit.
	for _, lost := range reaped {
		log.Printf("automatic recovery: execution %s moved to DLQ after %d attempt(s) without a result (worker lost contact)",
			lost.executionID, lost.attempt)
	}

	return items, nil
}

// lostExecution is a queue item whose claiming worker never reported a result
// before the visibility timeout expired, more times than the retry budget allows.
type lostExecution struct {
	executionID uuid.UUID
	attempt     int
}

// reapLostExecutions moves executions whose retry budget is exhausted and whose
// visibility has expired — meaning the claiming worker lost contact without
// ever reporting a result — into the DLQ. For each one it atomically (in the
// caller's transaction):
//
//  1. inserts a DLQ record preserving the payload and the final attempt count,
//  2. removes the item from the queue so no new claim is ever issued for it,
//  3. marks the execution terminally FAILED with the reason recorded.
//
// Items with a live heartbeat (visible_after in the future) are never touched.
// The DLQ insert is idempotent, so re-running after a control-plane failure is
// safe. Recovery is a control-plane concern and applies to all tenants,
// regardless of any tenant filter the caller's dequeue may use; reaped items
// are never returned to the caller. Recovered executions can be retried
// manually via RetryFromDLQ.
func reapLostExecutions(ctx context.Context, tx store.DBTransaction) ([]lostExecution, error) {
	// SKIP LOCKED lets concurrent dequeues proceed without blocking on
	// recovery work already claimed by another transaction.
	rows, err := tx.QueryContext(ctx, `
		SELECT execution_id, attempt
		FROM execution_queue
		WHERE visible_after <= NOW() AND attempt > $1
		FOR UPDATE SKIP LOCKED
	`, MaxRetries)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var lost []lostExecution
	for rows.Next() {
		var l lostExecution
		if err := rows.Scan(&l.executionID, &l.attempt); err != nil {
			return nil, err
		}
		lost = append(lost, l)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(lost) == 0 {
		return nil, nil
	}

	executionIDs := make([]uuid.UUID, len(lost))
	for i, l := range lost {
		executionIDs[i] = l.executionID
	}

	// 1. Dead-letter with the exhaustion reason and the final attempt count.
	//    ON CONFLICT keeps this idempotent if a concurrent Fail report
	//    already dead-lettered the same execution.
	_, err = tx.ExecContext(ctx, `
		INSERT INTO execution_dlq (execution_id, tenant_id, payload, error_message, attempts, failed_at)
		SELECT execution_id, tenant_id, payload, $1, attempt, NOW()
		FROM execution_queue
		WHERE execution_id = ANY($2)
		ON CONFLICT (execution_id) DO NOTHING
	`, lostContactErrMsg, pq.Array(executionIDs))
	if err != nil {
		return nil, fmt.Errorf("failed to move lost executions to DLQ: %w", err)
	}

	// 2. Remove from the queue: no new claim will be issued for them.
	_, err = tx.ExecContext(ctx, `
		DELETE FROM execution_queue WHERE execution_id = ANY($1)
	`, pq.Array(executionIDs))
	if err != nil {
		return nil, fmt.Errorf("failed to delete lost executions from queue: %w", err)
	}

	// 3. Terminal state in the execution history. The guard preserves any
	//    terminal state a racing worker report may already have committed.
	_, err = tx.ExecContext(ctx, `
		UPDATE executions
		SET status = $1, error_message = $2, finished_at = NOW()
		WHERE id = ANY($3)
		  AND status NOT IN ($4, $5, $6)
	`, store.ExecutionStatusFailed, lostContactErrMsg, pq.Array(executionIDs),
		store.ExecutionStatusCompleted, store.ExecutionStatusFailed, store.ExecutionStatusCancelled)
	if err != nil {
		return nil, fmt.Errorf("failed to mark lost executions as failed: %w", err)
	}

	return lost, nil
}

// Complete handles a successful job execution.
func (s *Store) Complete(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, exitCode int, result json.RawMessage) error {
	executor := s.getExecutor(tx)

	// Delete from Queue
	_, err := executor.ExecContext(ctx, "DELETE FROM execution_queue WHERE execution_id = $1", executionID)
	if err != nil {
		return err
	}

	// Update History
	_, err = executor.ExecContext(ctx, `
		UPDATE executions 
		SET status = $1, exit_code = $2, result = $3, finished_at = NOW()
		WHERE id = $4
	`, store.ExecutionStatusCompleted, exitCode, result, executionID)

	return err
}

// Fail handles a failed job execution with retries.
func (s *Store) Fail(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, exitCode *int, errMsg string) error {
	executor := s.getExecutor(tx)

	// Check current attempts
	var attempt int
	err := executor.QueryRowContext(ctx, "SELECT attempt FROM execution_queue WHERE execution_id = $1", executionID).Scan(&attempt)

	isFatal := false
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			// Job not found in queue -> treat as fatal/already gone
			isFatal = true
		} else {
			// Return actual DB error to avoid accidentally retrying
			return err
		}
	} else if attempt > MaxRetries {
		isFatal = true
	}

	if !isFatal {
		// RETRY: Exponential Backoff (10s * 2^attempt)
		backoff := time.Duration(10*(1<<attempt)) * time.Second
		_, err = executor.ExecContext(ctx, `
			UPDATE execution_queue 
			SET visible_after = NOW() + ($1 * INTERVAL '1 second')
			WHERE execution_id = $2
		`, backoff.Seconds(), executionID)
		return err
	}

	// move the execution to DLQ.
	// ON CONFLICT keeps this idempotent: automatic recovery (or a retried
	// result report after a control-plane failure) may have already
	// dead-lettered the same execution.
	_, err = executor.ExecContext(ctx,
		`INSERT INTO execution_dlq (execution_id, tenant_id, payload, error_message, attempts, failed_at)
			SELECT execution_id, tenant_id, payload, $1, attempt, NOW()
			FROM execution_queue WHERE execution_id = $2
			ON CONFLICT (execution_id) DO NOTHING`,
		errMsg, executionID,
	)
	if err != nil {
		return fmt.Errorf("failed to move failed job to DLQ: %w", err)
	}

	// permanent failure
	_, err = executor.ExecContext(ctx, "DELETE FROM execution_queue WHERE execution_id = $1", executionID)
	if err != nil {
		return fmt.Errorf("failed to delete failed job from queue: %w", err)
	}

	_, err = executor.ExecContext(ctx, `
		UPDATE executions 
		SET status = $1, exit_code = $2, error_message = $3, finished_at = NOW() 
		WHERE id = $4
	`, store.ExecutionStatusFailed, exitCode, errMsg, executionID)
	return err
}

// SetVisibleAfter extends the heartbeat.
func (s *Store) SetVisibleAfter(ctx context.Context, tx store.DBTransaction, executionID uuid.UUID, visibleAfter time.Time) error {
	executor := s.getExecutor(tx)
	_, err := executor.ExecContext(ctx, `
		UPDATE execution_queue 
		SET visible_after = $1 
		WHERE execution_id = $2
	`, visibleAfter, executionID)
	return err
}

func (s *Store) Count(ctx context.Context) (int64, error) {
	var count int64
	// Count everything in the queue, including invisible (scheduled/backoff) jobs
	// to see the true backlog size.
	query := "SELECT COUNT(*) FROM execution_queue"
	err := s.db.QueryRowContext(ctx, query).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count queue: %w", err)
	}
	return count, nil
}

func (s *Store) getExecutor(tx store.DBTransaction) store.DBTransaction {
	if tx != nil {
		return tx
	}
	return s.db
}
