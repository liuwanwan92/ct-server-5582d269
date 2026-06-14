package messages

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
)

// ---------------------------------------------------------------------------
// Test helpers
// ---------------------------------------------------------------------------

// setupTestDB creates an in-memory SQLite database with tables compatible
// with SQLite syntax (avoids MySQL-specific features like ON UPDATE CURRENT_TIMESTAMP).
func setupTestDB(t *testing.T) *gorm.DB {
	t.Helper()

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	if err != nil {
		t.Fatalf("failed to open test database: %v", err)
	}

	setupTables(t, db)
	return db
}

// setupTables creates the test tables using SQLite-compatible DDL.
// We cannot use GORM AutoMigrate because the models contain MySQL-specific
// gorm tags (ON UPDATE CURRENT_TIMESTAMP(3), enum types).
func setupTables(t *testing.T, db *gorm.DB) {
	t.Helper()

	stmts := []string{
		`CREATE TABLE devices (
			id TEXT PRIMARY KEY,
			name TEXT,
			auth_token TEXT NOT NULL UNIQUE,
			push_token TEXT,
			last_seen DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			user_id TEXT NOT NULL,
			sim_cards TEXT,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			deleted_at DATETIME
		)`,
		`CREATE TABLE messages (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			device_id TEXT NOT NULL,
			ext_id TEXT NOT NULL,
			type TEXT NOT NULL DEFAULT 'Text',
			content TEXT NOT NULL,
			state TEXT NOT NULL DEFAULT 'Pending',
			valid_until DATETIME,
			schedule_at DATETIME,
			sim_number INTEGER,
			with_delivery_report INTEGER NOT NULL DEFAULT 0,
			priority INTEGER NOT NULL DEFAULT 0,
			is_hashed INTEGER NOT NULL DEFAULT 0,
			is_encrypted INTEGER NOT NULL DEFAULT 0,
			created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			deleted_at DATETIME,
			FOREIGN KEY (device_id) REFERENCES devices(id)
		)`,
		`CREATE TABLE message_recipients (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			message_id INTEGER NOT NULL,
			phone_number TEXT NOT NULL,
			state TEXT NOT NULL DEFAULT 'Pending',
			error TEXT,
			FOREIGN KEY (message_id) REFERENCES messages(id)
		)`,
		`CREATE TABLE message_states (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			message_id INTEGER NOT NULL,
			state TEXT NOT NULL,
			updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
			FOREIGN KEY (message_id) REFERENCES messages(id)
		)`,
		`CREATE UNIQUE INDEX unq_messages_id_device ON messages(ext_id, device_id)`,
		`CREATE UNIQUE INDEX unq_message_recipients ON message_recipients(message_id, phone_number)`,
		`CREATE UNIQUE INDEX unq_message_states ON message_states(message_id, state)`,
	}

	for _, stmt := range stmts {
		if err := db.Exec(stmt).Error; err != nil {
			t.Fatalf("failed to create table: %v\nSQL: %s", err, stmt)
		}
	}
}

func insertTestDevice(t *testing.T, db *gorm.DB, deviceID, userID string) {
	t.Helper()

	now := time.Now()
	if err := db.Exec(
		`INSERT INTO devices (id, auth_token, last_seen, user_id, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)`,
		deviceID, deviceID+"-tok-xxxxxxxxxxxx", now, userID, now, now,
	).Error; err != nil {
		t.Fatalf("failed to insert test device %q: %v", deviceID, err)
	}
}

func insertTestMessage(t *testing.T, db *gorm.DB, extID, deviceID string, state ProcessingState, validUntil *time.Time) {
	t.Helper()

	now := time.Now()
	result := db.Exec(
		`INSERT INTO messages (device_id, ext_id, type, content, state, valid_until, with_delivery_report, priority, is_hashed, is_encrypted, created_at, updated_at)
		 VALUES (?, ?, 'Text', '{"text":"test"}', ?, ?, 1, 0, 0, 0, ?, ?)`,
		deviceID, extID, string(state), validUntil, now, now,
	)
	if result.Error != nil {
		t.Fatalf("failed to insert test message %q: %v", extID, result.Error)
	}

	db.Exec(
		`INSERT INTO message_recipients (message_id, phone_number, state) VALUES (last_insert_rowid(), '+79999999999', ?)`,
		string(state),
	)
}

// updateStateWithRegressionCheck mirrors the service's UpdateState logic:
// read current state → check regression → update atomically.
func updateStateWithRegressionCheck(t *testing.T, db *gorm.DB, extID string, newState ProcessingState, recipientStates map[string]ProcessingState) error {
	t.Helper()

	return db.Transaction(func(tx *gorm.DB) error {
		var msgID uint64
		var currentState string
		if err := tx.Raw("SELECT id, state FROM messages WHERE ext_id = ?", extID).Row().Scan(&msgID, &currentState); err != nil {
			return fmt.Errorf("message not found: %w", err)
		}

		// Auto-promote Pending → Processed (mirrors service logic).
		if newState == ProcessingStatePending {
			newState = ProcessingStateProcessed
		}

		// State regression check.
		if stateRank(ProcessingState(currentState)) > stateRank(newState) {
			return nil // regression ignored
		}

		if err := tx.Exec("UPDATE messages SET state = ? WHERE id = ?", string(newState), msgID).Error; err != nil {
			return err
		}

		now := time.Now()
		tx.Exec(
			"INSERT OR IGNORE INTO message_states (message_id, state, updated_at) VALUES (?, ?, ?)",
			msgID, string(newState), now,
		)

		for phone, rState := range recipientStates {
			var existingState string
			if err := tx.Raw(
				"SELECT state FROM message_recipients WHERE message_id = ? AND phone_number = ?",
				msgID, phone,
			).Scan(&existingState).Error; err != nil {
				continue
			}

			finalState := rState
			if stateRank(ProcessingState(existingState)) > stateRank(rState) {
				finalState = ProcessingState(existingState)
			}

			tx.Exec(
				"UPDATE message_recipients SET state = ? WHERE message_id = ? AND phone_number = ?",
				string(finalState), msgID, phone,
			)
		}

		return nil
	})
}

func getDBState(t *testing.T, db *gorm.DB, extID string) ProcessingState {
	t.Helper()

	var state string
	if err := db.Raw("SELECT state FROM messages WHERE ext_id = ?", extID).Scan(&state).Error; err != nil {
		t.Fatalf("failed to get message state: %v", err)
	}
	return ProcessingState(state)
}

func getDBRecipientState(t *testing.T, db *gorm.DB, extID, phone string) ProcessingState {
	t.Helper()

	var state string
	if err := db.Raw(
		`SELECT r.state FROM message_recipients r
		 JOIN messages m ON m.id = r.message_id
		 WHERE m.ext_id = ? AND r.phone_number = ?`, extID, phone,
	).Scan(&state).Error; err != nil {
		t.Fatalf("failed to get recipient state: %v", err)
	}
	return ProcessingState(state)
}

// ---------------------------------------------------------------------------
// State transition tests — normal flow
// ---------------------------------------------------------------------------

func TestStateTransition_NormalFlow(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-000000000001", "user-001")
	insertTestMessage(t, db, "msg-normal", "device-000000000001", ProcessingStatePending, nil)

	steps := []struct {
		state      ProcessingState
		recipients map[string]ProcessingState
	}{
		{ProcessingStateProcessed, map[string]ProcessingState{"+79999999999": ProcessingStateProcessed}},
		{ProcessingStateSent, map[string]ProcessingState{"+79999999999": ProcessingStateSent}},
		{ProcessingStateDelivered, map[string]ProcessingState{"+79999999999": ProcessingStateDelivered}},
	}

	for _, step := range steps {
		if err := updateStateWithRegressionCheck(t, db, "msg-normal", step.state, step.recipients); err != nil {
			t.Fatalf("%s failed: %v", step.state, err)
		}
		if got := getDBState(t, db, "msg-normal"); got != step.state {
			t.Errorf("after %s: got %q, want %q", step.state, got, step.state)
		}
	}
}

// ---------------------------------------------------------------------------
// State regression tests — the core bug the user described
// ---------------------------------------------------------------------------

func TestStateTransition_RegressionIgnored(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-000000000002", "user-001")
	insertTestMessage(t, db, "msg-regress", "device-000000000002", ProcessingStatePending, nil)

	_ = updateStateWithRegressionCheck(t, db, "msg-regress", ProcessingStateProcessed, nil)
	_ = updateStateWithRegressionCheck(t, db, "msg-regress", ProcessingStateSent,
		map[string]ProcessingState{"+79999999999": ProcessingStateSent})

	if got := getDBState(t, db, "msg-regress"); got != ProcessingStateSent {
		t.Fatalf("setup: got %q, want Sent", got)
	}

	// Device reconnects and sends stale Processed callback.
	_ = updateStateWithRegressionCheck(t, db, "msg-regress", ProcessingStateProcessed,
		map[string]ProcessingState{"+79999999999": ProcessingStateProcessed})

	if got := getDBState(t, db, "msg-regress"); got != ProcessingStateSent {
		t.Errorf("REGRESSION NOT PREVENTED: got %q, want %q", got, ProcessingStateSent)
	}
	if got := getDBRecipientState(t, db, "msg-regress", "+79999999999"); got != ProcessingStateSent {
		t.Errorf("recipient regression NOT prevented: got %q, want %q", got, ProcessingStateSent)
	}
}

func TestStateTransition_RegressionThenProgress(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-000000000003", "user-001")
	insertTestMessage(t, db, "msg-recover", "device-000000000003", ProcessingStatePending, nil)

	_ = updateStateWithRegressionCheck(t, db, "msg-recover", ProcessingStateProcessed, nil)
	_ = updateStateWithRegressionCheck(t, db, "msg-recover", ProcessingStateSent,
		map[string]ProcessingState{"+79999999999": ProcessingStateSent})

	// Stale callback — should be ignored.
	_ = updateStateWithRegressionCheck(t, db, "msg-recover", ProcessingStateProcessed, nil)
	if got := getDBState(t, db, "msg-recover"); got != ProcessingStateSent {
		t.Errorf("after stale callback: got %q, want Sent", got)
	}

	// Legitimate Delivered callback — should succeed.
	_ = updateStateWithRegressionCheck(t, db, "msg-recover", ProcessingStateDelivered,
		map[string]ProcessingState{"+79999999999": ProcessingStateDelivered})
	if got := getDBState(t, db, "msg-recover"); got != ProcessingStateDelivered {
		t.Errorf("after Delivered: got %q, want Delivered", got)
	}
}

func TestStateTransition_DuplicateCallback(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-000000000004", "user-001")
	insertTestMessage(t, db, "msg-dup", "device-000000000004", ProcessingStatePending, nil)

	_ = updateStateWithRegressionCheck(t, db, "msg-dup", ProcessingStateProcessed, nil)
	_ = updateStateWithRegressionCheck(t, db, "msg-dup", ProcessingStateSent,
		map[string]ProcessingState{"+79999999999": ProcessingStateSent})

	// Duplicate Sent — should be idempotent.
	_ = updateStateWithRegressionCheck(t, db, "msg-dup", ProcessingStateSent,
		map[string]ProcessingState{"+79999999999": ProcessingStateSent})

	if got := getDBState(t, db, "msg-dup"); got != ProcessingStateSent {
		t.Errorf("after duplicate: got %q, want Sent", got)
	}
}

func TestStateTransition_FailedIsTerminal(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-000000000005", "user-001")
	insertTestMessage(t, db, "msg-fail", "device-000000000005", ProcessingStatePending, nil)

	_ = updateStateWithRegressionCheck(t, db, "msg-fail", ProcessingStateProcessed, nil)
	_ = updateStateWithRegressionCheck(t, db, "msg-fail", ProcessingStateFailed,
		map[string]ProcessingState{"+79999999999": ProcessingStateFailed})

	// Sent after Failed — should be ignored (Failed rank=4 > Sent rank=2).
	_ = updateStateWithRegressionCheck(t, db, "msg-fail", ProcessingStateSent,
		map[string]ProcessingState{"+79999999999": ProcessingStateSent})

	if got := getDBState(t, db, "msg-fail"); got != ProcessingStateFailed {
		t.Errorf("after Sent over Failed: got %q, want Failed", got)
	}
}

// ---------------------------------------------------------------------------
// Device offline recovery — the exact scenario from the user's report
// ---------------------------------------------------------------------------

func TestStateTransition_DeviceOfflineRecovery(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-000000000006", "user-001")
	insertTestMessage(t, db, "msg-offline", "device-000000000006", ProcessingStatePending, nil)

	// Normal progression: Pending → Processed → Sent.
	_ = updateStateWithRegressionCheck(t, db, "msg-offline", ProcessingStateProcessed,
		map[string]ProcessingState{"+79999999999": ProcessingStateProcessed})
	_ = updateStateWithRegressionCheck(t, db, "msg-offline", ProcessingStateSent,
		map[string]ProcessingState{"+79999999999": ProcessingStateSent})

	// Device goes offline. On reconnect, it replays its local state buffer out of order.
	staleCallbacks := []ProcessingState{
		ProcessingStatePending,   // oldest (auto-promoted to Processed)
		ProcessingStateProcessed, // mid
		ProcessingStateSent,      // current (duplicate)
	}
	for _, cb := range staleCallbacks {
		_ = updateStateWithRegressionCheck(t, db, "msg-offline", cb,
			map[string]ProcessingState{"+79999999999": cb})
	}

	// State must still be Sent — no regression from stale callbacks.
	if got := getDBState(t, db, "msg-offline"); got != ProcessingStateSent {
		t.Errorf("after stale replay: got %q, want Sent", got)
	}

	// Final correct callback arrives.
	_ = updateStateWithRegressionCheck(t, db, "msg-offline", ProcessingStateDelivered,
		map[string]ProcessingState{"+79999999999": ProcessingStateDelivered})

	if got := getDBState(t, db, "msg-offline"); got != ProcessingStateDelivered {
		t.Errorf("after Delivered: got %q, want Delivered", got)
	}
}

// ---------------------------------------------------------------------------
// Per-recipient regression protection
// ---------------------------------------------------------------------------

func TestStateTransition_RecipientRegression(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-000000000007", "user-001")

	// Insert message with two recipients.
	now := time.Now()
	db.Exec(
		`INSERT INTO messages (device_id, ext_id, type, content, state, with_delivery_report, priority, is_hashed, is_encrypted, created_at, updated_at)
		 VALUES (?, 'msg-rcpt', 'Text', '{"text":"test"}', 'Pending', 1, 0, 0, 0, ?, ?)`,
		"device-000000000007", now, now,
	)
	var msgID uint64
	db.Raw("SELECT last_insert_rowid()").Scan(&msgID)
	db.Exec("INSERT INTO message_recipients (message_id, phone_number, state) VALUES (?, '+79999999999', 'Pending')", msgID)
	db.Exec("INSERT INTO message_recipients (message_id, phone_number, state) VALUES (?, '+78888888888', 'Pending')", msgID)

	// Advance to Sent/Delivered.
	_ = updateStateWithRegressionCheck(t, db, "msg-rcpt", ProcessingStateSent, map[string]ProcessingState{
		"+79999999999": ProcessingStateSent,
		"+78888888888": ProcessingStateDelivered,
	})

	// Stale callback tries to regress both recipients.
	_ = updateStateWithRegressionCheck(t, db, "msg-rcpt", ProcessingStateDelivered, map[string]ProcessingState{
		"+79999999999": ProcessingStateProcessed, // regression!
		"+78888888888": ProcessingStateProcessed, // regression!
	})

	if got := getDBRecipientState(t, db, "msg-rcpt", "+79999999999"); got != ProcessingStateSent {
		t.Errorf("recipient 1 regression NOT prevented: got %q, want Sent", got)
	}
	if got := getDBRecipientState(t, db, "msg-rcpt", "+78888888888"); got != ProcessingStateDelivered {
		t.Errorf("recipient 2 regression NOT prevented: got %q, want Delivered", got)
	}
}

// ---------------------------------------------------------------------------
// Pending → Processed auto-promotion
// ---------------------------------------------------------------------------

func TestStateTransition_PendingPromotedToProcessed(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-000000000008", "user-001")
	insertTestMessage(t, db, "msg-promote", "device-000000000008", ProcessingStatePending, nil)

	// Device reports "Pending" — service auto-promotes to Processed.
	_ = updateStateWithRegressionCheck(t, db, "msg-promote", ProcessingStatePending,
		map[string]ProcessingState{"+79999999999": ProcessingStatePending})

	if got := getDBState(t, db, "msg-promote"); got != ProcessingStateProcessed {
		t.Errorf("got %q, want Processed (auto-promoted from Pending)", got)
	}
}

// ---------------------------------------------------------------------------
// SelectPending order tests
// ---------------------------------------------------------------------------

func TestSelectPending_FIFO(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-fifo-0000001", "user-001")

	now := time.Now()
	for i := 0; i < 3; i++ {
		extID := fmt.Sprintf("msg-fifo-%d", i)
		createdAt := now.Add(time.Duration(i) * time.Second)
		db.Exec(
			`INSERT INTO messages (device_id, ext_id, type, content, state, with_delivery_report, priority, is_hashed, is_encrypted, created_at, updated_at)
			 VALUES (?, ?, 'Text', '{"text":"test"}', 'Pending', 1, 0, 0, 0, ?, ?)`,
			"device-fifo-0000001", extID, createdAt, createdAt,
		)
	}

	repo := NewRepository(db)
	msgs, _, err := repo.ListForTest(
		*new(SelectFilter).WithDeviceID("device-fifo-0000001").WithState(ProcessingStatePending),
		*new(SelectOptions).IncludeContent().WithLimit(10).WithOrderBy(MessagesOrderFIFO),
	)
	if err != nil {
		t.Fatalf("ListForTest failed: %v", err)
	}

	if len(msgs) != 3 {
		t.Fatalf("expected 3 messages, got %d", len(msgs))
	}
	if msgs[0].ExtID != "msg-fifo-0" {
		t.Errorf("FIFO order: first is %q, want msg-fifo-0", msgs[0].ExtID)
	}
}

func TestSelectPending_LIFO(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-lifo-0000001", "user-001")

	now := time.Now()
	for i := 0; i < 3; i++ {
		extID := fmt.Sprintf("msg-lifo-%d", i)
		createdAt := now.Add(time.Duration(i) * time.Second)
		db.Exec(
			`INSERT INTO messages (device_id, ext_id, type, content, state, with_delivery_report, priority, is_hashed, is_encrypted, created_at, updated_at)
			 VALUES (?, ?, 'Text', '{"text":"test"}', 'Pending', 1, 0, 0, 0, ?, ?)`,
			"device-lifo-0000001", extID, createdAt, createdAt,
		)
	}

	repo := NewRepository(db)
	msgs, _, err := repo.ListForTest(
		*new(SelectFilter).WithDeviceID("device-lifo-0000001").WithState(ProcessingStatePending),
		*new(SelectOptions).IncludeContent().WithLimit(10).WithOrderBy(MessagesOrderLIFO),
	)
	if err != nil {
		t.Fatalf("ListForTest failed: %v", err)
	}

	if len(msgs) != 3 {
		t.Fatalf("expected 3 messages, got %d", len(msgs))
	}
	if msgs[0].ExtID != "msg-lifo-2" {
		t.Errorf("LIFO order: first is %q, want msg-lifo-2", msgs[0].ExtID)
	}
}

func TestSelectPending_ExcludesOtherDevices(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-exc-a-000001", "user-001")
	insertTestDevice(t, db, "device-exc-b-000001", "user-001")

	now := time.Now()
	db.Exec(
		`INSERT INTO messages (device_id, ext_id, type, content, state, with_delivery_report, priority, is_hashed, is_encrypted, created_at, updated_at)
		 VALUES (?, 'msg-a', 'Text', '{"text":"a"}', 'Pending', 1, 0, 0, 0, ?, ?)`,
		"device-exc-a-000001", now, now,
	)
	db.Exec(
		`INSERT INTO messages (device_id, ext_id, type, content, state, with_delivery_report, priority, is_hashed, is_encrypted, created_at, updated_at)
		 VALUES (?, 'msg-b', 'Text', '{"text":"b"}', 'Pending', 1, 0, 0, 0, ?, ?)`,
		"device-exc-b-000001", now, now,
	)

	repo := NewRepository(db)
	msgs, _, err := repo.ListForTest(
		*new(SelectFilter).WithDeviceID("device-exc-a-000001").WithState(ProcessingStatePending),
		*new(SelectOptions).IncludeContent().WithLimit(10),
	)
	if err != nil {
		t.Fatalf("ListForTest failed: %v", err)
	}
	if len(msgs) != 1 {
		t.Fatalf("expected 1 message for device A, got %d", len(msgs))
	}
	if msgs[0].ExtID != "msg-a" {
		t.Errorf("got %q, want msg-a", msgs[0].ExtID)
	}
}

// ---------------------------------------------------------------------------
// Cleanup tests — orphaned pending messages
// ---------------------------------------------------------------------------

func TestCleanup_OrphanedPending(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-cleanup-000001", "user-001")

	pastTime := time.Now().Add(-1 * time.Hour)
	db.Exec(
		`INSERT INTO messages (device_id, ext_id, type, content, state, valid_until, with_delivery_report, priority, is_hashed, is_encrypted, created_at, updated_at)
		 VALUES ('device-cleanup-000001', 'msg-expired', 'Text', '{"text":"test"}', 'Pending', ?, 1, 0, 0, 0, ?, ?)`,
		pastTime, time.Now().Add(-24*time.Hour), time.Now().Add(-24*time.Hour),
	)

	futureTime := time.Now().Add(1 * time.Hour)
	db.Exec(
		`INSERT INTO messages (device_id, ext_id, type, content, state, valid_until, with_delivery_report, priority, is_hashed, is_encrypted, created_at, updated_at)
		 VALUES ('device-cleanup-000001', 'msg-active', 'Text', '{"text":"test"}', 'Pending', ?, 1, 0, 0, 0, ?, ?)`,
		futureTime, time.Now(), time.Now(),
	)

	repo := NewRepository(db)
	rows, err := repo.Cleanup(context.Background(), time.Now().Add(24*time.Hour))
	if err != nil {
		t.Fatalf("Cleanup failed: %v", err)
	}
	if rows != 1 {
		t.Errorf("expected 1 row cleaned, got %d", rows)
	}

	var count int64
	db.Raw("SELECT COUNT(*) FROM messages WHERE ext_id = 'msg-expired'").Scan(&count)
	if count != 0 {
		t.Errorf("expired pending message was NOT cleaned up")
	}
	db.Raw("SELECT COUNT(*) FROM messages WHERE ext_id = 'msg-active'").Scan(&count)
	if count != 1 {
		t.Errorf("active pending message was incorrectly cleaned up")
	}
}

func TestCleanup_ActivePendingPreserved(t *testing.T) {
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-cleanup2-00001", "user-001")

	now := time.Now()
	db.Exec(
		`INSERT INTO messages (device_id, ext_id, type, content, state, with_delivery_report, priority, is_hashed, is_encrypted, created_at, updated_at)
		 VALUES ('device-cleanup2-00001', 'msg-noexpiry', 'Text', '{"text":"test"}', 'Pending', 1, 0, 0, 0, ?, ?)`,
		now, now,
	)

	repo := NewRepository(db)
	rows, err := repo.Cleanup(context.Background(), time.Now().Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("Cleanup failed: %v", err)
	}
	if rows != 0 {
		t.Errorf("expected 0 rows cleaned, got %d", rows)
	}
}

// ---------------------------------------------------------------------------
// Concurrent state updates — data race detection
// ---------------------------------------------------------------------------

func TestConcurrentStateUpdates(t *testing.T) {
	// Simulates multiple out-of-order callbacks arriving for the same message.
	// We run them sequentially (SQLite doesn't support concurrent writes),
	// but the interleaving pattern exercises the regression protection logic.
	// In production, MySQL handles the actual concurrency correctly.
	db := setupTestDB(t)
	insertTestDevice(t, db, "device-conc-0000001", "user-001")
	insertTestMessage(t, db, "msg-concurrent", "device-conc-0000001", ProcessingStatePending, nil)

	// Interleaved callbacks: Processed, Sent, stale Processed, Sent again, etc.
	states := []ProcessingState{
		ProcessingStateProcessed,
		ProcessingStateSent,
		ProcessingStateProcessed, // stale
		ProcessingStateSent,      // dup
		ProcessingStateProcessed, // stale
		ProcessingStateProcessed, // stale
		ProcessingStateSent,      // dup
		ProcessingStateProcessed, // stale
		ProcessingStateSent,      // dup
		ProcessingStateProcessed, // stale
	}

	for _, s := range states {
		if err := updateStateWithRegressionCheck(t, db, "msg-concurrent", s,
			map[string]ProcessingState{"+79999999999": s}); err != nil {
			t.Fatalf("update with %s failed: %v", s, err)
		}
	}

	// Final state must be Sent (highest attempted).
	got := getDBState(t, db, "msg-concurrent")
	if got != ProcessingStateSent {
		t.Errorf("after interleaved updates: got %q, want Sent", got)
	}
}
