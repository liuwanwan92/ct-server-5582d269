//go:build cgo

package messages

import (
	"os"
	"sync"
	"testing"
	"time"

	"github.com/android-sms-gateway/client-go/smsgateway"
	cacheImpl "github.com/go-core-fx/cachefx/cache"

	"github.com/android-sms-gateway/server/internal/sms-gateway/modules/devices"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var testMetrics *metrics

func TestMain(m *testing.M) {
	testMetrics = newMetrics()
	os.Exit(m.Run())
}

type testEnv struct {
	db     *gorm.DB
	svc    *Service
	repo   *Repository
	device devices.Device
}

func setupTestEnv(t *testing.T) *testEnv {
	t.Helper()

	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{
		Logger: logger.Discard,
	})
	if err != nil {
		t.Fatalf("failed to open sqlite: %v", err)
	}

	if err := db.AutoMigrate(&devices.DeviceModel{}); err != nil {
		t.Fatalf("failed to migrate devices: %v", err)
	}
	if err := Migrate(db); err != nil {
		t.Fatalf("failed to migrate messages: %v", err)
	}

	dev := devices.DeviceModel{
		ID:       "test-device-001",
		UserID:   "test-user-001",
		AuthToken: "test-auth-token-001",
		LastSeen: time.Now(),
	}
	if err := db.Create(&dev).Error; err != nil {
		t.Fatalf("failed to create device: %v", err)
	}

	repo := NewRepository(db)
	memCache := cacheImpl.NewMemory(time.Hour)
	stCache := newCache(Config{CacheTTL: time.Hour}, memCache)
	hw := &hashingWorker{
		queue: map[uint64]struct{}{},
		mux:   sync.Mutex{},
		logger: zap.NewNop(),
	}

	idCounter := 0
	svc := &Service{
		config:        Config{},
		messages:      repo,
		cache:         stCache,
		hashingWorker: hw,
		metrics:       testMetrics,
		logger:        zaptest.NewLogger(t),
		idgen: func() string {
			idCounter++
			return "auto-id"
		},
	}

	return &testEnv{
		db:   db,
		svc:  svc,
		repo: repo,
		device: devices.Device{
			DeviceInput: devices.DeviceInput{
				ID:     "test-device-001",
				UserID: "test-user-001",
			},
		},
	}
}

func (e *testEnv) insertMessage(t *testing.T, extID string, phones []string) {
	t.Helper()
	msg := newMessageModel(extID, e.device.ID, phones, 0, nil, nil, nil, true, false)
	if err := msg.SetTextContent(TextMessageContent{Text: "test message"}); err != nil {
		t.Fatalf("failed to set content: %v", err)
	}
	if err := e.repo.Insert(msg); err != nil {
		t.Fatalf("failed to insert message: %v", err)
	}
}

func (e *testEnv) getMessageState(t *testing.T, extID string) ProcessingState {
	t.Helper()
	msg, err := e.repo.get(
		*new(SelectFilter).WithExtID(extID).WithDeviceID(e.device.ID),
		SelectOptions{},
	)
	if err != nil {
		t.Fatalf("failed to get message: %v", err)
	}
	return msg.State
}

func (e *testEnv) getRecipientStates(t *testing.T, extID string) map[string]ProcessingState {
	t.Helper()
	msg, err := e.repo.get(
		*new(SelectFilter).WithExtID(extID).WithDeviceID(e.device.ID),
		*new(SelectOptions).IncludeRecipients(),
	)
	if err != nil {
		t.Fatalf("failed to get message: %v", err)
	}
	result := make(map[string]ProcessingState, len(msg.Recipients))
	for _, r := range msg.Recipients {
		result[r.PhoneNumber] = r.State
	}
	return result
}

func makeUpdateInput(id string, state ProcessingState, phones []string, phoneState ProcessingState) MessageStateInput {
	recipients := make([]smsgateway.RecipientState, len(phones))
	for i, p := range phones {
		recipients[i] = smsgateway.RecipientState{
			PhoneNumber: p,
			State:       smsgateway.ProcessingState(phoneState),
		}
	}
	return MessageStateInput{
		ID:         id,
		State:      state,
		Recipients: recipients,
		States: map[string]time.Time{
			string(state): time.Now(),
		},
	}
}

func TestUpdateState_ForwardProgression(t *testing.T) {
	env := setupTestEnv(t)
	phones := []string{"+1234567890"}
	env.insertMessage(t, "msg-fwd-001", phones)

	steps := []ProcessingState{
		ProcessingStateProcessed,
		ProcessingStateSent,
		ProcessingStateDelivered,
	}

	for _, targetState := range steps {
		input := makeUpdateInput("msg-fwd-001", targetState, phones, targetState)
		if err := env.svc.UpdateState(&env.device, input); err != nil {
			t.Fatalf("UpdateState to %s failed: %v", targetState, err)
		}
		got := env.getMessageState(t, "msg-fwd-001")
		if got != targetState {
			t.Errorf("after transition to %s: got %s", targetState, got)
		}
	}
}

func TestUpdateState_BackwardRejection(t *testing.T) {
	env := setupTestEnv(t)
	phones := []string{"+1234567890"}
	env.insertMessage(t, "msg-back-001", phones)

	// Advance to Delivered
	for _, s := range []ProcessingState{ProcessingStateProcessed, ProcessingStateSent, ProcessingStateDelivered} {
		input := makeUpdateInput("msg-back-001", s, phones, s)
		if err := env.svc.UpdateState(&env.device, input); err != nil {
			t.Fatalf("setup transition to %s failed: %v", s, err)
		}
	}

	// Try backward to Processed
	input := makeUpdateInput("msg-back-001", ProcessingStateProcessed, phones, ProcessingStateProcessed)
	if err := env.svc.UpdateState(&env.device, input); err != nil {
		t.Fatalf("UpdateState returned error: %v", err)
	}

	got := env.getMessageState(t, "msg-back-001")
	if got != ProcessingStateDelivered {
		t.Errorf("expected state to remain Delivered, got %s", got)
	}
}

func TestUpdateState_DeviceOfflineRace(t *testing.T) {
	env := setupTestEnv(t)
	phones := []string{"+1234567890"}
	env.insertMessage(t, "msg-offline-001", phones)

	// Advance to Sent
	for _, s := range []ProcessingState{ProcessingStateProcessed, ProcessingStateSent} {
		input := makeUpdateInput("msg-offline-001", s, phones, s)
		if err := env.svc.UpdateState(&env.device, input); err != nil {
			t.Fatalf("setup transition to %s failed: %v", s, err)
		}
	}

	// Device reconnects with stale Processed state
	input := makeUpdateInput("msg-offline-001", ProcessingStateProcessed, phones, ProcessingStateProcessed)
	if err := env.svc.UpdateState(&env.device, input); err != nil {
		t.Fatalf("UpdateState returned error: %v", err)
	}

	got := env.getMessageState(t, "msg-offline-001")
	if got != ProcessingStateSent {
		t.Errorf("expected state to remain Sent after stale update, got %s", got)
	}
}

func TestUpdateState_OutOfOrderCallback(t *testing.T) {
	env := setupTestEnv(t)
	phones := []string{"+1234567890"}
	env.insertMessage(t, "msg-ooo-001", phones)

	// Advance directly to Delivered (Processed then Delivered, skipping Sent in updates)
	for _, s := range []ProcessingState{ProcessingStateProcessed, ProcessingStateSent, ProcessingStateDelivered} {
		input := makeUpdateInput("msg-ooo-001", s, phones, s)
		if err := env.svc.UpdateState(&env.device, input); err != nil {
			t.Fatalf("setup transition to %s failed: %v", s, err)
		}
	}

	// Late Sent callback arrives
	input := makeUpdateInput("msg-ooo-001", ProcessingStateSent, phones, ProcessingStateSent)
	if err := env.svc.UpdateState(&env.device, input); err != nil {
		t.Fatalf("UpdateState returned error: %v", err)
	}

	got := env.getMessageState(t, "msg-ooo-001")
	if got != ProcessingStateDelivered {
		t.Errorf("expected state to remain Delivered after late Sent, got %s", got)
	}
}

func TestUpdateState_DuplicateCallback(t *testing.T) {
	env := setupTestEnv(t)
	phones := []string{"+1234567890"}
	env.insertMessage(t, "msg-dup-001", phones)

	// Advance to Sent
	for _, s := range []ProcessingState{ProcessingStateProcessed, ProcessingStateSent} {
		input := makeUpdateInput("msg-dup-001", s, phones, s)
		if err := env.svc.UpdateState(&env.device, input); err != nil {
			t.Fatalf("setup transition to %s failed: %v", s, err)
		}
	}

	// Duplicate Sent callback
	input := makeUpdateInput("msg-dup-001", ProcessingStateSent, phones, ProcessingStateSent)
	if err := env.svc.UpdateState(&env.device, input); err != nil {
		t.Fatalf("duplicate UpdateState returned error: %v", err)
	}

	got := env.getMessageState(t, "msg-dup-001")
	if got != ProcessingStateSent {
		t.Errorf("expected state to remain Sent after duplicate, got %s", got)
	}
}

func TestUpdateState_FailedIsTerminal(t *testing.T) {
	env := setupTestEnv(t)
	phones := []string{"+1234567890"}
	env.insertMessage(t, "msg-fail-001", phones)

	// Advance to Failed from Processed
	for _, s := range []ProcessingState{ProcessingStateProcessed, ProcessingStateFailed} {
		input := makeUpdateInput("msg-fail-001", s, phones, s)
		if err := env.svc.UpdateState(&env.device, input); err != nil {
			t.Fatalf("setup transition to %s failed: %v", s, err)
		}
	}

	// Try to update to Sent from Failed
	input := makeUpdateInput("msg-fail-001", ProcessingStateSent, phones, ProcessingStateSent)
	if err := env.svc.UpdateState(&env.device, input); err != nil {
		t.Fatalf("UpdateState returned error: %v", err)
	}

	got := env.getMessageState(t, "msg-fail-001")
	if got != ProcessingStateFailed {
		t.Errorf("expected state to remain Failed, got %s", got)
	}
}

func TestUpdateState_PendingMappedToProcessed(t *testing.T) {
	env := setupTestEnv(t)
	phones := []string{"+1234567890"}
	env.insertMessage(t, "msg-pending-001", phones)

	// Device reports Pending — should be treated as Processed
	input := makeUpdateInput("msg-pending-001", ProcessingStatePending, phones, ProcessingStatePending)
	if err := env.svc.UpdateState(&env.device, input); err != nil {
		t.Fatalf("UpdateState returned error: %v", err)
	}

	got := env.getMessageState(t, "msg-pending-001")
	if got != ProcessingStateProcessed {
		t.Errorf("expected Pending mapped to Processed, got %s", got)
	}
}

func TestUpdateState_FailFromAnyNonTerminal(t *testing.T) {
	tests := []struct {
		name      string
		fromState ProcessingState
	}{
		{"from Pending", ProcessingStatePending},
		{"from Processed", ProcessingStateProcessed},
		{"from Sent", ProcessingStateSent},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			env := setupTestEnv(t)
			phones := []string{"+1234567890"}
			msgID := "msg-failany-" + string(tc.fromState)
			env.insertMessage(t, msgID, phones)

			// Advance to the fromState
			progression := statesUpTo(tc.fromState)
			for _, s := range progression {
				input := makeUpdateInput(msgID, s, phones, s)
				if err := env.svc.UpdateState(&env.device, input); err != nil {
					t.Fatalf("setup transition to %s failed: %v", s, err)
				}
			}

			// Now fail it
			input := makeUpdateInput(msgID, ProcessingStateFailed, phones, ProcessingStateFailed)
			if err := env.svc.UpdateState(&env.device, input); err != nil {
				t.Fatalf("UpdateState to Failed returned error: %v", err)
			}

			got := env.getMessageState(t, msgID)
			if got != ProcessingStateFailed {
				t.Errorf("expected Failed, got %s", got)
			}
		})
	}
}

func TestUpdateState_PerRecipientValidation(t *testing.T) {
	env := setupTestEnv(t)
	phones := []string{"+1111111111", "+2222222222"}
	env.insertMessage(t, "msg-recip-001", phones)

	// Advance both recipients to Sent
	for _, s := range []ProcessingState{ProcessingStateProcessed, ProcessingStateSent} {
		input := makeUpdateInput("msg-recip-001", s, phones, s)
		if err := env.svc.UpdateState(&env.device, input); err != nil {
			t.Fatalf("setup transition to %s failed: %v", s, err)
		}
	}

	// Advance only recipient 1 to Delivered
	input := MessageStateInput{
		ID:    "msg-recip-001",
		State: ProcessingStateDelivered,
		Recipients: []smsgateway.RecipientState{
			{PhoneNumber: "+1111111111", State: smsgateway.ProcessingState(ProcessingStateDelivered)},
			{PhoneNumber: "+2222222222", State: smsgateway.ProcessingState(ProcessingStateSent)},
		},
		States: map[string]time.Time{
			string(ProcessingStateDelivered): time.Now(),
		},
	}
	if err := env.svc.UpdateState(&env.device, input); err != nil {
		t.Fatalf("UpdateState returned error: %v", err)
	}

	states := env.getRecipientStates(t, "msg-recip-001")
	if states["+1111111111"] != ProcessingStateDelivered {
		t.Errorf("recipient +1111111111: expected Delivered, got %s", states["+1111111111"])
	}
	if states["+2222222222"] != ProcessingStateSent {
		t.Errorf("recipient +2222222222: expected Sent (unchanged), got %s", states["+2222222222"])
	}

	// Now try backward update on recipient 1 (Delivered→Processed), forward on 2 (Sent→Delivered)
	input2 := MessageStateInput{
		ID:    "msg-recip-001",
		State: ProcessingStateDelivered,
		Recipients: []smsgateway.RecipientState{
			{PhoneNumber: "+1111111111", State: smsgateway.ProcessingState(ProcessingStateProcessed)},
			{PhoneNumber: "+2222222222", State: smsgateway.ProcessingState(ProcessingStateDelivered)},
		},
		States: map[string]time.Time{},
	}
	if err := env.svc.UpdateState(&env.device, input2); err != nil {
		t.Fatalf("UpdateState returned error: %v", err)
	}

	states = env.getRecipientStates(t, "msg-recip-001")
	if states["+1111111111"] != ProcessingStateDelivered {
		t.Errorf("recipient +1111111111: backward should be rejected, expected Delivered, got %s", states["+1111111111"])
	}
	if states["+2222222222"] != ProcessingStateDelivered {
		t.Errorf("recipient +2222222222: forward should be applied, expected Delivered, got %s", states["+2222222222"])
	}
}

func TestUpdateState_StateHistoryIntegrity(t *testing.T) {
	env := setupTestEnv(t)
	phones := []string{"+1234567890"}
	env.insertMessage(t, "msg-hist-001", phones)

	// Walk through full progression with explicit timestamps
	now := time.Now()
	steps := []struct {
		state ProcessingState
		ts    time.Time
	}{
		{ProcessingStateProcessed, now.Add(1 * time.Second)},
		{ProcessingStateSent, now.Add(2 * time.Second)},
		{ProcessingStateDelivered, now.Add(3 * time.Second)},
	}

	for _, step := range steps {
		input := MessageStateInput{
			ID:    "msg-hist-001",
			State: step.state,
			Recipients: []smsgateway.RecipientState{
				{PhoneNumber: "+1234567890", State: smsgateway.ProcessingState(step.state)},
			},
			States: map[string]time.Time{
				string(step.state): step.ts,
			},
		}
		if err := env.svc.UpdateState(&env.device, input); err != nil {
			t.Fatalf("transition to %s failed: %v", step.state, err)
		}
	}

	// Load message with states history
	msg, err := env.repo.get(
		*new(SelectFilter).WithExtID("msg-hist-001").WithDeviceID(env.device.ID),
		*new(SelectOptions).IncludeStates(),
	)
	if err != nil {
		t.Fatalf("failed to get message: %v", err)
	}

	stateMap := make(map[ProcessingState]bool, len(msg.States))
	for _, s := range msg.States {
		stateMap[s.State] = true
	}

	for _, step := range steps {
		if !stateMap[step.state] {
			t.Errorf("state history missing %s", step.state)
		}
	}
}

func statesUpTo(target ProcessingState) []ProcessingState {
	all := []ProcessingState{
		ProcessingStateProcessed,
		ProcessingStateSent,
		ProcessingStateDelivered,
	}
	var result []ProcessingState
	for _, s := range all {
		result = append(result, s)
		if s == target {
			break
		}
	}
	if target == ProcessingStatePending {
		return nil
	}
	return result
}
