package messages

import (
	"testing"
)

func TestIsValidTransition(t *testing.T) {
	tests := []struct {
		name string
		from ProcessingState
		to   ProcessingState
		want bool
	}{
		// Valid forward transitions
		{"Pending to Processed", ProcessingStatePending, ProcessingStateProcessed, true},
		{"Pending to Failed", ProcessingStatePending, ProcessingStateFailed, true},
		{"Processed to Sent", ProcessingStateProcessed, ProcessingStateSent, true},
		{"Processed to Failed", ProcessingStateProcessed, ProcessingStateFailed, true},
		{"Sent to Delivered", ProcessingStateSent, ProcessingStateDelivered, true},
		{"Sent to Failed", ProcessingStateSent, ProcessingStateFailed, true},

		// Terminal states reject all outgoing
		{"Delivered to Pending", ProcessingStateDelivered, ProcessingStatePending, false},
		{"Delivered to Processed", ProcessingStateDelivered, ProcessingStateProcessed, false},
		{"Delivered to Sent", ProcessingStateDelivered, ProcessingStateSent, false},
		{"Delivered to Failed", ProcessingStateDelivered, ProcessingStateFailed, false},
		{"Failed to Pending", ProcessingStateFailed, ProcessingStatePending, false},
		{"Failed to Processed", ProcessingStateFailed, ProcessingStateProcessed, false},
		{"Failed to Sent", ProcessingStateFailed, ProcessingStateSent, false},
		{"Failed to Delivered", ProcessingStateFailed, ProcessingStateDelivered, false},

		// Backward transitions
		{"Processed to Pending", ProcessingStateProcessed, ProcessingStatePending, false},
		{"Sent to Pending", ProcessingStateSent, ProcessingStatePending, false},
		{"Sent to Processed", ProcessingStateSent, ProcessingStateProcessed, false},
		{"Delivered to Sent", ProcessingStateDelivered, ProcessingStateSent, false},

		// Same-state is not a valid transition
		{"Pending to Pending", ProcessingStatePending, ProcessingStatePending, false},
		{"Processed to Processed", ProcessingStateProcessed, ProcessingStateProcessed, false},
		{"Sent to Sent", ProcessingStateSent, ProcessingStateSent, false},
		{"Delivered to Delivered", ProcessingStateDelivered, ProcessingStateDelivered, false},
		{"Failed to Failed", ProcessingStateFailed, ProcessingStateFailed, false},

		// Skip transitions (not directly adjacent but still forward)
		{"Pending to Sent", ProcessingStatePending, ProcessingStateSent, false},
		{"Pending to Delivered", ProcessingStatePending, ProcessingStateDelivered, false},
		{"Processed to Delivered", ProcessingStateProcessed, ProcessingStateDelivered, false},

		// Unknown states
		{"Unknown from", ProcessingState("Unknown"), ProcessingStateProcessed, false},
		{"Unknown to", ProcessingStatePending, ProcessingState("Unknown"), false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := IsValidTransition(tc.from, tc.to)
			if got != tc.want {
				t.Errorf("IsValidTransition(%q, %q) = %v, want %v", tc.from, tc.to, got, tc.want)
			}
		})
	}
}

func TestIsTerminalState(t *testing.T) {
	tests := []struct {
		name  string
		state ProcessingState
		want  bool
	}{
		{"Pending is not terminal", ProcessingStatePending, false},
		{"Processed is not terminal", ProcessingStateProcessed, false},
		{"Sent is not terminal", ProcessingStateSent, false},
		{"Delivered is terminal", ProcessingStateDelivered, true},
		{"Failed is terminal", ProcessingStateFailed, true},
		{"Unknown is not terminal", ProcessingState("Unknown"), false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := IsTerminalState(tc.state)
			if got != tc.want {
				t.Errorf("IsTerminalState(%q) = %v, want %v", tc.state, got, tc.want)
			}
		})
	}
}

func TestIsForwardTransition(t *testing.T) {
	tests := []struct {
		name string
		from ProcessingState
		to   ProcessingState
		want bool
	}{
		{"Pending to Processed", ProcessingStatePending, ProcessingStateProcessed, true},
		{"Pending to Sent", ProcessingStatePending, ProcessingStateSent, true},
		{"Pending to Delivered", ProcessingStatePending, ProcessingStateDelivered, true},
		{"Pending to Failed", ProcessingStatePending, ProcessingStateFailed, true},
		{"Processed to Sent", ProcessingStateProcessed, ProcessingStateSent, true},
		{"Sent to Delivered", ProcessingStateSent, ProcessingStateDelivered, true},

		// Backward
		{"Processed to Pending", ProcessingStateProcessed, ProcessingStatePending, false},
		{"Delivered to Sent", ProcessingStateDelivered, ProcessingStateSent, false},
		{"Failed to Pending", ProcessingStateFailed, ProcessingStatePending, false},

		// Same state
		{"Pending to Pending", ProcessingStatePending, ProcessingStatePending, false},
		{"Sent to Sent", ProcessingStateSent, ProcessingStateSent, false},

		// Unknown
		{"Unknown from", ProcessingState("X"), ProcessingStateSent, false},
		{"Unknown to", ProcessingStatePending, ProcessingState("X"), false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := IsForwardTransition(tc.from, tc.to)
			if got != tc.want {
				t.Errorf("IsForwardTransition(%q, %q) = %v, want %v", tc.from, tc.to, got, tc.want)
			}
		})
	}
}
