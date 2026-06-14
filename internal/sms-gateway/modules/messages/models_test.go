package messages

import "testing"

func TestStateRank_AllStates(t *testing.T) {
	cases := []struct {
		state ProcessingState
		want  int
	}{
		{ProcessingStatePending, 0},
		{ProcessingStateProcessed, 1},
		{ProcessingStateSent, 2},
		{ProcessingStateDelivered, 3},
		{ProcessingStateFailed, 4},
	}

	for _, tc := range cases {
		t.Run(string(tc.state), func(t *testing.T) {
			got := stateRank(tc.state)
			if got != tc.want {
				t.Errorf("stateRank(%q) = %d, want %d", tc.state, got, tc.want)
			}
		})
	}
}

func TestStateRank_UnknownState(t *testing.T) {
	unknowns := []ProcessingState{
		"Unknown",
		"",
		"pending",   // lowercase
		"SENT",      // uppercase
		"Cancelled", // nonexistent
	}

	for _, s := range unknowns {
		t.Run(string(s), func(t *testing.T) {
			got := stateRank(s)
			if got != -1 {
				t.Errorf("stateRank(%q) = %d, want -1", s, got)
			}
		})
	}
}

func TestStateRank_Ordering(t *testing.T) {
	// The delivery pipeline must be monotonically ordered.
	pipeline := []ProcessingState{
		ProcessingStatePending,
		ProcessingStateProcessed,
		ProcessingStateSent,
		ProcessingStateDelivered,
	}

	for i := 0; i < len(pipeline)-1; i++ {
		a, b := pipeline[i], pipeline[i+1]
		if stateRank(a) >= stateRank(b) {
			t.Errorf("stateRank(%q)=%d should be < stateRank(%q)=%d",
				a, stateRank(a), b, stateRank(b))
		}
	}

	// Failed is a terminal state with rank higher than Delivered,
	// so no forward transition can overwrite it.
	if stateRank(ProcessingStateFailed) <= stateRank(ProcessingStateDelivered) {
		t.Errorf("Failed(%d) should have higher rank than Delivered(%d)",
			stateRank(ProcessingStateFailed), stateRank(ProcessingStateDelivered))
	}
}

func TestStateRank_RegressionDetection(t *testing.T) {
	// Simulate the scenarios that cause the user's observed symptom:
	// device reconnects and sends a stale callback with a lower state.
	regressions := []struct {
		current ProcessingState
		stale   ProcessingState
	}{
		{ProcessingStateSent, ProcessingStateProcessed},
		{ProcessingStateDelivered, ProcessingStateSent},
		{ProcessingStateDelivered, ProcessingStateProcessed},
		{ProcessingStateFailed, ProcessingStateSent},
		{ProcessingStateFailed, ProcessingStateDelivered},
	}

	for _, tc := range regressions {
		t.Run(string(tc.current)+"_vs_"+string(tc.stale), func(t *testing.T) {
			currentRank := stateRank(tc.current)
			staleRank := stateRank(tc.stale)
			if currentRank <= staleRank {
				t.Errorf("expected current(%q)=%d > stale(%q)=%d for regression detection",
					tc.current, currentRank, tc.stale, staleRank)
			}
		})
	}
}
