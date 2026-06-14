package messages

var validTransitions = map[ProcessingState][]ProcessingState{
	ProcessingStatePending:   {ProcessingStateProcessed, ProcessingStateFailed},
	ProcessingStateProcessed: {ProcessingStateSent, ProcessingStateFailed},
	ProcessingStateSent:      {ProcessingStateDelivered, ProcessingStateFailed},
	ProcessingStateDelivered: {},
	ProcessingStateFailed:    {},
}

var stateOrder = map[ProcessingState]int{
	ProcessingStatePending:   0,
	ProcessingStateProcessed: 1,
	ProcessingStateSent:      2,
	ProcessingStateDelivered: 3,
	ProcessingStateFailed:    4,
}

func IsValidTransition(from, to ProcessingState) bool {
	allowed, ok := validTransitions[from]
	if !ok {
		return false
	}
	for _, s := range allowed {
		if s == to {
			return true
		}
	}
	return false
}

func IsTerminalState(state ProcessingState) bool {
	allowed, ok := validTransitions[state]
	return ok && len(allowed) == 0
}

func IsForwardTransition(from, to ProcessingState) bool {
	fromOrd, okFrom := stateOrder[from]
	toOrd, okTo := stateOrder[to]
	if !okFrom || !okTo {
		return false
	}
	return toOrd > fromOrd
}
