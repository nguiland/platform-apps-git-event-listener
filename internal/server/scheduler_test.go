package server

import (
	"testing"
	"time"
)

func TestRetryDelay_RetryCountVaries_ApplyCappedEqualJitter(t *testing.T) {
	tests := []struct {
		retryCount uint32
		ceiling    time.Duration
	}{
		{retryCount: 1, ceiling: 30 * time.Second},
		{retryCount: 2, ceiling: time.Minute},
		{retryCount: 3, ceiling: 2 * time.Minute},
		{retryCount: 6, ceiling: 5 * time.Minute},
	}

	for _, test := range tests {
		seen := make(map[time.Duration]struct{})
		for range 16 {
			got := retryDelay(test.retryCount)
			if got < test.ceiling/2 || got >= test.ceiling {
				t.Fatalf(
					"retryDelay(%d) = %s, want [%s, %s)",
					test.retryCount,
					got,
					test.ceiling/2,
					test.ceiling,
				)
			}
			seen[got] = struct{}{}
		}

		if len(seen) < 2 {
			t.Errorf("retryDelay(%d) returned the same delay for every sample", test.retryCount)
		}
	}
}
