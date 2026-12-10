package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

// TestLateRegistrationTotal_SeriesExistAtStartup: the four operator-facing
// outcomes are exposed at 0 before any late registration happens.
func TestLateRegistrationTotal_SeriesExistAtStartup(t *testing.T) {
	if got := testutil.CollectAndCount(LateRegistrationTotal); got < 4 {
		t.Fatalf("merkle_late_registration_total exposes %d series at startup, want at least 4", got)
	}
	for _, outcome := range []string{OutcomeDelivered, OutcomePublishFailed, OutcomeDisabled, OutcomeRaceDelivered} {
		if v := testutil.ToFloat64(LateRegistrationTotal.WithLabelValues(outcome)); v != 0 {
			t.Errorf("outcome %q = %v at startup, want 0", outcome, v)
		}
	}
}
