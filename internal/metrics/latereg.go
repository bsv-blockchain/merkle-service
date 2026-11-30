package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Late registration recovery outcomes. OutcomeDelivered is shared with the
// callback metrics: the registration was served from its mined mark.
const (
	// OutcomeNotMined: the record carried no mined mark (an ordinary, timely
	// registration).
	OutcomeNotMined = "not_mined"
	// OutcomePublishFailed: the recovery STUMP/BLOCK_PROCESSED publish to the
	// callback topic failed. On /watch nothing was stored and the call
	// answered 503, so the client's retry is late again; in the subtree
	// worker's post-mark re-read the registration is already stored and the
	// work item is retried.
	OutcomePublishFailed = "publish_failed"
	// OutcomeDisabled: a late registration (a new URL on a marked record) but
	// recovery is switched off or the api-server has no callback producer.
	OutcomeDisabled = "disabled"
	// OutcomeRaceDelivered: a registration that landed while its subtree was
	// being processed was found by the worker's post-mark re-read and served.
	OutcomeRaceDelivered = "race_delivered"
)

// LateRegistrationTotal counts /watch registrations for txids whose block
// was already processed (late registrations), by how they were handled.
var LateRegistrationTotal = prometheus.NewCounterVec(
	prometheus.CounterOpts{
		Name: "merkle_late_registration_total",
		Help: "Registrations whose txid was already mined when they arrived, classified by outcome.",
	},
	[]string{labelOutcome},
)

func init() {
	Registry.MustRegister(
		LateRegistrationTotal,
	)
	// Pre-create the series an operator watches, so /metrics shows them at 0
	// from startup instead of only after the first late registration — a
	// quiet deployment is otherwise indistinguishable from one where the
	// feature is off. OutcomeNotMined is never incremented (see handleWatch)
	// and is deliberately left out.
	for _, outcome := range []string{OutcomeDelivered, OutcomePublishFailed, OutcomeDisabled, OutcomeRaceDelivered} {
		LateRegistrationTotal.WithLabelValues(outcome)
	}
}

// IncLateRegistration records one late-registration outcome.
func IncLateRegistration(outcome string) {
	LateRegistrationTotal.WithLabelValues(outcome).Inc()
}
