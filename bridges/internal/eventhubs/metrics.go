package eventhubs

import (
	"github.com/prometheus/client_golang/prometheus"
)

// EventHubsMetrics exposes Event Hubs-specific Prometheus counters registered on the bridge registry.
type EventHubsMetrics struct {
	EventsIngested  *prometheus.CounterVec
	EventsDelivered *prometheus.CounterVec
	PartitionSeeks  *prometheus.CounterVec
	EpochSteals     *prometheus.CounterVec
}

// RegisterEventHubsMetrics registers the Event Hubs counters against reg.
func RegisterEventHubsMetrics(reg prometheus.Registerer) *EventHubsMetrics {
	if reg == nil {
		return nil
	}
	m := &EventHubsMetrics{
		EventsIngested: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bridge_eventhubs_events_ingested_total",
			Help: "Total Event Hubs events ingested by hub and partition.",
		}, []string{"hub", "partition"}),
		EventsDelivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bridge_eventhubs_events_delivered_total",
			Help: "Total Event Hubs events delivered by hub, consumer_group, and partition.",
		}, []string{"hub", "consumer_group", "partition"}),
		PartitionSeeks: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bridge_eventhubs_partition_seeks_total",
			Help: "Total Event Hubs partition seek operations by hub, consumer_group, and position_type.",
		}, []string{"hub", "consumer_group", "position_type"}),
		EpochSteals: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "bridge_eventhubs_epoch_steals_total",
			Help: "Total Event Hubs receiver epoch preemptions by hub and consumer_group.",
		}, []string{"hub", "consumer_group"}),
	}
	reg.MustRegister(m.EventsIngested, m.EventsDelivered, m.PartitionSeeks, m.EpochSteals)
	return m
}
