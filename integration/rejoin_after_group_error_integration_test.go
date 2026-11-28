// SPDX-FileCopyrightText: Copyright (c) 2026 The llingr-adapter-franz Authors
// SPDX-License-Identifier: Apache-2.0

package integration_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/llingr/llingr-adapter-franz/franzadapter"
	"github.com/llingr/llingr-nexus/nexus"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// rebalanceEngine is the minimal engine that counts the assignments reaching it
type rebalanceEngine struct {
	emergencyEngine
	assigns atomic.Int32
}

func (e *rebalanceEngine) TriggerRebalance(kind nexus.RebalanceType,
	_ []nexus.RebalanceInfo) error {
	if kind == nexus.Assign {
		e.assigns.Add(1)
	}
	return nil
}

type rebalanceBuilder struct {
	topic  string
	engine *rebalanceEngine
}

func (b *rebalanceBuilder) TopicName() string { return b.topic }

func (b *rebalanceBuilder) Build(
	nexus.BrokerPort[*kgo.Record]) nexus.AdaptedConsumer[*kgo.Record] {
	return b.engine
}

// A failed group session makes franz-go hand the poll loop a fetch holding only
// an error, which keeps the poll registered under BlockRebalanceOnPoll. Unless
// the adapter releases it, the next rebalance callback waits for ever: the
// partitions are never assigned again and nothing more is consumed, while the
// member can still look healthy to the broker.
func TestConsumesAgainAfterGroupSessionErrors(t *testing.T) {
	const topic = "rejoin-topic"
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, topic))
	if err != nil {
		t.Fatalf("kfake.NewCluster: %v", err)
	}
	defer cluster.Close()
	seeds := cluster.ListenAddrs()

	producer, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		t.Fatalf("producer: %v", err)
	}
	defer producer.Close()

	engine := &rebalanceEngine{emergencyEngine: emergencyEngine{ctx: context.Background()}}
	adapter := franzadapter.NewCustom()
	client, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(seeds...),
		kgo.ConsumerGroup("rejoin-group"),
		kgo.ConsumeTopics(topic),
		kgo.HeartbeatInterval(100 * time.Millisecond),
	}, adapter.RequiredOpts()...)...)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	adapter.SetClient(client)
	if _, err := adapter.CreateConsumer(&rebalanceBuilder{topic: topic, engine: engine}); err != nil {
		t.Fatalf("CreateConsumer: %v", err)
	}
	if err := adapter.Subscribe(); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer func() { _ = adapter.Unsubscribe() }()

	// consume produces a record and polls as the engine does until it arrives
	consume := func(value string) {
		t.Helper()
		produced := producer.ProduceSync(context.Background(),
			&kgo.Record{Topic: topic, Key: []byte("k"), Value: []byte(value)})
		if err := produced.FirstErr(); err != nil {
			t.Fatalf("produce: %v", err)
		}
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			// a record already seen may be read again, as nothing is committed
			record, ok, _ := adapter.Poll(20 * time.Millisecond)
			if ok && string(record.Value) == value {
				return
			}
		}
		t.Fatalf("%q never arrived; assignments that reached the engine: %d", value,
			engine.assigns.Load())
	}
	consume("before")

	for failure := 1; failure <= 3; failure++ {
		assigned := engine.assigns.Load()
		cluster.ControlKey(int16(kmsg.Heartbeat),
			func(request kmsg.Request) (kmsg.Response, error, bool) {
				response := request.ResponseKind().(*kmsg.HeartbeatResponse)
				response.ErrorCode = kerr.GroupAuthorizationFailed.Code
				return response, nil, true
			})

		deadline := time.Now().Add(15 * time.Second)
		for engine.assigns.Load() == assigned && time.Now().Before(deadline) {
			_, _, _ = adapter.Poll(20 * time.Millisecond)
		}
		if engine.assigns.Load() == assigned {
			t.Fatalf("group failure %d: the partitions were never assigned again", failure)
		}
		consume(fmt.Sprintf("after failure %d", failure))
	}
}
