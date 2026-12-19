// Package notifytest is the conformance suite for notify backends. Every
// adapter must pass it so it can replace any other without code changes:
//
//	func TestConformance(t *testing.T) {
//		notifytest.Run(t, func(t *testing.T) (notify.Publisher, notify.Subscriber) { ... })
//	}
package notifytest

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rakib/device-service/internal/notify"
)

// Timeout bounds every wait in the suite.
const Timeout = 5 * time.Second

// Factory returns a publisher and a subscriber connected to the same, fresh
// backend. It must register cleanup with t.Cleanup. Publisher and subscriber
// may be the same value.
type Factory func(t *testing.T) (notify.Publisher, notify.Subscriber)

// Run runs the conformance suite.
func Run(t *testing.T, newBackend Factory) {
	t.Helper()

	t.Run("DeliversInPublishOrder", func(t *testing.T) {
		pub, sub := newBackend(t)
		topic := newTopic()
		mustSubscribe(t, sub, topic)

		want := []notify.Message{
			{Topic: topic, Payload: []byte("1")},
			{Topic: topic, Payload: []byte("2")},
			{Topic: topic, Payload: []byte("3")},
		}
		mustPublish(t, pub, want[:2]...)
		mustPublish(t, pub, want[2])

		for _, w := range want {
			expect(t, sub, w)
		}
	})

	t.Run("FiltersBySubscribedTopics", func(t *testing.T) {
		pub, sub := newBackend(t)
		subscribed, other := newTopic(), newTopic()
		mustSubscribe(t, sub, subscribed)

		// Delivery is ordered, so receiving the second message proves the
		// first one was never going to arrive.
		mustPublish(t, pub,
			notify.Message{Topic: other, Payload: []byte("ignored")},
			notify.Message{Topic: subscribed, Payload: []byte("wanted")},
		)
		expect(t, sub, notify.Message{Topic: subscribed, Payload: []byte("wanted")})
	})

	t.Run("MultipleTopics", func(t *testing.T) {
		pub, sub := newBackend(t)
		a, b := newTopic(), newTopic()
		mustSubscribe(t, sub, a, b)

		mustPublish(t, pub,
			notify.Message{Topic: a, Payload: []byte("a")},
			notify.Message{Topic: b, Payload: []byte("b")},
		)
		expect(t, sub, notify.Message{Topic: a, Payload: []byte("a")})
		expect(t, sub, notify.Message{Topic: b, Payload: []byte("b")})
	})

	t.Run("Unsubscribe", func(t *testing.T) {
		pub, sub := newBackend(t)
		keep, drop := newTopic(), newTopic()
		mustSubscribe(t, sub, keep, drop)
		if err := sub.Unsubscribe(ctx(t), drop); err != nil {
			t.Fatalf("Unsubscribe: %v", err)
		}
		mustPublish(t, pub,
			notify.Message{Topic: drop, Payload: []byte("ignored")},
			notify.Message{Topic: keep, Payload: []byte("kept")},
		)
		expect(t, sub, notify.Message{Topic: keep, Payload: []byte("kept")})
	})

	t.Run("IdempotentSubscribeAndUnsubscribe", func(t *testing.T) {
		pub, sub := newBackend(t)
		topic := newTopic()
		mustSubscribe(t, sub, topic)
		mustSubscribe(t, sub, topic)
		if err := sub.Unsubscribe(ctx(t), newTopic()); err != nil {
			t.Fatalf("Unsubscribe of unknown topic: %v", err)
		}

		mustPublish(t, pub,
			notify.Message{Topic: topic, Payload: []byte("once")},
			notify.Message{Topic: topic, Payload: []byte("twice")},
		)
		// A duplicate subscription must not duplicate deliveries.
		expect(t, sub, notify.Message{Topic: topic, Payload: []byte("once")})
		expect(t, sub, notify.Message{Topic: topic, Payload: []byte("twice")})
	})

	t.Run("ResubscribeAfterUnsubscribe", func(t *testing.T) {
		pub, sub := newBackend(t)
		topic := newTopic()
		mustSubscribe(t, sub, topic)
		if err := sub.Unsubscribe(ctx(t), topic); err != nil {
			t.Fatalf("Unsubscribe: %v", err)
		}
		mustSubscribe(t, sub, topic)

		mustPublish(t, pub, notify.Message{Topic: topic, Payload: []byte("back")})
		expect(t, sub, notify.Message{Topic: topic, Payload: []byte("back")})
	})

	t.Run("EmptyCallsAreNoOps", func(t *testing.T) {
		pub, sub := newBackend(t)
		if err := pub.Publish(ctx(t)); err != nil {
			t.Fatalf("Publish(): %v", err)
		}
		if err := sub.Subscribe(ctx(t)); err != nil {
			t.Fatalf("Subscribe(): %v", err)
		}
		if err := sub.Unsubscribe(ctx(t)); err != nil {
			t.Fatalf("Unsubscribe(): %v", err)
		}
	})

	t.Run("BinaryPayload", func(t *testing.T) {
		pub, sub := newBackend(t)
		topic := newTopic()
		mustSubscribe(t, sub, topic)
		payload := []byte{0, 1, 2, 0xff, '\n', 0}
		mustPublish(t, pub, notify.Message{Topic: topic, Payload: payload})
		expect(t, sub, notify.Message{Topic: topic, Payload: payload})
	})
}

func newTopic() string { return notify.DeviceTopic(uuid.New()) }

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), Timeout)
	t.Cleanup(cancel)
	return c
}

func mustSubscribe(t *testing.T, sub notify.Subscriber, topics ...string) {
	t.Helper()
	if err := sub.Subscribe(ctx(t), topics...); err != nil {
		t.Fatalf("Subscribe(%v): %v", topics, err)
	}
}

func mustPublish(t *testing.T, pub notify.Publisher, msgs ...notify.Message) {
	t.Helper()
	if err := pub.Publish(ctx(t), msgs...); err != nil {
		t.Fatalf("Publish: %v", err)
	}
}

func expect(t *testing.T, sub notify.Subscriber, want notify.Message) {
	t.Helper()
	select {
	case got, ok := <-sub.Messages():
		if !ok {
			t.Fatalf("message stream closed while waiting for %s", describe(want))
		}
		if got.Topic != want.Topic || string(got.Payload) != string(want.Payload) {
			t.Fatalf("got %s, want %s", describe(got), describe(want))
		}
	case <-time.After(Timeout):
		t.Fatalf("timed out waiting for %s", describe(want))
	}
}

func describe(m notify.Message) string {
	return fmt.Sprintf("{%s %q}", m.Topic, m.Payload)
}
