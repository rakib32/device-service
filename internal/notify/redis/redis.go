// Package redis is the Redis pub/sub backend for package notify.
//
// Topics map 1:1 to Redis channels. Publishing pipelines PUBLISH commands on
// the pooled client; subscribing multiplexes every topic over one dedicated
// pub/sub connection, which go-redis health-checks and re-subscribes after a
// reconnect. Redis pub/sub is fire-and-forget: messages published while a
// replica is disconnected are not replayed to it.
package redis

import (
	"context"
	"crypto/tls"
	"sync"
	"time"

	"github.com/pkg/errors"
	"github.com/redis/go-redis/extra/redisotel/v9"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rakib/device-service/internal/notify"
)

// Options configures the Redis connection.
type Options struct {
	Addr     string
	Password string
	DB       int
	TLS      bool
	// MessageBuffer sizes the channel returned by Messages (default 256).
	MessageBuffer int
}

// Kinds of go-redis subscription confirmations awaited by (Un)Subscribe.
const (
	kindSubscribe   = "subscribe"
	kindUnsubscribe = "unsubscribe"
)

type waitKey struct {
	kind  string
	topic string
}

// ErrClosed is returned by operations on a closed Backend.
var ErrClosed = errors.New("redis notify backend closed")

// Backend implements notify.Publisher and notify.Subscriber on Redis pub/sub.
type Backend struct {
	client *goredis.Client
	pubsub *goredis.PubSub
	msgs   chan notify.Message

	mu      sync.Mutex
	waiters map[waitKey][]chan struct{} // (un)subscribe calls awaiting confirmation
	closed  bool

	closing   chan struct{}
	readDone  chan struct{}
	closeOnce sync.Once
	closeErr  error
}

// New connects to Redis and starts the subscription reader.
func New(ctx context.Context, opts Options) (*Backend, error) {
	ro := &goredis.Options{
		Addr:     opts.Addr,
		Password: opts.Password,
		DB:       opts.DB,
	}
	if opts.TLS {
		ro.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	client := goredis.NewClient(ro)
	if err := redisotel.InstrumentTracing(client); err != nil {
		_ = client.Close()
		return nil, errors.Wrap(err, "failed to instrument redis client")
	}
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, errors.Wrap(err, "failed to ping redis")
	}

	buffer := opts.MessageBuffer
	if buffer <= 0 {
		buffer = 256
	}
	b := &Backend{
		client:   client,
		pubsub:   client.Subscribe(ctx), // no channels yet; topics are added on demand
		msgs:     make(chan notify.Message, buffer),
		waiters:  make(map[waitKey][]chan struct{}),
		closing:  make(chan struct{}),
		readDone: make(chan struct{}),
	}
	go b.read(b.pubsub.ChannelWithSubscriptions(goredis.WithChannelSize(buffer)))
	return b, nil
}

// Publish sends msgs in order in a single pipeline round trip.
func (b *Backend) Publish(ctx context.Context, msgs ...notify.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	if b.isClosed() {
		return ErrClosed
	}
	pipe := b.client.Pipeline()
	for _, m := range msgs {
		pipe.Publish(ctx, m.Topic, m.Payload)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return errors.Wrap(err, "failed to publish to redis")
	}
	return nil
}

// Subscribe subscribes to topics and waits until Redis confirms each of them,
// so that messages published after it returns are delivered.
func (b *Backend) Subscribe(ctx context.Context, topics ...string) error {
	err := b.await(ctx, kindSubscribe, topics, func() error { return b.pubsub.Subscribe(ctx, topics...) })
	return errors.Wrap(err, "failed to subscribe to redis channels")
}

// Unsubscribe unsubscribes from topics and waits until Redis confirms each of
// them, so that messages published after it returns are not delivered.
func (b *Backend) Unsubscribe(ctx context.Context, topics ...string) error {
	err := b.await(ctx, kindUnsubscribe, topics, func() error { return b.pubsub.Unsubscribe(ctx, topics...) })
	return errors.Wrap(err, "failed to unsubscribe from redis channels")
}

// Messages returns the stream of received messages. It is closed by Close.
func (b *Backend) Messages() <-chan notify.Message { return b.msgs }

// Ping checks connectivity, for readiness probes.
func (b *Backend) Ping(ctx context.Context) error {
	if err := b.client.Ping(ctx).Err(); err != nil {
		return errors.Wrap(err, "failed to ping redis")
	}
	return nil
}

// Close releases the subscription connection and the client pool, and closes
// the Messages channel. It is safe to call more than once.
func (b *Backend) Close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		b.mu.Unlock()
		close(b.closing)

		if err := b.pubsub.Close(); err != nil {
			b.closeErr = errors.Wrap(err, "failed to close redis subscription")
		}
		select {
		case <-b.readDone:
		case <-time.After(5 * time.Second):
		}
		if err := b.client.Close(); err != nil && b.closeErr == nil {
			b.closeErr = errors.Wrap(err, "failed to close redis client")
		}
	})
	return b.closeErr
}

func (b *Backend) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

// read forwards messages and resolves pending Subscribe calls until the
// go-redis channel is closed.
func (b *Backend) read(in <-chan any) {
	defer close(b.readDone)
	defer close(b.msgs)
	for raw := range in {
		switch m := raw.(type) {
		case *goredis.Subscription:
			b.confirm(m.Kind, m.Channel)
		case *goredis.Message:
			select {
			case b.msgs <- notify.Message{Topic: m.Channel, Payload: []byte(m.Payload)}:
			case <-b.closing:
				return
			}
		}
	}
}

// await registers a waiter per topic, runs send, then waits until the reader
// has seen Redis confirm kind for every topic.
func (b *Backend) await(ctx context.Context, kind string, topics []string, send func() error) error {
	if len(topics) == 0 {
		return nil
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return ErrClosed
	}
	waits := make(map[waitKey]chan struct{}, len(topics))
	for _, t := range topics {
		k := waitKey{kind: kind, topic: t}
		if _, dup := waits[k]; dup {
			continue
		}
		ch := make(chan struct{})
		waits[k] = ch
		b.waiters[k] = append(b.waiters[k], ch)
	}
	b.mu.Unlock()

	err := send()
	for _, ch := range waits {
		if err != nil {
			break
		}
		select {
		case <-ch:
		case <-b.closing:
			err = ErrClosed
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	if err != nil {
		b.dropWaiters(waits)
	}
	return err
}

func (b *Backend) confirm(kind, topic string) {
	k := waitKey{kind: kind, topic: topic}
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, ch := range b.waiters[k] {
		close(ch)
	}
	delete(b.waiters, k)
}

func (b *Backend) dropWaiters(waits map[waitKey]chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, ch := range waits {
		list := b.waiters[k]
		for i, c := range list {
			if c == ch {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(b.waiters, k)
		} else {
			b.waiters[k] = list
		}
	}
}
