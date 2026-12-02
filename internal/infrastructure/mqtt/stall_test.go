package mqtt

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/diwise/iot-events/internal/infrastructure/mediator"
	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/matryer/is"
)

// neverToken is a paho token that never completes, as seen when publishing during a reconnect.
type neverToken struct{ done chan struct{} }

func newNeverToken() *neverToken                       { return &neverToken{done: make(chan struct{})} }
func (t *neverToken) Wait() bool                       { <-t.done; return true }
func (t *neverToken) WaitTimeout(d time.Duration) bool { time.Sleep(d); return false }
func (t *neverToken) Done() <-chan struct{}            { return t.done }
func (t *neverToken) Error() error                     { return nil }

// fakePaho embeds paho.Client so only the methods used by run() need implementing.
type fakePaho struct {
	paho.Client
	open, connected bool
	connectCalls    atomic.Int32
	publishCalls    atomic.Int32
}

func (f *fakePaho) IsConnectionOpen() bool { return f.open }
func (f *fakePaho) IsConnected() bool      { return f.connected }
func (f *fakePaho) Connect() paho.Token    { f.connectCalls.Add(1); return newNeverToken() }
func (f *fakePaho) Publish(string, byte, bool, any) paho.Token {
	f.publishCalls.Add(1)
	return newNeverToken()
}
func (f *fakePaho) Disconnect(uint) {}

func TestWaitTokenTimesOut(t *testing.T) {
	is := is.New(t)

	start := time.Now()
	err := waitToken(t.Context(), newNeverToken(), 50*time.Millisecond)

	is.True(errors.Is(err, errTokenTimeout))
	is.True(time.Since(start) < time.Second)
}

func TestRunDoesNotConnectWhilePahoIsReconnecting(t *testing.T) {
	is := is.New(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	pc := &fakePaho{open: false, connected: true} // auto-reconnect in progress
	c := &mqttClient{pub: make(chan TopicMessage), errmsg: make(chan TopicMessage, 10), pc: pc, stopCh: make(chan struct{})}
	go c.run(ctx)

	for i := 0; i < 3; i++ {
		select {
		case c.pub <- newTopicMessage("t", map[string]int{"v": i}):
		case <-time.After(time.Second):
			t.Fatal("publish loop is stuck")
		}
	}

	is.Equal(pc.connectCalls.Load(), int32(0)) // never races paho's own reconnect
	is.Equal(pc.publishCalls.Load(), int32(0))
}

func TestHandleDoesNotBlockWhenInboxIsFull(t *testing.T) {
	is := is.New(t)

	s := newSubscriber("message.accepted", func(mediator.Message) {})
	msg := mediator.NewMessage(t.Context(), "id", "message.accepted", "default", []byte("{}"))

	done := make(chan struct{})
	go func() {
		for i := 0; i < subscriberInboxSize+10; i++ {
			s.Handle(msg) // nobody reads the inbox
		}
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Handle blocked on a full inbox")
	}
	is.Equal(len(s.inbox), subscriberInboxSize)
	is.Equal(s.dropped.Load(), uint64(10))
}
