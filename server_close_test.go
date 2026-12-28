package mqtt

import (
	"bytes"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/system"

	"github.com/stretchr/testify/require"
)

// tickHook holds one system info tick of the event loop until it is released,
// and records whether the server stopped the hook in the meantime.
type tickHook struct {
	HookBase
	hold     atomic.Bool   // the next tick is held
	entered  chan struct{} // closed when a tick is being held
	release  chan struct{} // lets the held tick return
	finished atomic.Bool   // the held tick has returned
	stopped  chan bool     // receives finished, as Stop found it
}

func (h *tickHook) ID() string           { return "tick-hook" }
func (h *tickHook) Provides(b byte) bool { return bytes.Contains([]byte{OnSysInfoTick}, []byte{b}) }

func (h *tickHook) OnSysInfoTick(*system.Info) {
	if h.hold.CompareAndSwap(true, false) {
		close(h.entered)
		<-h.release
		h.finished.Store(true)
	}
}

func (h *tickHook) Stop() error {
	h.stopped <- h.finished.Load()
	return nil
}

// A storage hook closes its database in Stop, so Close must not stop the hooks
// while the event loop is still inside one of them.
func TestServerCloseWaitsForTheEventLoop(t *testing.T) {
	h := &tickHook{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		stopped: make(chan bool, 1),
	}
	s := newServer()
	require.NoError(t, s.AddHook(h, nil))
	s.loop.sysTopics = time.NewTicker(time.Millisecond)
	require.NoError(t, s.Serve())

	h.hold.Store(true) // Serve's own tick is over: the next one is the event loop's
	<-h.entered

	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()

	select {
	case <-h.stopped:
		close(h.release)
		t.Fatal("Close stopped the hooks while the event loop was still calling one")
	case <-time.After(100 * time.Millisecond):
	}

	close(h.release)
	require.True(t, <-h.stopped, "the hook was stopped before its tick returned")
	require.NoError(t, <-closed)
}

// A server that never served has no event loop to wait for.
func TestServerCloseWithoutServe(t *testing.T) {
	closed := make(chan error, 1)
	go func() { closed <- newServer().Close() }()

	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Close waits for an event loop that was never started")
	}
}

// A Serve that is still starting when the server closes starts no event loop
// behind Close's back.
func TestEventLoopDoesNotStartAfterClose(t *testing.T) {
	h := &tickHook{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		stopped: make(chan bool, 1),
	}
	s := newServer()
	require.NoError(t, s.AddHook(h, nil))
	s.loop.sysTopics = time.NewTicker(time.Millisecond)
	require.NoError(t, s.Close())

	h.hold.Store(true)
	close(h.release)
	s.startEventLoop()
	select {
	case <-h.entered:
		t.Fatal("the event loop ran on a closed server")
	case <-time.After(20 * time.Millisecond):
	}
}
