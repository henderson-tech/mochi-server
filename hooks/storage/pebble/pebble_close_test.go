package pebble

import (
	"io"
	"log/slog"
	"testing"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/system"
	"github.com/stretchr/testify/require"
)

// busyTicks keeps the event loop writing to the store: each tick runs the
// store's own tick many times over, as a housekeeping round that lands on
// Close would.
type busyTicks struct {
	*Hook
	started chan struct{}
}

func (h *busyTicks) OnSysInfoTick(info *system.Info) {
	select {
	case h.started <- struct{}{}:
	default:
	}
	for i := 0; i < 2000; i++ {
		h.Hook.OnSysInfoTick(info)
	}
}

// Closing the server while its event loop is writing to the store must not
// panic with "pebble: closed": the store closes after the loop's last write.
func TestServerCloseDuringASysInfoTick(t *testing.T) {
	for i := 0; i < 5; i++ {
		h := &busyTicks{Hook: new(Hook), started: make(chan struct{}, 1)}
		s := mqtt.New(&mqtt.Options{
			Logger:                 slog.New(slog.NewTextHandler(io.Discard, nil)),
			SysTopicResendInterval: 1,
		})
		require.NoError(t, s.AddHook(h, &Options{Path: t.TempDir()}))
		require.NoError(t, s.Serve())

		<-h.started // Serve's own tick, over by now
		select {
		case <-h.started: // the event loop's tick has begun
		case <-time.After(10 * time.Second):
			t.Fatal("the event loop never ticked")
		}
		require.NoError(t, s.Close())
	}
}
