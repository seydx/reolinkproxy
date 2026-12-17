package bridge

import (
	"context"
	"errors"
	"fmt"

	"github.com/shareed2k/reolinkproxy/pkg/baichuan"
)

var errNoLensSnapshot = errors.New("the recorder has no snapshot of the second lens")

// Battery queries the current battery state. Mains-powered cameras return an
// error.
func (c *Camera) Battery(ctx context.Context) (BatteryState, error) {
	var state BatteryState
	err := c.device.WithClient(ctx, func(client *baichuan.Client) error {
		info, err := client.GetBattery(ctx, c.channel())
		if err != nil {
			return err
		}
		state = batteryStateFromInfo(*info)
		return nil
	})
	return state, err
}

// Snapshot requests an on-demand JPEG directly from the camera (no stream
// start required). Bound the wait with a context deadline — a sleeping
// battery camera first has to wake up.
func (c *Camera) Snapshot(ctx context.Context) ([]byte, error) {
	if c.cfg.Lens > 0 {
		// a snapshot request names the channel only, the recorder would answer with the other lens
		return nil, errNoLensSnapshot
	}
	var img []byte
	err := c.device.WithClient(ctx, func(client *baichuan.Client) error {
		var err error
		img, err = client.Snap(ctx, c.channel())
		return err
	})
	return img, err
}

// SetSiren switches the camera siren on or off.
func (c *Camera) SetSiren(ctx context.Context, on bool) error {
	return c.device.WithClient(ctx, func(client *baichuan.Client) error {
		err := client.Siren(ctx, c.channel(), boolToInt(on))
		var statusErr *baichuan.StatusError
		if on && errors.As(err, &statusErr) {
			// some firmwares refuse the continuous siren and only sound it a number of times
			return client.SirenTimes(ctx, c.channel(), 2)
		}
		return err
	})
}

// SetWhiteLed switches the white spotlight LED on or off.
func (c *Camera) SetWhiteLed(ctx context.Context, on bool) error {
	return c.device.WithClient(ctx, func(client *baichuan.Client) error {
		return client.SetWhiteLed(ctx, c.channel(), boolToInt(on))
	})
}

// PTZ sends a pan/tilt/zoom command ("left", "right", "up", "down",
// "leftUp", …, "zoomInc", "zoomDec", "stop") at the given speed.
func (c *Camera) PTZ(ctx context.Context, command string, speed int) error {
	return c.device.WithClient(ctx, func(client *baichuan.Client) error {
		return client.PTZControl(ctx, c.channel(), c.lens(), command, speed)
	})
}

// PTZPreset moves the camera to a stored PTZ preset.
func (c *Camera) PTZPreset(ctx context.Context, presetID int) error {
	return c.device.WithClient(ctx, func(client *baichuan.Client) error {
		return client.PTZPreset(ctx, c.channel(), c.lens(), presetID)
	})
}

// PTZPresets lists the PTZ positions stored on the camera.
func (c *Camera) PTZPresets(ctx context.Context) ([]baichuan.PTZPreset, error) {
	var presets []baichuan.PTZPreset
	err := c.device.WithClient(ctx, func(client *baichuan.Client) error {
		var err error
		presets, err = client.GetPTZPresets(ctx, c.channel(), c.lens())
		return err
	})
	return presets, err
}

// PlayQuickReply plays a stored quick-reply audio file (doorbells).
func (c *Camera) PlayQuickReply(ctx context.Context, fileID int) error {
	return c.device.WithClient(ctx, func(client *baichuan.Client) error {
		return client.PlayQuickReply(ctx, c.channel(), fileID)
	})
}

// Reboot restarts the camera.
func (c *Camera) Reboot(ctx context.Context) error {
	return c.device.WithClient(ctx, func(client *baichuan.Client) error {
		return client.Reboot(ctx, c.channel())
	})
}

// Capabilities reads the channel's hardware capabilities from the camera's
// Support report.
func (c *Camera) Capabilities(ctx context.Context) (baichuan.ChannelCapabilities, error) {
	var caps baichuan.ChannelCapabilities
	err := c.device.WithClient(ctx, func(client *baichuan.Client) error {
		support, err := client.GetSupport(ctx)
		if err != nil {
			return err
		}
		var ok bool
		if caps, ok = support.CapabilitiesFor(c.channel()); !ok {
			return fmt.Errorf("support report has no channel %d", c.channel())
		}
		if c.cfg.Lens > 0 {
			if caps, ok = caps.SubChannel(c.cfg.Lens); !ok {
				return fmt.Errorf("support report has no lens %d on channel %d", c.cfg.Lens, c.channel())
			}
		}
		return nil
	})
	return caps, err
}

// Chimes lists the chimes paired with this doorbell.
func (c *Camera) Chimes(ctx context.Context) ([]baichuan.Chime, error) {
	var chimes []baichuan.Chime
	err := c.device.WithClient(ctx, func(client *baichuan.Client) error {
		var err error
		chimes, err = client.Chimes(ctx, c.channel())
		return err
	})
	return chimes, err
}

// ChimeVisitorTones returns the tone each chime plays for a doorbell press,
// -1 for a chime that stays silent on it.
func (c *Camera) ChimeVisitorTones(ctx context.Context) (map[int]int, error) {
	var tones map[int]int
	err := c.device.WithClient(ctx, func(client *baichuan.Client) error {
		var err error
		tones, err = client.ChimeTones(ctx, c.channel(), "visitor")
		return err
	})
	return tones, err
}

// ChimeParams reads a chime's name, volume (0-4) and LED state.
func (c *Camera) ChimeParams(ctx context.Context, chimeID int) (baichuan.ChimeParams, error) {
	var params baichuan.ChimeParams
	err := c.device.WithClient(ctx, func(client *baichuan.Client) error {
		var err error
		params, err = client.ChimeParams(ctx, c.channel(), chimeID)
		return err
	})
	return params, err
}

// SetChimeVolume sets a chime's volume (0-4) and keeps its name and LED state.
func (c *Camera) SetChimeVolume(ctx context.Context, chimeID int, volume int) error {
	return c.device.WithClient(ctx, func(client *baichuan.Client) error {
		// the camera only takes the name, volume and LED state together
		params, err := client.ChimeParams(ctx, c.channel(), chimeID)
		if err != nil {
			return err
		}
		params.Volume = volume
		return client.SetChimeParams(ctx, c.channel(), chimeID, params)
	})
}

// RingChime plays one of the chime's tones (0-9) once.
func (c *Camera) RingChime(ctx context.Context, chimeID int, tone int) error {
	return c.device.WithClient(ctx, func(client *baichuan.Client) error {
		return client.RingChime(ctx, c.channel(), chimeID, tone)
	})
}

func (c *Camera) channel() uint8 {
	return uint8(c.cfg.Channel) //#nosec G115
}

func (c *Camera) lens() uint8 {
	return uint8(c.cfg.Lens) //#nosec G115
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
