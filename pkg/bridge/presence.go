package bridge

import (
	"context"
	"sync"
	"time"

	"github.com/shareed2k/reolinkproxy/pkg/baichuan"
)

const (
	// a camera that still sends video is never shown offline, whatever the recorder says
	channelSilence        = 30 * time.Second
	presenceCheckInterval = 5 * time.Second
)

type channelPresence struct {
	mu      sync.Mutex
	linkUp  bool
	gone    bool
	offline bool
}

func (c *Camera) handleLink(connected bool) {
	c.presence.mu.Lock()
	defer c.presence.mu.Unlock()
	c.presence.linkUp = connected
	// the connection to the recorder says nothing about a camera the recorder lost
	if connected && c.presence.offline {
		return
	}
	c.handleConnection(connected)
}

func (c *Camera) handleChannelInfo(infos []baichuan.ChannelInfo) {
	for _, info := range infos {
		if info.Channel != c.cfg.Channel {
			continue
		}
		switch info.State {
		case "connect":
			c.setChannelGone(false)
		case "disconnect", "none":
			c.setChannelGone(true)
		}
	}

	c.events.mu.Lock()
	c.events.lastChannels = infos
	onChannels := c.events.onChannels
	c.events.mu.Unlock()
	if onChannels != nil {
		onChannels(infos)
	}
}

func (c *Camera) setChannelGone(gone bool) {
	c.presence.mu.Lock()
	defer c.presence.mu.Unlock()
	c.presence.gone = gone
	if !gone {
		c.setOfflineLocked(false)
	}
}

func (c *Camera) watchPresence(ctx context.Context) {
	ticker := time.NewTicker(presenceCheckInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			c.checkPresence(now)
		}
	}
}

func (c *Camera) checkPresence(now time.Time) {
	silent := now.Sub(time.Unix(0, c.device.lastPacket.Load())) >= channelSilence
	c.presence.mu.Lock()
	defer c.presence.mu.Unlock()
	c.setOfflineLocked(c.presence.gone && silent)
}

func (c *Camera) setOfflineLocked(offline bool) {
	if c.presence.offline == offline {
		return
	}
	c.presence.offline = offline
	if offline {
		c.device.log.Infof("camera %s: the recorder reports the camera gone and no video came, showing it offline", c.cfg.Name)
	} else {
		c.device.log.Infof("camera %s: the camera is back on the recorder", c.cfg.Name)
	}
	if c.presence.linkUp {
		c.handleConnection(!offline)
	}
}
