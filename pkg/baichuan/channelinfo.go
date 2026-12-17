package baichuan

import (
	"context"
	"encoding/xml"
	"strings"
)

// ChannelInfo is one channel of a recorder's channel list (msg 145).
type ChannelInfo struct {
	Channel int
	// "connect", "disconnect", or "none" for an empty slot
	State      string
	LoginState string
	UID        string
	Name       string
}

type xmlChannelInfoListBody struct {
	ChannelInfos []struct {
		ChannelID  int    `xml:"channelId"`
		State      string `xml:"state"`
		LoginState string `xml:"loginState"`
		UID        string `xml:"uid"`
		DevName    string `xml:"devName"`
	} `xml:"ChannelInfoList>ChannelInfo"`
}

// ChannelInfos returns the channel list the recorder pushed last on this connection, nil before the first push.
func (c *Client) ChannelInfos() []ChannelInfo {
	if xmlText := c.channelInfoXML.Load(); xmlText != nil {
		return ParseChannelInfos(*xmlText)
	}
	return nil
}

// ListenForChannelInfo reports the recorder's channel list, first the one it pushed after the login, then every change.
func (c *Client) ListenForChannelInfo(ctx context.Context, callback func([]ChannelInfo)) func() {
	// the recorder pushes the list once after the login and cannot be asked for it, so the one kept by dispatch goes first
	return c.listen(ctx, msgIDChannelInfoList, c.channelInfoXML.Load, func(xmlText string) {
		if infos := ParseChannelInfos(xmlText); infos != nil {
			callback(infos)
		}
	})
}

// ParseChannelInfos decodes a recorder's channel list push (msg 145).
func ParseChannelInfos(xmlText string) []ChannelInfo {
	if xmlText == "" {
		return nil
	}
	var body xmlChannelInfoListBody
	if err := xml.Unmarshal([]byte(xmlText), &body); err != nil {
		return nil
	}

	infos := make([]ChannelInfo, 0, len(body.ChannelInfos))
	for _, info := range body.ChannelInfos {
		infos = append(infos, ChannelInfo{
			Channel:    info.ChannelID,
			State:      info.State,
			LoginState: info.LoginState,
			UID:        info.UID,
			Name:       info.DevName,
		})
	}
	return infos
}

// ParseSleepStates decodes a channel-info push XML body (cmd 145) into the
// per-channel sleep state (loginState "standby" = sleeping).
func ParseSleepStates(xmlText string) map[int]bool {
	infos := ParseChannelInfos(xmlText)
	if infos == nil {
		return nil
	}

	states := make(map[int]bool, len(infos))
	for _, info := range infos {
		states[info.Channel] = info.LoginState == "standby"
	}
	return states
}

// ChannelOfUID returns the channel that holds the camera with the given UID, when exactly one channel does.
func ChannelOfUID(infos []ChannelInfo, uid string) (int, bool) {
	if uid == "" {
		return 0, false
	}
	channel, found := 0, false
	for _, info := range infos {
		if !strings.EqualFold(info.UID, uid) {
			continue
		}
		if found {
			return 0, false
		}
		channel, found = info.Channel, true
	}
	return channel, found
}
