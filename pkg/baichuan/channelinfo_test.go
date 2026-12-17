package baichuan

import (
	"context"
	"testing"
	"time"
)

// shaped like a Home Hub's push in nodelink's recordings, UIDs made up
const hubChannelList = `<?xml version="1.0" encoding="UTF-8" ?>
<body>
<ChannelInfoList version="1.1">
<ChannelInfo>
<channelId>0</channelId>
<state>connect</state>
<index>1</index>
<devName>Garden</devName>
<loginState>standby</loginState>
<uid>95270000AAAA0000</uid>
<streamSupport>mainStream,subStream</streamSupport>
</ChannelInfo>
<ChannelInfo>
<channelId>1</channelId>
<state>disconnect</state>
<devName>Door</devName>
<loginState>offline</loginState>
<uid>95270000BBBB0000</uid>
</ChannelInfo>
<ChannelInfo>
<channelId>2</channelId>
<state>none</state>
</ChannelInfo>
</ChannelInfoList>
</body>`

func TestParseChannelInfosReadsARecorderList(t *testing.T) {
	t.Parallel()

	infos := ParseChannelInfos(hubChannelList)
	want := []ChannelInfo{
		{Channel: 0, State: "connect", LoginState: "standby", UID: "95270000AAAA0000", Name: "Garden"},
		{Channel: 1, State: "disconnect", LoginState: "offline", UID: "95270000BBBB0000", Name: "Door"},
		{Channel: 2, State: "none"},
	}
	if len(infos) != len(want) {
		t.Fatalf("got %d channels, want %d: %+v", len(infos), len(want), infos)
	}
	for i := range want {
		if infos[i] != want[i] {
			t.Fatalf("channel %d = %+v, want %+v", i, infos[i], want[i])
		}
	}

	sleeping := ParseSleepStates(hubChannelList)
	if !sleeping[0] || sleeping[1] {
		t.Fatalf("sleep states = %v, want channel 0 asleep and channel 1 awake", sleeping)
	}
}

func TestChannelOfUIDNeedsExactlyOneMatch(t *testing.T) {
	t.Parallel()

	infos := ParseChannelInfos(hubChannelList)
	if channel, ok := ChannelOfUID(infos, "95270000bbbb0000"); !ok || channel != 1 {
		t.Fatalf("ChannelOfUID = %d, %t, want 1, true", channel, ok)
	}
	if _, ok := ChannelOfUID(infos, "95270000CCCC0000"); ok {
		t.Fatal("found a channel for a UID the recorder does not list")
	}
	if _, ok := ChannelOfUID(infos, ""); ok {
		t.Fatal("an empty UID matched the empty slot")
	}

	infos = append(infos, ChannelInfo{Channel: 5, State: "connect", UID: "95270000AAAA0000"})
	if _, ok := ChannelOfUID(infos, "95270000AAAA0000"); ok {
		t.Fatal("followed a UID that two channels claim")
	}
}

func TestChannelListPushedBeforeListeningIsDelivered(t *testing.T) {
	t.Parallel()

	c := testDispatchClient()
	c.dispatch(&Message{Header: Header{MsgID: msgIDChannelInfoList}, XML: hubChannelList})
	if got := len(c.ChannelInfos()); got != 3 {
		t.Fatalf("kept %d channels, want 3", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	lists := make(chan []ChannelInfo, 4)
	stop := c.ListenForChannelInfo(ctx, func(infos []ChannelInfo) { lists <- infos })
	defer stop()

	if got := receiveChannelList(t, lists); got[0].State != "connect" {
		t.Fatalf("first list channel 0 = %+v, want the pushed one", got[0])
	}

	update := `<body><ChannelInfoList version="1.1"><ChannelInfo><channelId>0</channelId><state>disconnect</state></ChannelInfo></ChannelInfoList></body>`
	c.dispatch(&Message{Header: Header{MsgID: msgIDChannelInfoList}, XML: update})
	if got := receiveChannelList(t, lists); len(got) != 1 || got[0].State != "disconnect" {
		t.Fatalf("update = %+v, want channel 0 disconnected", got)
	}
}

func receiveChannelList(t *testing.T, lists <-chan []ChannelInfo) []ChannelInfo {
	t.Helper()
	select {
	case infos := <-lists:
		return infos
	case <-time.After(time.Second):
		t.Fatal("no channel list delivered")
		return nil
	}
}
