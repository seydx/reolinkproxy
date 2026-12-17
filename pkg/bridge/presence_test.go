package bridge

import (
	"slices"
	"testing"
	"time"

	"github.com/shareed2k/reolinkproxy/pkg/baichuan"
)

func newPresenceCamera(t *testing.T) (*Camera, *[]bool) {
	t.Helper()
	cam := &Camera{
		cfg:    CameraConfig{Name: "cam", Channel: 2},
		device: &cameraDevice{log: NopLogger{}},
	}
	reports := &[]bool{}
	cam.OnConnection(func(connected bool) { *reports = append(*reports, connected) })
	return cam, reports
}

func channelState(channel int, state string) []baichuan.ChannelInfo {
	return []baichuan.ChannelInfo{{Channel: 0, State: "connect"}, {Channel: channel, State: state}}
}

func TestRecorderChannelGoesOfflineOnlyWhenVideoStops(t *testing.T) {
	t.Parallel()

	cam, reports := newPresenceCamera(t)
	now := time.Now()
	cam.handleLink(true)

	cam.device.lastPacket.Store(now.UnixNano())
	cam.handleChannelInfo(channelState(2, "disconnect"))
	cam.checkPresence(now.Add(channelSilence / 2))
	if want := []bool{true}; !slices.Equal(*reports, want) {
		t.Fatalf("reports = %v, want %v while video still arrives", *reports, want)
	}

	cam.checkPresence(now.Add(channelSilence))
	if want := []bool{true, false}; !slices.Equal(*reports, want) {
		t.Fatalf("reports = %v, want %v once video stopped", *reports, want)
	}

	// a reconnect to the recorder brings back the connection, not the camera
	cam.handleLink(false)
	cam.handleLink(true)
	if want := []bool{true, false, false}; !slices.Equal(*reports, want) {
		t.Fatalf("reports = %v, want %v after a reconnect", *reports, want)
	}

	cam.handleChannelInfo(channelState(2, "connect"))
	if want := []bool{true, false, false, true}; !slices.Equal(*reports, want) {
		t.Fatalf("reports = %v, want %v once the recorder has the camera again", *reports, want)
	}
}

func TestRecorderChannelComesBackWithVideo(t *testing.T) {
	t.Parallel()

	cam, reports := newPresenceCamera(t)
	now := time.Now()
	cam.handleLink(true)
	cam.handleChannelInfo(channelState(2, "none"))
	cam.checkPresence(now)

	cam.device.lastPacket.Store(now.Add(time.Minute).UnixNano())
	cam.checkPresence(now.Add(time.Minute))
	if want := []bool{true, false, true}; !slices.Equal(*reports, want) {
		t.Fatalf("reports = %v, want %v", *reports, want)
	}
}

func TestRecorderChannelIgnoresStatesItDoesNotKnow(t *testing.T) {
	t.Parallel()

	cam, reports := newPresenceCamera(t)
	now := time.Now()
	cam.handleLink(true)
	cam.handleChannelInfo(channelState(2, "standby"))
	cam.handleChannelInfo(channelState(5, "disconnect"))
	cam.checkPresence(now)
	if want := []bool{true}; !slices.Equal(*reports, want) {
		t.Fatalf("reports = %v, want %v", *reports, want)
	}
}

func TestRecorderChannelListReachesALateHandler(t *testing.T) {
	t.Parallel()

	cam, _ := newPresenceCamera(t)
	cam.handleChannelInfo(channelState(2, "connect"))

	var got [][]baichuan.ChannelInfo
	cam.OnRecorderChannels(func(infos []baichuan.ChannelInfo) { got = append(got, infos) })
	if len(got) != 1 || len(got[0]) != 2 {
		t.Fatalf("handler got %+v, want the list that came before it", got)
	}

	cam.handleChannelInfo(channelState(2, "disconnect"))
	if len(got) != 2 || got[1][1].State != "disconnect" {
		t.Fatalf("handler got %+v, want the new list too", got)
	}
}
