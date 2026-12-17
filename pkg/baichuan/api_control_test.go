package baichuan

import (
	"strings"
	"testing"
)

func TestParsePrivacyStates(t *testing.T) {
	t.Parallel()

	single := "<?xml version=\"1.0\" encoding=\"UTF-8\" ?>\n<body>\n<sleepStatus version=\"1.1\">\n<sleep>1</sleep>\n</sleepStatus>\n</body>"
	if got := parsePrivacyStates(single); len(got) != 1 || !got[0] {
		t.Fatalf("single camera: got %v, want map[0:true]", got)
	}

	recorder := `<body><sleepStatus version="1.1"><status><channelId>0</channelId><sleep>0</sleep></status><status><channelId>2</channelId><sleep>1</sleep></status></sleepStatus></body>`
	got := parsePrivacyStates(recorder)
	if len(got) != 2 || got[0] || !got[2] {
		t.Fatalf("recorder: got %v, want map[0:false 2:true]", got)
	}
}

func TestLensExtensionNamesTheSubChannel(t *testing.T) {
	t.Parallel()

	if got, want := string(lensExtension(3, 0)), string(channelExtension(3)); got != want {
		t.Fatalf("lens 0 extension = %s, want the plain channel extension %s", got, want)
	}
	if got := string(lensExtension(3, 1)); !strings.Contains(got, "<channelId>3</channelId><subChannel>1</subChannel>") {
		t.Fatalf("lens 1 extension = %s, want channel 3 and sub channel 1", got)
	}
}

func TestSecondLensAsksForTheChannelsExternStream(t *testing.T) {
	t.Parallel()

	streamType, handle, wire := streamParams(3, StreamSecondLens)
	if streamType != 4 || handle != 1027 || wire != StreamExtern {
		t.Fatalf("second lens on channel 3 = %d, %d, %s, want 4, 1027, externStream", streamType, handle, wire)
	}
	streamType, handle, wire = streamParams(3, StreamSecondLensFluent)
	if streamType != 2 || handle != 515 || wire != "mobileStream" {
		t.Fatalf("second lens Fluent on channel 3 = %d, %d, %s, want 2, 515, mobileStream", streamType, handle, wire)
	}
	if _, handle, wire := streamParams(3, StreamExtern); handle != 1024 || wire != StreamExtern {
		t.Fatalf("extern stream on channel 3 = %d, %s, want the handle unchanged", handle, wire)
	}
	if _, handle, _ := streamParams(3, StreamSub); handle != 256 {
		t.Fatalf("sub stream on channel 3 handle = %d, want 256", handle)
	}
}
