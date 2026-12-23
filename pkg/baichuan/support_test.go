package baichuan

import (
	"encoding/xml"
	"slices"
	"testing"
)

func TestDecodeChannelCapabilitiesDoorbellByChannelType(t *testing.T) {
	t.Parallel()

	if !decodeChannelCapabilities(xmlSupportItem{ChannelType: "Doorbell"}, false).Doorbell {
		t.Fatal("a Doorbell channel type without doorbellVersion must count as doorbell")
	}
	if decodeChannelCapabilities(xmlSupportItem{ChannelType: "ipc"}, false).Doorbell {
		t.Fatal("an ipc channel must not count as doorbell")
	}
}

func TestDecodeChannelCapabilitiesYoloWorld(t *testing.T) {
	t.Parallel()

	caps := decodeChannelCapabilities(xmlSupportItem{AIType: 1<<1 | 1<<17 | 1<<23}, false)
	want := []string{"people", "package", "non-motor vehicle"}
	if !slices.Equal(caps.AITypes, want) {
		t.Fatalf("aiTypes = %v, want %v", caps.AITypes, want)
	}
}

func TestDecodeChannelCapabilitiesChimeAndTamper(t *testing.T) {
	t.Parallel()

	caps := decodeChannelCapabilities(xmlSupportItem{DoorbellVersion: 1, AIType: 1 << 25}, false)
	if !caps.Chime || !caps.Tamper {
		t.Fatalf("chime = %t, tamper = %t, want both", caps.Chime, caps.Tamper)
	}
	caps = decodeChannelCapabilities(xmlSupportItem{DoorbellVersion: 2, AIType: 1 << 24}, false)
	if caps.Chime || caps.Tamper {
		t.Fatalf("chime = %t, tamper = %t, want neither", caps.Chime, caps.Tamper)
	}
	if !decodeChannelCapabilities(xmlSupportItem{DoorbellVersion: 1 << 5}, false).Chime {
		t.Fatal("a chime that only listens must count")
	}
	if !decodeChannelCapabilities(xmlSupportItem{ChannelType: "Doorbell"}, false).Chime {
		t.Fatal("a doorbell behind an NVR without doorbellVersion must look for chimes")
	}
}

func TestDecodeChannelCapabilitiesDiagonal(t *testing.T) {
	t.Parallel()

	// 47 is what an E1 Outdoor PoE reports
	if decodeChannelCapabilities(xmlSupportItem{PTZType: 5, PTZControl: 47}, false).Diagonal {
		t.Fatal("ptzControl bit 1 must rule out diagonal moves")
	}
	if !decodeChannelCapabilities(xmlSupportItem{PTZType: 5}, false).Diagonal {
		t.Fatal("a camera without the bit must keep its diagonal moves")
	}
}

func TestSupportReadsTheLensesOfARecorderChannel(t *testing.T) {
	t.Parallel()

	report := `<body><Support version="1.1"><channelNum>8</channelNum>
<item><chnID>2</chnID><ptzType>0</ptzType><battery>0</battery>
<subItem><chnID>0</chnID><ptzType>0</ptzType></subItem>
<subItem><chnID>1</chnID><ptzType>2</ptzType></subItem>
</item>
<item><chnID>3</chnID><ptzType>2</ptzType></item>
</Support></body>`

	var body xmlSupportBody
	if err := xml.Unmarshal([]byte(report), &body); err != nil {
		t.Fatal(err)
	}
	dual := decodeChannelCapabilities(body.Support.Items[0], false)
	if dual.PTZ {
		t.Fatal("the channel took over the PTZ of its second lens")
	}
	lens, ok := dual.SubChannel(1)
	if !ok || !lens.PTZ || !lens.Pan || !lens.Tilt || !lens.Zoom {
		t.Fatalf("second lens = %+v, %t, want pan, tilt and zoom", lens, ok)
	}
	if fixed, ok := dual.SubChannel(0); !ok || fixed.PTZ {
		t.Fatalf("fixed lens = %+v, %t, want no PTZ", fixed, ok)
	}

	single := decodeChannelCapabilities(body.Support.Items[1], false)
	if _, ok := single.SubChannel(1); ok || !single.PTZ {
		t.Fatalf("single-lens channel = %+v, want its own PTZ and no lenses", single)
	}
}
