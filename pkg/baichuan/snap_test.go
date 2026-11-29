package baichuan

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"
)

type readTransport struct {
	*bytes.Reader
}

func (readTransport) Write(p []byte) (int, error) { return len(p), nil }

func (readTransport) Close() error { return nil }

func TestReadMessageAcceptsReversedMagic(t *testing.T) {
	t.Parallel()

	c := testDispatchClient()
	c.binaryMsgNums = make(map[uint16]time.Time)
	chunk := []byte{0xff, 0xd8, 0xff, 0xe0, 0x01, 0x02}
	packet := c.encodeRequest(request{
		MsgID:        msgIDSnap,
		Class:        classModernAlt,
		ResponseCode: 200,
		Extension:    []byte(`<?xml version="1.0" encoding="UTF-8" ?><Extension version="1.1"><binaryData>1</binaryData></Extension>`),
		Body:         chunk,
		Binary:       true,
	})
	binary.LittleEndian.PutUint32(packet[0:4], magicHeaderRev)
	c.transport = readTransport{bytes.NewReader(packet)}

	msg, err := c.readMessage()
	if err != nil {
		t.Fatalf("readMessage: %v", err)
	}
	if msg.Header.MsgID != msgIDSnap || msg.Header.ResponseCode != 200 {
		t.Fatalf("header = %+v", msg.Header)
	}
	if !msg.Binary || !bytes.Equal(msg.Payload, chunk) {
		t.Fatalf("binary = %t, payload = %x, want %x", msg.Binary, msg.Payload, chunk)
	}
}

func TestSnapComplete(t *testing.T) {
	t.Parallel()

	whole := []byte{0xff, 0xd8, 0x01, 0x02, 0xff, 0xd9}
	cut := []byte{0xff, 0xd8, 0x01, 0x02}
	for _, tc := range []struct {
		name     string
		data     []byte
		expected int
		final    bool
		want     []byte
	}{
		{"announced size reached", append(whole, 0x00), len(whole), false, whole},
		{"short of the size, more to come", whole, 10, false, nil},
		{"short of the size at the end, whole jpeg", whole, 10, true, whole},
		{"short of the size at the end, cut jpeg", cut, 10, true, nil},
		{"no size, end of image", whole, 0, false, whole},
		{"no size, final chunk", cut, 0, true, cut},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			img, done := snapComplete(bytes.NewBuffer(append([]byte(nil), tc.data...)), tc.expected, tc.final)
			if done != (tc.want != nil) || !bytes.Equal(img, tc.want) {
				t.Fatalf("snapComplete = %x, %t, want %x", img, done, tc.want)
			}
		})
	}
}
