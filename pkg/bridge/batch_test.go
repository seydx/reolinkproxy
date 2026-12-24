package bridge

import (
	"bytes"
	"net"
	"testing"
)

type recordConn struct {
	net.Conn
	writes [][]byte
}

func (c *recordConn) Write(p []byte) (int, error) {
	c.writes = append(c.writes, bytes.Clone(p))
	return len(p), nil
}

func interleavedPacket(channel uint8, payloadType uint8, marker bool, size int) []byte {
	p := make([]byte, 4+12+size)
	p[0], p[1] = '$', channel
	p[5] = payloadType
	if marker {
		p[5] |= 0x80
	}
	return p
}

func TestBatchConnSendsAFrameAtOnce(t *testing.T) {
	t.Parallel()

	first := interleavedPacket(0, videoPayloadType, false, 1400)
	last := interleavedPacket(0, videoPayloadType, true, 300)
	audio := interleavedPacket(2, 8, false, 200)
	rtcp := interleavedPacket(1, 200&0x7F, false, 20)
	response := []byte("RTSP/1.0 200 OK\r\n\r\n")

	tests := map[string]struct {
		in   [][]byte
		want [][]byte
	}{
		"frame":               {[][]byte{first, first, last}, [][]byte{bytes.Join([][]byte{first, first, last}, nil)}},
		"single packet":       {[][]byte{last, last}, [][]byte{last, last}},
		"audio never waits":   {[][]byte{audio, first, audio}, [][]byte{audio, append(bytes.Clone(first), audio...)}},
		"rtcp never waits":    {[][]byte{first, rtcp}, [][]byte{append(bytes.Clone(first), rtcp...)}},
		"response stays last": {[][]byte{first, response, last}, [][]byte{append(bytes.Clone(first), response...), last}},
		"response alone":      {[][]byte{response}, [][]byte{response}},
		"two frames":          {[][]byte{first, last, first, last}, [][]byte{append(bytes.Clone(first), last...), append(bytes.Clone(first), last...)}},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			record := &recordConn{}
			conn := &batchConn{Conn: record}
			for _, p := range tt.in {
				if n, err := conn.Write(p); err != nil || n != len(p) {
					t.Fatalf("Write = %d, %v", n, err)
				}
			}
			if len(record.writes) != len(tt.want) {
				t.Fatalf("%d writes, want %d", len(record.writes), len(tt.want))
			}
			for i := range tt.want {
				if !bytes.Equal(record.writes[i], tt.want[i]) {
					t.Fatalf("write %d differs", i)
				}
			}
		})
	}
}

func TestBatchConnLimitsWhatItHolds(t *testing.T) {
	t.Parallel()

	record := &recordConn{}
	conn := &batchConn{Conn: record}
	packet := interleavedPacket(0, videoPayloadType, false, 1400)
	for range 2 * maxBatchBytes / len(packet) {
		_, _ = conn.Write(packet)
	}
	if len(record.writes) == 0 || len(conn.pending) >= maxBatchBytes {
		t.Fatalf("%d writes, %d bytes held", len(record.writes), len(conn.pending))
	}
}
