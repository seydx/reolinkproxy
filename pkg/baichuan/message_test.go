package baichuan

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"math/rand"
	"net"
	"testing"
	"time"
)

func tcpPair(t *testing.T) (net.Conn, net.Conn) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()

	camera, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	proxy, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = camera.Close()
		_ = proxy.Close()
	})
	return camera, proxy
}

func binaryMessage(key [16]byte, payload []byte, encryptLen int) []byte {
	xmlText := `<?xml version="1.0" encoding="UTF-8" ?><Extension version="1.1"><binaryData>1</binaryData></Extension>`
	if encryptLen > 0 {
		xmlText = `<?xml version="1.0" encoding="UTF-8" ?><Extension version="1.1"><encryptLen>1024</encryptLen><binaryData>1</binaryData></Extension>`
		payload = append(aesCFB(payload[:encryptLen], key, true), payload[encryptLen:]...)
	}
	extension := aesCFB([]byte(xmlText), key, true)

	packet := make([]byte, 24, 24+len(extension)+len(payload))
	binary.LittleEndian.PutUint32(packet[0:4], magicHeader)
	binary.LittleEndian.PutUint32(packet[4:8], msgIDVideo)
	binary.LittleEndian.PutUint32(packet[8:12], uint32(len(extension)+len(payload)))
	binary.LittleEndian.PutUint16(packet[16:18], 200)
	binary.LittleEndian.PutUint32(packet[20:24], uint32(len(extension)))
	return append(append(packet, extension...), payload...)
}

func TestReadMessageInPieces(t *testing.T) {
	t.Parallel()

	camera, proxy := tcpPair(t)
	key := DeriveAESKey("nonce", "secret")
	c := &Client{transport: proxy, mode: EncryptionAES, aesKey: key, hasAESKey: true, binaryMsgNums: make(map[uint16]time.Time)}

	rng := rand.New(rand.NewSource(1))
	payloads := make([][]byte, 0, 60)
	var wire []byte
	for i := range 60 {
		payload := make([]byte, []int{1, 700, 4096, 5000, 40_000, 200_000}[i%6])
		_, _ = rng.Read(payload)
		payloads = append(payloads, payload)

		encryptLen := 0
		if len(payload) >= 1024 && i%2 == 0 {
			encryptLen = 1024
		}
		wire = append(wire, binaryMessage(key, payload, encryptLen)...)
	}

	go func() {
		for len(wire) > 0 {
			n := min(len(wire), 1+rng.Intn(3000))
			if _, err := camera.Write(wire[:n]); err != nil {
				return
			}
			wire = wire[n:]
			if rng.Intn(4) == 0 {
				time.Sleep(200 * time.Microsecond)
			}
		}
	}()

	_ = proxy.SetReadDeadline(time.Now().Add(20 * time.Second))
	for i, want := range payloads {
		msg, err := c.readMessage()
		if err != nil {
			t.Fatalf("message %d: %v", i, err)
		}
		if !msg.Binary || !bytes.Equal(msg.Payload, want) {
			t.Fatalf("message %d (%d bytes) arrived changed", i, len(want))
		}
	}
}

func TestReadMessageCutOff(t *testing.T) {
	t.Parallel()

	camera, proxy := tcpPair(t)
	c := &Client{transport: proxy, mode: EncryptionAES, hasAESKey: true, binaryMsgNums: make(map[uint16]time.Time)}

	packet := binaryMessage([16]byte{}, make([]byte, 100_000), 0)
	if _, err := camera.Write(packet[:50_000]); err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(100*time.Millisecond, func() { _ = camera.Close() })

	_ = proxy.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := c.readMessage(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("err = %v, want unexpected EOF", err)
	}
}
