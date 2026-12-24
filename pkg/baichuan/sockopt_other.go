//go:build !linux

package baichuan

const (
	minReceiveWait = 4 << 10
	maxReceiveWait = 64 << 10
)

func setReceiveWait(_ any, _ int) bool {
	return false
}
