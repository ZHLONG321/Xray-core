package mux

import (
	"encoding/binary"
	"io"

	"github.com/xtls/xray-core/common/buf"
	"github.com/xtls/xray-core/common/serial"
)

// An authenticated, end-to-end probe carried inside an existing Mux keepalive.
// Legacy peers discard this payload; they cannot confirm a warm connection.
const warmHeartbeatMagic = "XMUXPING"

func writeWarmHeartbeat(writer buf.Writer, sequence uint64) error {
	b := buf.New()
	meta := FrameMetadata{SessionStatus: SessionStatusKeepAlive}
	meta.Option.Set(OptionData)
	if err := meta.WriteTo(b); err != nil {
		b.Release()
		return err
	}
	_, _ = serial.WriteUint16(b, 16)
	_, _ = b.WriteString(warmHeartbeatMagic)
	binary.BigEndian.PutUint64(b.Extend(8), sequence)
	return writer.WriteMultiBuffer(buf.MultiBuffer{b})
}
func readWarmHeartbeat(reader io.Reader) (uint64, bool, error) {
	size, err := serial.ReadUint16(reader)
	if err != nil {
		return 0, false, err
	}
	if size != 16 {
		_, err = io.CopyN(io.Discard, reader, int64(size))
		return 0, false, err
	}
	var payload [16]byte
	if _, err = io.ReadFull(reader, payload[:]); err != nil {
		return 0, false, err
	}
	if string(payload[:8]) != warmHeartbeatMagic {
		return 0, false, nil
	}
	return binary.BigEndian.Uint64(payload[8:]), true, nil
}
