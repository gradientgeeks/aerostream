package connect

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"time"
)

// Record represents a single message consumed from an AeroStream topic partition.
type Record struct {
	Topic     string            `json:"topic"`
	Partition uint32            `json:"partition"`
	Offset    uint64            `json:"offset"`
	Key       string            `json:"key,omitempty"`
	Payload   []byte            `json:"payload"`
	Timestamp time.Time         `json:"timestamp"`
	Headers   map[string]string `json:"headers,omitempty"`
}

// RecordSource abstracts reading records from topic partitions so connector
// workers can consume from live AeroStream brokers or in-memory test doubles.
type RecordSource interface {
	Fetch(ctx context.Context, topic string, partition uint32, offset uint64, maxRecords int) ([]Record, uint64, error)
	Partitions(ctx context.Context, topic string) ([]uint32, error)
}

// BrokerEndpoint identifies a broker's native TCP data-plane address.
type BrokerEndpoint struct {
	Host string
	Port int32
}

// BrokerLookup resolves topic partitions and partition leader endpoints.
type BrokerLookup interface {
	TopicPartitions(topic string) ([]uint32, error)
	PartitionLeader(topic string, partition uint32) (BrokerEndpoint, error)
}

// AeroStreamRecordSource fetches records directly from AeroStream Rust brokers
// using the native binary TCP protocol (magic 0xAE 0x01, cmd 2 = Fetch).
type AeroStreamRecordSource struct {
	Lookup      BrokerLookup
	AuthToken   string
	DialTimeout time.Duration
	MaxBytes    uint32
}

// NewAeroStreamRecordSource constructs a default native TCP RecordSource.
func NewAeroStreamRecordSource(lookup BrokerLookup, authToken string) *AeroStreamRecordSource {
	return &AeroStreamRecordSource{
		Lookup:      lookup,
		AuthToken:   authToken,
		DialTimeout: 3 * time.Second,
		MaxBytes:    4 * 1024 * 1024,
	}
}

func (s *AeroStreamRecordSource) Partitions(_ context.Context, topic string) ([]uint32, error) {
	if s.Lookup == nil {
		return nil, errors.New("broker lookup is not configured")
	}
	return s.Lookup.TopicPartitions(topic)
}

func (s *AeroStreamRecordSource) Fetch(ctx context.Context, topic string, partition uint32, offset uint64, maxRecords int) ([]Record, uint64, error) {
	if s.Lookup == nil {
		return nil, offset, errors.New("broker lookup is not configured")
	}
	if maxRecords <= 0 {
		maxRecords = 100
	}
	ep, err := s.Lookup.PartitionLeader(topic, partition)
	if err != nil {
		return nil, offset, err
	}
	addr := net.JoinHostPort(ep.Host, strconv.Itoa(int(ep.Port)))

	dialTimeout := s.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = 3 * time.Second
	}
	dialer := net.Dialer{Timeout: dialTimeout}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, offset, fmt.Errorf("dial broker %s: %w", addr, err)
	}
	defer conn.Close()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	} else {
		_ = conn.SetDeadline(time.Now().Add(dialTimeout))
	}

	if s.AuthToken != "" {
		if err := sendBrokerAuth(conn, s.AuthToken); err != nil {
			return nil, offset, err
		}
	}

	maxBytes := s.MaxBytes
	if maxBytes == 0 {
		maxBytes = 4 * 1024 * 1024
	}

	records := make([]Record, 0, maxRecords)
	currentOffset := offset
	topicBytes := []byte(topic)

	for i := 0; i < maxRecords; i++ {
		if err := ctx.Err(); err != nil {
			return records, currentOffset, err
		}

		bodyLen := 2 + len(topicBytes) + 4 + 8 + 4
		header := make([]byte, 7)
		header[0] = 0xAE
		header[1] = 0x01
		header[2] = 2 // Cmd: Fetch
		binary.BigEndian.PutUint32(header[3:7], uint32(bodyLen))

		body := make([]byte, bodyLen)
		binary.BigEndian.PutUint16(body[0:2], uint16(len(topicBytes)))
		copy(body[2:2+len(topicBytes)], topicBytes)
		off := 2 + len(topicBytes)
		binary.BigEndian.PutUint32(body[off:off+4], partition)
		binary.BigEndian.PutUint64(body[off+4:off+12], currentOffset)
		binary.BigEndian.PutUint32(body[off+12:off+16], maxBytes)

		if _, err := conn.Write(header); err != nil {
			break
		}
		if _, err := conn.Write(body); err != nil {
			break
		}

		respHeader := make([]byte, 3)
		if _, err := io.ReadFull(conn, respHeader); err != nil {
			break
		}
		if respHeader[0] != 0xAE || respHeader[1] != 0x01 || respHeader[2] != 2 {
			break
		}

		var lenBuf [4]byte
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			break
		}
		dataLen := binary.BigEndian.Uint32(lenBuf[:])
		if dataLen == 0 {
			break
		}
		payload := make([]byte, dataLen)
		if _, err := io.ReadFull(conn, payload); err != nil {
			break
		}

		records = append(records, Record{
			Topic:     topic,
			Partition: partition,
			Offset:    currentOffset,
			Payload:   payload,
			Timestamp: time.Now().UTC(),
		})
		currentOffset++
	}

	return records, currentOffset, nil
}

func sendBrokerAuth(conn net.Conn, token string) error {
	tokBytes := []byte(token)
	frame := make([]byte, 7+len(tokBytes))
	frame[0] = 0xAE
	frame[1] = 0x01
	frame[2] = 0 // Cmd: AUTH
	binary.BigEndian.PutUint32(frame[3:7], uint32(len(tokBytes)))
	copy(frame[7:], tokBytes)
	if _, err := conn.Write(frame); err != nil {
		return fmt.Errorf("write auth frame: %w", err)
	}
	var resp [3]byte
	if _, err := io.ReadFull(conn, resp[:]); err != nil {
		return fmt.Errorf("read auth response: %w", err)
	}
	if resp[0] != 0xAE || resp[1] != 0x01 || resp[2] != 0 {
		return errors.New("broker data-plane authentication rejected")
	}
	return nil
}
