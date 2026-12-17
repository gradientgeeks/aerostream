package connect_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gradientgeeks/aerostream/go-controller/pkg/connect"
)

// mockRecordSource is an in-memory thread-safe RecordSource for runtime tests.
type mockRecordSource struct {
	mu      sync.Mutex
	records map[string]map[uint32][]connect.Record
}

func newMockRecordSource() *mockRecordSource {
	return &mockRecordSource{
		records: make(map[string]map[uint32][]connect.Record),
	}
}

func (m *mockRecordSource) Append(topic string, partition uint32, key string, payload []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.records[topic] == nil {
		m.records[topic] = make(map[uint32][]connect.Record)
	}
	slice := m.records[topic][partition]
	rec := connect.Record{
		Topic:     topic,
		Partition: partition,
		Offset:    uint64(len(slice)),
		Key:       key,
		Payload:   append([]byte(nil), payload...),
		Timestamp: time.Now().UTC(),
	}
	m.records[topic][partition] = append(slice, rec)
}

func (m *mockRecordSource) Partitions(_ context.Context, topic string) ([]uint32, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	parts := make([]uint32, 0, len(m.records[topic]))
	for p := range m.records[topic] {
		parts = append(parts, p)
	}
	return parts, nil
}

func (m *mockRecordSource) Fetch(_ context.Context, topic string, partition uint32, offset uint64, maxRecords int) ([]connect.Record, uint64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	slice := m.records[topic][partition]
	if offset >= uint64(len(slice)) {
		return nil, offset, nil
	}
	end := int(offset) + maxRecords
	if end > len(slice) {
		end = len(slice)
	}
	out := make([]connect.Record, end-int(offset))
	copy(out, slice[offset:end])
	return out, uint64(end), nil
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, desc)
}

func TestSeedDefaultConnectors_ZeroCountersAndConfigurableWorkerID(t *testing.T) {
	cm := connect.NewManager().SetWorkerID("controller-node-7").SeedDefaultConnectors()
	if cm.WorkerID() != "controller-node-7" {
		t.Fatalf("expected workerID controller-node-7, got %q", cm.WorkerID())
	}

	for _, c := range cm.ListConnectors() {
		if c.RecordsProcessed != 0 || c.BytesTransferred != 0 {
			t.Errorf("seeded connector %s should start at 0 counters, got records=%d bytes=%d", c.Name, c.RecordsProcessed, c.BytesTransferred)
		}
		if c.WorkerID != "controller-node-7" {
			t.Errorf("seeded connector %s workerID = %q, want controller-node-7", c.Name, c.WorkerID)
		}
		if len(c.Tasks) == 0 || c.Tasks[0].WorkerID != "controller-node-7" {
			t.Errorf("seeded connector %s task workerID = %+v, want controller-node-7", c.Name, c.Tasks)
		}
	}
}

func TestHttpWebhookSinkConnector_DeliveryPauseResumeStop(t *testing.T) {
	var mu sync.Mutex
	var received []map[string]any
	var receivedHeader string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		mu.Lock()
		receivedHeader = r.Header.Get("X-API-Key")
		received = append(received, body)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	src := newMockRecordSource()
	src.Append("payments", 0, "k1", []byte(`{"amount":100}`))
	src.Append("payments", 0, "k2", []byte(`{"amount":250}`))

	cm := connect.NewManager().
		SetWorkerID("worker-webhook-test").
		SetRecordSource(src).
		SetPollInterval(15 * time.Millisecond)
	defer cm.Close()

	err := cm.RegisterConnector(&connect.Connector{
		Name:   "payments-webhook",
		Class:  "HttpWebhookSinkConnector",
		Topics: []string{"payments"},
		Config: map[string]string{
			"webhook.url":             srv.URL,
			"webhook.headers.X-API-Key": "secret-key",
			"webhook.timeout.ms":      "2000",
			"webhook.retries":         "2",
		},
	})
	if err != nil {
		t.Fatalf("RegisterConnector failed: %v", err)
	}

	// Wait for initial 2 records to be delivered.
	waitForCondition(t, 2*time.Second, "initial 2 webhook deliveries", func() bool {
		c, err := cm.GetConnector("payments-webhook")
		return err == nil && c.RecordsProcessed == 2
	})

	mu.Lock()
	if len(received) != 2 {
		mu.Unlock()
		t.Fatalf("expected 2 webhook calls, got %d", len(received))
	}
	if receivedHeader != "secret-key" {
		mu.Unlock()
		t.Fatalf("expected custom header X-API-Key=secret-key, got %q", receivedHeader)
	}
	mu.Unlock()

	c, _ := cm.GetConnector("payments-webhook")
	if c.BytesTransferred <= 0 {
		t.Fatalf("expected positive BytesTransferred, got %d", c.BytesTransferred)
	}

	// Pause and append a 3rd record — must NOT be delivered while paused.
	if err := cm.PauseConnector("payments-webhook"); err != nil {
		t.Fatalf("PauseConnector failed: %v", err)
	}
	src.Append("payments", 0, "k3", []byte(`{"amount":500}`))
	time.Sleep(80 * time.Millisecond)

	c, _ = cm.GetConnector("payments-webhook")
	if c.State != connect.StatePaused || c.RecordsProcessed != 2 {
		t.Fatalf("expected PAUSED with 2 records while paused, got state=%s records=%d", c.State, c.RecordsProcessed)
	}

	// Resume — 3rd record must be delivered from saved offset (no duplicates!).
	if err := cm.ResumeConnector("payments-webhook"); err != nil {
		t.Fatalf("ResumeConnector failed: %v", err)
	}
	waitForCondition(t, 2*time.Second, "3rd webhook delivery after resume", func() bool {
		c, err := cm.GetConnector("payments-webhook")
		return err == nil && c.RecordsProcessed == 3
	})

	// Stop and Delete cleanly.
	if err := cm.StopConnector("payments-webhook"); err != nil {
		t.Fatalf("StopConnector failed: %v", err)
	}
	if err := cm.DeleteConnector("payments-webhook"); err != nil {
		t.Fatalf("DeleteConnector failed: %v", err)
	}
}

func TestHttpWebhookSinkConnector_RetriesFailureAndRestartRecovery(t *testing.T) {
	var failRequests atomic.Bool
	failRequests.Store(true)
	var attempts atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if failRequests.Load() {
			http.Error(w, "upstream unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	src := newMockRecordSource()
	src.Append("alerts", 0, "a1", []byte("cpu_high"))

	cm := connect.NewManager().
		SetRecordSource(src).
		SetPollInterval(15 * time.Millisecond)
	defer cm.Close()

	if err := cm.RegisterConnector(&connect.Connector{
		Name:   "alerts-webhook",
		Class:  "HttpWebhookSinkConnector",
		Topics: []string{"alerts"},
		Config: map[string]string{
			"webhook.url":              srv.URL,
			"webhook.retries":          "2",
			"webhook.retry.backoff.ms": "10",
		},
	}); err != nil {
		t.Fatalf("RegisterConnector failed: %v", err)
	}

	waitForCondition(t, 2*time.Second, "connector transition to FAILED", func() bool {
		c, err := cm.GetConnector("alerts-webhook")
		return err == nil && c.State == connect.StateFailed
	})

	if got := attempts.Load(); got < 3 {
		t.Fatalf("expected at least 3 attempts (1 initial + 2 retries), got %d", got)
	}

	failed, _ := cm.GetConnector("alerts-webhook")
	if !strings.Contains(failed.LastError, "503") {
		t.Fatalf("expected LastError to mention HTTP 503, got %q", failed.LastError)
	}
	if len(failed.Tasks) == 0 || failed.Tasks[0].State != connect.StateFailed || failed.Tasks[0].Trace == "" {
		t.Fatalf("expected failed task with non-empty trace, got %+v", failed.Tasks)
	}

	// Recover downstream and restart onlyFailed=true.
	failRequests.Store(false)
	if err := cm.RestartConnector("alerts-webhook", true, true); err != nil {
		t.Fatalf("RestartConnector failed: %v", err)
	}

	waitForCondition(t, 2*time.Second, "connector recovery and record delivery", func() bool {
		c, err := cm.GetConnector("alerts-webhook")
		return err == nil && c.State == connect.StateRunning && c.RecordsProcessed == 1
	})
}

func TestFileArchivalSinkConnector_LocalDirAndS3Endpoint(t *testing.T) {
	// 1. Local directory JSONL archival
	outDir := t.TempDir()
	src := newMockRecordSource()
	src.Append("orders", 0, "ord-1", []byte(`{"id":1}`))
	src.Append("orders", 0, "ord-2", []byte(`{"id":2}`))

	cm := connect.NewManager().
		SetRecordSource(src).
		SetPollInterval(15 * time.Millisecond)
	defer cm.Close()

	if err := cm.RegisterConnector(&connect.Connector{
		Name:   "local-archive",
		Class:  "FileArchivalSinkConnector",
		Topics: []string{"orders"},
		Config: map[string]string{
			"output.dir": outDir,
		},
	}); err != nil {
		t.Fatalf("RegisterConnector local-archive failed: %v", err)
	}

	waitForCondition(t, 2*time.Second, "local archival of 2 records", func() bool {
		c, err := cm.GetConnector("local-archive")
		return err == nil && c.RecordsProcessed == 2
	})

	archivePath := filepath.Join(outDir, "orders-p0.jsonl")
	raw, err := os.ReadFile(archivePath)
	if err != nil {
		t.Fatalf("expected archive file %s: %v", archivePath, err)
	}
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 JSONL lines in %s, got %d:\n%s", archivePath, len(lines), string(raw))
	}

	// 2. S3-compatible HTTP archival endpoint
	var putPath string
	var putBody string
	var mu sync.Mutex
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			http.Error(w, "expected PUT", http.StatusMethodNotAllowed)
			return
		}
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		putPath = r.URL.Path
		putBody = string(b)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Srv.Close()

	if err := cm.RegisterConnector(&connect.Connector{
		Name:   "s3-http-archive",
		Class:  "S3ArchivalSinkConnector",
		Topics: []string{"orders"},
		Config: map[string]string{
			"s3.endpoint": s3Srv.URL,
			"s3.bucket":   "cold-bucket",
		},
	}); err != nil {
		t.Fatalf("RegisterConnector s3-http-archive failed: %v", err)
	}

	waitForCondition(t, 2*time.Second, "S3 HTTP archival of 2 records", func() bool {
		c, err := cm.GetConnector("s3-http-archive")
		return err == nil && c.RecordsProcessed == 2
	})

	mu.Lock()
	defer mu.Unlock()
	if !strings.HasPrefix(putPath, "/cold-bucket/orders/p0-") {
		t.Errorf("unexpected S3 PUT path: %q", putPath)
	}
	if !strings.Contains(putBody, "ord-1") || !strings.Contains(putBody, "ord-2") {
		t.Errorf("unexpected S3 PUT body: %s", putBody)
	}
}

func TestUnsupportedConnectors_HonestNotImplementedFailure(t *testing.T) {
	src := newMockRecordSource()
	cm := connect.NewManager().SetRecordSource(src)
	defer cm.Close()

	cases := []struct {
		name  string
		class string
	}{
		{"cdc-no-driver", "DatabaseCdcSourceConnector"},
		{"es-no-driver", "ElasticSearchSinkConnector"},
		{"s3-no-endpoint", "S3ArchivalSinkConnector"},
	}

	for _, tc := range cases {
		if err := cm.RegisterConnector(&connect.Connector{
			Name:   tc.name,
			Class:  tc.class,
			Topics: []string{"events"},
		}); err != nil {
			t.Fatalf("RegisterConnector(%s) unexpected error: %v", tc.name, err)
		}
		c, err := cm.GetConnector(tc.name)
		if err != nil {
			t.Fatalf("GetConnector(%s) failed: %v", tc.name, err)
		}
		if c.State != connect.StateFailed {
			t.Errorf("%s: expected StateFailed, got %s", tc.name, c.State)
		}
		if !strings.Contains(c.LastError, "NOT_IMPLEMENTED") {
			t.Errorf("%s: expected NOT_IMPLEMENTED in LastError, got %q", tc.name, c.LastError)
		}
		if len(c.Tasks) == 0 || c.Tasks[0].State != connect.StateFailed || !strings.Contains(c.Tasks[0].Trace, "NOT_IMPLEMENTED") {
			t.Errorf("%s: expected failed task with NOT_IMPLEMENTED trace, got %+v", tc.name, c.Tasks)
		}
	}
}

type staticBrokerLookup struct {
	ep         connect.BrokerEndpoint
	partitions []uint32
}

func (l *staticBrokerLookup) TopicPartitions(_ string) ([]uint32, error) {
	return l.partitions, nil
}
func (l *staticBrokerLookup) PartitionLeader(_ string, _ uint32) (connect.BrokerEndpoint, error) {
	return l.ep, nil
}

func TestAeroStreamRecordSource_NativeTCPFetch(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer lis.Close()

	// Mock native AeroStream broker serving 1 message at offset 0 and EOF at offset >= 1.
	go func() {
		conn, err := lis.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		for {
			hdr := make([]byte, 7)
			if _, err := io.ReadFull(conn, hdr); err != nil {
				return
			}
			bodyLen := binary.BigEndian.Uint32(hdr[3:7])
			body := make([]byte, bodyLen)
			if _, err := io.ReadFull(conn, body); err != nil {
				return
			}
			topicLen := int(binary.BigEndian.Uint16(body[0:2]))
			reqOffset := binary.BigEndian.Uint64(body[2+topicLen+4 : 2+topicLen+12])
			if reqOffset == 0 {
				msg := []byte("hello-aerostream")
				resp := make([]byte, 7+len(msg))
				resp[0], resp[1], resp[2] = 0xAE, 0x01, 2
				binary.BigEndian.PutUint32(resp[3:7], uint32(len(msg)))
				copy(resp[7:], msg)
				_, _ = conn.Write(resp)
			} else {
				// 0-byte payload signals no more records
				resp := []byte{0xAE, 0x01, 2, 0, 0, 0, 0}
				_, _ = conn.Write(resp)
				return
			}
		}
	}()

	tcpAddr := lis.Addr().(*net.TCPAddr)
	src := connect.NewAeroStreamRecordSource(&staticBrokerLookup{
		ep:         connect.BrokerEndpoint{Host: "127.0.0.1", Port: int32(tcpAddr.Port)},
		partitions: []uint32{0},
	}, "")

	recs, nextOff, err := src.Fetch(context.Background(), "orders", 0, 0, 10)
	if err != nil {
		t.Fatalf("Fetch failed: %v", err)
	}
	if len(recs) != 1 || nextOff != 1 || string(recs[0].Payload) != "hello-aerostream" {
		t.Fatalf("unexpected fetch result: recs=%+v nextOff=%d", recs, nextOff)
	}
}
