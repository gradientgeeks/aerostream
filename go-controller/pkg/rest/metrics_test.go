package rest_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	appconfig "github.com/gradientgeeks/aerostream/go-controller/pkg/config"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/consensus"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/rest"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to find free port: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	return addr
}

func TestHealthzAndReadyzWithoutLeader(t *testing.T) {
	srv := rest.NewServer(&consensus.RaftNode{FSM: consensus.NewFSM(8*time.Second, 10)}, "127.0.0.1:0")
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	// /healthz -> 200 OK
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected /healthz 200, got %d: %s", w.Code, w.Body.String())
	}
	if strings.TrimSpace(w.Body.String()) != "ok" {
		t.Fatalf("unexpected /healthz body: %q", w.Body.String())
	}

	// /readyz without Raft leader -> 503 Service Unavailable
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected /readyz 503 without leader, got %d: %s", w.Code, w.Body.String())
	}

	// Non-GET/HEAD -> 405 Method Not Allowed
	req = httptest.NewRequest(http.MethodPost, "/healthz", nil)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected POST /healthz 405, got %d", w.Code)
	}
}

func TestMetricsAndReadyzWithRaftLeader(t *testing.T) {
	cfg := appconfig.Default()
	cfg.NodeID = "obs-test-node"
	cfg.RaftAddr = freeAddr(t)
	cfg.Bootstrap = true
	cfg.DataDir = "" // in-memory

	rn, err := consensus.NewRaftNode(cfg)
	if err != nil {
		t.Fatalf("NewRaftNode failed: %v", err)
	}
	t.Cleanup(func() { _ = rn.Shutdown() })

	// Wait for single-node Raft cluster to elect itself leader.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if rn.Raft.Leader() != "" {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if rn.Raft.Leader() == "" {
		t.Fatalf("raft node did not elect a leader in time")
	}

	// Seed cluster state: 1 active broker, 1 topic with 2 partitions, 1 consumer group, and lag.
	if err := rn.Propose(consensus.CmdRegisterBroker, map[string]any{
		"id":         1,
		"host":       "127.0.0.1",
		"port":       9091,
		"kafka_port": 9092,
	}); err != nil {
		t.Fatalf("register broker failed: %v", err)
	}
	if err := rn.Propose(consensus.CmdCreateTopic, map[string]any{
		"name":               "orders",
		"partitions":         2,
		"replication_factor": 1,
	}); err != nil {
		t.Fatalf("create topic failed: %v", err)
	}
	if err := rn.Propose(consensus.CmdBrokerHeartbeat, map[string]any{
		"id": 1,
		"replica_offsets": []map[string]any{
			{"topic": "orders", "partition": 0, "offset": 10},
			{"topic": "orders", "partition": 1, "offset": 5},
		},
	}); err != nil {
		t.Fatalf("heartbeat failed: %v", err)
	}
	if err := rn.Propose(consensus.CmdJoinConsumerGroup, map[string]any{
		"group_id":  "cg-orders",
		"member_id": "m-1",
		"topics":    []string{"orders"},
	}); err != nil {
		t.Fatalf("join group failed: %v", err)
	}
	if err := rn.Propose(consensus.CmdCommitOffset, map[string]any{
		"group_id":  "cg-orders",
		"topic":     "orders",
		"partition": 0,
		"offset":    3, // lag = 10 - 3 = 7
	}); err != nil {
		t.Fatalf("commit offset failed: %v", err)
	}

	srv := rest.NewServer(rn, "127.0.0.1:0")
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	handler := srv.InstrumentHandler(mux)

	// /readyz -> 200 OK now that leader is elected
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected /readyz 200 with leader, got %d: %s", w.Code, w.Body.String())
	}

	// Hit /healthz and a dynamic path to exercise HTTP request metrics & path normalization.
	req = httptest.NewRequest(http.MethodGet, "/healthz", nil)
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected /healthz 200, got %d", w.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/brokers/1", nil)
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)

	// Scrape /metrics
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected /metrics 200, got %d", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}

	body := w.Body.String()
	expectedLines := []string{
		`aerostream_controller_raft_state{state="Leader"} 1`,
		`aerostream_controller_raft_state{state="Follower"} 0`,
		`aerostream_controller_raft_is_leader 1`,
		`aerostream_controller_brokers_active 1`,
		`aerostream_controller_brokers_inactive 0`,
		`aerostream_controller_topics 1`,
		`aerostream_controller_partitions 2`,
		`aerostream_controller_consumer_groups 1`,
		`aerostream_controller_consumer_lag_total 7`,
		`aerostream_controller_http_requests_total{status="200",path="/healthz"} 1`,
		`aerostream_controller_http_requests_total{status="200",path="/readyz"} 1`,
		`aerostream_controller_http_requests_total{status="`,
		`path="/api/brokers/:id"`,
	}
	for _, want := range expectedLines {
		if !strings.Contains(body, want) {
			t.Errorf("metrics output missing %q\nfull output:\n%s", want, body)
		}
	}
	if !strings.Contains(body, "aerostream_controller_raft_term ") {
		t.Errorf("metrics output missing raft_term\nfull output:\n%s", body)
	}
}
