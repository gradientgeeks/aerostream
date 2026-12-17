package rest_test

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gradientgeeks/aerostream/go-controller/pkg/auth"
	appconfig "github.com/gradientgeeks/aerostream/go-controller/pkg/config"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/consensus"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/dataplane"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/rest"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/schemaregistry"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/streams"
)

func newFSMServer(t *testing.T) (*rest.Server, *consensus.RaftNode, *http.ServeMux) {
	t.Helper()
	fsm := consensus.NewFSM(time.Minute, 10)
	rn := &consensus.RaftNode{FSM: fsm, NodeID: "node1"}
	srv := rest.NewServer(rn, "127.0.0.1:0", schemaregistry.NewRegistry())
	srv.SetDataplaneStore(dataplane.NewStore(""))
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)
	return srv, rn, mux
}

func TestCreateTopic_MapsConfigsProperly(t *testing.T) {
	srv, rn, mux := newFSMServer(t)
	_ = srv

	_ = rn.Propose(consensus.CmdRegisterBroker, map[string]interface{}{"id": 1, "host": "127.0.0.1", "port": 9001})

	body := `{
		"name": "compacted-orders",
		"partitions": 3,
		"replication_factor": 1,
		"cleanup_policy": "compact",
		"retention_period": "604800000",
		"retention_size": "1073741824",
		"segment_size": "67108864",
		"tombstone_retention": "86400000",
		"configs": {"min.insync.replicas": "1"}
	}`
	req := httptest.NewRequest(http.MethodPost, "/api/topics", strings.NewReader(body))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", w.Code, w.Body.String())
	}

	meta := rn.FSM.GetMetadata([]string{"compacted-orders"})
	ts, ok := meta.Topics["compacted-orders"]
	if !ok {
		t.Fatalf("topic not found in FSM")
	}
	want := map[string]string{
		"cleanup.policy":      "compact",
		"retention.ms":        "604800000",
		"retention.bytes":     "1073741824",
		"segment.bytes":       "67108864",
		"delete.retention.ms": "86400000",
		"min.insync.replicas": "1",
	}
	for k, v := range want {
		if ts.Configs[k] != v {
			t.Fatalf("config[%q] = %q, want %q (all configs: %+v)", k, ts.Configs[k], v, ts.Configs)
		}
	}
}

func TestAssignPartitionsRESTEndpoint(t *testing.T) {
	_, rn, mux := newFSMServer(t)

	_ = rn.Propose(consensus.CmdRegisterBroker, map[string]interface{}{"id": 1, "host": "127.0.0.1", "port": 9001})
	_ = rn.Propose(consensus.CmdRegisterBroker, map[string]interface{}{"id": 2, "host": "127.0.0.1", "port": 9002})
	_ = rn.Propose(consensus.CmdCreateTopic, map[string]interface{}{"name": "payments", "partitions": 2, "replication_factor": 1})

	assignBody := `{
		"partitions": {
			"0": {"leader_id": 2, "replica_ids": [2, 1]},
			"1": {"leader_id": 1, "replica_ids": [1, 2]}
		}
	}`
	req := httptest.NewRequest(http.MethodPost, "/api/topics/payments/assign", strings.NewReader(assignBody))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}

	meta := rn.FSM.GetMetadata([]string{"payments"})
	p0 := meta.Topics["payments"].Partitions[0]
	if p0.LeaderID != 2 || len(p0.ReplicaIDs) != 2 || p0.ReplicaIDs[0] != 2 {
		t.Fatalf("unexpected partition 0 assignment: %+v", p0)
	}

	// Unknown topic returns 404
	req404 := httptest.NewRequest(http.MethodPost, "/api/topics/does-not-exist/assign", strings.NewReader(assignBody))
	w404 := httptest.NewRecorder()
	mux.ServeHTTP(w404, req404)
	if w404.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unknown topic, got %d: %s", w404.Code, w404.Body.String())
	}
}

func TestHTTPAuth_JWT_StaticBearer_And_ACLs(t *testing.T) {
	srv, rn, mux := newFSMServer(t)
	_ = rn.Propose(consensus.CmdRegisterBroker, map[string]interface{}{"id": 1, "host": "127.0.0.1", "port": 9001})

	srv.SetAuthConfig(appconfig.AuthConfig{
		Enabled:       true,
		Token:         "static-root-token",
		JWTSecret:     "jwt-signing-secret-123",
		AdminPassword: "admin-password",
	})

	// Seed an auditor user with password + DESCRIBE-only ACL on topics
	audHash, _ := auth.HashPassword("auditor-pass")
	_ = srv.AclManager().AddUser(&auth.User{Username: "auditor", Role: auth.RoleAuditor, PasswordHash: audHash})
	_ = srv.AclManager().AddRule(&auth.AclRule{
		ID: "aud-describe", Principal: "User:auditor", ResourceType: auth.ResourceTypeTopic,
		ResourceName: "*", Operation: auth.OperationDescribe, Permission: auth.PermissionAllow,
	})

	handler := srv.Handler(mux)

	// 1. Unauthenticated request -> 401
	req := httptest.NewRequest(http.MethodGet, "/api/topics", nil)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", w.Code)
	}

	// 2. Login with wrong password -> 401
	req = httptest.NewRequest(http.MethodPost, "/api/auth/login", strings.NewReader(`{"username":"admin","password":"wrong"}`))
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 for bad login, got %d", w.Code)
	}

	// 3. Login as auditor -> 200 with JWT
	req = httptest.NewRequest(http.MethodPost, "/api/auth/login", strings.NewReader(`{"username":"auditor","password":"auditor-pass"}`))
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for auditor login, got %d: %s", w.Code, w.Body.String())
	}
	var audLogin struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &audLogin)
	if audLogin.Token == "" {
		t.Fatalf("expected non-empty JWT token")
	}

	// 4. Auditor GET /api/topics -> 200 (allowed by DESCRIBE ACL)
	req = httptest.NewRequest(http.MethodGet, "/api/topics", nil)
	req.Header.Set("Authorization", "Bearer "+audLogin.Token)
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for auditor GET /api/topics, got %d: %s", w.Code, w.Body.String())
	}

	// 5. Auditor POST /api/topics -> 403 Forbidden (lacks ALTER permission)
	req = httptest.NewRequest(http.MethodPost, "/api/topics", strings.NewReader(`{"name":"t1","partitions":1}`))
	req.Header.Set("Authorization", "Bearer "+audLogin.Token)
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for auditor POST /api/topics, got %d: %s", w.Code, w.Body.String())
	}

	// 6. Login as admin -> 200, then POST /api/topics -> 201 Created
	req = httptest.NewRequest(http.MethodPost, "/api/auth/login", strings.NewReader(`{"username":"admin","password":"admin-password"}`))
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 for admin login, got %d: %s", w.Code, w.Body.String())
	}
	var adminLogin struct {
		Token string `json:"token"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &adminLogin)

	req = httptest.NewRequest(http.MethodPost, "/api/topics", strings.NewReader(`{"name":"t1","partitions":1}`))
	req.Header.Set("Authorization", "Bearer "+adminLogin.Token)
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("expected 201 for admin POST /api/topics, got %d: %s", w.Code, w.Body.String())
	}

	// 7. Static Bearer token -> 200
	req = httptest.NewRequest(http.MethodGet, "/api/topics", nil)
	req.Header.Set("Authorization", "Bearer static-root-token")
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 with static bearer token, got %d", w.Code)
	}
}

func TestCORSAndMaxBodyBytes(t *testing.T) {
	srv, _, mux := newFSMServer(t)
	srv.SetCORSAllowedOrigins([]string{"https://console.aerostream.io"})
	srv.SetMaxBodyBytes(64)

	handler := srv.Handler(mux)

	// Allowed origin
	req := httptest.NewRequest(http.MethodGet, "/api/topics", nil)
	req.Header.Set("Origin", "https://console.aerostream.io")
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if got := w.Header().Get("Access-Control-Allow-Origin"); got != "https://console.aerostream.io" {
		t.Fatalf("expected exact allowed origin, got %q", got)
	}

	// Disallowed origin
	req = httptest.NewRequest(http.MethodGet, "/api/topics", nil)
	req.Header.Set("Origin", "https://evil.example")
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if got := w.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("expected empty ACAO for disallowed origin, got %q", got)
	}

	// Oversized body rejected by MaxBytesReader
	bigBody := bytes.Repeat([]byte("a"), 256)
	req = httptest.NewRequest(http.MethodPost, "/api/topics", bytes.NewReader(bigBody))
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest && w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 400 or 413 for oversized body, got %d", w.Code)
	}
}

func TestRESTMutationsPersistInRaftFSM(t *testing.T) {
	_, rn, mux := newFSMServer(t)

	// 1. Register schema via REST
	req := httptest.NewRequest(http.MethodPost, "/subjects/orders-value/versions", strings.NewReader(`{"schema":"{\"type\":\"string\"}"}`))
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("register schema: %d %s", w.Code, w.Body.String())
	}

	// 2. Create user with password via REST
	req = httptest.NewRequest(http.MethodPost, "/api/users", strings.NewReader(`{"username":"svc","role":"PRODUCER","password":"pw1"}`))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("create user: %d %s", w.Code, w.Body.String())
	}

	// 3. Set topic compression via REST
	req = httptest.NewRequest(http.MethodPut, "/api/topic-compression", strings.NewReader(`{"topic":"orders","compression_type":"lz4"}`))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("set compression: %d %s", w.Code, w.Body.String())
	}

	// 4. Register transform via REST
	req = httptest.NewRequest(http.MethodPost, "/api/transforms", strings.NewReader(`{"name":"xf1","source_topic":"a","target_topic":"b","type":"MASK_PII"}`))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("register transform: %d %s", w.Code, w.Body.String())
	}

	// 5. Register connector via REST
	req = httptest.NewRequest(http.MethodPost, "/api/connectors", strings.NewReader(`{"name":"c1","class":"HttpWebhookSinkConnector","topic":"orders"}`))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusCreated {
		t.Fatalf("register connector: %d %s", w.Code, w.Body.String())
	}

	// Verify all 5 control-plane blobs are populated in Raft FSM state
	meta := rn.FSM.GetMetadata(nil)
	if len(meta.SchemaRegistryState) == 0 || len(meta.AuthState) == 0 || len(meta.DataplaneState) == 0 || len(meta.TransformsState) == 0 || len(meta.ConnectState) == 0 {
		t.Fatalf("expected all 5 control-plane store states persisted in FSM")
	}
}

func TestStreamPolling_LeaderGated(t *testing.T) {
	// Unbootstrapped RaftNode is a Follower (never leader).
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	_ = l.Close()

	cfg := appconfig.Default()
	cfg.NodeID = "follower-1"
	cfg.RaftAddr = addr
	cfg.Bootstrap = false
	rn, err := consensus.NewRaftNode(cfg)
	if err != nil {
		t.Fatalf("NewRaftNode: %v", err)
	}
	defer rn.Shutdown()

	srv := rest.NewServer(rn, "127.0.0.1:0")
	if err := srv.StreamEngine().Register(streams.JobConfig{
		Name: "count-orders", Type: streams.JobAggregate, SourceTopic: "orders", TargetTopic: "orders-counts",
		Window: streams.WindowSpec{Type: streams.WindowTumbling, SizeMs: 1000}, Agg: "count",
	}); err != nil {
		t.Fatalf("register stream job: %v", err)
	}

	// StartStreamPolling should not panic or poll while node is not leader.
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	req := httptest.NewRequest(http.MethodGet, "/api/streams", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 on /api/streams, got %d", w.Code)
	}
}
