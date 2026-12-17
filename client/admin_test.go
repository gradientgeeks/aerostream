package main

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	pb "github.com/gradientgeeks/aerostream/go-controller/proto/aeromq"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestBearerTokenTransportSecurity(t *testing.T) {
	btTLS := bearerToken{token: "s3cr3t", requireTLS: true}
	if !btTLS.RequireTransportSecurity() {
		t.Fatalf("expected RequireTransportSecurity=true when requireTLS=true")
	}
	md, err := btTLS.GetRequestMetadata(context.Background())
	if err != nil {
		t.Fatalf("GetRequestMetadata error: %v", err)
	}
	if got := md["authorization"]; got != "Bearer s3cr3t" {
		t.Fatalf("unexpected authorization metadata: got %q, want %q", got, "Bearer s3cr3t")
	}

	btPlain := bearerToken{token: "s3cr3t", requireTLS: false}
	if btPlain.RequireTransportSecurity() {
		t.Fatalf("expected RequireTransportSecurity=false when requireTLS=false")
	}
}

func TestNormalizeHTTPAddr(t *testing.T) {
	cases := []struct {
		in     string
		useTLS bool
		want   string
	}{
		{"127.0.0.1:9001", false, "http://127.0.0.1:9001"},
		{"127.0.0.1:9001/", false, "http://127.0.0.1:9001"},
		{"127.0.0.1:9001", true, "https://127.0.0.1:9001"},
		{"http://ctrl:9001/", true, "http://ctrl:9001"},
		{"https://ctrl:9001/", false, "https://ctrl:9001"},
	}
	for _, tc := range cases {
		if got := normalizeHTTPAddr(tc.in, tc.useTLS); got != tc.want {
			t.Errorf("normalizeHTTPAddr(%q, %v) = %q, want %q", tc.in, tc.useTLS, got, tc.want)
		}
	}
}

func TestAdminHTTPClientTLSAndBearerAuth(t *testing.T) {
	const expectedToken = "super-secret-token"
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer "+expectedToken {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`["orders-value"]`))
	}))
	defer srv.Close()

	// Write the test server's certificate to a temporary PEM file to exercise --ca.
	certPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: srv.Certificate().Raw,
	})
	caFile := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caFile, certPEM, 0600); err != nil {
		t.Fatalf("failed to write temp CA file: %v", err)
	}

	hc, err := newAdminHTTPClient(true, caFile, "")
	if err != nil {
		t.Fatalf("newAdminHTTPClient failed: %v", err)
	}

	var buf bytes.Buffer
	if err := runListSubjects(hc, srv.URL, expectedToken, &buf, true); err != nil {
		t.Fatalf("runListSubjects over TLS failed: %v", err)
	}
	if !strings.Contains(buf.String(), "orders-value") {
		t.Fatalf("unexpected output: %s", buf.String())
	}

	// Verify missing token is rejected.
	buf.Reset()
	if err := runListSubjects(hc, srv.URL, "", &buf, false); err == nil {
		t.Fatalf("expected error when auth token is omitted")
	}
}

func TestRestAdminCommands(t *testing.T) {
	const token = "cli-test-token"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer "+token {
			http.Error(w, "missing or invalid bearer token", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/api/groups":
			_, _ = w.Write([]byte(`[{"group_id":"analytics","state":"STABLE","protocol":"COOPERATIVE_STICKY","generation":3,"members":["m1","m2"]}]`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/lag":
			_, _ = w.Write([]byte(`[
				{"group_id":"analytics","topic":"orders","partition":0,"committed_offset":80,"high_watermark":100,"lag":20},
				{"group_id":"billing","topic":"invoices","partition":1,"committed_offset":50,"high_watermark":55,"lag":5}
			]`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/acls":
			_, _ = w.Write([]byte(`[{"id":"acl-1","principal":"User:alice","resource_type":"TOPIC","resource_name":"orders","operation":"READ","permission":"ALLOW"}]`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/acls":
			var rule restACLRule
			if err := json.NewDecoder(r.Body).Decode(&rule); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			rule.ID = "acl-new"
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(rule)
		case r.Method == http.MethodDelete && r.URL.Path == "/api/acls/acl-1":
			_, _ = w.Write([]byte(`{"deleted":true,"id":"acl-1"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/api/users":
			_, _ = w.Write([]byte(`[{"username":"alice","role":"ADMIN","created_at":"2026-01-01T00:00:00Z"}]`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/users":
			var u restUser
			if err := json.NewDecoder(r.Body).Decode(&u); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(u)
		case r.Method == http.MethodGet && r.URL.Path == "/subjects":
			_, _ = w.Write([]byte(`["orders-value","payments-value"]`))
		case r.Method == http.MethodGet && r.URL.Path == "/subjects/orders-value/versions/latest":
			_, _ = w.Write([]byte(`{"subject":"orders-value","version":2,"id":7,"schemaType":"AVRO","schema":"{\"type\":\"string\"}"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/subjects/orders-value/versions":
			var body map[string]string
			_ = json.NewDecoder(r.Body).Decode(&body)
			if body["schema"] == "" {
				http.Error(w, "empty schema", http.StatusUnprocessableEntity)
				return
			}
			_, _ = w.Write([]byte(`{"id":8}`))
		case r.Method == http.MethodPost && r.URL.Path == "/compatibility/subjects/orders-value/versions/latest":
			_, _ = w.Write([]byte(`{"is_compatible":true}`))
		case r.Method == http.MethodPost && r.URL.Path == "/api/brokers/2/drain":
			_, _ = w.Write([]byte(`{"success":true,"message":"broker 2 drained"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/leave" && r.URL.Query().Get("id") == "node3":
			_, _ = w.Write([]byte(`{"success":true,"message":"node node3 removed"}`))
		default:
			http.Error(w, "not found: "+r.Method+" "+r.URL.Path, http.StatusNotFound)
		}
	}))
	defer srv.Close()

	hc := srv.Client()

	// list-groups (human & JSON)
	var out bytes.Buffer
	if err := runListGroups(hc, srv.URL, token, &out, false); err != nil {
		t.Fatalf("runListGroups human failed: %v", err)
	}
	if !strings.Contains(out.String(), "analytics") || !strings.Contains(out.String(), "STABLE") {
		t.Errorf("unexpected list-groups output: %s", out.String())
	}
	out.Reset()
	if err := runListGroups(hc, srv.URL, token, &out, true); err != nil {
		t.Fatalf("runListGroups json failed: %v", err)
	}
	var parsedGroups []restConsumerGroup
	if err := json.Unmarshal(out.Bytes(), &parsedGroups); err != nil || len(parsedGroups) != 1 {
		t.Errorf("invalid list-groups JSON: %v (%s)", err, out.String())
	}

	// describe-lag (filtered)
	out.Reset()
	if err := runDescribeLag(hc, srv.URL, token, "analytics", &out, true); err != nil {
		t.Fatalf("runDescribeLag failed: %v", err)
	}
	var parsedLag []restPartitionLag
	if err := json.Unmarshal(out.Bytes(), &parsedLag); err != nil || len(parsedLag) != 1 || parsedLag[0].Lag != 20 {
		t.Errorf("unexpected filtered lag output: %v (%s)", err, out.String())
	}

	// list-acls, create-acl, delete-acl
	out.Reset()
	if err := runListACLs(hc, srv.URL, token, &out, false); err != nil {
		t.Fatalf("runListACLs failed: %v", err)
	}
	if !strings.Contains(out.String(), "User:alice") {
		t.Errorf("unexpected list-acls output: %s", out.String())
	}

	out.Reset()
	if err := runCreateACL(hc, srv.URL, token, restACLRule{
		Principal:    "User:bob",
		ResourceType: "TOPIC",
		ResourceName: "events",
		Operation:    "WRITE",
		Permission:   "ALLOW",
	}, &out, true); err != nil {
		t.Fatalf("runCreateACL failed: %v", err)
	}
	if !strings.Contains(out.String(), `"id": "acl-new"`) {
		t.Errorf("unexpected create-acl JSON: %s", out.String())
	}

	out.Reset()
	if err := runDeleteACL(hc, srv.URL, token, "acl-1", &out, false); err != nil {
		t.Fatalf("runDeleteACL failed: %v", err)
	}
	if !strings.Contains(out.String(), "Deleted ACL acl-1") {
		t.Errorf("unexpected delete-acl output: %s", out.String())
	}

	// list-users, create-user
	out.Reset()
	if err := runListUsers(hc, srv.URL, token, &out, false); err != nil {
		t.Fatalf("runListUsers failed: %v", err)
	}
	if !strings.Contains(out.String(), "alice") {
		t.Errorf("unexpected list-users output: %s", out.String())
	}

	out.Reset()
	if err := runCreateUser(hc, srv.URL, token, "carol", "PRODUCER", &out, true); err != nil {
		t.Fatalf("runCreateUser failed: %v", err)
	}
	if !strings.Contains(out.String(), `"username": "carol"`) {
		t.Errorf("unexpected create-user JSON: %s", out.String())
	}

	// Schema Registry: list-subjects, get-schema, register-schema, check-compatibility
	out.Reset()
	if err := runListSubjects(hc, srv.URL, token, &out, false); err != nil {
		t.Fatalf("runListSubjects failed: %v", err)
	}
	if !strings.Contains(out.String(), "orders-value") {
		t.Errorf("unexpected list-subjects output: %s", out.String())
	}

	out.Reset()
	if err := runGetSchema(hc, srv.URL, token, "orders-value", "latest", &out, false); err != nil {
		t.Fatalf("runGetSchema failed: %v", err)
	}
	if !strings.Contains(out.String(), "Subject: orders-value") {
		t.Errorf("unexpected get-schema output: %s", out.String())
	}

	out.Reset()
	if err := runRegisterSchema(hc, srv.URL, token, "orders-value", "AVRO", `{"type":"string"}`, &out, true); err != nil {
		t.Fatalf("runRegisterSchema failed: %v", err)
	}
	if !strings.Contains(out.String(), `"id": 8`) {
		t.Errorf("unexpected register-schema JSON: %s", out.String())
	}

	out.Reset()
	if err := runCheckCompatibility(hc, srv.URL, token, "orders-value", "latest", "AVRO", `{"type":"string"}`, &out, true); err != nil {
		t.Fatalf("runCheckCompatibility failed: %v", err)
	}
	if !strings.Contains(out.String(), `"is_compatible": true`) {
		t.Errorf("unexpected check-compatibility JSON: %s", out.String())
	}

	// drain-broker & leave-controller
	out.Reset()
	if err := runDrainBroker(hc, srv.URL, token, "2", &out, true); err != nil {
		t.Fatalf("runDrainBroker failed: %v", err)
	}
	if !strings.Contains(out.String(), "broker 2 drained") {
		t.Errorf("unexpected drain-broker output: %s", out.String())
	}

	out.Reset()
	if err := runLeaveController(hc, srv.URL, token, "node3", &out, true); err != nil {
		t.Fatalf("runLeaveController failed: %v", err)
	}
	if !strings.Contains(out.String(), "node node3 removed") {
		t.Errorf("unexpected leave-controller output: %s", out.String())
	}
}

// mockControllerServer implements AdminServiceServer and DiscoveryServiceServer for gRPC CLI tests.
type mockControllerServer struct {
	pb.UnimplementedAdminServiceServer
	pb.UnimplementedDiscoveryServiceServer
}

func (m *mockControllerServer) DeleteTopic(ctx context.Context, req *pb.DeleteTopicRequest) (*pb.AdminResponse, error) {
	return &pb.AdminResponse{Success: true, Message: "deleted " + req.Topic}, nil
}

func (m *mockControllerServer) CreatePartitions(ctx context.Context, req *pb.CreatePartitionsRequest) (*pb.AdminResponse, error) {
	return &pb.AdminResponse{Success: true, Message: "partitions set"}, nil
}

func (m *mockControllerServer) AlterTopicConfigs(ctx context.Context, req *pb.AlterTopicConfigsRequest) (*pb.AdminResponse, error) {
	return &pb.AdminResponse{Success: true, Message: "configs updated"}, nil
}

func (m *mockControllerServer) ElectLeaders(ctx context.Context, req *pb.ElectLeadersRequest) (*pb.AdminResponse, error) {
	return &pb.AdminResponse{Success: true, Message: "leader elected"}, nil
}

func (m *mockControllerServer) GetMetadata(ctx context.Context, req *pb.MetadataRequest) (*pb.MetadataResponse, error) {
	return &pb.MetadataResponse{
		Topics: []*pb.TopicMetadata{
			{
				Topic: "orders",
				Configs: map[string]string{
					"retention.ms":     "86400000",
					"compression.type": "lz4",
				},
			},
		},
	}, nil
}

func TestTopicAdminGRPCCommands(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	mock := &mockControllerServer{}
	pb.RegisterAdminServiceServer(grpcSrv, mock)
	pb.RegisterDiscoveryServiceServer(grpcSrv, mock)
	go func() { _ = grpcSrv.Serve(lis) }()
	defer grpcSrv.Stop()

	conn, err := grpc.Dial(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.Dial failed: %v", err)
	}
	defer conn.Close()

	admin := pb.NewAdminServiceClient(conn)
	disc := pb.NewDiscoveryServiceClient(conn)
	ctx := context.Background()

	var out bytes.Buffer
	if err := runDeleteTopic(ctx, admin, "orders", &out, true); err != nil {
		t.Fatalf("runDeleteTopic failed: %v", err)
	}
	if !strings.Contains(out.String(), `"deleted orders"`) {
		t.Errorf("unexpected delete-topic output: %s", out.String())
	}

	out.Reset()
	if err := runCreatePartitions(ctx, admin, "orders", 6, false, &out, false); err != nil {
		t.Fatalf("runCreatePartitions failed: %v", err)
	}
	if !strings.Contains(out.String(), "partitions updated to 6") {
		t.Errorf("unexpected create-partitions output: %s", out.String())
	}

	out.Reset()
	if err := runDescribeConfigs(ctx, disc, "orders", &out, true); err != nil {
		t.Fatalf("runDescribeConfigs failed: %v", err)
	}
	if !strings.Contains(out.String(), `"retention.ms": "86400000"`) {
		t.Errorf("unexpected describe-configs JSON: %s", out.String())
	}

	opts, err := parseAlterConfigArgs([]string{"orders", "--set", "retention.ms=3600000", "--delete", "cleanup.policy", "--validate-only"})
	if err != nil {
		t.Fatalf("parseAlterConfigArgs failed: %v", err)
	}
	out.Reset()
	if err := runAlterConfig(ctx, admin, opts, &out, true); err != nil {
		t.Fatalf("runAlterConfig failed: %v", err)
	}
	if !strings.Contains(out.String(), `"validate_only": true`) {
		t.Errorf("unexpected alter-config JSON: %s", out.String())
	}

	out.Reset()
	if err := runElectLeaders(ctx, admin, "orders", 0, true, &out, true); err != nil {
		t.Fatalf("runElectLeaders failed: %v", err)
	}
	if !strings.Contains(out.String(), `"election_type": "unclean"`) {
		t.Errorf("unexpected elect-leaders JSON: %s", out.String())
	}
}

func TestParseAlterConfigArgsAndSchemaLoading(t *testing.T) {
	opts, err := parseAlterConfigArgs([]string{"events", "compression.type=zstd"})
	if err != nil {
		t.Fatalf("expected positional key=val to parse: %v", err)
	}
	if opts.set["compression.type"] != "zstd" {
		t.Errorf("unexpected parsed config map: %+v", opts.set)
	}

	if _, err := parseAlterConfigArgs([]string{"events"}); err == nil {
		t.Errorf("expected error when no --set or --delete provided")
	}
	if _, err := parseAlterConfigArgs([]string{"events", "badentry"}); err == nil {
		t.Errorf("expected error for malformed key=value")
	}

	schemaFile := filepath.Join(t.TempDir(), "order.avsc")
	if err := os.WriteFile(schemaFile, []byte(`{"type":"record","name":"Order"}`), 0600); err != nil {
		t.Fatalf("failed to write schema file: %v", err)
	}
	got, err := loadSchemaContent("", schemaFile)
	if err != nil || !strings.Contains(got, `"Order"`) {
		t.Fatalf("loadSchemaContent(--file) failed: %q, %v", got, err)
	}
	gotAt, err := loadSchemaContent("@"+schemaFile, "")
	if err != nil || gotAt != got {
		t.Fatalf("loadSchemaContent(@file) failed: %q, %v", gotAt, err)
	}
}
