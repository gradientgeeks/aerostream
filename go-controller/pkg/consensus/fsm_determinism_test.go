package consensus

import (
	"bytes"
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/gradientgeeks/aerostream/go-controller/pkg/auth"
	appconfig "github.com/gradientgeeks/aerostream/go-controller/pkg/config"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/connect"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/dataplane"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/schemaregistry"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/transform"
	"github.com/hashicorp/raft"
)

func makeLogAt(t *testing.T, op string, payload interface{}, ts time.Time) *raft.Log {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload %s: %v", op, err)
	}
	data, err := json.Marshal(Command{
		Op:        op,
		Payload:   raw,
		Timestamp: ts.UTC().UnixNano(),
	})
	if err != nil {
		t.Fatalf("marshal command %s: %v", op, err)
	}
	return &raft.Log{Data: data}
}

func snapshotBytes(t *testing.T, f *FSM) []byte {
	t.Helper()
	snap, err := f.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	return snap.(*fsmSnapshot).stateData
}

func TestFSM_DeterministicReplay(t *testing.T) {
	base := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)

	logs := []*raft.Log{
		makeLogAt(t, CmdRegisterBroker, map[string]interface{}{"id": 1, "host": "b1", "port": 9001}, base),
		makeLogAt(t, CmdRegisterBroker, map[string]interface{}{"id": 2, "host": "b2", "port": 9002}, base.Add(time.Second)),
		makeLogAt(t, CmdCreateTopic, map[string]interface{}{
			"name":               "orders",
			"partitions":         4,
			"replication_factor": 2,
			"configs":            map[string]string{"cleanup.policy": "compact"},
		}, base.Add(2*time.Second)),
		makeLogAt(t, CmdBrokerHeartbeat, map[string]interface{}{
			"id": 1,
			"replica_offsets": []map[string]interface{}{
				{"topic": "orders", "partition": 0, "offset": 42},
			},
		}, base.Add(3*time.Second)),
		makeLogAt(t, CmdJoinConsumerGroup, map[string]interface{}{
			"group_id": "g1", "member_id": "m1", "topics": []string{"orders"},
		}, base.Add(4*time.Second)),
		makeLogAt(t, CmdJoinConsumerGroup, map[string]interface{}{
			"group_id": "g1", "member_id": "m2", "topics": []string{"orders"},
		}, base.Add(5*time.Second)),
		makeLogAt(t, CmdHeartbeatGroup, map[string]interface{}{
			"group_id": "g1", "member_id": "m1",
		}, base.Add(25*time.Second)),
		// CleanInactive at base+40s evicts m2 (last seen at base+5s, timeout 30s) and keeps m1.
		makeLogAt(t, CmdCleanInactive, struct{}{}, base.Add(40*time.Second)),
	}

	f1 := NewFSM(time.Minute, 10)
	f1.SetGroupSessionTimeout(30 * time.Second)
	for _, l := range logs {
		if res := f1.Apply(l); res != nil {
			if err, ok := res.(error); ok && err != nil {
				t.Fatalf("f1 apply failed: %v", err)
			}
		}
	}

	// Sleep briefly so wall-clock time.Now() differs between f1 and f2.
	time.Sleep(15 * time.Millisecond)

	f2 := NewFSM(time.Minute, 10)
	f2.SetGroupSessionTimeout(30 * time.Second)
	for _, l := range logs {
		if res := f2.Apply(l); res != nil {
			if err, ok := res.(error); ok && err != nil {
				t.Fatalf("f2 apply failed: %v", err)
			}
		}
	}

	b1 := snapshotBytes(t, f1)
	b2 := snapshotBytes(t, f2)
	if !bytes.Equal(b1, b2) {
		t.Fatalf("non-deterministic FSM replay!\nf1=%s\nf2=%s", string(b1), string(b2))
	}

	// Also verify m2 was evicted and m1 owns all 4 partitions.
	meta := f1.GetMetadata(nil)
	cg := meta.ConsumerGroups["g1"]
	if len(cg.Members) != 1 || cg.Members["m1"] == nil {
		t.Fatalf("expected only m1 to remain after session timeout, got: %+v", cg.Members)
	}
	if len(cg.Assignments["m1"]) != 4 {
		t.Fatalf("expected m1 to take over all 4 partitions, got %d", len(cg.Assignments["m1"]))
	}
}

func TestFSM_ControlPlaneStores_SnapshotAndRestore(t *testing.T) {
	f1 := NewFSM(time.Minute, 10)

	reg1 := schemaregistry.NewRegistry()
	acl1 := auth.NewAclManager()
	dp1 := dataplane.NewStore("")
	xf1 := transform.NewEngine()
	cn1 := connect.NewManager()

	_ = f1.AttachStore(StoreSchemaRegistry, reg1)
	_ = f1.AttachStore(StoreAuth, acl1)
	_ = f1.AttachStore(StoreDataplane, dp1)
	_ = f1.AttachStore(StoreTransforms, xf1)
	_ = f1.AttachStore(StoreConnect, cn1)

	// Populate each store
	if _, _, err := reg1.RegisterSchema("orders-value", schemaregistry.TypeAvro, `{"type":"record","name":"Order","fields":[{"name":"id","type":"string"}]}`); err != nil {
		t.Fatalf("register schema: %v", err)
	}
	if err := acl1.SetUserPassword("admin", "admin123"); err != nil {
		t.Fatalf("set admin password: %v", err)
	}
	if err := acl1.AddRule(&auth.AclRule{
		ID: "acl-1", Principal: "User:bob", ResourceType: auth.ResourceTypeTopic,
		ResourceName: "orders", Operation: auth.OperationRead, Permission: auth.PermissionAllow,
	}); err != nil {
		t.Fatalf("add acl rule: %v", err)
	}
	rate := 1024.0
	if err := dp1.UpsertQuota(&dataplane.Quota{User: "bob", ProducerByteRate: &rate}); err != nil {
		t.Fatalf("upsert quota: %v", err)
	}
	if err := dp1.SetTopicCompression("orders", "zstd"); err != nil {
		t.Fatalf("set compression: %v", err)
	}
	if err := xf1.RegisterTransform(&transform.Transform{
		Name: "mask-pii", SourceTopic: "orders", TargetTopic: "orders-clean", Type: transform.TypeMaskPII,
	}); err != nil {
		t.Fatalf("register transform: %v", err)
	}
	if err := cn1.RegisterConnector(&connect.Connector{
		Name: "s3-sink", Class: "S3ArchivalSinkConnector", Topic: "orders",
		Config: map[string]string{"s3.bucket": "my-bucket"},
	}); err != nil {
		t.Fatalf("register connector: %v", err)
	}

	// Sync all 5 stores via CmdSyncStoreState
	syncStore := func(name string, st StateStore) {
		b, err := st.ExportState()
		if err != nil {
			t.Fatalf("export %s: %v", name, err)
		}
		applyCmd(t, f1, CmdSyncStoreState, map[string]interface{}{
			"store": name,
			"data":  json.RawMessage(b),
		})
	}
	syncStore(StoreSchemaRegistry, reg1)
	syncStore(StoreAuth, acl1)
	syncStore(StoreDataplane, dp1)
	syncStore(StoreTransforms, xf1)
	syncStore(StoreConnect, cn1)

	// Snapshot f1 and restore into fresh f2 with fresh stores attached.
	snapData := snapshotBytes(t, f1)

	f2 := NewFSM(time.Minute, 10)
	reg2 := schemaregistry.NewRegistry()
	acl2 := auth.NewAclManager()
	dp2 := dataplane.NewStore("")
	xf2 := transform.NewEngine()
	cn2 := connect.NewManager()

	if err := f2.Restore(io.NopCloser(bytes.NewReader(snapData))); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	// Attach AFTER Restore (mimics controller startup sequence)
	if err := f2.AttachStore(StoreSchemaRegistry, reg2); err != nil {
		t.Fatalf("attach schema registry: %v", err)
	}
	if err := f2.AttachStore(StoreAuth, acl2); err != nil {
		t.Fatalf("attach auth: %v", err)
	}
	if err := f2.AttachStore(StoreDataplane, dp2); err != nil {
		t.Fatalf("attach dataplane: %v", err)
	}
	if err := f2.AttachStore(StoreTransforms, xf2); err != nil {
		t.Fatalf("attach transforms: %v", err)
	}
	if err := f2.AttachStore(StoreConnect, cn2); err != nil {
		t.Fatalf("attach connect: %v", err)
	}

	// Verify all 5 stores hydrated properly
	if !reg2.HasSubject("orders-value") {
		t.Fatalf("schema registry not restored")
	}
	if _, err := acl2.Authenticate("admin", "admin123"); err != nil {
		t.Fatalf("auth password hash not restored: %v", err)
	}
	if !acl2.Authorize("User:bob", auth.ResourceTypeTopic, "orders", auth.OperationRead) {
		t.Fatalf("auth ACL rule not restored")
	}
	if dp2.TopicCompression()["orders"] != "zstd" || len(dp2.ListQuotas()) != 1 {
		t.Fatalf("dataplane store not restored: comp=%v quotas=%v", dp2.TopicCompression(), dp2.ListQuotas())
	}
	if _, err := xf2.GetTransform("mask-pii"); err != nil {
		t.Fatalf("transform not restored: %v", err)
	}
	if _, err := cn2.GetConnector("s3-sink"); err != nil {
		t.Fatalf("connector not restored: %v", err)
	}
}

func TestRaftControlPlaneStatePersistsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := appconfig.Default()
	cfg.NodeID = "node1"
	cfg.DataDir = dir
	cfg.Bootstrap = true
	cfg.Raft.HeartbeatTimeoutMs = 150
	cfg.Raft.ElectionTimeoutMs = 150
	cfg.Raft.LeaderLeaseTimeoutMs = 100
	cfg.Raft.CommitTimeoutMs = 20

	startNode := func() *RaftNode {
		cfg.RaftAddr = freeAddr(t)
		rn, err := NewRaftNode(cfg)
		if err != nil {
			t.Fatalf("NewRaftNode: %v", err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for rn.Raft.State() != raft.Leader && time.Now().Before(deadline) {
			time.Sleep(25 * time.Millisecond)
		}
		if rn.Raft.State() != raft.Leader {
			rn.Shutdown()
			t.Fatalf("node never became leader")
		}
		return rn
	}

	rn1 := startNode()
	reg1 := schemaregistry.NewRegistry()
	_, _, _ = reg1.RegisterSchema("events-value", schemaregistry.TypeJSON, `{"type":"object"}`)
	regBytes, _ := reg1.ExportState()
	if err := rn1.Propose(CmdSyncStoreState, map[string]interface{}{
		"store": StoreSchemaRegistry,
		"data":  json.RawMessage(regBytes),
	}); err != nil {
		t.Fatalf("Propose schema state: %v", err)
	}
	if err := rn1.Raft.Snapshot().Error(); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if err := rn1.Shutdown(); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}

	// Restart from durable BoltDB + snapshot dir
	rn2 := startNode()
	defer rn2.Shutdown()

	reg2 := schemaregistry.NewRegistry()
	if err := rn2.FSM.AttachStore(StoreSchemaRegistry, reg2); err != nil {
		t.Fatalf("AttachStore after restart: %v", err)
	}
	if !reg2.HasSubject("events-value") {
		t.Fatalf("expected events-value schema to persist across Raft restart")
	}
}
