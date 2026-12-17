package grpcserver

import (
	"context"
	"testing"
	"time"

	"github.com/gradientgeeks/aerostream/go-controller/pkg/consensus"
	pb "github.com/gradientgeeks/aerostream/go-controller/proto/aeromq"
)

func TestHeartbeatGroup_RejectsNonLeader(t *testing.T) {
	rn := newUnstartedRaftNode(t)
	srv := NewServer(rn, time.Hour)

	_, err := srv.HeartbeatGroup(context.Background(), &pb.HeartbeatGroupRequest{
		GroupId:      "g1",
		MemberId:     "m1",
		GenerationId: 1,
	})
	assertUnavailableNonLeaderError(t, err)
}

func TestHeartbeatGroup_PersistsLastSeenViaRaft(t *testing.T) {
	fsm := consensus.NewFSM(time.Minute, 10)
	rn := &consensus.RaftNode{FSM: fsm, NodeID: "test-leader"}
	srv := NewServer(rn, time.Hour)

	// Register broker, create topic, join group
	if _, err := srv.RegisterBroker(context.Background(), &pb.RegisterBrokerRequest{BrokerId: 1, Host: "127.0.0.1", DataPort: 9092}); err != nil {
		t.Fatalf("RegisterBroker: %v", err)
	}
	if _, err := srv.CreateTopic(context.Background(), &pb.CreateTopicRequest{Topic: "orders", Partitions: 2, ReplicationFactor: 1}); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
	joinResp, err := srv.JoinGroup(context.Background(), &pb.JoinGroupRequest{
		GroupId:  "cg-1",
		MemberId: "member-1",
		Topics:   []string{"orders"},
	})
	if err != nil {
		t.Fatalf("JoinGroup: %v", err)
	}

	before := fsm.GetMetadata(nil).ConsumerGroups["cg-1"].Members["member-1"].LastSeen
	time.Sleep(15 * time.Millisecond)

	// Matching generation -> OK and LastSeen must advance in FSM state
	hbResp, err := srv.HeartbeatGroup(context.Background(), &pb.HeartbeatGroupRequest{
		GroupId:      "cg-1",
		MemberId:     "member-1",
		GenerationId: joinResp.GenerationId,
	})
	if err != nil {
		t.Fatalf("HeartbeatGroup: %v", err)
	}
	if hbResp.Status != pb.HeartbeatGroupResponse_OK {
		t.Fatalf("expected OK, got %v", hbResp.Status)
	}

	after := fsm.GetMetadata(nil).ConsumerGroups["cg-1"].Members["member-1"].LastSeen
	if !after.After(before) {
		t.Fatalf("expected HeartbeatGroup to persist updated LastSeen in FSM (before=%v, after=%v)", before, after)
	}

	// Mismatched generation -> REBALANCE_IN_PROGRESS
	hbMismatch, err := srv.HeartbeatGroup(context.Background(), &pb.HeartbeatGroupRequest{
		GroupId:      "cg-1",
		MemberId:     "member-1",
		GenerationId: joinResp.GenerationId + 99,
	})
	if err != nil {
		t.Fatalf("HeartbeatGroup mismatch: %v", err)
	}
	if hbMismatch.Status != pb.HeartbeatGroupResponse_REBALANCE_IN_PROGRESS {
		t.Fatalf("expected REBALANCE_IN_PROGRESS, got %v", hbMismatch.Status)
	}

	// Unknown member -> UNKNOWN_MEMBER
	hbUnknown, err := srv.HeartbeatGroup(context.Background(), &pb.HeartbeatGroupRequest{
		GroupId:      "cg-1",
		MemberId:     "ghost-member",
		GenerationId: joinResp.GenerationId,
	})
	if err != nil {
		t.Fatalf("HeartbeatGroup unknown: %v", err)
	}
	if hbUnknown.Status != pb.HeartbeatGroupResponse_UNKNOWN_MEMBER {
		t.Fatalf("expected UNKNOWN_MEMBER, got %v", hbUnknown.Status)
	}
}
