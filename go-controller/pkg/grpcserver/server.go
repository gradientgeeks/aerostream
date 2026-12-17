package grpcserver

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/gradientgeeks/aerostream/go-controller/pkg/consensus"
	pb "github.com/gradientgeeks/aerostream/go-controller/proto/aeromq"
	"github.com/hashicorp/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Server struct {
	pb.UnimplementedControlServiceServer
	pb.UnimplementedDiscoveryServiceServer
	pb.UnimplementedAdminServiceServer
	RaftNode                 *consensus.RaftNode
	failureDetectionInterval time.Duration
	mu                       sync.Mutex
}

func NewServer(raftNode *consensus.RaftNode, failureDetectionInterval time.Duration) *Server {
	s := &Server{
		RaftNode:                 raftNode,
		failureDetectionInterval: failureDetectionInterval,
	}

	// Start background task to clean up inactive brokers and trigger broker-failover
	go s.startFailureDetection()

	return s
}

func (s *Server) startFailureDetection() {
	ticker := time.NewTicker(s.failureDetectionInterval)
	for range ticker.C {
		if s.RaftNode != nil && s.RaftNode.Raft != nil && s.RaftNode.Raft.State() == raft.Leader {
			_ = s.RaftNode.Propose(consensus.CmdCleanInactive, nil)
		}
	}
}

func generateMemberID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return fmt.Sprintf("member-%x", b)
}

func (s *Server) checkLeader() error {
	if s.RaftNode == nil {
		return status.Errorf(codes.Unavailable, "raft node not initialized")
	}
	if s.RaftNode.Raft == nil {
		return nil
	}
	if s.RaftNode.Raft.State() != raft.Leader {
		leaderAddr := s.RaftNode.Raft.Leader()
		return status.Errorf(codes.Unavailable, "node is not the cluster leader; current leader is: %s", leaderAddr)
	}
	return nil
}

// ControlService Implementation

func (s *Server) RegisterBroker(ctx context.Context, req *pb.RegisterBrokerRequest) (*pb.RegisterBrokerResponse, error) {
	if err := s.checkLeader(); err != nil {
		return nil, err
	}

	payload := struct {
		ID        uint32 `json:"id"`
		Host      string `json:"host"`
		Port      int32  `json:"port"`
		Rack      string `json:"rack"`
		KafkaPort int32  `json:"kafka_port"`
	}{
		ID:        req.BrokerId,
		Host:      req.Host,
		Port:      req.DataPort,
		Rack:      req.Rack,
		KafkaPort: req.KafkaPort,
	}

	err := s.RaftNode.Propose(consensus.CmdRegisterBroker, payload)
	if err != nil {
		return &pb.RegisterBrokerResponse{Success: false, Message: err.Error()}, nil
	}

	return &pb.RegisterBrokerResponse{
		Success: true,
		Message: "Broker registered successfully",
	}, nil
}

func (s *Server) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	if err := s.checkLeader(); err != nil {
		return nil, err
	}

	type ReplicaOffsetPayload struct {
		Topic     string `json:"topic"`
		Partition uint32 `json:"partition"`
		Offset    int64  `json:"offset"`
	}

	payload := struct {
		ID             uint32                 `json:"id"`
		ReplicaOffsets []ReplicaOffsetPayload `json:"replica_offsets"`
	}{
		ID:             req.BrokerId,
		ReplicaOffsets: make([]ReplicaOffsetPayload, 0, len(req.ReplicaOffsets)),
	}

	for _, ro := range req.ReplicaOffsets {
		payload.ReplicaOffsets = append(payload.ReplicaOffsets, ReplicaOffsetPayload{
			Topic:     ro.Topic,
			Partition: ro.Partition,
			Offset:    ro.Offset,
		})
	}

	err := s.RaftNode.Propose(consensus.CmdBrokerHeartbeat, payload)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "failed to apply heartbeat: %v", err)
	}

	// Read state to build the target assignments for this broker
	meta := s.RaftNode.FSM.GetMetadata(nil)

	assignedLeaders := []*pb.PartitionAssignment{}
	assignedFollowers := []*pb.PartitionAssignment{}

	for topicName, topicState := range meta.Topics {
		for pID, partition := range topicState.Partitions {
			if partition.LeaderID == req.BrokerId {
				assignedLeaders = append(assignedLeaders, &pb.PartitionAssignment{
					Topic:      topicName,
					Partition:  pID,
					LeaderId:   partition.LeaderID,
					ReplicaIds: partition.ReplicaIDs,
				})
			} else {
				// Check if broker is a replica/follower
				for _, repID := range partition.ReplicaIDs {
					if repID == req.BrokerId {
						assignedFollowers = append(assignedFollowers, &pb.PartitionAssignment{
							Topic:      topicName,
							Partition:  pID,
							LeaderId:   partition.LeaderID,
							ReplicaIds: partition.ReplicaIDs,
						})
						break
					}
				}
			}
		}
	}

	resp := &pb.HeartbeatResponse{
		Success:           true,
		AssignedLeaders:   assignedLeaders,
		AssignedFollowers: assignedFollowers,
	}
	addDataplaneConfig(resp)
	return resp, nil
}

// DiscoveryService Implementation

func (s *Server) GetMetadata(ctx context.Context, req *pb.MetadataRequest) (*pb.MetadataResponse, error) {
	// Reads don't necessarily need to go through Raft consensus log (local read is fine if we accept eventual consistency),
	// but we should verify we are leader or read from FSM directly.
	meta := s.RaftNode.FSM.GetMetadata(req.Topics)

	brokers := []*pb.BrokerInfo{}
	for _, b := range meta.Brokers {
		if b.Active {
			brokers = append(brokers, &pb.BrokerInfo{
				BrokerId:  b.ID,
				Host:      b.Host,
				Port:      b.Port,
				Rack:      b.Rack,
				KafkaPort: b.KafkaPort,
			})
		}
	}

	topics := []*pb.TopicMetadata{}
	for topicName, tState := range meta.Topics {
		pMetaList := []*pb.PartitionMetadata{}
		for pID, partition := range tState.Partitions {
			replicaOffsetsProto := make(map[uint32]int64)
			for rID, off := range partition.ReplicaOffsets {
				replicaOffsetsProto[rID] = off
			}
			pMetaList = append(pMetaList, &pb.PartitionMetadata{
				PartitionId:    pID,
				LeaderId:       partition.LeaderID,
				ReplicaIds:     partition.ReplicaIDs,
				Isr:            partition.ISR,
				HighWatermark:  partition.HighWatermark,
				ReplicaOffsets: replicaOffsetsProto,
			})
		}
		topics = append(topics, &pb.TopicMetadata{
			Topic:      topicName,
			Partitions: pMetaList,
			Configs:    tState.Configs,
		})
	}

	return &pb.MetadataResponse{
		Brokers: brokers,
		Topics:  topics,
	}, nil
}

func (s *Server) CreateTopic(ctx context.Context, req *pb.CreateTopicRequest) (*pb.CreateTopicResponse, error) {
	if err := s.checkLeader(); err != nil {
		return nil, err
	}

	payload := struct {
		Name              string              `json:"name"`
		Partitions        uint32              `json:"partitions"`
		ReplicationFactor uint32              `json:"replication_factor"`
		Configs           map[string]string   `json:"configs,omitempty"`
		Manual            map[uint32][]uint32 `json:"manual,omitempty"`
		FailIfExists      bool                `json:"fail_if_exists,omitempty"`
	}{
		Name:              req.Topic,
		Partitions:        req.Partitions,
		ReplicationFactor: req.ReplicationFactor,
		Configs:           req.Configs,
		FailIfExists:      req.FailIfExists,
	}
	if len(req.ManualAssignments) > 0 {
		payload.Manual = map[uint32][]uint32{}
		for _, a := range req.ManualAssignments {
			payload.Manual[a.Partition] = a.BrokerIds
		}
	}

	if req.ValidateOnly {
		meta := s.RaftNode.FSM.GetMetadata([]string{req.Topic})
		if _, exists := meta.Topics[req.Topic]; exists && req.FailIfExists {
			return &pb.CreateTopicResponse{Success: false, Message: "topic already exists", ErrorCode: consensus.ErrTopicAlreadyExists}, nil
		}
		return &pb.CreateTopicResponse{Success: true, Message: "validated"}, nil
	}

	err := s.RaftNode.Propose(consensus.CmdCreateTopic, payload)
	if err != nil {
		return &pb.CreateTopicResponse{Success: false, Message: err.Error(), ErrorCode: adminCode(err)}, nil
	}

	return &pb.CreateTopicResponse{
		Success: true,
		Message: fmt.Sprintf("Topic '%s' created successfully", req.Topic),
	}, nil
}

// adminCode extracts the Kafka error code from an FSM AdminError (or -1 UNKNOWN_SERVER_ERROR).
func adminCode(err error) int32 {
	var ae *consensus.AdminError
	if errors.As(err, &ae) {
		return ae.Code
	}
	return -1
}

func adminResp(err error) *pb.AdminResponse {
	if err != nil {
		return &pb.AdminResponse{Success: false, Message: err.Error(), ErrorCode: adminCode(err)}
	}
	return &pb.AdminResponse{Success: true}
}

// AdminService implementation (backs Kafka DeleteTopics / CreatePartitions / AlterConfigs / ElectLeaders).
// The Server type embeds UnimplementedAdminServiceServer so it can be registered directly.

func (s *Server) DeleteTopic(ctx context.Context, req *pb.DeleteTopicRequest) (*pb.AdminResponse, error) {
	if err := s.checkLeader(); err != nil {
		return nil, err
	}
	return adminResp(s.RaftNode.Propose(consensus.CmdDeleteTopic, map[string]string{"name": req.Topic})), nil
}

func (s *Server) CreatePartitions(ctx context.Context, req *pb.CreatePartitionsRequest) (*pb.AdminResponse, error) {
	if err := s.checkLeader(); err != nil {
		return nil, err
	}
	if req.ValidateOnly {
		meta := s.RaftNode.FSM.GetMetadata([]string{req.Topic})
		t, ok := meta.Topics[req.Topic]
		if !ok {
			return &pb.AdminResponse{Message: "unknown topic", ErrorCode: consensus.ErrUnknownTopicOrPartition}, nil
		}
		if req.NewTotal <= uint32(len(t.Partitions)) {
			return &pb.AdminResponse{Message: "invalid partition count", ErrorCode: consensus.ErrInvalidPartitions}, nil
		}
		return &pb.AdminResponse{Success: true}, nil
	}
	payload := struct {
		Name     string              `json:"name"`
		NewTotal uint32              `json:"new_total"`
		Manual   map[uint32][]uint32 `json:"manual,omitempty"`
	}{Name: req.Topic, NewTotal: req.NewTotal}
	if len(req.Assignments) > 0 {
		payload.Manual = map[uint32][]uint32{}
		for _, a := range req.Assignments {
			payload.Manual[a.Partition] = a.BrokerIds
		}
	}
	return adminResp(s.RaftNode.Propose(consensus.CmdCreatePartitions, payload)), nil
}

func (s *Server) AlterTopicConfigs(ctx context.Context, req *pb.AlterTopicConfigsRequest) (*pb.AdminResponse, error) {
	if err := s.checkLeader(); err != nil {
		return nil, err
	}
	if req.ValidateOnly {
		meta := s.RaftNode.FSM.GetMetadata([]string{req.Topic})
		if _, ok := meta.Topics[req.Topic]; !ok {
			return &pb.AdminResponse{Message: "unknown topic", ErrorCode: consensus.ErrUnknownTopicOrPartition}, nil
		}
		return &pb.AdminResponse{Success: true}, nil
	}
	payload := struct {
		Name       string            `json:"name"`
		Set        map[string]string `json:"set"`
		Delete     []string          `json:"delete"`
		ReplaceAll bool              `json:"replace_all"`
	}{req.Topic, req.Set, req.Delete, req.ReplaceAll}
	return adminResp(s.RaftNode.Propose(consensus.CmdAlterTopicConfig, payload)), nil
}

func (s *Server) ElectLeaders(ctx context.Context, req *pb.ElectLeadersRequest) (*pb.AdminResponse, error) {
	if err := s.checkLeader(); err != nil {
		return nil, err
	}
	payload := struct {
		Topic     string `json:"topic"`
		Partition uint32 `json:"partition"`
		Unclean   bool   `json:"unclean"`
	}{req.Topic, req.Partition, req.ElectionType == 1}
	return adminResp(s.RaftNode.Propose(consensus.CmdElectLeader, payload)), nil
}

func (s *Server) JoinGroup(ctx context.Context, req *pb.JoinGroupRequest) (*pb.JoinGroupResponse, error) {
	if err := s.checkLeader(); err != nil {
		return nil, err
	}

	memberID := req.MemberId
	if memberID == "" {
		memberID = generateMemberID()
	}

	payload := struct {
		GroupID  string   `json:"group_id"`
		MemberID string   `json:"member_id"`
		Topics   []string `json:"topics"`
	}{
		GroupID:  req.GroupId,
		MemberID: memberID,
		Topics:   req.Topics,
	}

	err := s.RaftNode.Propose(consensus.CmdJoinConsumerGroup, payload)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "rebalance/join group failed: %v", err)
	}

	// Fetch updated state
	meta := s.RaftNode.FSM.GetMetadata(nil)
	cg, exists := meta.ConsumerGroups[req.GroupId]
	if !exists {
		return nil, status.Errorf(codes.Internal, "group not found after join proposal")
	}

	// Build assignment list
	assignments := []*pb.PartitionAssignment{}
	if pts, ok := cg.Assignments[memberID]; ok {
		for _, pt := range pts {
			// Find partition leader details
			leaderID := uint32(0)
			replicaIDs := []uint32{}
			if tState, ok := meta.Topics[pt.Topic]; ok {
				if pState, ok := tState.Partitions[pt.Partition]; ok {
					leaderID = pState.LeaderID
					replicaIDs = pState.ReplicaIDs
				}
			}
			assignments = append(assignments, &pb.PartitionAssignment{
				Topic:      pt.Topic,
				Partition:  pt.Partition,
				LeaderId:   leaderID,
				ReplicaIds: replicaIDs,
			})
		}
	}

	return &pb.JoinGroupResponse{
		MemberId:     memberID,
		GenerationId: cg.Generation,
		Assignments:  assignments,
	}, nil
}

func (s *Server) HeartbeatGroup(ctx context.Context, req *pb.HeartbeatGroupRequest) (*pb.HeartbeatGroupResponse, error) {
	if err := s.checkLeader(); err != nil {
		return nil, err
	}

	payload := struct {
		GroupID  string `json:"group_id"`
		MemberID string `json:"member_id"`
	}{
		GroupID:  req.GroupId,
		MemberID: req.MemberId,
	}

	if err := s.RaftNode.Propose(consensus.CmdHeartbeatGroup, payload); err != nil {
		var ae *consensus.AdminError
		if errors.As(err, &ae) && ae.Code == consensus.ErrUnknownMemberID {
			return &pb.HeartbeatGroupResponse{Status: pb.HeartbeatGroupResponse_UNKNOWN_MEMBER}, nil
		}
		return nil, status.Errorf(codes.Internal, "failed to apply group heartbeat: %v", err)
	}

	meta := s.RaftNode.FSM.GetMetadata(nil)
	cg, exists := meta.ConsumerGroups[req.GroupId]
	if !exists {
		return &pb.HeartbeatGroupResponse{Status: pb.HeartbeatGroupResponse_UNKNOWN_MEMBER}, nil
	}
	if _, exists := cg.Members[req.MemberId]; !exists {
		return &pb.HeartbeatGroupResponse{Status: pb.HeartbeatGroupResponse_UNKNOWN_MEMBER}, nil
	}

	if cg.Generation != req.GenerationId {
		return &pb.HeartbeatGroupResponse{Status: pb.HeartbeatGroupResponse_REBALANCE_IN_PROGRESS}, nil
	}

	return &pb.HeartbeatGroupResponse{Status: pb.HeartbeatGroupResponse_OK}, nil
}

func (s *Server) CommitOffsets(ctx context.Context, req *pb.CommitOffsetsRequest) (*pb.CommitOffsetsResponse, error) {
	if err := s.checkLeader(); err != nil {
		return nil, err
	}

	for _, offset := range req.Offsets {
		payload := struct {
			GroupID   string `json:"group_id"`
			Topic     string `json:"topic"`
			Partition uint32 `json:"partition"`
			Offset    int64  `json:"offset"`
		}{
			GroupID:   req.GroupId,
			Topic:     offset.Topic,
			Partition: offset.Partition,
			Offset:    offset.Offset,
		}

		err := s.RaftNode.Propose(consensus.CmdCommitOffset, payload)
		if err != nil {
			return &pb.CommitOffsetsResponse{Success: false}, nil
		}
	}

	return &pb.CommitOffsetsResponse{Success: true}, nil
}

// ensureOffsetsReadable ensures Raft FSM replay has finished before answering offset fetches.
func (s *Server) ensureOffsetsReadable() error {
	if s.RaftNode.Raft.Leader() == "" {
		return status.Errorf(codes.Unavailable, "no cluster leader elected yet; committed offsets not available")
	}
	if s.RaftNode.Raft.State() == raft.Leader {
		if err := s.RaftNode.Raft.Barrier(2 * time.Second).Error(); err != nil {
			return status.Errorf(codes.Unavailable, "controller state not caught up: %v", err)
		}
	}
	return nil
}

func (s *Server) FetchOffsets(ctx context.Context, req *pb.FetchOffsetsRequest) (*pb.FetchOffsetsResponse, error) {
	if err := s.ensureOffsetsReadable(); err != nil {
		return nil, err
	}
	offsets := []*pb.TopicPartitionOffset{}

	for _, topic := range req.Topics {
		// Fetch metadata for partitions
		meta := s.RaftNode.FSM.GetMetadata([]string{topic})
		tState, exists := meta.Topics[topic]
		if !exists {
			continue
		}

		for pID := range tState.Partitions {
			// Returned as committed. It must not be clamped to the controller's high-watermark: that value is 0
			// after a restart until the broker reports replica offsets, which turned every committed offset into
			// 0 (a full reprocess). An out-of-range offset is handled by the consumer's auto.offset.reset on Fetch.
			offsetVal := s.RaftNode.FSM.GetOffset(req.GroupId, topic, pID)
			offsets = append(offsets, &pb.TopicPartitionOffset{
				Topic:     topic,
				Partition: pID,
				Offset:    offsetVal,
			})
		}
	}

	return &pb.FetchOffsetsResponse{Offsets: offsets}, nil
}
