package consensus

import (
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gradientgeeks/aerostream/go-controller/pkg/placement"
	"github.com/hashicorp/raft"
)

// PartitionTopic represents a topic-partition pair
type PartitionTopic struct {
	Topic     string `json:"topic"`
	Partition uint32 `json:"partition"`
}

// BrokerStatus tracks active brokers
type BrokerStatus struct {
	ID       uint32    `json:"id"`
	Host     string    `json:"host"`
	Port     int32     `json:"port"`
	LastSeen time.Time `json:"last_seen"`
	Active   bool      `json:"active"`
	// Rack is the broker.rack label (empty = none). KafkaPort is the Kafka wire-protocol port.
	Rack      string `json:"rack,omitempty"`
	KafkaPort int32  `json:"kafka_port,omitempty"`
}

// PartitionState tracks partition leader and replicas
type PartitionState struct {
	PartitionID    uint32           `json:"partition_id"`
	LeaderID       uint32           `json:"leader_id"`
	ReplicaIDs     []uint32         `json:"replica_ids"`
	ISR            []uint32         `json:"isr"`
	HighWatermark  int64            `json:"high_watermark"`
	ReplicaOffsets map[uint32]int64 `json:"replica_offsets"` // key: broker_id -> offset
}

// TopicState tracks topic metadata
type TopicState struct {
	Name       string                     `json:"name"`
	Partitions map[uint32]*PartitionState `json:"partitions"`
	// Configs holds per-topic config overrides (Kafka DescribeConfigs/AlterConfigs).
	Configs map[string]string `json:"configs,omitempty"`
}

// GroupMember tracks a consumer in a consumer group
type GroupMember struct {
	ID                 string           `json:"id"`
	Topics             []string         `json:"topics"`
	LastSeen           time.Time        `json:"last_seen"`
	ClientHost         string           `json:"client_host,omitempty"`
	UserAgent          string           `json:"user_agent,omitempty"`
	AssignedPartitions []PartitionTopic `json:"assigned_partitions"`
	RevokingPartitions []PartitionTopic `json:"revoking_partitions"`
}

// ConsumerGroupState tracks consumer group state
type ConsumerGroupState struct {
	GroupID           string                      `json:"group_id"`
	Protocol          string                      `json:"protocol"`
	State             string                      `json:"state"`
	Generation        uint32                      `json:"generation"`
	LeaderID          string                      `json:"leader_id"`
	RebalanceCount    int64                       `json:"rebalance_count"`
	LastRebalanceTime time.Time                   `json:"last_rebalance_time"`
	Members           map[string]*GroupMember     `json:"members"`
	Assignments       map[string][]PartitionTopic `json:"assignments"` // key: member_id
}

// StateStore represents a control-plane subsystem whose state is replicated
// through Raft and persisted in Raft snapshots.
type StateStore interface {
	ExportState() ([]byte, error)
	ImportState(data []byte) error
}

// Well-known control-plane store names persisted in Raft FSM state.
const (
	StoreSchemaRegistry = "schema_registry"
	StoreAuth           = "auth"
	StoreDataplane      = "dataplane"
	StoreTransforms     = "transforms"
	StoreConnect        = "connect"
)

// ClusterState is the state replicated by Raft
type ClusterState struct {
	Brokers        map[uint32]*BrokerStatus       `json:"brokers"`
	Topics         map[string]*TopicState         `json:"topics"`
	ConsumerGroups map[string]*ConsumerGroupState `json:"consumer_groups"`
	Offsets        map[string]int64               `json:"offsets"` // key: "group_id/topic/partition" (see offsetKey)

	// Replicated control-plane store states
	SchemaRegistryState json.RawMessage `json:"schema_registry_state,omitempty"`
	AuthState           json.RawMessage `json:"auth_state,omitempty"`
	DataplaneState      json.RawMessage `json:"dataplane_state,omitempty"`
	TransformsState     json.RawMessage `json:"transforms_state,omitempty"`
	ConnectState        json.RawMessage `json:"connect_state,omitempty"`
}

// FSM implements raft.FSM
type FSM struct {
	mu     sync.RWMutex
	state  ClusterState
	stores map[string]StateStore

	// Cluster tunables (sourced from config).
	brokerInactiveTimeout time.Duration
	groupSessionTimeout   time.Duration
	replicaLagTolerance   int64
}

// NewFSM constructs the cluster state machine. brokerInactiveTimeout is the
// window after which a silent broker is marked inactive; replicaLagTolerance
// is the max offset lag for a replica to stay in the ISR.
func NewFSM(brokerInactiveTimeout time.Duration, replicaLagTolerance int64) *FSM {
	return &FSM{
		state: ClusterState{
			Brokers:        make(map[uint32]*BrokerStatus),
			Topics:         make(map[string]*TopicState),
			ConsumerGroups: make(map[string]*ConsumerGroupState),
			Offsets:        make(map[string]int64),
		},
		stores:                make(map[string]StateStore),
		brokerInactiveTimeout: brokerInactiveTimeout,
		groupSessionTimeout:   30 * time.Second,
		replicaLagTolerance:   replicaLagTolerance,
	}
}

// SetGroupSessionTimeout sets the timeout after which silent consumer group
// members are evicted during CmdCleanInactive.
func (f *FSM) SetGroupSessionTimeout(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if d > 0 {
		f.groupSessionTimeout = d
	}
}

// AttachStore binds a live control-plane store to the FSM so that Raft log
// applications and snapshot restores automatically hydrate it. If the FSM
// already holds persisted state for name (e.g. from startup log replay or
// snapshot restore), it is immediately imported into store.
func (f *FSM) AttachStore(name string, store StateStore) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.stores == nil {
		f.stores = make(map[string]StateStore)
	}
	if store == nil {
		delete(f.stores, name)
		return nil
	}
	f.stores[name] = store
	if data := f.getStoreStateLocked(name); len(data) > 0 {
		return store.ImportState(data)
	}
	return nil
}

func (f *FSM) getStoreStateLocked(name string) json.RawMessage {
	switch name {
	case StoreSchemaRegistry:
		return f.state.SchemaRegistryState
	case StoreAuth:
		return f.state.AuthState
	case StoreDataplane:
		return f.state.DataplaneState
	case StoreTransforms:
		return f.state.TransformsState
	case StoreConnect:
		return f.state.ConnectState
	default:
		return nil
	}
}

func (f *FSM) setStoreStateLocked(name string, data json.RawMessage) bool {
	cp := append(json.RawMessage(nil), data...)
	switch name {
	case StoreSchemaRegistry:
		f.state.SchemaRegistryState = cp
	case StoreAuth:
		f.state.AuthState = cp
	case StoreDataplane:
		f.state.DataplaneState = cp
	case StoreTransforms:
		f.state.TransformsState = cp
	case StoreConnect:
		f.state.ConnectState = cp
	default:
		return false
	}
	return true
}

func (f *FSM) hydrateAttachedStoresLocked() error {
	var firstErr error
	for _, name := range []string{StoreSchemaRegistry, StoreAuth, StoreDataplane, StoreTransforms, StoreConnect} {
		store, ok := f.stores[name]
		if !ok || store == nil {
			continue
		}
		if data := f.getStoreStateLocked(name); len(data) > 0 {
			if err := store.ImportState(data); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// Command types
const (
	CmdRegisterBroker    = "register_broker"
	CmdBrokerHeartbeat   = "broker_heartbeat"
	CmdCreateTopic       = "create_topic"
	CmdAssignPartitions  = "assign_partitions"
	CmdJoinConsumerGroup = "join_consumer_group"
	CmdHeartbeatGroup    = "heartbeat_group"
	CmdRebalanceGroup    = "rebalance_group"
	CmdCommitOffset      = "commit_offset"
	CmdCleanInactive     = "clean_inactive"
	CmdDrainBroker       = "drain_broker"

	// Topology / admin (stream C)
	CmdDeleteTopic      = "delete_topic"
	CmdCreatePartitions = "create_partitions"
	CmdAlterTopicConfig = "alter_topic_config"
	CmdElectLeader      = "elect_leader"

	// Control-plane store replication
	CmdSyncStoreState = "sync_store_state"
)

// AdminError is returned from Apply for admin commands; Code is the Kafka protocol error code.
type AdminError struct {
	Code int32
	Msg  string
}

func (e *AdminError) Error() string { return e.Msg }

// Kafka error codes used by admin commands.
const (
	ErrUnknownTopicOrPartition int32 = 3
	ErrUnknownMemberID         int32 = 25
	ErrTopicAlreadyExists      int32 = 36
	ErrInvalidPartitions       int32 = 37
	ErrInvalidReplicaAssign    int32 = 39
	ErrInvalidConfig           int32 = 40
	ErrInvalidRequest          int32 = 42
	ErrElectionNotNeeded       int32 = 84
	ErrEligibleLeadersNA       int32 = 83
)

type Command struct {
	Op      string          `json:"op"`
	Payload json.RawMessage `json:"payload"`
	// Timestamp is the leader-stamped Unix timestamp in nanoseconds for deterministic FSM replay.
	// When 0 (legacy logs or direct test calls), cmdTime falls back safely to time.Now().UTC().
	Timestamp int64 `json:"timestamp,omitempty"`
}

func cmdTime(ts int64) time.Time {
	if ts > 0 {
		return time.Unix(0, ts).UTC()
	}
	return time.Now().UTC()
}

// offsetKey formats the composite map key for consumer group partition offsets.
func offsetKey(groupID, topic string, partition uint32) string {
	return fmt.Sprintf("%s/%s/%d", groupID, topic, partition)
}

func (f *FSM) Apply(log *raft.Log) interface{} {
	var cmd Command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		return err
	}

	now := cmdTime(cmd.Timestamp)

	f.mu.Lock()
	defer f.mu.Unlock()

	switch cmd.Op {
	case CmdRegisterBroker:
		var payload struct {
			ID        uint32 `json:"id"`
			Host      string `json:"host"`
			Port      int32  `json:"port"`
			Rack      string `json:"rack"`
			KafkaPort int32  `json:"kafka_port"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			f.state.Brokers[payload.ID] = &BrokerStatus{
				ID:        payload.ID,
				Host:      payload.Host,
				Port:      payload.Port,
				LastSeen:  now,
				Active:    true,
				Rack:      payload.Rack,
				KafkaPort: payload.KafkaPort,
			}
			f.reelectLeaderless(payload.ID)
		}

	case CmdBrokerHeartbeat:
		var payload struct {
			ID             uint32 `json:"id"`
			ReplicaOffsets []struct {
				Topic     string `json:"topic"`
				Partition uint32 `json:"partition"`
				Offset    int64  `json:"offset"`
			} `json:"replica_offsets"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			if broker, exists := f.state.Brokers[payload.ID]; exists {
				broker.LastSeen = now
				broker.Active = true
				f.reelectLeaderless(payload.ID)
			}
			// Update replica offsets
			for _, ro := range payload.ReplicaOffsets {
				if topicState, exists := f.state.Topics[ro.Topic]; exists {
					if partitionState, exists := topicState.Partitions[ro.Partition]; exists {
						if partitionState.ReplicaOffsets == nil {
							partitionState.ReplicaOffsets = make(map[uint32]int64)
						}
						partitionState.ReplicaOffsets[payload.ID] = ro.Offset
					}
				}
			}
			f.updateISRAndHW(now)
		}

	case CmdDrainBroker:
		var payload struct {
			ID uint32 `json:"id"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			if broker, exists := f.state.Brokers[payload.ID]; exists {
				broker.Active = false
			}
			activeBrokers := f.getActiveBrokerIDs()
			for _, topic := range f.state.Topics {
				for _, partition := range topic.Partitions {
					// 1. Leader migration if leader was the draining broker
					if partition.LeaderID == payload.ID {
						newLeader := uint32(0)
						for _, rID := range partition.ISR {
							if rID != payload.ID {
								newLeader = rID
								break
							}
						}
						if newLeader == 0 && len(activeBrokers) > 0 {
							newLeader = activeBrokers[0]
						}
						partition.LeaderID = newLeader
					}

					// 2. Remove from ReplicaIDs and replace if possible
					newReplicas := make([]uint32, 0, len(partition.ReplicaIDs))
					hadReplica := false
					for _, rID := range partition.ReplicaIDs {
						if rID != payload.ID {
							newReplicas = append(newReplicas, rID)
						} else {
							hadReplica = true
						}
					}
					if hadReplica {
						for _, abID := range activeBrokers {
							alreadyIn := false
							for _, rID := range newReplicas {
								if rID == abID {
									alreadyIn = true
									break
								}
							}
							if !alreadyIn {
								newReplicas = append(newReplicas, abID)
								break
							}
						}
					}
					partition.ReplicaIDs = newReplicas

					// 3. Remove from ISR and offsets
					newISR := make([]uint32, 0, len(partition.ISR))
					for _, isrID := range partition.ISR {
						if isrID != payload.ID {
							newISR = append(newISR, isrID)
						}
					}
					partition.ISR = newISR
					if partition.ReplicaOffsets != nil {
						delete(partition.ReplicaOffsets, payload.ID)
					}
				}
			}
			f.updateISRAndHW(now)
		}

	case CmdCreateTopic:
		var payload struct {
			Name              string              `json:"name"`
			Partitions        uint32              `json:"partitions"`
			ReplicationFactor uint32              `json:"replication_factor"`
			Configs           map[string]string   `json:"configs,omitempty"`
			Manual            map[uint32][]uint32 `json:"manual,omitempty"`
			FailIfExists      bool                `json:"fail_if_exists,omitempty"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			if _, exists := f.state.Topics[payload.Name]; exists {
				if payload.FailIfExists {
					return &AdminError{Code: ErrTopicAlreadyExists, Msg: fmt.Sprintf("Topic '%s' already exists.", payload.Name)}
				}
				break
			}
			topic := &TopicState{
				Name:       payload.Name,
				Partitions: make(map[uint32]*PartitionState),
			}
			if len(payload.Configs) > 0 {
				topic.Configs = make(map[string]string, len(payload.Configs))
				for k, v := range payload.Configs {
					topic.Configs[k] = v
				}
			}

			var assignment [][]uint32
			if len(payload.Manual) > 0 {
				known := map[uint32]bool{}
				for _, id := range f.getActiveBrokerIDs() {
					known[id] = true
				}
				assignment = make([][]uint32, len(payload.Manual))
				for pid, reps := range payload.Manual {
					if int(pid) >= len(assignment) {
						return &AdminError{Code: ErrInvalidReplicaAssign, Msg: "manual assignment partitions must be contiguous from 0"}
					}
					if err := placement.ValidateManual(reps, known); err != nil {
						return &AdminError{Code: ErrInvalidReplicaAssign, Msg: err.Error()}
					}
					assignment[pid] = reps
				}
				payload.Partitions = uint32(len(assignment))
			} else {
				assignment, _ = placement.Assign(f.placementBrokers(), 0, int(payload.Partitions), int(payload.ReplicationFactor))
			}

			for i := uint32(0); i < payload.Partitions; i++ {
				replicas := assignment[i]
				leaderID := uint32(0)
				if len(replicas) > 0 {
					leaderID = replicas[0]
				}
				topic.Partitions[i] = &PartitionState{
					PartitionID:    i,
					LeaderID:       leaderID,
					ReplicaIDs:     replicas,
					ISR:            append([]uint32(nil), replicas...),
					HighWatermark:  0,
					ReplicaOffsets: make(map[uint32]int64),
				}
				for _, rID := range replicas {
					topic.Partitions[i].ReplicaOffsets[rID] = 0
				}
			}
			f.state.Topics[payload.Name] = topic
			f.updateISRAndHW(now)
		}

	case CmdAssignPartitions:
		var payload struct {
			Topic      string                     `json:"topic"`
			Partitions map[uint32]*PartitionState `json:"partitions"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			t, exists := f.state.Topics[payload.Topic]
			if !exists {
				return &AdminError{Code: ErrUnknownTopicOrPartition, Msg: fmt.Sprintf("This server does not host topic '%s'.", payload.Topic)}
			}
			for pID, pState := range payload.Partitions {
				if pState == nil {
					continue
				}
				cp := *pState
				cp.PartitionID = pID
				if cp.LeaderID == 0 && len(cp.ReplicaIDs) > 0 {
					cp.LeaderID = cp.ReplicaIDs[0]
				}
				if len(cp.ISR) == 0 && len(cp.ReplicaIDs) > 0 {
					cp.ISR = append([]uint32(nil), cp.ReplicaIDs...)
				}
				if cp.ReplicaOffsets == nil {
					cp.ReplicaOffsets = make(map[uint32]int64)
				}
				for _, rID := range cp.ReplicaIDs {
					if _, ok := cp.ReplicaOffsets[rID]; !ok {
						cp.ReplicaOffsets[rID] = 0
					}
				}
				t.Partitions[pID] = &cp
			}
			f.updateISRAndHW(now)
		}

	case CmdJoinConsumerGroup:
		var payload struct {
			GroupID    string   `json:"group_id"`
			MemberID   string   `json:"member_id"`
			Topics     []string `json:"topics"`
			ClientHost string   `json:"client_host,omitempty"`
			UserAgent  string   `json:"user_agent,omitempty"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			g, exists := f.state.ConsumerGroups[payload.GroupID]
			if !exists {
				g = &ConsumerGroupState{
					GroupID:           payload.GroupID,
					Protocol:          "COOPERATIVE_STICKY",
					State:             "STABLE",
					Generation:        0,
					Members:           make(map[string]*GroupMember),
					Assignments:       make(map[string][]PartitionTopic),
					LastRebalanceTime: now,
				}
				f.state.ConsumerGroups[payload.GroupID] = g
			}

			m, mExists := g.Members[payload.MemberID]
			if !mExists {
				m = &GroupMember{
					ID:                 payload.MemberID,
					Topics:             payload.Topics,
					LastSeen:           now,
					ClientHost:         payload.ClientHost,
					UserAgent:          payload.UserAgent,
					AssignedPartitions: make([]PartitionTopic, 0),
					RevokingPartitions: make([]PartitionTopic, 0),
				}
				g.Members[payload.MemberID] = m
			} else {
				m.Topics = payload.Topics
				m.LastSeen = now
				if payload.ClientHost != "" {
					m.ClientHost = payload.ClientHost
				}
				if payload.UserAgent != "" {
					m.UserAgent = payload.UserAgent
				}
			}

			// Trigger a rebalance!
			f.rebalanceGroup(g, now)
		}

	case CmdHeartbeatGroup:
		var payload struct {
			GroupID  string `json:"group_id"`
			MemberID string `json:"member_id"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			g, exists := f.state.ConsumerGroups[payload.GroupID]
			if !exists {
				return &AdminError{Code: ErrUnknownMemberID, Msg: fmt.Sprintf("consumer group %q not found", payload.GroupID)}
			}
			m, exists := g.Members[payload.MemberID]
			if !exists {
				return &AdminError{Code: ErrUnknownMemberID, Msg: fmt.Sprintf("member %q not found in group %q", payload.MemberID, payload.GroupID)}
			}
			m.LastSeen = now
		}

	case CmdRebalanceGroup:
		var payload struct {
			GroupID string `json:"group_id"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			if g, exists := f.state.ConsumerGroups[payload.GroupID]; exists {
				f.rebalanceGroup(g, now)
			}
		}

	case CmdCommitOffset:
		var payload struct {
			GroupID   string `json:"group_id"`
			Topic     string `json:"topic"`
			Partition uint32 `json:"partition"`
			Offset    int64  `json:"offset"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			key := offsetKey(payload.GroupID, payload.Topic, payload.Partition)
			f.state.Offsets[key] = payload.Offset
		}

	case CmdDeleteTopic:
		var payload struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			if _, ok := f.state.Topics[payload.Name]; !ok {
				return &AdminError{Code: ErrUnknownTopicOrPartition, Msg: fmt.Sprintf("This server does not host topic '%s'.", payload.Name)}
			}
			delete(f.state.Topics, payload.Name)
			mid := "/" + payload.Name + "/"
			for k := range f.state.Offsets {
				if strings.Contains(k, mid) {
					delete(f.state.Offsets, k)
				}
			}
			for _, g := range f.state.ConsumerGroups {
				for id, pts := range g.Assignments {
					g.Assignments[id] = filterTopic(pts, payload.Name)
				}
			}
		}

	case CmdCreatePartitions:
		var payload struct {
			Name     string              `json:"name"`
			NewTotal uint32              `json:"new_total"`
			Manual   map[uint32][]uint32 `json:"manual,omitempty"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			return f.applyCreatePartitions(payload.Name, payload.NewTotal, payload.Manual, now)
		}

	case CmdAlterTopicConfig:
		var payload struct {
			Name       string            `json:"name"`
			Set        map[string]string `json:"set"`
			Delete     []string          `json:"delete"`
			ReplaceAll bool              `json:"replace_all"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			t, ok := f.state.Topics[payload.Name]
			if !ok {
				return &AdminError{Code: ErrUnknownTopicOrPartition, Msg: fmt.Sprintf("This server does not host topic '%s'.", payload.Name)}
			}
			if payload.ReplaceAll || t.Configs == nil {
				t.Configs = map[string]string{}
			}
			for _, k := range payload.Delete {
				delete(t.Configs, k)
			}
			for k, v := range payload.Set {
				t.Configs[k] = v
			}
		}

	case CmdElectLeader:
		var payload struct {
			Topic     string `json:"topic"`
			Partition uint32 `json:"partition"`
			Unclean   bool   `json:"unclean"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err == nil {
			return f.applyElectLeader(payload.Topic, payload.Partition, payload.Unclean, now)
		}

	case CmdCleanInactive:
		// Clean inactive brokers (in deterministic broker ID order) and trigger failover.
		brokerIDs := make([]uint32, 0, len(f.state.Brokers))
		for id := range f.state.Brokers {
			brokerIDs = append(brokerIDs, id)
		}
		sort.Slice(brokerIDs, func(i, j int) bool { return brokerIDs[i] < brokerIDs[j] })
		for _, id := range brokerIDs {
			broker := f.state.Brokers[id]
			if broker.Active && now.Sub(broker.LastSeen) > f.brokerInactiveTimeout {
				broker.Active = false
				f.handleBrokerFailure(broker.ID)
			}
		}

		// Evict stale consumer group members past groupSessionTimeout and rebalance.
		if f.groupSessionTimeout > 0 {
			groupIDs := make([]string, 0, len(f.state.ConsumerGroups))
			for gid := range f.state.ConsumerGroups {
				groupIDs = append(groupIDs, gid)
			}
			sort.Strings(groupIDs)
			for _, gid := range groupIDs {
				g := f.state.ConsumerGroups[gid]
				evicted := false
				for mID, m := range g.Members {
					if !m.LastSeen.IsZero() && now.Sub(m.LastSeen) > f.groupSessionTimeout {
						delete(g.Members, mID)
						delete(g.Assignments, mID)
						evicted = true
					}
				}
				if evicted {
					f.rebalanceGroup(g, now)
				}
			}
		}

		f.updateISRAndHW(now)

	case CmdSyncStoreState:
		var payload struct {
			Store string          `json:"store"`
			Data  json.RawMessage `json:"data"`
		}
		if err := json.Unmarshal(cmd.Payload, &payload); err != nil {
			return err
		}
		if !f.setStoreStateLocked(payload.Store, payload.Data) {
			return fmt.Errorf("unknown control-plane store %q", payload.Store)
		}
		if store, ok := f.stores[payload.Store]; ok && store != nil {
			if err := store.ImportState(payload.Data); err != nil {
				return err
			}
		}
	}

	return nil
}

func (f *FSM) updateISRAndHW(now time.Time) {
	for _, topic := range f.state.Topics {
		for _, partition := range topic.Partitions {
			leaderID := partition.LeaderID

			if partition.ReplicaOffsets == nil {
				partition.ReplicaOffsets = make(map[uint32]int64)
			}

			leaderOffset := int64(0)
			if val, ok := partition.ReplicaOffsets[leaderID]; ok {
				leaderOffset = val
			}

			newISR := []uint32{}
			leaderBroker, leaderExists := f.state.Brokers[leaderID]
			if leaderExists && leaderBroker.Active && now.Sub(leaderBroker.LastSeen) <= f.brokerInactiveTimeout {
				newISR = append(newISR, leaderID)
			}

			for _, rID := range partition.ReplicaIDs {
				if rID == leaderID {
					continue
				}
				broker, exists := f.state.Brokers[rID]
				if !exists || !broker.Active || now.Sub(broker.LastSeen) > f.brokerInactiveTimeout {
					continue
				}
				offset := partition.ReplicaOffsets[rID]
				lag := leaderOffset - offset
				if lag <= f.replicaLagTolerance {
					newISR = append(newISR, rID)
				}
			}

			partition.ISR = newISR

			if len(newISR) > 0 {
				var minOffset int64
				for i, rID := range newISR {
					off := partition.ReplicaOffsets[rID]
					if i == 0 || off < minOffset {
						minOffset = off
					}
				}
				partition.HighWatermark = minOffset
			} else {
				partition.HighWatermark = 0
			}
		}
	}
}

func (f *FSM) getActiveBrokerIDs() []uint32 {
	ids := []uint32{}
	for id, b := range f.state.Brokers {
		if b.Active {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// electLeader selects a new partition leader from in-sync replicas with highest offset.
// Falls back to live replicas if necessary; returns 0 if no candidate exists.
func (f *FSM) electLeader(p *PartitionState, exclude uint32) uint32 {
	live := func(id uint32) bool {
		b, ok := f.state.Brokers[id]
		return ok && b.Active && id != exclude
	}
	isReplica := func(id uint32) bool {
		for _, r := range p.ReplicaIDs {
			if r == id {
				return true
			}
		}
		return false
	}
	best, bestOff := uint32(0), int64(-1)
	pick := func(ids []uint32, needReplica bool) {
		for _, id := range ids {
			if !live(id) || (needReplica && !isReplica(id)) {
				continue
			}
			if off := p.ReplicaOffsets[id]; off > bestOff {
				best, bestOff = id, off
			}
		}
	}
	pick(p.ISR, true)
	if best == 0 {
		pick(p.ReplicaIDs, false)
	}
	return best
}

// reelectLeaderless gives a leader to partitions that have none (or whose leader is down) once one of their
// replicas is live again.
func (f *FSM) reelectLeaderless(brokerID uint32) {
	for _, topic := range f.state.Topics {
		for _, p := range topic.Partitions {
			if b, ok := f.state.Brokers[p.LeaderID]; p.LeaderID != 0 && ok && b.Active {
				continue
			}
			for _, r := range p.ReplicaIDs {
				if r == brokerID {
					if l := f.electLeader(p, 0); l != 0 {
						p.LeaderID = l
					}
					break
				}
			}
		}
	}
}

func (f *FSM) handleBrokerFailure(failedID uint32) {
	// Find all partitions where this broker was leader, and assign a new leader
	activeBrokers := f.getActiveBrokerIDs()
	if len(activeBrokers) == 0 {
		return // No active brokers to failover to!
	}

	for _, topic := range f.state.Topics {
		for _, partition := range topic.Partitions {
			if partition.LeaderID == failedID {
				// Never a broker that holds no copy of the partition. With no live replica the partition is left
				// leaderless (clients see LEADER_NOT_AVAILABLE) until a replica registers again.
				partition.LeaderID = f.electLeader(partition, failedID)
			}
		}
	}
}

func (f *FSM) rebalanceGroup(g *ConsumerGroupState, now time.Time) {
	if g == nil {
		return
	}
	g.Protocol = "COOPERATIVE_STICKY"
	g.State = "STABLE"
	g.Generation++
	g.RebalanceCount++
	g.LastRebalanceTime = now

	if g.Members == nil {
		g.Members = make(map[string]*GroupMember)
	}
	if g.Assignments == nil {
		g.Assignments = make(map[string][]PartitionTopic)
	}

	// Deterministic member IDs
	memberIDs := make([]string, 0, len(g.Members))
	for mID := range g.Members {
		memberIDs = append(memberIDs, mID)
	}
	sort.Strings(memberIDs)

	if len(memberIDs) == 0 {
		g.LeaderID = ""
		g.Assignments = make(map[string][]PartitionTopic)
		return
	}

	// Update leader ID
	if g.LeaderID == "" || g.Members[g.LeaderID] == nil {
		g.LeaderID = memberIDs[0]
	}

	// Reset revoking partitions for all active members
	for _, m := range g.Members {
		m.RevokingPartitions = make([]PartitionTopic, 0)
		if m.AssignedPartitions == nil {
			m.AssignedPartitions = make([]PartitionTopic, 0)
		}
	}

	// Collect unique topics subscribed across all members
	topicSet := make(map[string]bool)
	for _, mID := range memberIDs {
		m := g.Members[mID]
		for _, t := range m.Topics {
			topicSet[t] = true
		}
	}
	topics := make([]string, 0, len(topicSet))
	for t := range topicSet {
		topics = append(topics, t)
	}
	sort.Strings(topics)

	// Map to accumulate final assignments per member: memberID -> []PartitionTopic
	finalAssignments := make(map[string][]PartitionTopic)
	for _, mID := range memberIDs {
		finalAssignments[mID] = make([]PartitionTopic, 0)
	}

	// Perform cooperative sticky balancing topic by topic
	for _, topicName := range topics {
		topicState, exists := f.state.Topics[topicName]
		if !exists || len(topicState.Partitions) == 0 {
			continue
		}

		// Partitions for this topic, sorted
		partitionIDs := make([]uint32, 0, len(topicState.Partitions))
		for pID := range topicState.Partitions {
			partitionIDs = append(partitionIDs, pID)
		}
		sort.Slice(partitionIDs, func(i, j int) bool { return partitionIDs[i] < partitionIDs[j] })

		// Subscribed members for this topic, sorted
		subMembers := make([]string, 0)
		for _, mID := range memberIDs {
			m := g.Members[mID]
			for _, t := range m.Topics {
				if t == topicName {
					subMembers = append(subMembers, mID)
					break
				}
			}
		}
		if len(subMembers) == 0 {
			continue
		}

		numPartitions := len(partitionIDs)
		numMembers := len(subMembers)
		baseQuota := numPartitions / numMembers
		remainder := numPartitions % numMembers

		maxQuota := baseQuota
		if remainder > 0 {
			maxQuota = baseQuota + 1
		}

		// Find existing assignments for this topic
		currentHeld := make(map[string][]uint32)
		for _, mID := range subMembers {
			currentHeld[mID] = make([]uint32, 0)
		}

		claimed := make(map[uint32]string)
		for _, mID := range subMembers {
			var prevList []PartitionTopic
			if pts, ok := g.Assignments[mID]; ok {
				prevList = append(prevList, pts...)
			}
			if m, ok := g.Members[mID]; ok && m != nil {
				prevList = append(prevList, m.AssignedPartitions...)
			}

			seen := make(map[uint32]bool)
			for _, pt := range prevList {
				if pt.Topic == topicName {
					if _, valid := topicState.Partitions[pt.Partition]; valid {
						if !seen[pt.Partition] {
							seen[pt.Partition] = true
							if _, alreadyClaimed := claimed[pt.Partition]; !alreadyClaimed {
								claimed[pt.Partition] = mID
								currentHeld[mID] = append(currentHeld[mID], pt.Partition)
							}
						}
					}
				}
			}
			sort.Slice(currentHeld[mID], func(i, j int) bool {
				return currentHeld[mID][i] < currentHeld[mID][j]
			})
		}

		// Retained assignments per member
		retained := make(map[string][]uint32)
		unassigned := make([]uint32, 0)

		// 1. Cooperative preservation: keep partitions within maxQuota
		for _, mID := range subMembers {
			parts := currentHeld[mID]
			if len(parts) > maxQuota {
				retained[mID] = append([]uint32(nil), parts[:maxQuota]...)
				revoked := parts[maxQuota:]
				unassigned = append(unassigned, revoked...)
				for _, p := range revoked {
					g.Members[mID].RevokingPartitions = append(g.Members[mID].RevokingPartitions, PartitionTopic{
						Topic:     topicName,
						Partition: p,
					})
				}
			} else {
				retained[mID] = append([]uint32(nil), parts...)
			}
		}

		// 2. If count of members holding (baseQuota + 1) exceeds remainder, shed the excess from the end
		if remainder > 0 {
			countPlusOne := 0
			for _, mID := range subMembers {
				if len(retained[mID]) == baseQuota+1 {
					countPlusOne++
				}
			}
			for i := len(subMembers) - 1; i >= 0 && countPlusOne > remainder; i-- {
				mID := subMembers[i]
				if len(retained[mID]) == baseQuota+1 {
					revokedP := retained[mID][len(retained[mID])-1]
					retained[mID] = retained[mID][:len(retained[mID])-1]
					unassigned = append(unassigned, revokedP)
					g.Members[mID].RevokingPartitions = append(g.Members[mID].RevokingPartitions, PartitionTopic{
						Topic:     topicName,
						Partition: revokedP,
					})
					countPlusOne--
				}
			}
		}

		// 3. Find any partitions that were not held at all (orphaned from departed members or brand new)
		allHeld := make(map[uint32]bool)
		for _, mID := range subMembers {
			for _, p := range retained[mID] {
				allHeld[p] = true
			}
		}
		for _, p := range partitionIDs {
			if !allHeld[p] {
				found := false
				for _, u := range unassigned {
					if u == p {
						found = true
						break
					}
				}
				if !found {
					unassigned = append(unassigned, p)
				}
			}
		}
		sort.Slice(unassigned, func(i, j int) bool { return unassigned[i] < unassigned[j] })

		// 4. Reassign orphaned / new partitions to the least-loaded members
		for _, p := range unassigned {
			bestMember := ""
			bestCount := -1
			for _, mID := range subMembers {
				c := len(retained[mID])
				if bestCount == -1 || c < bestCount {
					bestCount = c
					bestMember = mID
				}
			}
			if bestMember != "" {
				retained[bestMember] = append(retained[bestMember], p)
				sort.Slice(retained[bestMember], func(i, j int) bool {
					return retained[bestMember][i] < retained[bestMember][j]
				})
			}
		}

		// Populate into finalAssignments
		for _, mID := range subMembers {
			for _, p := range retained[mID] {
				finalAssignments[mID] = append(finalAssignments[mID], PartitionTopic{
					Topic:     topicName,
					Partition: p,
				})
			}
		}
	}

	// Update g.Assignments and g.Members[mID].AssignedPartitions
	g.Assignments = finalAssignments
	for mID, m := range g.Members {
		m.AssignedPartitions = append([]PartitionTopic(nil), finalAssignments[mID]...)
	}
}

// GetMetadata returns current cluster snapshot metadata
func (f *FSM) GetMetadata(topics []string) ClusterState {
	f.mu.RLock()
	defer f.mu.RUnlock()

	// Perform a deep copy of current state
	res := ClusterState{
		Brokers:        make(map[uint32]*BrokerStatus),
		Topics:         make(map[string]*TopicState),
		ConsumerGroups: make(map[string]*ConsumerGroupState),
		Offsets:        make(map[string]int64),
	}

	for k, v := range f.state.Brokers {
		res.Brokers[k] = &BrokerStatus{
			ID:        v.ID,
			Host:      v.Host,
			Port:      v.Port,
			LastSeen:  v.LastSeen,
			Active:    v.Active,
			Rack:      v.Rack,
			KafkaPort: v.KafkaPort,
		}
	}

	// Filter topics if requested
	filter := len(topics) > 0
	topicMap := make(map[string]bool)
	for _, t := range topics {
		topicMap[t] = true
	}

	for k, v := range f.state.Topics {
		if filter && !topicMap[k] {
			continue
		}
		tState := &TopicState{
			Name:       v.Name,
			Partitions: make(map[uint32]*PartitionState),
		}
		if len(v.Configs) > 0 {
			tState.Configs = make(map[string]string, len(v.Configs))
			for ck, cv := range v.Configs {
				tState.Configs[ck] = cv
			}
		}
		for pID, pVal := range v.Partitions {
			replicaOffsetsCopy := make(map[uint32]int64)
			for rk, rv := range pVal.ReplicaOffsets {
				replicaOffsetsCopy[rk] = rv
			}
			tState.Partitions[pID] = &PartitionState{
				PartitionID:    pVal.PartitionID,
				LeaderID:       pVal.LeaderID,
				ReplicaIDs:     append([]uint32(nil), pVal.ReplicaIDs...),
				ISR:            append([]uint32(nil), pVal.ISR...),
				HighWatermark:  pVal.HighWatermark,
				ReplicaOffsets: replicaOffsetsCopy,
			}
		}
		res.Topics[k] = tState
	}

	for k, v := range f.state.ConsumerGroups {
		cgState := &ConsumerGroupState{
			GroupID:           v.GroupID,
			Protocol:          v.Protocol,
			State:             v.State,
			Generation:        v.Generation,
			LeaderID:          v.LeaderID,
			RebalanceCount:    v.RebalanceCount,
			LastRebalanceTime: v.LastRebalanceTime,
			Members:           make(map[string]*GroupMember),
			Assignments:       make(map[string][]PartitionTopic),
		}
		for mk, mv := range v.Members {
			cgState.Members[mk] = &GroupMember{
				ID:                 mv.ID,
				Topics:             append([]string(nil), mv.Topics...),
				LastSeen:           mv.LastSeen,
				ClientHost:         mv.ClientHost,
				UserAgent:          mv.UserAgent,
				AssignedPartitions: append([]PartitionTopic(nil), mv.AssignedPartitions...),
				RevokingPartitions: append([]PartitionTopic(nil), mv.RevokingPartitions...),
			}
		}
		for ak, av := range v.Assignments {
			cgState.Assignments[ak] = append([]PartitionTopic(nil), av...)
		}
		res.ConsumerGroups[k] = cgState
	}

	for k, v := range f.state.Offsets {
		res.Offsets[k] = v
	}

	if len(f.state.SchemaRegistryState) > 0 {
		res.SchemaRegistryState = append(json.RawMessage(nil), f.state.SchemaRegistryState...)
	}
	if len(f.state.AuthState) > 0 {
		res.AuthState = append(json.RawMessage(nil), f.state.AuthState...)
	}
	if len(f.state.DataplaneState) > 0 {
		res.DataplaneState = append(json.RawMessage(nil), f.state.DataplaneState...)
	}
	if len(f.state.TransformsState) > 0 {
		res.TransformsState = append(json.RawMessage(nil), f.state.TransformsState...)
	}
	if len(f.state.ConnectState) > 0 {
		res.ConnectState = append(json.RawMessage(nil), f.state.ConnectState...)
	}

	return res
}

func (f *FSM) GetOffset(groupID string, topic string, partition uint32) int64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	key := offsetKey(groupID, topic, partition)
	if val, exists := f.state.Offsets[key]; exists {
		return val
	}
	return -1
}

// Snapshot FSM state
func (f *FSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	// Create a backup of state
	data, err := json.Marshal(f.state)
	if err != nil {
		return nil, err
	}
	return &fsmSnapshot{stateData: data}, nil
}

// Restore FSM state from snapshot
func (f *FSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	data, err := io.ReadAll(rc)
	if err != nil {
		return err
	}

	var state ClusterState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}
	if state.Brokers == nil {
		state.Brokers = make(map[uint32]*BrokerStatus)
	}
	if state.Topics == nil {
		state.Topics = make(map[string]*TopicState)
	}
	if state.ConsumerGroups == nil {
		state.ConsumerGroups = make(map[string]*ConsumerGroupState)
	}
	if state.Offsets == nil {
		state.Offsets = make(map[string]int64)
	}

	f.mu.Lock()
	f.state = state
	err = f.hydrateAttachedStoresLocked()
	f.mu.Unlock()
	return err
}

type fsmSnapshot struct {
	stateData []byte
}

func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	err := func() error {
		if _, err := sink.Write(s.stateData); err != nil {
			return err
		}
		return sink.Close()
	}()
	if err != nil {
		sink.Cancel()
	}
	return err
}

func (s *fsmSnapshot) Release() {}

func filterTopic(pts []PartitionTopic, topic string) []PartitionTopic {
	out := make([]PartitionTopic, 0, len(pts))
	for _, p := range pts {
		if p.Topic != topic {
			out = append(out, p)
		}
	}
	return out
}

// placementBrokers returns the active brokers (deterministically ordered) with their racks.
func (f *FSM) placementBrokers() []placement.Broker {
	ids := f.getActiveBrokerIDs()
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]placement.Broker, 0, len(ids))
	for _, id := range ids {
		out = append(out, placement.Broker{ID: id, Rack: f.state.Brokers[id].Rack})
	}
	return out
}

func (f *FSM) applyCreatePartitions(name string, newTotal uint32, manual map[uint32][]uint32, now time.Time) interface{} {
	t, ok := f.state.Topics[name]
	if !ok {
		return &AdminError{Code: ErrUnknownTopicOrPartition, Msg: fmt.Sprintf("This server does not host topic '%s'.", name)}
	}
	cur := uint32(len(t.Partitions))
	if newTotal <= cur {
		return &AdminError{Code: ErrInvalidPartitions, Msg: fmt.Sprintf("Topic already has %d partitions.", cur)}
	}
	add := int(newTotal - cur)
	rf := 1
	if p0, ok := t.Partitions[0]; ok && len(p0.ReplicaIDs) > 0 {
		rf = len(p0.ReplicaIDs)
	}
	var assignment [][]uint32
	if len(manual) > 0 {
		if len(manual) != add {
			return &AdminError{Code: ErrInvalidReplicaAssign, Msg: fmt.Sprintf("Increasing the number of partitions by %d but %d assignments provided.", add, len(manual))}
		}
		known := map[uint32]bool{}
		for _, id := range f.getActiveBrokerIDs() {
			known[id] = true
		}
		assignment = make([][]uint32, add)
		for i := 0; i < add; i++ {
			reps, ok := manual[uint32(i)]
			if !ok {
				return &AdminError{Code: ErrInvalidReplicaAssign, Msg: "manual assignments must be indexed 0..n-1 for the new partitions"}
			}
			if err := placement.ValidateManual(reps, known); err != nil {
				return &AdminError{Code: ErrInvalidReplicaAssign, Msg: err.Error()}
			}
			assignment[i] = reps
		}
	} else {
		assignment, _ = placement.Assign(f.placementBrokers(), int(cur), add, rf)
	}
	for i := 0; i < add; i++ {
		pid := cur + uint32(i)
		reps := assignment[i]
		leader := uint32(0)
		if len(reps) > 0 {
			leader = reps[0]
		}
		ps := &PartitionState{PartitionID: pid, LeaderID: leader, ReplicaIDs: reps,
			ISR: append([]uint32(nil), reps...), ReplicaOffsets: map[uint32]int64{}}
		for _, r := range reps {
			ps.ReplicaOffsets[r] = 0
		}
		t.Partitions[pid] = ps
	}
	f.updateISRAndHW(now)
	return nil
}

func (f *FSM) applyElectLeader(topic string, partition uint32, unclean bool, now time.Time) interface{} {
	t, ok := f.state.Topics[topic]
	if !ok {
		return &AdminError{Code: ErrUnknownTopicOrPartition, Msg: "unknown topic"}
	}
	p, ok := t.Partitions[partition]
	if !ok {
		return &AdminError{Code: ErrUnknownTopicOrPartition, Msg: "unknown partition"}
	}
	if len(p.ReplicaIDs) == 0 {
		return &AdminError{Code: ErrEligibleLeadersNA, Msg: "partition has no replicas"}
	}
	active := func(id uint32) bool { b, ok := f.state.Brokers[id]; return ok && b.Active }
	inISR := func(id uint32) bool {
		for _, i := range p.ISR {
			if i == id {
				return true
			}
		}
		return false
	}
	preferred := p.ReplicaIDs[0]
	if !unclean {
		if p.LeaderID == preferred {
			return &AdminError{Code: ErrElectionNotNeeded, Msg: "Leader is already the preferred replica."}
		}
		if !active(preferred) || !inISR(preferred) {
			return &AdminError{Code: ErrEligibleLeadersNA, Msg: "Preferred replica is not in sync or not alive."}
		}
		p.LeaderID = preferred
		f.updateISRAndHW(now)
		return nil
	}
	// Unclean: pick the most caught-up live replica.
	best := uint32(0)
	bestOff := int64(-1)
	for _, id := range p.ReplicaIDs {
		if active(id) && p.ReplicaOffsets[id] > bestOff {
			best, bestOff = id, p.ReplicaOffsets[id]
		}
	}
	if best == 0 {
		return &AdminError{Code: ErrEligibleLeadersNA, Msg: "No live replica available."}
	}
	if best == p.LeaderID {
		return &AdminError{Code: ErrElectionNotNeeded, Msg: "Leader is already the best available replica."}
	}
	p.LeaderID = best
	f.updateISRAndHW(now)
	return nil
}
