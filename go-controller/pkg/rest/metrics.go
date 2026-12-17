package rest

import (
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/hashicorp/raft"
)

type httpMetricKey struct {
	status int
	path   string
}

type httpMetrics struct {
	mu       sync.RWMutex
	requests map[httpMetricKey]uint64
}

func newHTTPMetrics() *httpMetrics {
	return &httpMetrics{
		requests: make(map[httpMetricKey]uint64),
	}
}

func (m *httpMetrics) inc(status int, path string) {
	if m == nil {
		return
	}
	norm := normalizeMetricPath(path)
	m.mu.Lock()
	m.requests[httpMetricKey{status: status, path: norm}]++
	m.mu.Unlock()
}

func (m *httpMetrics) snapshot() []struct {
	key   httpMetricKey
	count uint64
} {
	if m == nil {
		return nil
	}
	m.mu.RLock()
	out := make([]struct {
		key   httpMetricKey
		count uint64
	}, 0, len(m.requests))
	for k, v := range m.requests {
		out = append(out, struct {
			key   httpMetricKey
			count uint64
		}{key: k, count: v})
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool {
		if out[i].key.path != out[j].key.path {
			return out[i].key.path < out[j].key.path
		}
		return out[i].key.status < out[j].key.status
	})
	return out
}

// normalizeMetricPath collapses dynamic path segments to keep Prometheus label cardinality bounded.
func normalizeMetricPath(p string) string {
	prefixes := []string{
		"/api/brokers/",
		"/api/groups/",
		"/api/acls/",
		"/api/users/",
		"/api/transforms/",
		"/api/streams/",
		"/api/connectors/",
		"/api/connector-plugins/",
		"/connectors/",
		"/connector-plugins/",
		"/subjects/",
		"/schemas/",
		"/compatibility/",
		"/config/",
	}
	for _, pref := range prefixes {
		if strings.HasPrefix(p, pref) {
			return pref + ":id"
		}
	}
	return p
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Flush() {
	if f, ok := sr.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// InstrumentHandler wraps an http.Handler to count requests by HTTP status code and path.
func (s *Server) InstrumentHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		s.httpMetrics.inc(rec.status, r.URL.Path)
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte("ok\n"))
	}
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	hasLeader := s.raftNode != nil && s.raftNode.Raft != nil && s.raftNode.Raft.Leader() != ""
	if !hasLeader {
		w.WriteHeader(http.StatusServiceUnavailable)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte("not ready: no raft leader\n"))
		}
		return
	}
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte("ready\n"))
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var b strings.Builder
	b.Grow(2048)

	// Raft metrics
	var currentState raft.RaftState = raft.Shutdown
	var isLeader int
	var term uint64
	if s.raftNode != nil && s.raftNode.Raft != nil {
		currentState = s.raftNode.Raft.State()
		if currentState == raft.Leader {
			isLeader = 1
		}
		if stats := s.raftNode.Raft.Stats(); stats != nil {
			if tStr, ok := stats["term"]; ok {
				if parsed, err := strconv.ParseUint(tStr, 10, 64); err == nil {
					term = parsed
				}
			}
		}
	}

	b.WriteString("# HELP aerostream_controller_raft_state Current Raft state of this controller node (1 = active state).\n")
	b.WriteString("# TYPE aerostream_controller_raft_state gauge\n")
	for _, st := range []raft.RaftState{raft.Follower, raft.Candidate, raft.Leader, raft.Shutdown} {
		val := 0
		if st == currentState {
			val = 1
		}
		fmt.Fprintf(&b, "aerostream_controller_raft_state{state=%q} %d\n", st.String(), val)
	}

	b.WriteString("# HELP aerostream_controller_raft_is_leader Whether this controller node is the Raft leader (1 = leader, 0 = otherwise).\n")
	b.WriteString("# TYPE aerostream_controller_raft_is_leader gauge\n")
	fmt.Fprintf(&b, "aerostream_controller_raft_is_leader %d\n", isLeader)

	b.WriteString("# HELP aerostream_controller_raft_term Current Raft term.\n")
	b.WriteString("# TYPE aerostream_controller_raft_term gauge\n")
	fmt.Fprintf(&b, "aerostream_controller_raft_term %d\n", term)

	// Cluster topology & consumer lag metrics
	var activeBrokers, inactiveBrokers, topicCount, partitionCount, groupCount int
	var totalLag int64
	if s.raftNode != nil && s.raftNode.FSM != nil {
		meta := s.raftNode.FSM.GetMetadata(nil)
		for _, br := range meta.Brokers {
			if br.Active {
				activeBrokers++
			} else {
				inactiveBrokers++
			}
		}
		topicCount = len(meta.Topics)
		for _, t := range meta.Topics {
			partitionCount += len(t.Partitions)
		}
		groupCount = len(meta.ConsumerGroups)
		for offsetKey, committedOffset := range meta.Offsets {
			parts := strings.Split(offsetKey, "/")
			if len(parts) != 3 {
				continue
			}
			topicName := parts[1]
			pID, err := strconv.ParseUint(parts[2], 10, 32)
			if err != nil {
				continue
			}
			var hw int64
			if topic, exists := meta.Topics[topicName]; exists {
				if part, ok := topic.Partitions[uint32(pID)]; ok {
					hw = part.HighWatermark
				}
			}
			if lag := hw - committedOffset; lag > 0 {
				totalLag += lag
			}
		}
	}

	b.WriteString("# HELP aerostream_controller_brokers_active Number of active brokers registered in the cluster.\n")
	b.WriteString("# TYPE aerostream_controller_brokers_active gauge\n")
	fmt.Fprintf(&b, "aerostream_controller_brokers_active %d\n", activeBrokers)

	b.WriteString("# HELP aerostream_controller_brokers_inactive Number of inactive brokers registered in the cluster.\n")
	b.WriteString("# TYPE aerostream_controller_brokers_inactive gauge\n")
	fmt.Fprintf(&b, "aerostream_controller_brokers_inactive %d\n", inactiveBrokers)

	b.WriteString("# HELP aerostream_controller_topics Total number of topics in the cluster.\n")
	b.WriteString("# TYPE aerostream_controller_topics gauge\n")
	fmt.Fprintf(&b, "aerostream_controller_topics %d\n", topicCount)

	b.WriteString("# HELP aerostream_controller_partitions Total number of partitions across all topics.\n")
	b.WriteString("# TYPE aerostream_controller_partitions gauge\n")
	fmt.Fprintf(&b, "aerostream_controller_partitions %d\n", partitionCount)

	b.WriteString("# HELP aerostream_controller_consumer_groups Total number of consumer groups.\n")
	b.WriteString("# TYPE aerostream_controller_consumer_groups gauge\n")
	fmt.Fprintf(&b, "aerostream_controller_consumer_groups %d\n", groupCount)

	b.WriteString("# HELP aerostream_controller_consumer_lag_total Total consumer offset lag across all groups and partitions.\n")
	b.WriteString("# TYPE aerostream_controller_consumer_lag_total gauge\n")
	fmt.Fprintf(&b, "aerostream_controller_consumer_lag_total %d\n", totalLag)

	// HTTP request counts by status and path
	b.WriteString("# HELP aerostream_controller_http_requests_total Total number of HTTP requests handled by status code and path.\n")
	b.WriteString("# TYPE aerostream_controller_http_requests_total counter\n")
	for _, entry := range s.httpMetrics.snapshot() {
		fmt.Fprintf(&b, "aerostream_controller_http_requests_total{status=%q,path=%q} %d\n",
			strconv.Itoa(entry.key.status), entry.key.path, entry.count)
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte(b.String()))
	}
}
