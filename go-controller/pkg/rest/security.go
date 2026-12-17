package rest

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/gradientgeeks/aerostream/go-controller/pkg/auth"
	appconfig "github.com/gradientgeeks/aerostream/go-controller/pkg/config"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/consensus"
	"github.com/hashicorp/raft"
)

const defaultMaxBodyBytes int64 = 10 << 20 // 10 MiB

// SetAuthConfig configures HTTP authentication (static Bearer token and/or JWT).
func (s *Server) SetAuthConfig(cfg appconfig.AuthConfig) {
	s.authConfig = cfg
	if cfg.AdminPassword != "" && s.aclManager != nil {
		if u, ok := s.aclManager.GetUser("admin"); ok && u.PasswordHash == "" {
			_ = s.aclManager.SetUserPassword("admin", cfg.AdminPassword)
		}
	}
}

// SetCORSAllowedOrigins sets the allowed CORS Origin values.
// An empty slice defaults to "*" for local development compatibility.
func (s *Server) SetCORSAllowedOrigins(origins []string) {
	s.corsOrigins = append([]string(nil), origins...)
}

// SetMaxBodyBytes sets the maximum allowed HTTP request body size in bytes.
func (s *Server) SetMaxBodyBytes(n int64) {
	if n > 0 {
		s.maxBodyBytes = n
	}
}

func (s *Server) corsOriginFor(origin string) (string, bool) {
	if len(s.corsOrigins) == 0 {
		return "*", true
	}
	for _, allowed := range s.corsOrigins {
		if allowed == "*" {
			return "*", true
		}
		if origin != "" && strings.EqualFold(strings.TrimSpace(allowed), strings.TrimSpace(origin)) {
			return origin, true
		}
	}
	return "", false
}

// Handler wraps an http.Handler with CORS, request body size limits,
// optional Bearer/JWT authentication, and ACL authorization.
func (s *Server) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if s.enableCORS(w, r) {
			return
		}

		maxBytes := s.maxBodyBytes
		if maxBytes <= 0 {
			maxBytes = defaultMaxBodyBytes
		}
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
		}

		if s.authConfig.IsHTTPEnabled() && !isPublicPath(r.URL.Path) {
			principal, ok := s.authenticateRequest(r)
			if !ok {
				writeError(w, http.StatusUnauthorized, 401, "unauthorized: valid bearer token or JWT required")
				return
			}

			rType, rName, op := mapRequestToACL(r)
			if s.aclManager != nil && !s.aclManager.Authorize(principal, rType, rName, op) {
				writeError(w, http.StatusForbidden, 403, fmt.Sprintf("forbidden: %s lacks %s permission on %s:%s", principal, op, rType, rName))
				return
			}
		}

		next.ServeHTTP(w, r)
	})
}

func isPublicPath(path string) bool {
	trimmed := strings.Trim(path, "/")
	if trimmed == "api/auth/login" || trimmed == "status" {
		return true
	}
	if trimmed == "" || strings.HasPrefix(trimmed, "aerostream/console") || strings.HasPrefix(trimmed, "aeromq/console") {
		return true
	}
	return false
}

func (s *Server) authenticateRequest(r *http.Request) (string, bool) {
	hdr := strings.TrimSpace(r.Header.Get("Authorization"))
	if hdr == "" {
		return "", false
	}
	const prefix = "Bearer "
	if !strings.HasPrefix(hdr, prefix) {
		return "", false
	}
	token := strings.TrimSpace(strings.TrimPrefix(hdr, prefix))
	if token == "" {
		return "", false
	}

	// 1. Static shared Bearer token (grants SUPER_ADMIN principal "User:admin").
	if s.authConfig.Token != "" && subtle.ConstantTimeCompare([]byte(token), []byte(s.authConfig.Token)) == 1 {
		return "User:admin", true
	}

	// 2. Signed HS256 JWT token.
	if s.authConfig.JWTSecret != "" {
		claims, err := auth.VerifyJWT([]byte(s.authConfig.JWTSecret), token)
		if err == nil && claims != nil && claims.Subject != "" {
			return "User:" + claims.Subject, true
		}
	}

	return "", false
}

func mapRequestToACL(r *http.Request) (auth.ResourceType, string, auth.Operation) {
	path := strings.Trim(r.URL.Path, "/")
	isRead := r.Method == http.MethodGet || r.Method == http.MethodHead

	switch {
	case path == "api/produce":
		return auth.ResourceTypeTopic, "*", auth.OperationWrite

	case path == "api/messages":
		topic := r.URL.Query().Get("topic")
		if topic == "" {
			topic = "*"
		}
		return auth.ResourceTypeTopic, topic, auth.OperationRead

	case path == "api/topics":
		if isRead {
			return auth.ResourceTypeTopic, "*", auth.OperationDescribe
		}
		return auth.ResourceTypeTopic, "*", auth.OperationAlter

	case strings.HasPrefix(path, "api/topics/"):
		parts := strings.Split(strings.TrimPrefix(path, "api/topics/"), "/")
		topicName := "*"
		if len(parts) > 0 && parts[0] != "" {
			topicName = parts[0]
		}
		if isRead {
			return auth.ResourceTypeTopic, topicName, auth.OperationDescribe
		}
		return auth.ResourceTypeTopic, topicName, auth.OperationAlter

	case path == "api/groups" || path == "api/lag":
		if isRead {
			return auth.ResourceTypeGroup, "*", auth.OperationDescribe
		}
		return auth.ResourceTypeGroup, "*", auth.OperationAlter

	case strings.HasPrefix(path, "api/groups/"):
		parts := strings.Split(strings.TrimPrefix(path, "api/groups/"), "/")
		groupName := "*"
		if len(parts) > 0 && parts[0] != "" {
			groupName = parts[0]
		}
		if isRead {
			return auth.ResourceTypeGroup, groupName, auth.OperationDescribe
		}
		return auth.ResourceTypeGroup, groupName, auth.OperationAlter

	default:
		if isRead {
			return auth.ResourceTypeCluster, "*", auth.OperationDescribe
		}
		return auth.ResourceTypeCluster, "*", auth.OperationAlter
	}
}

// POST /api/auth/login
// Authenticates a user by username/password and returns a signed HS256 JWT.
func (s *Server) handleAuthLogin(w http.ResponseWriter, r *http.Request) {
	if s.enableCORS(w, r) {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, 405, "Method not allowed")
		return
	}
	if s.authConfig.JWTSecret == "" {
		writeError(w, http.StatusServiceUnavailable, 503, "JWT authentication is not configured (jwt_secret is empty)")
		return
	}

	var req struct {
		Username string `json:"username"`
		Password string `json:"password"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, 400, fmt.Sprintf("Invalid JSON request body: %v", err))
		return
	}

	user, err := s.aclManager.Authenticate(req.Username, req.Password)
	if err != nil {
		writeError(w, http.StatusUnauthorized, 401, "invalid username or password")
		return
	}

	ttl := s.authConfig.TokenTTL()
	token, err := auth.SignJWT([]byte(s.authConfig.JWTSecret), user.Username, user.Role, ttl)
	if err != nil {
		writeError(w, http.StatusInternalServerError, 500, fmt.Sprintf("failed to sign token: %v", err))
		return
	}

	json.NewEncoder(w).Encode(map[string]interface{}{
		"token":      token,
		"token_type": "Bearer",
		"username":   user.Username,
		"role":       user.Role,
		"expires_at": time.Now().UTC().Add(ttl).Unix(),
	})
}

// mutateAndSync runs mutate against a control-plane store and replicates the
// resulting state through Raft when a RaftNode is configured. If Raft proposal
// fails, the local store is rolled back to its previous snapshot.
func (s *Server) mutateAndSync(storeKey string, store consensus.StateStore, mutate func() error) error {
	if s.raftNode == nil {
		return mutate()
	}
	if s.raftNode.Raft != nil && s.raftNode.Raft.State() != raft.Leader {
		return fmt.Errorf("not the leader (current leader is %s)", s.raftNode.Raft.Leader())
	}

	prev, _ := store.ExportState()
	if err := mutate(); err != nil {
		return err
	}

	next, err := store.ExportState()
	if err != nil {
		if len(prev) > 0 {
			_ = store.ImportState(prev)
		}
		return err
	}

	payload := struct {
		Store string          `json:"store"`
		Data  json.RawMessage `json:"data"`
	}{
		Store: storeKey,
		Data:  json.RawMessage(next),
	}
	if err := s.raftNode.Propose(consensus.CmdSyncStoreState, payload); err != nil {
		if len(prev) > 0 {
			_ = store.ImportState(prev)
		}
		return err
	}
	return nil
}

func (s *Server) attachStoresToFSM() {
	if s.raftNode == nil || s.raftNode.FSM == nil {
		return
	}
	_ = s.raftNode.FSM.AttachStore(consensus.StoreSchemaRegistry, s.schemaRegistry)
	_ = s.raftNode.FSM.AttachStore(consensus.StoreAuth, s.aclManager)
	_ = s.raftNode.FSM.AttachStore(consensus.StoreDataplane, s.dataplaneStore)
	_ = s.raftNode.FSM.AttachStore(consensus.StoreTransforms, s.transformEngine)
	_ = s.raftNode.FSM.AttachStore(consensus.StoreConnect, s.connectorManager)
}
