package auth

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"
)

type Role string

const (
	RoleSuperAdmin Role = "SUPER_ADMIN"
	RoleOperator   Role = "OPERATOR"
	RoleProducer   Role = "PRODUCER"
	RoleConsumer   Role = "CONSUMER"
	RoleAuditor    Role = "AUDITOR"
)

type ResourceType string

const (
	ResourceTypeTopic   ResourceType = "TOPIC"
	ResourceTypeGroup   ResourceType = "GROUP"
	ResourceTypeCluster ResourceType = "CLUSTER"
)

type Operation string

const (
	OperationRead     Operation = "READ"
	OperationWrite    Operation = "WRITE"
	OperationDescribe Operation = "DESCRIBE"
	OperationAlter    Operation = "ALTER"
	OperationAll      Operation = "ALL"
)

type Permission string

const (
	PermissionAllow Permission = "ALLOW"
	PermissionDeny  Permission = "DENY"
)

type User struct {
	Username     string    `json:"username"`
	Role         Role      `json:"role"`
	PasswordHash string    `json:"-"`
	CreatedAt    time.Time `json:"created_at"`
}

// HashPassword hashes a plaintext password using bcrypt.
func HashPassword(password string) (string, error) {
	if password == "" {
		return "", errors.New("password cannot be empty")
	}
	b, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// VerifyPassword checks a plaintext password against a bcrypt hash.
func VerifyPassword(hash, password string) bool {
	if hash == "" || password == "" {
		return false
	}
	return bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) == nil
}

type AclRule struct {
	ID           string       `json:"id"`
	Principal    string       `json:"principal"`     // e.g. "User:alice", "User:orders_service", "User:*"
	ResourceType ResourceType `json:"resource_type"` // "TOPIC", "GROUP", "CLUSTER"
	ResourceName string       `json:"resource_name"` // "orders-*", "telemetry", "*"
	Operation    Operation    `json:"operation"`     // "READ", "WRITE", "DESCRIBE", "ALTER", "ALL"
	Permission   Permission   `json:"permission"`    // "ALLOW", "DENY"
	CreatedAt    time.Time    `json:"created_at"`
}

type AclManager struct {
	mu    sync.RWMutex
	rules map[string]*AclRule
	users map[string]*User
}

func NewAclManager() *AclManager {
	mgr := &AclManager{
		rules: make(map[string]*AclRule),
		users: make(map[string]*User),
	}
	// Production root administrator
	mgr.users["admin"] = &User{
		Username:  "admin",
		Role:      RoleSuperAdmin,
		CreatedAt: time.Now().UTC(),
	}
	return mgr
}

func (m *AclManager) SeedDefaults() *AclManager {
	now := time.Now().UTC()

	// 1. Seed Users
	defaultUsers := []*User{
		{
			Username:  "admin",
			Role:      RoleSuperAdmin,
			CreatedAt: now,
		},
		{
			Username:  "order_producer",
			Role:      RoleProducer,
			CreatedAt: now,
		},
		{
			Username:  "billing_consumer",
			Role:      RoleConsumer,
			CreatedAt: now,
		},
		{
			Username:  "auditor",
			Role:      RoleAuditor,
			CreatedAt: now,
		},
	}
	for _, u := range defaultUsers {
		m.users[u.Username] = u
	}

	// 2. Seed Default ACL Rules matching standard enterprise zero-trust patterns
	defaultRules := []*AclRule{
		{
			ID:           "acl-order-producer-write-orders",
			Principal:    "User:order_producer",
			ResourceType: ResourceTypeTopic,
			ResourceName: "orders-*",
			Operation:    OperationWrite,
			Permission:   PermissionAllow,
			CreatedAt:    now,
		},
		{
			ID:           "acl-billing-consumer-read-orders",
			Principal:    "User:billing_consumer",
			ResourceType: ResourceTypeTopic,
			ResourceName: "orders-*",
			Operation:    OperationRead,
			Permission:   PermissionAllow,
			CreatedAt:    now,
		},
		{
			ID:           "acl-billing-consumer-group",
			Principal:    "User:billing_consumer",
			ResourceType: ResourceTypeGroup,
			ResourceName: "billing-group",
			Operation:    OperationRead,
			Permission:   PermissionAllow,
			CreatedAt:    now,
		},
		{
			ID:           "acl-auditor-describe-topics",
			Principal:    "User:auditor",
			ResourceType: ResourceTypeTopic,
			ResourceName: "*",
			Operation:    OperationDescribe,
			Permission:   PermissionAllow,
			CreatedAt:    now,
		},
		{
			ID:           "acl-auditor-describe-groups",
			Principal:    "User:auditor",
			ResourceType: ResourceTypeGroup,
			ResourceName: "*",
			Operation:    OperationDescribe,
			Permission:   PermissionAllow,
			CreatedAt:    now,
		},
		{
			ID:           "acl-auditor-describe-cluster",
			Principal:    "User:auditor",
			ResourceType: ResourceTypeCluster,
			ResourceName: "*",
			Operation:    OperationDescribe,
			Permission:   PermissionAllow,
			CreatedAt:    now,
		},
		{
			ID:           "acl-deny-billing-consumer-audit",
			Principal:    "User:billing_consumer",
			ResourceType: ResourceTypeTopic,
			ResourceName: "audit-*",
			Operation:    OperationWrite,
			Permission:   PermissionDeny,
			CreatedAt:    now,
		},
	}
	for _, r := range defaultRules {
		m.rules[r.ID] = r
	}
	return m
}

func (m *AclManager) AddRule(rule *AclRule) error {
	if rule == nil {
		return errors.New("rule cannot be nil")
	}
	if strings.TrimSpace(rule.Principal) == "" {
		return errors.New("principal is required")
	}
	if rule.ResourceType == "" {
		return errors.New("resource_type is required")
	}
	if strings.TrimSpace(rule.ResourceName) == "" {
		return errors.New("resource_name is required")
	}
	if rule.Operation == "" {
		return errors.New("operation is required")
	}
	if rule.Permission != PermissionAllow && rule.Permission != PermissionDeny {
		return errors.New("permission must be ALLOW or DENY")
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if rule.ID == "" {
		rule.ID = generateID("acl")
	}
	if rule.CreatedAt.IsZero() {
		rule.CreatedAt = time.Now().UTC()
	}

	// Normalise principal prefix if missing
	if !strings.HasPrefix(rule.Principal, "User:") && rule.Principal != "*" {
		rule.Principal = "User:" + strings.TrimSpace(rule.Principal)
	}

	// Store a copy
	copied := *rule
	m.rules[rule.ID] = &copied
	return nil
}

func (m *AclManager) ListRules() []*AclRule {
	m.mu.RLock()
	defer m.mu.RUnlock()

	rules := make([]*AclRule, 0, len(m.rules))
	for _, r := range m.rules {
		copied := *r
		rules = append(rules, &copied)
	}

	// Deterministic sort: CreatedAt ascending, then ID
	sort.Slice(rules, func(i, j int) bool {
		if rules[i].CreatedAt.Equal(rules[j].CreatedAt) {
			return rules[i].ID < rules[j].ID
		}
		return rules[i].CreatedAt.Before(rules[j].CreatedAt)
	})

	return rules
}

func (m *AclManager) DeleteRule(id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.rules[id]; !exists {
		return errors.New("rule not found")
	}
	delete(m.rules, id)
	return nil
}

func (m *AclManager) AddUser(u *User) error {
	if u == nil {
		return errors.New("user cannot be nil")
	}
	username := strings.TrimSpace(u.Username)
	if username == "" {
		return errors.New("username is required")
	}
	// Strip "User:" prefix if present for username storage
	username = strings.TrimPrefix(username, "User:")

	switch u.Role {
	case RoleSuperAdmin, RoleOperator, RoleProducer, RoleConsumer, RoleAuditor:
		// valid
	default:
		return fmt.Errorf("invalid role: %s", u.Role)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if u.CreatedAt.IsZero() {
		u.CreatedAt = time.Now().UTC()
	}

	copied := *u
	copied.Username = username
	// Preserve existing password hash if caller did not supply a new one.
	if copied.PasswordHash == "" {
		if existing, ok := m.users[username]; ok {
			copied.PasswordHash = existing.PasswordHash
		}
	}
	m.users[username] = &copied
	return nil
}

// SetUserPassword hashes and updates the password for an existing user.
func (m *AclManager) SetUserPassword(username, password string) error {
	hash, err := HashPassword(password)
	if err != nil {
		return err
	}
	cleanName := strings.TrimPrefix(strings.TrimSpace(username), "User:")
	m.mu.Lock()
	defer m.mu.Unlock()
	u, ok := m.users[cleanName]
	if !ok {
		return fmt.Errorf("user %q not found", cleanName)
	}
	u.PasswordHash = hash
	return nil
}

// Authenticate verifies username and password, returning a copy of the User on success.
func (m *AclManager) Authenticate(username, password string) (*User, error) {
	cleanName := strings.TrimPrefix(strings.TrimSpace(username), "User:")
	m.mu.RLock()
	u, ok := m.users[cleanName]
	if !ok {
		m.mu.RUnlock()
		return nil, errors.New("invalid credentials")
	}
	copied := *u
	m.mu.RUnlock()

	if !VerifyPassword(copied.PasswordHash, password) {
		return nil, errors.New("invalid credentials")
	}
	return &copied, nil
}

type persistedUser struct {
	Username     string    `json:"username"`
	Role         Role      `json:"role"`
	PasswordHash string    `json:"password_hash,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

type persistedAuthState struct {
	Users map[string]*persistedUser `json:"users"`
	Rules map[string]*AclRule       `json:"rules"`
}

// ExportState serializes all users (including password hashes) and ACL rules to JSON for Raft replication/snapshots.
func (m *AclManager) ExportState() ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	st := persistedAuthState{
		Users: make(map[string]*persistedUser, len(m.users)),
		Rules: make(map[string]*AclRule, len(m.rules)),
	}
	for k, u := range m.users {
		st.Users[k] = &persistedUser{
			Username:     u.Username,
			Role:         u.Role,
			PasswordHash: u.PasswordHash,
			CreatedAt:    u.CreatedAt,
		}
	}
	for k, r := range m.rules {
		cp := *r
		st.Rules[k] = &cp
	}
	return json.Marshal(st)
}

// ImportState restores users and ACL rules from JSON bytes (for Raft replication/restore).
func (m *AclManager) ImportState(data []byte) error {
	if len(data) == 0 {
		return nil
	}
	var st persistedAuthState
	if err := json.Unmarshal(data, &st); err != nil {
		return err
	}

	users := make(map[string]*User, len(st.Users))
	for k, pu := range st.Users {
		if pu == nil {
			continue
		}
		users[k] = &User{
			Username:     pu.Username,
			Role:         pu.Role,
			PasswordHash: pu.PasswordHash,
			CreatedAt:    pu.CreatedAt,
		}
	}
	rules := make(map[string]*AclRule, len(st.Rules))
	for k, r := range st.Rules {
		if r == nil {
			continue
		}
		cp := *r
		rules[k] = &cp
	}

	m.mu.Lock()
	m.users = users
	m.rules = rules
	m.mu.Unlock()
	return nil
}

func (m *AclManager) ListUsers() []*User {
	m.mu.RLock()
	defer m.mu.RUnlock()

	users := make([]*User, 0, len(m.users))
	for _, u := range m.users {
		copied := *u
		users = append(users, &copied)
	}

	// Deterministic sort: Username ascending
	sort.Slice(users, func(i, j int) bool {
		return users[i].Username < users[j].Username
	})

	return users
}

func (m *AclManager) GetUser(username string) (*User, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	cleanName := strings.TrimPrefix(strings.TrimSpace(username), "User:")
	u, ok := m.users[cleanName]
	if !ok {
		return nil, false
	}
	copied := *u
	return &copied, true
}

func (m *AclManager) Authorize(principal string, rType ResourceType, rName string, op Operation) bool {
	allowed, _ := m.AuthorizeWithReason(principal, rType, rName, op)
	return allowed
}

func (m *AclManager) AuthorizeWithReason(principal string, rType ResourceType, rName string, op Operation) (bool, string) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	cleanPrincipal := strings.TrimSpace(principal)
	cleanUsername := strings.TrimPrefix(cleanPrincipal, "User:")

	// 1. Gather all matching rules
	var matchingRules []*AclRule
	for _, r := range m.rules {
		if ruleMatches(r, cleanPrincipal, rType, rName, op) {
			matchingRules = append(matchingRules, r)
		}
	}

	// 2. High-Precedence Rule: Explicit DENY always takes precedence over ALLOW and SUPER_ADMIN
	for _, r := range matchingRules {
		if r.Permission == PermissionDeny {
			return false, fmt.Sprintf("Explicit DENY rule matched (rule: %s, principal: %s, resource: %s:%s, op: %s)",
				r.ID, r.Principal, r.ResourceType, r.ResourceName, r.Operation)
		}
	}

	// 3. Role Check: SUPER_ADMIN has global privileges across cluster, topics, and groups
	if u, exists := m.users[cleanUsername]; exists && u.Role == RoleSuperAdmin {
		return true, fmt.Sprintf("Access granted: principal '%s' holds SUPER_ADMIN role with unrestricted cluster privileges", cleanUsername)
	}

	// 4. Explicit ALLOW match
	for _, r := range matchingRules {
		if r.Permission == PermissionAllow {
			return true, fmt.Sprintf("Access granted by rule %s (principal: %s, resource: %s:%s, op: %s)",
				r.ID, r.Principal, r.ResourceType, r.ResourceName, r.Operation)
		}
	}

	// 5. Zero-Trust Default Deny
	return false, fmt.Sprintf("Zero-trust denial: no matching ALLOW policy found for principal '%s' on %s '%s' for operation %s",
		cleanPrincipal, rType, rName, op)
}

func ruleMatches(rule *AclRule, queryPrincipal string, qType ResourceType, qName string, qOp Operation) bool {
	// 1. Principal match
	if !principalMatches(rule.Principal, queryPrincipal) {
		return false
	}

	// 2. Resource Type match
	if rule.ResourceType != qType && rule.ResourceType != "ALL" && rule.ResourceType != "" {
		return false
	}

	// 3. Resource Name match (supports *, orders-*, exact)
	if !resourceNameMatches(rule.ResourceName, qName) {
		return false
	}

	// 4. Operation match (OperationAll grants any operation)
	if rule.Operation != OperationAll && rule.Operation != qOp {
		return false
	}

	return true
}

func principalMatches(rulePrincipal, queryPrincipal string) bool {
	rClean := strings.TrimPrefix(strings.TrimSpace(rulePrincipal), "User:")
	qClean := strings.TrimPrefix(strings.TrimSpace(queryPrincipal), "User:")

	if rClean == "*" || rulePrincipal == "*" || rulePrincipal == "User:*" {
		return true
	}

	if strings.EqualFold(rClean, qClean) {
		return true
	}

	// Wildcard pattern on principal e.g. "service-*"
	if matched, err := filepath.Match(rClean, qClean); err == nil && matched {
		return true
	}

	return false
}

func resourceNameMatches(rulePattern, targetName string) bool {
	if rulePattern == "*" {
		return true
	}

	if rulePattern == targetName {
		return true
	}

	// Prefix match like "orders-*"
	if strings.HasSuffix(rulePattern, "*") {
		prefix := strings.TrimSuffix(rulePattern, "*")
		if strings.HasPrefix(targetName, prefix) {
			return true
		}
	}

	// General glob match
	if matched, err := filepath.Match(rulePattern, targetName); err == nil && matched {
		return true
	}

	return false
}

func generateID(prefix string) string {
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
	}
	return fmt.Sprintf("%s-%s", prefix, hex.EncodeToString(b))
}
