package auth

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestPasswordHashingAndAuthenticate(t *testing.T) {
	mgr := NewAclManager()

	if err := mgr.SetUserPassword("admin", "s3cret-pass!"); err != nil {
		t.Fatalf("SetUserPassword failed: %v", err)
	}

	u, err := mgr.Authenticate("admin", "s3cret-pass!")
	if err != nil {
		t.Fatalf("expected valid auth, got error: %v", err)
	}
	if u.Username != "admin" || u.Role != RoleSuperAdmin {
		t.Fatalf("unexpected user: %+v", u)
	}

	// PasswordHash must never be exposed in JSON marshaling of User.
	raw, err := json.Marshal(u)
	if err != nil {
		t.Fatalf("marshal user: %v", err)
	}
	if strings.Contains(string(raw), "password") || strings.Contains(string(raw), "$2a$") || strings.Contains(string(raw), "$2b$") {
		t.Fatalf("user JSON leaked password hash: %s", string(raw))
	}

	if _, err := mgr.Authenticate("admin", "wrong-pass"); err == nil {
		t.Fatalf("expected error for wrong password")
	}
	if _, err := mgr.Authenticate("nobody", "s3cret-pass!"); err == nil {
		t.Fatalf("expected error for unknown user")
	}
	if _, err := HashPassword(""); err == nil {
		t.Fatalf("expected error for empty password")
	}
}

func TestAclManager_ExportImportPreservesPasswordHashesAndRules(t *testing.T) {
	src := NewAclManager()
	if err := src.SetUserPassword("admin", "topsecret"); err != nil {
		t.Fatalf("set password: %v", err)
	}
	hash, err := HashPassword("alice-pw")
	if err != nil {
		t.Fatalf("hash password: %v", err)
	}
	if err := src.AddUser(&User{Username: "alice", Role: RoleProducer, PasswordHash: hash}); err != nil {
		t.Fatalf("add user: %v", err)
	}
	if err := src.AddRule(&AclRule{
		ID:           "rule-1",
		Principal:    "User:alice",
		ResourceType: ResourceTypeTopic,
		ResourceName: "orders-*",
		Operation:    OperationWrite,
		Permission:   PermissionAllow,
	}); err != nil {
		t.Fatalf("add rule: %v", err)
	}

	exported, err := src.ExportState()
	if err != nil {
		t.Fatalf("ExportState: %v", err)
	}

	dst := NewAclManager()
	if err := dst.ImportState(exported); err != nil {
		t.Fatalf("ImportState: %v", err)
	}

	if _, err := dst.Authenticate("admin", "topsecret"); err != nil {
		t.Fatalf("restored admin auth failed: %v", err)
	}
	if _, err := dst.Authenticate("alice", "alice-pw"); err != nil {
		t.Fatalf("restored alice auth failed: %v", err)
	}
	if !dst.Authorize("User:alice", ResourceTypeTopic, "orders-123", OperationWrite) {
		t.Fatalf("expected restored ACL rule to authorize alice")
	}
}

func TestJWT_SignAndVerify(t *testing.T) {
	secret := []byte("super-secret-signing-key")
	now := time.Unix(1700000000, 0).UTC()

	token, err := signJWTAt(secret, "alice", RoleOperator, time.Hour, now)
	if err != nil {
		t.Fatalf("signJWTAt: %v", err)
	}

	claims, err := verifyJWTAt(secret, token, now.Add(30*time.Minute))
	if err != nil {
		t.Fatalf("verifyJWTAt: %v", err)
	}
	if claims.Subject != "alice" || claims.Role != RoleOperator {
		t.Fatalf("unexpected claims: %+v", claims)
	}

	// Expired token
	if _, err := verifyJWTAt(secret, token, now.Add(2*time.Hour)); err != ErrExpiredToken {
		t.Fatalf("expected ErrExpiredToken, got %v", err)
	}

	// Wrong secret
	if _, err := verifyJWTAt([]byte("wrong-secret"), token, now.Add(5*time.Minute)); err == nil {
		t.Fatalf("expected error with wrong secret")
	}

	// Tampered payload
	parts := strings.Split(token, ".")
	tampered := parts[0] + "." + parts[1] + "x." + parts[2]
	if _, err := verifyJWTAt(secret, tampered, now.Add(5*time.Minute)); err == nil {
		t.Fatalf("expected error for tampered token")
	}
}
