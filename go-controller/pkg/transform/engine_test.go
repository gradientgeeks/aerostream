package transform

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"sync"
	"testing"
)

func TestEngine_SeedTransforms(t *testing.T) {
	eng := NewEngine().SeedDefaultTransforms()
	list := eng.ListTransforms()
	if len(list) < 2 {
		t.Fatalf("expected at least 2 seeded transforms, got %d", len(list))
	}

	pii, err := eng.GetTransform("pii-masker-orders")
	if err != nil {
		t.Fatalf("failed to get pii-masker-orders: %v", err)
	}
	if pii.Type != TypeMaskPII {
		t.Errorf("expected type MASK_PII, got %s", pii.Type)
	}
	if pii.SourceTopic != "orders" || pii.TargetTopic != "orders-sanitized" {
		t.Errorf("unexpected topics: %s -> %s", pii.SourceTopic, pii.TargetTopic)
	}

	telemetry, err := eng.GetTransform("telemetry-filter-critical")
	if err != nil {
		t.Fatalf("failed to get telemetry-filter-critical: %v", err)
	}
	if telemetry.Type != TypeFilter {
		t.Errorf("expected type FILTER, got %s", telemetry.Type)
	}
}

func TestEngine_RegisterAndLifecycle(t *testing.T) {
	eng := NewEngine()

	custom := &Transform{
		Name:        "custom-json-mapper",
		SourceTopic: "raw-clicks",
		TargetTopic: "enriched-clicks",
		Type:        TypeJSONMap,
		Config: map[string]string{
			"set_env": "production",
		},
	}

	err := eng.RegisterTransform(custom)
	if err != nil {
		t.Fatalf("failed to register custom transform: %v", err)
	}

	// Duplicate registration should fail
	err = eng.RegisterTransform(custom)
	if err == nil {
		t.Fatalf("expected error on duplicate registration, got nil")
	}

	// Verify it can be retrieved
	fetched, err := eng.GetTransform("custom-json-mapper")
	if err != nil {
		t.Fatalf("failed to retrieve registered transform: %v", err)
	}
	if fetched.Status != StatusRunning {
		t.Errorf("expected status RUNNING, got %s", fetched.Status)
	}

	// Pause
	err = eng.PauseTransform("custom-json-mapper")
	if err != nil {
		t.Fatalf("failed to pause: %v", err)
	}
	fetched, _ = eng.GetTransform("custom-json-mapper")
	if fetched.Status != StatusPaused {
		t.Errorf("expected status PAUSED, got %s", fetched.Status)
	}

	// Resume
	err = eng.ResumeTransform("custom-json-mapper")
	if err != nil {
		t.Fatalf("failed to resume: %v", err)
	}
	fetched, _ = eng.GetTransform("custom-json-mapper")
	if fetched.Status != StatusRunning {
		t.Errorf("expected status RUNNING, got %s", fetched.Status)
	}

	// Delete
	err = eng.DeleteTransform("custom-json-mapper")
	if err != nil {
		t.Fatalf("failed to delete: %v", err)
	}
	_, err = eng.GetTransform("custom-json-mapper")
	if err != ErrTransformNotFound {
		t.Fatalf("expected ErrTransformNotFound, got %v", err)
	}
}

func TestEngine_ExecuteMaskPII(t *testing.T) {
	eng := NewEngine().SeedDefaultTransforms()
	piiTransform, err := eng.GetTransform("pii-masker-orders")
	if err != nil {
		t.Fatalf("failed to get pii transform: %v", err)
	}

	input := `{
		"order_id": "ORD-9912",
		"customer": {
			"name": "Jane Doe",
			"email": "jane@example.com",
			"credit_card": "4111-2222-3333-4444",
			"cvv": "123",
			"password": "supersecretpassword"
		},
		"amount": 149.99
	}`

	out, drop, err := eng.ExecuteTransform(piiTransform, []byte(input))
	if err != nil {
		t.Fatalf("execute transform failed: %v", err)
	}
	if drop {
		t.Fatalf("expected drop=false for PII transform, got true")
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("failed to unmarshal output: %v", err)
	}

	cust, ok := parsed["customer"].(map[string]interface{})
	if !ok {
		t.Fatalf("customer object missing in output")
	}

	if cust["credit_card"] != "***" {
		t.Errorf("expected credit_card to be masked, got %v", cust["credit_card"])
	}
	if cust["cvv"] != "***" {
		t.Errorf("expected cvv to be masked, got %v", cust["cvv"])
	}
	if cust["password"] != "***" {
		t.Errorf("expected password to be masked, got %v", cust["password"])
	}
	if cust["email"] != "***" {
		t.Errorf("expected email to be masked, got %v", cust["email"])
	}
	if cust["name"] != "Jane Doe" {
		t.Errorf("expected name to be preserved, got %v", cust["name"])
	}
	if parsed["order_id"] != "ORD-9912" {
		t.Errorf("expected order_id to be preserved, got %v", parsed["order_id"])
	}
}

func TestEngine_ExecuteFilter(t *testing.T) {
	eng := NewEngine().SeedDefaultTransforms()
	filterTransform, err := eng.GetTransform("telemetry-filter-critical")
	if err != nil {
		t.Fatalf("failed to get filter transform: %v", err)
	}

	// Payload with level == CRITICAL -> Should PASS (drop == false)
	criticalPayload := `{"device_id": "sensor-01", "level": "CRITICAL", "temp": 105.4}`
	out, drop, err := eng.ExecuteTransform(filterTransform, []byte(criticalPayload))
	if err != nil {
		t.Fatalf("unexpected error on filter exec: %v", err)
	}
	if drop {
		t.Errorf("expected critical record to NOT be dropped")
	}
	if len(out) == 0 {
		t.Errorf("expected non-empty output for passed record")
	}

	// Payload with level == INFO -> Should DROP (drop == true)
	infoPayload := `{"device_id": "sensor-02", "level": "INFO", "temp": 72.1}`
	out, drop, err = eng.ExecuteTransform(filterTransform, []byte(infoPayload))
	if err != nil {
		t.Fatalf("unexpected error on filter exec: %v", err)
	}
	if !drop {
		t.Errorf("expected INFO record to be DROPPED")
	}
	if out != nil {
		t.Errorf("expected nil output for dropped record")
	}
}

func TestEngine_ExecuteJSONMap(t *testing.T) {
	eng := NewEngine()
	xform := &Transform{
		Name:        "enrich-test",
		SourceTopic: "src",
		TargetTopic: "dst",
		Type:        TypeJSONMap,
		Config: map[string]string{
			"set_region":    "us-east-1",
			"rename_fields": "old_name:new_name",
			"remove_fields": "debug_info",
		},
	}
	_ = eng.RegisterTransform(xform)

	payload := `{"old_name": "alpha", "debug_info": "trace-123", "value": 42}`
	out, drop, err := eng.ExecuteTransform(xform, []byte(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if drop {
		t.Fatalf("expected drop == false")
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("failed to unmarshal output: %v", err)
	}

	if parsed["region"] != "us-east-1" {
		t.Errorf("expected set_region to be injected, got %v", parsed["region"])
	}
	if parsed["new_name"] != "alpha" {
		t.Errorf("expected renamed field new_name, got %v", parsed["new_name"])
	}
	if _, exists := parsed["old_name"]; exists {
		t.Errorf("old_name should have been removed")
	}
	if _, exists := parsed["debug_info"]; exists {
		t.Errorf("debug_info should have been removed")
	}
	if parsed["_engine"] != "aerostream-inline" {
		t.Errorf("expected _engine metadata")
	}
}

func sleb128(v int32) []byte {
	var out []byte
	for {
		b := byte(v & 0x7f)
		v >>= 7
		if (v == 0 && (b&0x40) == 0) || (v == -1 && (b&0x40) != 0) {
			out = append(out, b)
			break
		}
		out = append(out, b|0x80)
	}
	return out
}

func uleb128(v uint32) []byte {
	var out []byte
	for {
		b := byte(v & 0x7f)
		v >>= 7
		if v != 0 {
			b |= 0x80
		}
		out = append(out, b)
		if v == 0 {
			break
		}
	}
	return out
}

func wasmStr(s string) []byte {
	out := uleb128(uint32(len(s)))
	return append(out, []byte(s)...)
}

func wasmSection(id byte, body []byte) []byte {
	out := []byte{id}
	out = append(out, uleb128(uint32(len(body)))...)
	return append(out, body...)
}

// buildUppercaseWASIModule builds a minimal valid wasm32-wasi module that reads
// stdin via fd_read, uppercases ASCII 'a'..'z' in linear memory, and writes the
// transformed bytes to stdout via fd_write.
func buildUppercaseWASIModule() []byte {
	wasm := []byte{0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00}

	// Type section: 2 types: (i32,i32,i32,i32)->(i32) and ()->()
	typeSec := []byte{
		2,
		0x60, 4, 0x7f, 0x7f, 0x7f, 0x7f, 1, 0x7f,
		0x60, 0, 0,
	}
	wasm = append(wasm, wasmSection(1, typeSec)...)

	// Import section: fd_read (idx 0) and fd_write (idx 1)
	var impSec []byte
	impSec = append(impSec, 2)
	impSec = append(impSec, wasmStr("wasi_snapshot_preview1")...)
	impSec = append(impSec, wasmStr("fd_read")...)
	impSec = append(impSec, 0x00, 0x00)
	impSec = append(impSec, wasmStr("wasi_snapshot_preview1")...)
	impSec = append(impSec, wasmStr("fd_write")...)
	impSec = append(impSec, 0x00, 0x00)
	wasm = append(wasm, wasmSection(2, impSec)...)

	// Function section: 1 func (idx 2) of type 1
	wasm = append(wasm, wasmSection(3, []byte{1, 1})...)

	// Memory section: 1 memory, min 1 page
	wasm = append(wasm, wasmSection(5, []byte{1, 0x00, 1})...)

	// Export section: "memory" (mem 0) and "_start" (func 2)
	var expSec []byte
	expSec = append(expSec, 2)
	expSec = append(expSec, wasmStr("memory")...)
	expSec = append(expSec, 0x02, 0x00)
	expSec = append(expSec, wasmStr("_start")...)
	expSec = append(expSec, 0x00, 0x02)
	wasm = append(wasm, wasmSection(7, expSec)...)

	// Code section: _start body
	var fn []byte
	fn = append(fn, 1, 3, 0x7f) // 3 i32 locals: 0=nread, 1=i, 2=ch
	// iov.buf = 1024 at addr 0
	fn = append(fn, 0x41, 0x00, 0x41)
	fn = append(fn, sleb128(1024)...)
	fn = append(fn, 0x36, 0x02, 0x00) // i32.store align=2 offset=0
	// iov.len = 4096 at addr 4
	fn = append(fn, 0x41, 0x04, 0x41)
	fn = append(fn, sleb128(4096)...)
	fn = append(fn, 0x36, 0x02, 0x00)
	// fd_read(0, 0, 1, 16)
	fn = append(fn, 0x41, 0x00, 0x41, 0x00, 0x41, 0x01, 0x41, 0x10, 0x10, 0x00, 0x1a)
	// local 0 = mem[16] (nread)
	fn = append(fn, 0x41, 0x10, 0x28, 0x02, 0x00, 0x21, 0x00)
	// local 1 = 0 (i)
	fn = append(fn, 0x41, 0x00, 0x21, 0x01)
	// block { loop { if i >= nread break; ... } }
	fn = append(fn, 0x02, 0x40, 0x03, 0x40)
	fn = append(fn, 0x20, 0x01, 0x20, 0x00, 0x4f, 0x0d, 0x01) // i >= nread -> br_if 1
	// ch = mem8u[1024 + i]
	fn = append(fn, 0x41)
	fn = append(fn, sleb128(1024)...)
	fn = append(fn, 0x20, 0x01, 0x6a, 0x2d, 0x00, 0x00, 0x21, 0x02)
	// if ch >= 'a' (97) && ch <= 'z' (122)
	fn = append(fn, 0x20, 0x02, 0x41)
	fn = append(fn, sleb128(97)...)
	fn = append(fn, 0x4f) // i32.ge_u
	fn = append(fn, 0x20, 0x02, 0x41)
	fn = append(fn, sleb128(122)...)
	fn = append(fn, 0x4d) // i32.le_u
	fn = append(fn, 0x71) // i32.and
	fn = append(fn, 0x04, 0x40)
	fn = append(fn, 0x41)
	fn = append(fn, sleb128(1024)...)
	fn = append(fn, 0x20, 0x01, 0x6a) // addr = 1024 + i
	fn = append(fn, 0x20, 0x02, 0x41, 0x20, 0x6b) // ch - 32
	fn = append(fn, 0x3a, 0x00, 0x00) // i32.store8
	fn = append(fn, 0x0b) // end if
	// i = i + 1; br 0
	fn = append(fn, 0x20, 0x01, 0x41, 0x01, 0x6a, 0x21, 0x01, 0x0c, 0x00)
	fn = append(fn, 0x0b, 0x0b) // end loop, end block
	// iov.len = nread at addr 4
	fn = append(fn, 0x41, 0x04, 0x20, 0x00, 0x36, 0x02, 0x00)
	// fd_write(1, 0, 1, 24)
	fn = append(fn, 0x41, 0x01, 0x41, 0x00, 0x41, 0x01, 0x41, 0x18, 0x10, 0x01, 0x1a)
	fn = append(fn, 0x0b) // end func

	var codeSec []byte
	codeSec = append(codeSec, 1)
	codeSec = append(codeSec, uleb128(uint32(len(fn)))...)
	codeSec = append(codeSec, fn...)
	wasm = append(wasm, wasmSection(10, codeSec)...)
	return wasm
}

// buildNoopWASIModule builds a valid WASI module whose _start does nothing
// (empty stdout -> drops message).
func buildNoopWASIModule() []byte {
	wasm := []byte{0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00}
	wasm = append(wasm, wasmSection(1, []byte{1, 0x60, 0, 0})...)
	wasm = append(wasm, wasmSection(3, []byte{1, 0})...)
	wasm = append(wasm, wasmSection(5, []byte{1, 0x00, 1})...)
	var expSec []byte
	expSec = append(expSec, 2)
	expSec = append(expSec, wasmStr("memory")...)
	expSec = append(expSec, 0x02, 0x00)
	expSec = append(expSec, wasmStr("_start")...)
	expSec = append(expSec, 0x00, 0x00)
	wasm = append(wasm, wasmSection(7, expSec)...)
	fn := []byte{0, 0x0b} // 0 locals, end
	wasm = append(wasm, wasmSection(10, append([]byte{1, byte(len(fn))}, fn...))...)
	return wasm
}

// buildInfiniteLoopWASIModule builds a valid WASI module whose _start spins forever.
func buildInfiniteLoopWASIModule() []byte {
	wasm := []byte{0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00}
	wasm = append(wasm, wasmSection(1, []byte{1, 0x60, 0, 0})...)
	wasm = append(wasm, wasmSection(3, []byte{1, 0})...)
	wasm = append(wasm, wasmSection(5, []byte{1, 0x00, 1})...)
	var expSec []byte
	expSec = append(expSec, 2)
	expSec = append(expSec, wasmStr("memory")...)
	expSec = append(expSec, 0x02, 0x00)
	expSec = append(expSec, wasmStr("_start")...)
	expSec = append(expSec, 0x00, 0x00)
	wasm = append(wasm, wasmSection(7, expSec)...)
	fn := []byte{0, 0x03, 0x40, 0x0c, 0x00, 0x0b, 0x0b} // loop { br 0 } end
	wasm = append(wasm, wasmSection(10, append([]byte{1, byte(len(fn))}, fn...))...)
	return wasm
}

func TestEngine_ExecuteWASM(t *testing.T) {
	eng := NewEngine()

	// 1. Real WASI module transforming stdin -> stdout
	wasmB64 := base64.StdEncoding.EncodeToString(buildUppercaseWASIModule())
	wasmXform := &Transform{
		Name:        "wasm-uppercase",
		SourceTopic: "raw",
		TargetTopic: "processed",
		Type:        TypeWASM,
		Code:        wasmB64,
	}
	if err := eng.RegisterTransform(wasmXform); err != nil {
		t.Fatalf("RegisterTransform valid wasm failed: %v", err)
	}

	payload := `{"greeting":"hello","target":"world"}`
	out, drop, err := eng.ExecuteTransform(wasmXform, []byte(payload))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if drop {
		t.Fatalf("expected drop == false")
	}
	want := `{"GREETING":"HELLO","TARGET":"WORLD"}`
	if string(out) != want {
		t.Fatalf("wasm stdout = %q, want %q", string(out), want)
	}
	if wasmXform.LastExecutionUs < 0 {
		t.Fatalf("expected non-negative measured LastExecutionUs, got %d", wasmXform.LastExecutionUs)
	}

	// 2. Real WASI module producing empty stdout -> dropped
	dropXform := &Transform{
		Name:        "wasm-dropper",
		SourceTopic: "raw",
		TargetTopic: "processed",
		Type:        TypeWASM,
		Code:        base64.StdEncoding.EncodeToString(buildNoopWASIModule()),
	}
	if err := eng.RegisterTransform(dropXform); err != nil {
		t.Fatalf("RegisterTransform drop wasm failed: %v", err)
	}
	out, drop, err = eng.ExecuteTransform(dropXform, []byte(payload))
	if err != nil || !drop || out != nil {
		t.Fatalf("expected dropped message (out=nil, drop=true, err=nil), got out=%q drop=%v err=%v", string(out), drop, err)
	}

	// 3. Infinite loop WASI module terminated by timeout_ms
	loopXform := &Transform{
		Name:        "wasm-timeout",
		SourceTopic: "raw",
		TargetTopic: "processed",
		Type:        TypeWASM,
		Config:      map[string]string{"timeout_ms": "50"},
		Code:        base64.StdEncoding.EncodeToString(buildInfiniteLoopWASIModule()),
	}
	if err := eng.RegisterTransform(loopXform); err != nil {
		t.Fatalf("RegisterTransform loop wasm failed: %v", err)
	}
	_, _, err = eng.ExecuteTransform(loopXform, []byte(payload))
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout error from infinite-loop wasm, got: %v", err)
	}

	// 4. Invalid/empty WASM modules must return an error instead of faking success
	for _, badCode := range []string{"", "(module (func $transform))", "not-base64!!!", base64.StdEncoding.EncodeToString([]byte("not a wasm binary"))} {
		bad := &Transform{
			Name:        "wasm-bad",
			SourceTopic: "raw",
			TargetTopic: "processed",
			Type:        TypeWASM,
			Code:        badCode,
		}
		if err := eng.RegisterTransform(bad); err == nil {
			t.Fatalf("expected RegisterTransform to reject invalid wasm code %q", badCode)
		}
		if _, _, err := eng.ExecuteTransform(bad, []byte(payload)); err == nil {
			t.Fatalf("expected ExecuteTransform to reject invalid wasm code %q", badCode)
		}
	}
}

func TestEngine_Concurrency(t *testing.T) {
	eng := NewEngine().SeedDefaultTransforms()
	t1, _ := eng.GetTransform("pii-masker-orders")

	payload := []byte(`{"credit_card": "1234-5678", "order_id": "X"}`)

	var wg sync.WaitGroup
	workers := 20
	iters := 50

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				_, _, _ = eng.ExecuteTransform(t1, payload)
				_ = eng.ListTransforms()
			}
		}()
	}

	wg.Wait()

	updated, err := eng.GetTransform("pii-masker-orders")
	if err != nil {
		t.Fatalf("failed to retrieve transform: %v", err)
	}
	if updated.MessagesProcessed < int64(workers*iters) {
		t.Errorf("expected MessagesProcessed >= %d, got %d", workers*iters, updated.MessagesProcessed)
	}
}

func TestEngine_FilterEdgeCases(t *testing.T) {
	eng := NewEngine()

	// Nested dot path filter
	nestedFilter := &Transform{
		Name:        "nested-filter",
		SourceTopic: "events",
		TargetTopic: "vip-events",
		Type:        TypeFilter,
		Config: map[string]string{
			"filter_expression": `user.tier == "VIP"`,
		},
	}
	_ = eng.RegisterTransform(nestedFilter)

	payloadPass := `{"user": {"tier": "VIP", "name": "Alice"}}`
	_, drop, err := eng.ExecuteTransform(nestedFilter, []byte(payloadPass))
	if err != nil || drop {
		t.Errorf("expected pass for VIP tier, drop=%v, err=%v", drop, err)
	}

	payloadFail := `{"user": {"tier": "STANDARD", "name": "Bob"}}`
	_, drop, err = eng.ExecuteTransform(nestedFilter, []byte(payloadFail))
	if err != nil || !drop {
		t.Errorf("expected drop for STANDARD tier, drop=%v, err=%v", drop, err)
	}

	// Numeric comparison filter (> 100)
	numFilter := &Transform{
		Name:        "amount-filter",
		SourceTopic: "transactions",
		TargetTopic: "large-tx",
		Type:        TypeFilter,
		Config: map[string]string{
			"filter_expression": `amount >= 100`,
		},
	}
	_ = eng.RegisterTransform(numFilter)

	payload100 := `{"tx_id": "tx-1", "amount": 100}`
	_, drop, _ = eng.ExecuteTransform(numFilter, []byte(payload100))
	if drop {
		t.Errorf("expected amount=100 to pass >= 100")
	}

	payload50 := `{"tx_id": "tx-2", "amount": 50}`
	_, drop, _ = eng.ExecuteTransform(numFilter, []byte(payload50))
	if !drop {
		t.Errorf("expected amount=50 to drop for >= 100")
	}

	// Contains filter
	containsFilter := &Transform{
		Name:        "msg-contains-filter",
		SourceTopic: "logs",
		TargetTopic: "fatal-logs",
		Type:        TypeFilter,
		Config: map[string]string{
			"filter_expression": `message contains "FATAL"`,
		},
	}
	_ = eng.RegisterTransform(containsFilter)

	logFatal := `{"message": "System crashed with FATAL exception"}`
	_, drop, _ = eng.ExecuteTransform(containsFilter, []byte(logFatal))
	if drop {
		t.Errorf("expected fatal log to pass")
	}

	logNormal := `{"message": "All systems operational"}`
	_, drop, _ = eng.ExecuteTransform(containsFilter, []byte(logNormal))
	if !drop {
		t.Errorf("expected normal log to drop")
	}
}

func TestEngine_ValidationErrors(t *testing.T) {
	eng := NewEngine()

	// Nil transform
	if err := eng.RegisterTransform(nil); err == nil {
		t.Errorf("expected error registering nil transform")
	}

	// Missing fields
	invalid := &Transform{Name: ""}
	if err := eng.RegisterTransform(invalid); err == nil {
		t.Errorf("expected error registering empty transform")
	}

	// Unknown type
	invalidType := &Transform{
		Name:        "test",
		SourceTopic: "src",
		TargetTopic: "dst",
		Type:        "UNKNOWN_TYPE",
	}
	if err := eng.RegisterTransform(invalidType); err == nil {
		t.Errorf("expected error registering unknown transform type")
	}

	// Non-existent operations
	if err := eng.PauseTransform("not-exists"); err != ErrTransformNotFound {
		t.Errorf("expected ErrTransformNotFound on pause")
	}
	if err := eng.ResumeTransform("not-exists"); err != ErrTransformNotFound {
		t.Errorf("expected ErrTransformNotFound on resume")
	}
	if err := eng.DeleteTransform("not-exists"); err != ErrTransformNotFound {
		t.Errorf("expected ErrTransformNotFound on delete")
	}
}
