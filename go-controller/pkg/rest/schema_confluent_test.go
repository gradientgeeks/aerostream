package rest_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gradientgeeks/aerostream/go-controller/pkg/rest"
	"github.com/gradientgeeks/aerostream/go-controller/pkg/schemaregistry"
)

func TestConfluentSchemaRegistryEndpoints(t *testing.T) {
	reg := schemaregistry.NewRegistry()
	srv := rest.NewServer(nil, "127.0.0.1:0", reg)
	mux := http.NewServeMux()
	srv.RegisterRoutes(mux)

	// 1. GET /schemas/types
	req := httptest.NewRequest(http.MethodGet, "/schemas/types", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("GET /schemas/types: expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var types []string
	if err := json.Unmarshal(w.Body.Bytes(), &types); err != nil || len(types) != 3 {
		t.Fatalf("unexpected /schemas/types response: %s", w.Body.String())
	}

	// 2. Register two versions under "orders-value"
	v1Body, _ := json.Marshal(map[string]interface{}{"schema": sampleAvro, "schemaType": "AVRO"})
	req = httptest.NewRequest(http.MethodPost, "/subjects/orders-value/versions", bytes.NewReader(v1Body))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("register v1: %d %s", w.Code, w.Body.String())
	}

	v2Body, _ := json.Marshal(map[string]interface{}{"schema": sampleAvroWithDefault, "schemaType": "AVRO"})
	req = httptest.NewRequest(http.MethodPost, "/subjects/orders-value/versions", bytes.NewReader(v2Body))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("register v2: %d %s", w.Code, w.Body.String())
	}

	// 3. POST /subjects/{s} (schema lookup)
	req = httptest.NewRequest(http.MethodPost, "/subjects/orders-value", bytes.NewReader(v1Body))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("POST /subjects/orders-value lookup: expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var lookedUp schemaregistry.Schema
	if err := json.Unmarshal(w.Body.Bytes(), &lookedUp); err != nil || lookedUp.Version != 1 || lookedUp.Subject != "orders-value" {
		t.Fatalf("unexpected lookup result: %+v", lookedUp)
	}

	// Lookup unregistered schema -> 404
	unregBody, _ := json.Marshal(map[string]interface{}{"schema": `{"type":"string"}`, "schemaType": "AVRO"})
	req = httptest.NewRequest(http.MethodPost, "/subjects/orders-value", bytes.NewReader(unregBody))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for unregistered schema lookup, got %d", w.Code)
	}

	// 4. DELETE /subjects/{s}/versions/{v}
	req = httptest.NewRequest(http.MethodDelete, "/subjects/orders-value/versions/1", nil)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("DELETE version 1: expected 200, got %d: %s", w.Code, w.Body.String())
	}
	if strings.TrimSpace(w.Body.String()) != "1" {
		t.Fatalf("expected deleted version 1, got %q", w.Body.String())
	}

	// Verify version 1 is gone and version 2 remains
	req = httptest.NewRequest(http.MethodGet, "/subjects/orders-value/versions", nil)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if strings.TrimSpace(w.Body.String()) != "[2]" {
		t.Fatalf("expected remaining versions [2], got %s", w.Body.String())
	}

	// 5. GET/PUT /mode and /mode/{subject} + READONLY enforcement
	req = httptest.NewRequest(http.MethodGet, "/mode", nil)
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "READWRITE") {
		t.Fatalf("GET /mode unexpected: %d %s", w.Code, w.Body.String())
	}

	req = httptest.NewRequest(http.MethodPut, "/mode/orders-value", strings.NewReader(`{"mode":"READONLY"}`))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "READONLY") {
		t.Fatalf("PUT /mode/orders-value unexpected: %d %s", w.Code, w.Body.String())
	}

	// Registration under READONLY subject must fail with 422
	req = httptest.NewRequest(http.MethodPost, "/subjects/orders-value/versions", bytes.NewReader(v1Body))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 under READONLY mode, got %d: %s", w.Code, w.Body.String())
	}

	// Restore READWRITE
	req = httptest.NewRequest(http.MethodPut, "/mode/orders-value", strings.NewReader(`{"mode":"READWRITE"}`))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("restore READWRITE failed: %d", w.Code)
	}

	// 6. PUT /config/{s} with BACKWARD_TRANSITIVE
	req = httptest.NewRequest(http.MethodPut, "/config/orders-value", strings.NewReader(`{"compatibility":"BACKWARD_TRANSITIVE"}`))
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "BACKWARD_TRANSITIVE") {
		t.Fatalf("PUT /config/orders-value BACKWARD_TRANSITIVE failed: %d %s", w.Code, w.Body.String())
	}
}
