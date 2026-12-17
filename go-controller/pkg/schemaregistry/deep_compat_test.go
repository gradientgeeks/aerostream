package schemaregistry_test

import (
	"errors"
	"testing"

	"github.com/gradientgeeks/aerostream/go-controller/pkg/schemaregistry"
)

func TestTransitiveCompatibilityModes(t *testing.T) {
	// Classic transitive scenario:
	// v1: {id: int, code: string}
	// v2: {id: int} -- removed "code" (BACKWARD compatible with v1)
	// v3: {id: int, code: int (default 0)} -- re-added "code" with incompatible type!
	//   v3 vs v2: BACKWARD compatible (v2 doesn't have "code", v3 provides default)
	//   v3 vs v1: BACKWARD INCOMPATIBLE (v1 had "code" as string, v3 has int!)
	v1 := `{"type":"record","name":"Item","fields":[{"name":"id","type":"int"},{"name":"code","type":"string"}]}`
	v2 := `{"type":"record","name":"Item","fields":[{"name":"id","type":"int"}]}`
	v3 := `{"type":"record","name":"Item","fields":[{"name":"id","type":"int"},{"name":"code","type":"int","default":0}]}`

	// Under BACKWARD (non-transitive): v3 succeeds against v2
	regNonTrans := schemaregistry.NewRegistry()
	_ = regNonTrans.SetCompatibility("items", schemaregistry.BACKWARD)
	if _, _, err := regNonTrans.RegisterSchema("items", schemaregistry.TypeAvro, v1); err != nil {
		t.Fatalf("v1: %v", err)
	}
	if _, _, err := regNonTrans.RegisterSchema("items", schemaregistry.TypeAvro, v2); err != nil {
		t.Fatalf("v2: %v", err)
	}
	if _, _, err := regNonTrans.RegisterSchema("items", schemaregistry.TypeAvro, v3); err != nil {
		t.Fatalf("expected v3 to pass non-transitive BACKWARD, got: %v", err)
	}

	// Under BACKWARD_TRANSITIVE: v3 MUST fail because it is incompatible with v1
	regTrans := schemaregistry.NewRegistry()
	if err := regTrans.SetCompatibility("items", schemaregistry.BACKWARD_TRANSITIVE); err != nil {
		t.Fatalf("SetCompatibility BACKWARD_TRANSITIVE: %v", err)
	}
	if _, _, err := regTrans.RegisterSchema("items", schemaregistry.TypeAvro, v1); err != nil {
		t.Fatalf("v1: %v", err)
	}
	if _, _, err := regTrans.RegisterSchema("items", schemaregistry.TypeAvro, v2); err != nil {
		t.Fatalf("v2: %v", err)
	}
	if _, _, err := regTrans.RegisterSchema("items", schemaregistry.TypeAvro, v3); !errors.Is(err, schemaregistry.ErrIncompatibleSchema) {
		t.Fatalf("expected ErrIncompatibleSchema under BACKWARD_TRANSITIVE, got: %v", err)
	}

	// Verify FORWARD_TRANSITIVE and FULL_TRANSITIVE are accepted and enforced
	for _, lvl := range []schemaregistry.CompatibilityLevel{schemaregistry.FORWARD_TRANSITIVE, schemaregistry.FULL_TRANSITIVE} {
		r := schemaregistry.NewRegistry()
		if err := r.SetCompatibility("s", lvl); err != nil {
			t.Fatalf("SetCompatibility %s failed: %v", lvl, err)
		}
		if r.GetCompatibility("s") != lvl {
			t.Fatalf("GetCompatibility = %s, want %s", r.GetCompatibility("s"), lvl)
		}
	}
}

func TestAvroDeepCompatibility(t *testing.T) {
	// 1. Nested record: adding required nested field fails BACKWARD; adding with default succeeds
	oldNested := `{
		"type": "record", "name": "Order",
		"fields": [
			{"name": "addr", "type": {"type": "record", "name": "Address", "fields": [{"name": "city", "type": "string"}]}}
		]
	}`
	newNestedBad := `{
		"type": "record", "name": "Order",
		"fields": [
			{"name": "addr", "type": {"type": "record", "name": "Address", "fields": [{"name": "city", "type": "string"}, {"name": "zip", "type": "string"}]}}
		]
	}`
	newNestedGood := `{
		"type": "record", "name": "Order",
		"fields": [
			{"name": "addr", "type": {"type": "record", "name": "Address", "fields": [{"name": "city", "type": "string"}, {"name": "zip", "type": "string", "default": ""}]}}
		]
	}`

	reg := schemaregistry.NewRegistry()
	_, _, _ = reg.RegisterSchema("nested", schemaregistry.TypeAvro, oldNested)
	if ok, _ := reg.TestCompatibility("nested", newNestedBad); ok {
		t.Fatalf("expected nested record without default to be BACKWARD incompatible")
	}
	if ok, err := reg.TestCompatibility("nested", newNestedGood); err != nil || !ok {
		t.Fatalf("expected nested record with default to be BACKWARD compatible: ok=%v err=%v", ok, err)
	}

	// 2. Array items & Map values recursive promotion
	oldArr := `{"type":"record","name":"R","fields":[{"name":"nums","type":{"type":"array","items":"int"}},{"name":"kv","type":{"type":"map","values":"int"}}]}`
	newArrPromoted := `{"type":"record","name":"R","fields":[{"name":"nums","type":{"type":"array","items":"long"}},{"name":"kv","type":{"type":"map","values":"double"}}]}`
	newArrBad := `{"type":"record","name":"R","fields":[{"name":"nums","type":{"type":"array","items":"string"}},{"name":"kv","type":{"type":"map","values":"int"}}]}`

	regArr := schemaregistry.NewRegistry()
	_, _, _ = regArr.RegisterSchema("arr", schemaregistry.TypeAvro, oldArr)
	if ok, err := regArr.TestCompatibility("arr", newArrPromoted); err != nil || !ok {
		t.Fatalf("expected array/map int->long/double promotion to be BACKWARD compatible: ok=%v err=%v", ok, err)
	}
	if ok, _ := regArr.TestCompatibility("arr", newArrBad); ok {
		t.Fatalf("expected array int->string to be incompatible")
	}

	// 3. Enum symbols: adding symbol is BACKWARD compatible; removing symbol is BACKWARD incompatible
	oldEnum := `{"type":"record","name":"E","fields":[{"name":"status","type":{"type":"enum","name":"Status","symbols":["NEW","OPEN"]}}]}`
	newEnumAdded := `{"type":"record","name":"E","fields":[{"name":"status","type":{"type":"enum","name":"Status","symbols":["NEW","OPEN","CLOSED"]}}]}`
	newEnumRemoved := `{"type":"record","name":"E","fields":[{"name":"status","type":{"type":"enum","name":"Status","symbols":["NEW"]}}]}`

	regEnum := schemaregistry.NewRegistry()
	_, _, _ = regEnum.RegisterSchema("enum", schemaregistry.TypeAvro, oldEnum)
	if ok, _ := regEnum.TestCompatibility("enum", newEnumAdded); !ok {
		t.Fatalf("expected adding enum symbol to be BACKWARD compatible")
	}
	if ok, _ := regEnum.TestCompatibility("enum", newEnumRemoved); ok {
		t.Fatalf("expected removing enum symbol without default to be BACKWARD incompatible")
	}

	// 4. Union widening vs narrowing
	oldScalar := `{"type":"record","name":"U","fields":[{"name":"v","type":"string"}]}`
	newUnion := `{"type":"record","name":"U","fields":[{"name":"v","type":["null","string"]}]}`

	regU := schemaregistry.NewRegistry()
	_, _, _ = regU.RegisterSchema("u", schemaregistry.TypeAvro, oldScalar)
	if ok, _ := regU.TestCompatibility("u", newUnion); !ok {
		t.Fatalf("expected string -> [null,string] to be BACKWARD compatible")
	}
	_ = regU.SetCompatibility("u", schemaregistry.FORWARD)
	if ok, _ := regU.TestCompatibility("u", newUnion); ok {
		t.Fatalf("expected string -> [null,string] to be FORWARD incompatible")
	}
}

func TestJSONSchemaDeepCompatibility(t *testing.T) {
	v1 := `{
		"type": "object",
		"properties": {
			"meta": {
				"type": "object",
				"properties": {
					"env": {"type": "string", "enum": ["dev", "prod"]}
				},
				"required": ["env"],
				"additionalProperties": true
			}
		},
		"required": ["meta"]
	}`

	// Tightening enum (removing "dev") fails BACKWARD
	v2EnumTight := `{
		"type": "object",
		"properties": {
			"meta": {
				"type": "object",
				"properties": {
					"env": {"type": "string", "enum": ["prod"]}
				},
				"required": ["env"],
				"additionalProperties": true
			}
		},
		"required": ["meta"]
	}`

	// Widening enum (adding "staging") passes BACKWARD
	v2EnumWide := `{
		"type": "object",
		"properties": {
			"meta": {
				"type": "object",
				"properties": {
					"env": {"type": "string", "enum": ["dev", "prod", "staging"]}
				},
				"required": ["env"],
				"additionalProperties": true
			}
		},
		"required": ["meta"]
	}`

	// Tightening additionalProperties true -> false fails BACKWARD
	v2ClosedAddl := `{
		"type": "object",
		"properties": {
			"meta": {
				"type": "object",
				"properties": {
					"env": {"type": "string", "enum": ["dev", "prod"]}
				},
				"required": ["env"],
				"additionalProperties": false
			}
		},
		"required": ["meta"]
	}`

	// Adding required nested property fails BACKWARD
	v2NestedReq := `{
		"type": "object",
		"properties": {
			"meta": {
				"type": "object",
				"properties": {
					"env": {"type": "string", "enum": ["dev", "prod"]},
					"region": {"type": "string"}
				},
				"required": ["env", "region"],
				"additionalProperties": true
			}
		},
		"required": ["meta"]
	}`

	reg := schemaregistry.NewRegistry()
	if _, _, err := reg.RegisterSchema("js", schemaregistry.TypeJSON, v1); err != nil {
		t.Fatalf("register v1: %v", err)
	}
	if ok, _ := reg.TestCompatibilityWithVersion("js", 0, schemaregistry.TypeJSON, v2EnumTight); ok {
		t.Fatalf("expected enum tightening to fail BACKWARD")
	}
	if ok, err := reg.TestCompatibilityWithVersion("js", 0, schemaregistry.TypeJSON, v2EnumWide); err != nil || !ok {
		t.Fatalf("expected enum widening to pass BACKWARD: ok=%v err=%v", ok, err)
	}
	if ok, _ := reg.TestCompatibilityWithVersion("js", 0, schemaregistry.TypeJSON, v2ClosedAddl); ok {
		t.Fatalf("expected additionalProperties true->false to fail BACKWARD")
	}
	if ok, _ := reg.TestCompatibilityWithVersion("js", 0, schemaregistry.TypeJSON, v2NestedReq); ok {
		t.Fatalf("expected adding required nested property to fail BACKWARD")
	}
}

func TestProtobufDeepCompatibility(t *testing.T) {
	// Two messages using tag 1 with different types must NOT collide!
	protoV1 := `
		syntax = "proto3";
		enum Status {
			UNKNOWN = 0;
			ACTIVE = 1;
		}
		message Order {
			string id = 1;
			repeated string tags = 2;
			map<string, int32> attrs = 3;
		}
		message Audit {
			int64 timestamp = 1;
		}
	`
	// Compatible evolution: add field to Order and new enum value
	protoV2Good := `
		syntax = "proto3";
		enum Status {
			UNKNOWN = 0;
			ACTIVE = 1;
			ARCHIVED = 2;
		}
		message Order {
			string id = 1;
			repeated string tags = 2;
			map<string, int32> attrs = 3;
			string currency = 4;
		}
		message Audit {
			int64 timestamp = 1;
		}
	`
	// Incompatible: changing repeated -> singular on tag 2
	protoV2BadRepeated := `
		syntax = "proto3";
		message Order {
			string id = 1;
			string tags = 2;
			map<string, int32> attrs = 3;
		}
	`
	// Incompatible: changing map value type on tag 3
	protoV2BadMap := `
		syntax = "proto3";
		message Order {
			string id = 1;
			repeated string tags = 2;
			map<string, string> attrs = 3;
		}
	`
	// Incompatible: removing enum value ACTIVE
	protoV2BadEnum := `
		syntax = "proto3";
		enum Status {
			UNKNOWN = 0;
		}
		message Order {
			string id = 1;
		}
	`

	reg := schemaregistry.NewRegistry()
	if _, _, err := reg.RegisterSchema("proto-deep", schemaregistry.TypeProtobuf, protoV1); err != nil {
		t.Fatalf("register protoV1: %v", err)
	}
	if ok, err := reg.TestCompatibilityWithVersion("proto-deep", 0, schemaregistry.TypeProtobuf, protoV2Good); err != nil || !ok {
		t.Fatalf("expected protoV2Good to be compatible (no cross-message tag 1 collision): ok=%v err=%v", ok, err)
	}
	if ok, _ := reg.TestCompatibilityWithVersion("proto-deep", 0, schemaregistry.TypeProtobuf, protoV2BadRepeated); ok {
		t.Fatalf("expected repeated->singular change to fail")
	}
	if ok, _ := reg.TestCompatibilityWithVersion("proto-deep", 0, schemaregistry.TypeProtobuf, protoV2BadMap); ok {
		t.Fatalf("expected map value type change to fail")
	}
	if ok, _ := reg.TestCompatibilityWithVersion("proto-deep", 0, schemaregistry.TypeProtobuf, protoV2BadEnum); ok {
		t.Fatalf("expected removing enum symbol to fail BACKWARD")
	}
}
