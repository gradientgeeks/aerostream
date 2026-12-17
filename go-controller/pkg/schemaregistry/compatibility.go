package schemaregistry

import (
	"bufio"
	"encoding/json"
	"fmt"
	"reflect"
	"regexp"
	"strings"
)

func baseCompatLevel(level CompatibilityLevel) CompatibilityLevel {
	switch level {
	case BACKWARD_TRANSITIVE:
		return BACKWARD
	case FORWARD_TRANSITIVE:
		return FORWARD
	case FULL_TRANSITIVE:
		return FULL
	default:
		return level
	}
}

func isTransitiveLevel(level CompatibilityLevel) bool {
	return level == BACKWARD_TRANSITIVE || level == FORWARD_TRANSITIVE || level == FULL_TRANSITIVE
}

// checkCompatibilitySeries evaluates newSchema against either the latest prior
// schema (for non-transitive levels) or all prior schemas (for *_TRANSITIVE levels).
func checkCompatibilitySeries(level CompatibilityLevel, priorSchemas []*Schema, newSchema *Schema) (bool, error) {
	if level == NONE || len(priorSchemas) == 0 {
		return true, nil
	}
	if isTransitiveLevel(level) {
		for i := len(priorSchemas) - 1; i >= 0; i-- {
			ok, err := checkCompatibility(level, priorSchemas[i], newSchema)
			if err != nil || !ok {
				return ok, err
			}
		}
		return true, nil
	}
	return checkCompatibility(level, priorSchemas[len(priorSchemas)-1], newSchema)
}

// checkCompatibility evaluates whether newSchema is compatible with oldSchema under the given level.
func checkCompatibility(level CompatibilityLevel, oldSchema, newSchema *Schema) (bool, error) {
	base := baseCompatLevel(level)
	switch base {
	case NONE:
		return true, nil
	case BACKWARD, FORWARD, FULL:
		// proceed with validation
	default:
		return false, fmt.Errorf("%w: %s", ErrInvalidCompatLevel, level)
	}

	// Identical canonical schemas are unconditionally compatible
	if oldSchema.Schema == newSchema.Schema {
		return true, nil
	}

	// Schema types must match
	if strings.ToUpper(oldSchema.Type) != strings.ToUpper(newSchema.Type) {
		return false, fmt.Errorf("schema types mismatch: %s vs %s", oldSchema.Type, newSchema.Type)
	}

	sType := strings.ToUpper(newSchema.Type)
	switch sType {
	case TypeAvro:
		return checkAvroCompatibility(base, oldSchema.Schema, newSchema.Schema)
	case TypeJSON:
		return checkJSONCompatibility(base, oldSchema.Schema, newSchema.Schema)
	case TypeProtobuf:
		return checkProtobufCompatibility(base, oldSchema.Schema, newSchema.Schema)
	default:
		return false, fmt.Errorf("unsupported schema type: %s", sType)
	}
}

// =============================================================================
// Deep Avro Compatibility (records, nested types, arrays, maps, enums, unions)
// =============================================================================

type avroField struct {
	name       string
	rawType    interface{}
	hasDefault bool
}

func checkAvroCompatibility(level CompatibilityLevel, oldStr, newStr string) (bool, error) {
	var oldObj, newObj interface{}
	if err := json.Unmarshal([]byte(oldStr), &oldObj); err != nil {
		return false, fmt.Errorf("invalid old avro schema: %w", err)
	}
	if err := json.Unmarshal([]byte(newStr), &newObj); err != nil {
		return false, fmt.Errorf("invalid new avro schema: %w", err)
	}

	oldNamed := make(map[string]map[string]interface{})
	newNamed := make(map[string]map[string]interface{})
	collectAvroNamedTypes(oldObj, oldNamed)
	collectAvroNamedTypes(newObj, newNamed)

	switch level {
	case BACKWARD:
		return avroCanRead(oldObj, newObj, oldNamed, newNamed, true, map[string]bool{}), nil
	case FORWARD:
		return avroCanRead(newObj, oldObj, newNamed, oldNamed, false, map[string]bool{}), nil
	case FULL:
		return avroCanRead(oldObj, newObj, oldNamed, newNamed, true, map[string]bool{}) &&
			avroCanRead(newObj, oldObj, newNamed, oldNamed, false, map[string]bool{}), nil
	default:
		return false, fmt.Errorf("unknown compatibility level: %s", level)
	}
}

func collectAvroNamedTypes(node interface{}, named map[string]map[string]interface{}) {
	switch v := node.(type) {
	case map[string]interface{}:
		t, _ := v["type"].(string)
		if name, ok := v["name"].(string); ok && name != "" && (t == "record" || t == "enum" || t == "fixed") {
			named[name] = v
			if ns, ok := v["namespace"].(string); ok && ns != "" && !strings.Contains(name, ".") {
				named[ns+"."+name] = v
			}
		}
		if fields, ok := v["fields"].([]interface{}); ok {
			for _, f := range fields {
				if fm, ok := f.(map[string]interface{}); ok {
					collectAvroNamedTypes(fm["type"], named)
				}
			}
		}
		if items, ok := v["items"]; ok {
			collectAvroNamedTypes(items, named)
		}
		if values, ok := v["values"]; ok {
			collectAvroNamedTypes(values, named)
		}
	case []interface{}:
		for _, elem := range v {
			collectAvroNamedTypes(elem, named)
		}
	}
}

func resolveAvroType(node interface{}, named map[string]map[string]interface{}) interface{} {
	if s, ok := node.(string); ok {
		if def, found := named[s]; found {
			return def
		}
	}
	if m, ok := node.(map[string]interface{}); ok {
		if inner, hasType := m["type"]; hasType {
			// Wrapper object like {"type": "string", "logicalType": ...}
			if _, isPrim := inner.(string); isPrim {
				switch inner.(string) {
				case "record", "enum", "array", "map", "fixed":
					return m
				default:
					if def, found := named[inner.(string)]; found {
						return def
					}
					return inner
				}
			}
			if _, isUnion := inner.([]interface{}); isUnion {
				return inner
			}
		}
	}
	return node
}

// avroCanRead reports whether a reader using readerSchema can read data written
// with writerSchema (i.e. BACKWARD when writer=old, reader=new; FORWARD when writer=new, reader=old).
func avroCanRead(writer, reader interface{}, writerNamed, readerNamed map[string]map[string]interface{}, rejectDefaultRemoval bool, seen map[string]bool) bool {
	writer = resolveAvroType(writer, writerNamed)
	reader = resolveAvroType(reader, readerNamed)

	// 1. Writer is a union: every writer branch must be readable by reader.
	if wUnion, ok := writer.([]interface{}); ok {
		for _, wb := range wUnion {
			if !avroCanRead(wb, reader, writerNamed, readerNamed, rejectDefaultRemoval, seen) {
				return false
			}
		}
		return true
	}

	// 2. Reader is a union (writer is not): at least one reader branch must be able to read writer.
	if rUnion, ok := reader.([]interface{}); ok {
		for _, rb := range rUnion {
			if avroCanRead(writer, rb, writerNamed, readerNamed, rejectDefaultRemoval, seen) {
				return true
			}
		}
		return false
	}

	// 3. Primitives & promotions
	wStr, wIsStr := writer.(string)
	rStr, rIsStr := reader.(string)
	if wIsStr && rIsStr {
		if wStr == rStr {
			return true
		}
		switch wStr {
		case "int":
			return rStr == "long" || rStr == "float" || rStr == "double"
		case "long":
			return rStr == "float" || rStr == "double"
		case "float":
			return rStr == "double"
		case "string":
			return rStr == "bytes"
		case "bytes":
			return rStr == "string"
		}
		return false
	}

	// 4. Complex types (record, array, map, enum, fixed)
	wMap, wIsMap := writer.(map[string]interface{})
	rMap, rIsMap := reader.(map[string]interface{})
	if !wIsMap || !rIsMap {
		return false
	}

	wKind, _ := wMap["type"].(string)
	rKind, _ := rMap["type"].(string)
	if wKind != rKind {
		return false
	}

	switch wKind {
	case "record":
		wName, _ := wMap["name"].(string)
		rName, _ := rMap["name"].(string)
		visitKey := wName + "->" + rName
		if wName != "" && rName != "" {
			if seen[visitKey] {
				return true
			}
			seen[visitKey] = true
		}

		wFieldsRaw, _ := wMap["fields"].([]interface{})
		rFieldsRaw, _ := rMap["fields"].([]interface{})
		wFields := parseAvroFields(wFieldsRaw)
		rFields := parseAvroFields(rFieldsRaw)

		for name, rf := range rFields {
			wf, exists := wFields[name]
			if !exists {
				if !rf.hasDefault {
					return false
				}
			} else {
				if rejectDefaultRemoval && wf.hasDefault && !rf.hasDefault {
					return false
				}
				if !avroCanRead(wf.rawType, rf.rawType, writerNamed, readerNamed, rejectDefaultRemoval, seen) {
					return false
				}
			}
		}
		return true

	case "array":
		return avroCanRead(wMap["items"], rMap["items"], writerNamed, readerNamed, rejectDefaultRemoval, seen)

	case "map":
		return avroCanRead(wMap["values"], rMap["values"], writerNamed, readerNamed, rejectDefaultRemoval, seen)

	case "enum":
		// Reader must recognize every symbol writer may emit, unless reader specifies a default symbol.
		if _, hasDefault := rMap["default"]; hasDefault {
			return true
		}
		rSyms := toStringSet(rMap["symbols"])
		for sym := range toStringSet(wMap["symbols"]) {
			if !rSyms[sym] {
				return false
			}
		}
		return true

	case "fixed":
		return reflect.DeepEqual(wMap["size"], rMap["size"])

	default:
		return reflect.DeepEqual(wMap, rMap)
	}
}

func parseAvroFields(fieldsRaw []interface{}) map[string]avroField {
	result := make(map[string]avroField, len(fieldsRaw))
	for _, f := range fieldsRaw {
		fMap, ok := f.(map[string]interface{})
		if !ok {
			continue
		}
		name, _ := fMap["name"].(string)
		if name == "" {
			continue
		}
		_, hasDefault := fMap["default"]
		result[name] = avroField{
			name:       name,
			rawType:    fMap["type"],
			hasDefault: hasDefault,
		}
	}
	return result
}

func toStringSet(raw interface{}) map[string]bool {
	out := make(map[string]bool)
	if list, ok := raw.([]interface{}); ok {
		for _, item := range list {
			if s, ok := item.(string); ok {
				out[s] = true
			}
		}
	}
	return out
}

// =============================================================================
// Deep JSON Schema Compatibility (nested objects, additionalProperties, enums)
// =============================================================================

func checkJSONCompatibility(level CompatibilityLevel, oldStr, newStr string) (bool, error) {
	var oldObj, newObj interface{}
	if err := json.Unmarshal([]byte(oldStr), &oldObj); err != nil {
		return false, fmt.Errorf("invalid old JSON schema: %w", err)
	}
	if err := json.Unmarshal([]byte(newStr), &newObj); err != nil {
		return false, fmt.Errorf("invalid new JSON schema: %w", err)
	}

	switch level {
	case BACKWARD:
		return jsonCanRead(oldObj, newObj), nil
	case FORWARD:
		return jsonCanRead(newObj, oldObj), nil
	case FULL:
		return jsonCanRead(oldObj, newObj) && jsonCanRead(newObj, oldObj), nil
	default:
		return false, fmt.Errorf("unknown compatibility level: %s", level)
	}
}

// jsonCanRead reports whether readerSchema can validate/read JSON documents
// produced according to writerSchema (BACKWARD: writer=old, reader=new).
func jsonCanRead(writer, reader interface{}) bool {
	if reflect.DeepEqual(writer, reader) {
		return true
	}

	wMap, wIsMap := writer.(map[string]interface{})
	rMap, rIsMap := reader.(map[string]interface{})
	if !wIsMap || !rIsMap {
		return false
	}

	// 1. Check JSON Schema "type" compatibility
	if !jsonTypesCompatible(wMap["type"], rMap["type"]) {
		return false
	}

	// 2. Check enum compatibility: reader must accept every enum value writer can emit.
	wEnum, wHasEnum := wMap["enum"].([]interface{})
	rEnum, rHasEnum := rMap["enum"].([]interface{})
	if rHasEnum {
		if !wHasEnum {
			// Writer was unconstrained, reader tightened to a closed enum -> incompatible.
			return false
		}
		for _, wVal := range wEnum {
			found := false
			for _, rVal := range rEnum {
				if reflect.DeepEqual(wVal, rVal) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
	}

	// 3. Check array "items" recursively
	if wItems, ok := wMap["items"]; ok {
		if rItems, ok := rMap["items"]; ok {
			if !jsonCanRead(wItems, rItems) {
				return false
			}
		}
	}

	// 4. Check object properties, required, and additionalProperties recursively
	wProps, wHasProps := wMap["properties"].(map[string]interface{})
	rProps, rHasProps := rMap["properties"].(map[string]interface{})
	if wHasProps || rHasProps {
		wReq := parseRequiredList(wMap["required"])
		rReq := parseRequiredList(rMap["required"])

		// Reader cannot require a property that wasn't required by writer (unless reader gives a default).
		for rName, rPropDef := range rProps {
			wPropDef, existed := wProps[rName]
			_, rHasDefault := mapGet(rPropDef, "default")
			if !existed {
				if rReq[rName] && !rHasDefault {
					return false
				}
			} else {
				if rReq[rName] && !wReq[rName] && !rHasDefault {
					return false
				}
				if !jsonCanRead(wPropDef, rPropDef) {
					return false
				}
			}
		}
		// Required fields in reader that aren't even in reader.properties
		for rName := range rReq {
			if _, inRProps := rProps[rName]; !inRProps {
				if !wReq[rName] {
					return false
				}
			}
		}

		// Check additionalProperties tightening/compatibility
		wAddl, wHasAddl := wMap["additionalProperties"]
		rAddl, rHasAddl := rMap["additionalProperties"]

		// Default in JSON Schema is additionalProperties: true (open).
		rClosed := rHasAddl && rAddl == false
		wClosed := wHasAddl && wAddl == false
		if rClosed {
			if !wClosed {
				// Writer was open (allowed arbitrary extra properties), reader is closed -> incompatible.
				return false
			}
			// Both closed: any property writer allowed that reader removed would now be rejected!
			for wName := range wProps {
				if _, existsInR := rProps[wName]; !existsInR {
					return false
				}
			}
		} else if rAddlMap, ok := rAddl.(map[string]interface{}); ok {
			if wAddlMap, ok := wAddl.(map[string]interface{}); ok {
				if !jsonCanRead(wAddlMap, rAddlMap) {
					return false
				}
			} else if !wClosed {
				// Writer allowed any additional property, reader constrained them to a schema.
				return false
			}
		}
	}

	return true
}

func mapGet(v interface{}, key string) (interface{}, bool) {
	m, ok := v.(map[string]interface{})
	if !ok {
		return nil, false
	}
	val, exists := m[key]
	return val, exists
}

func jsonTypesCompatible(wType, rType interface{}) bool {
	if rType == nil {
		return true
	}
	if wType == nil {
		return false
	}
	wTypes := normalizeJSONTypes(wType)
	rTypes := normalizeJSONTypes(rType)

	// Every type writer may produce must be accepted by reader.
	for _, wt := range wTypes {
		accepted := false
		for _, rt := range rTypes {
			if wt == rt || (wt == "integer" && rt == "number") {
				accepted = true
				break
			}
		}
		if !accepted {
			return false
		}
	}
	return true
}

func normalizeJSONTypes(raw interface{}) []string {
	switch v := raw.(type) {
	case string:
		return []string{v}
	case []interface{}:
		out := make([]string, 0, len(v))
		for _, item := range v {
			if s, ok := item.(string); ok {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func parseRequiredList(raw interface{}) map[string]bool {
	reqMap := make(map[string]bool)
	if list, ok := raw.([]interface{}); ok {
		for _, item := range list {
			if s, ok := item.(string); ok {
				reqMap[s] = true
			}
		}
	}
	return reqMap
}

// =============================================================================
// Deep Protobuf Compatibility (message-scoped tags, repeated, map, enum)
// =============================================================================

type protoFieldInfo struct {
	tag      string
	name     string
	typ      string
	repeated bool
	isMap    bool
	mapKey   string
	mapVal   string
}

type protoSchemaParsed struct {
	messages map[string]map[string]protoFieldInfo // messagePath -> tag -> field
	enums    map[string]map[string]string         // enumPath -> valueName -> number
}

var (
	protoMsgRegex   = regexp.MustCompile(`^message\s+([a-zA-Z0-9_]+)\s*\{?`)
	protoEnumRegex  = regexp.MustCompile(`^enum\s+([a-zA-Z0-9_]+)\s*\{?`)
	protoMapRegex   = regexp.MustCompile(`^map\s*<\s*([a-zA-Z0-9_.]+)\s*,\s*([a-zA-Z0-9_.]+)\s*>\s+([a-zA-Z0-9_]+)\s*=\s*([0-9]+)\s*(?:\[.*\])?\s*;`)
	protoFieldRegex = regexp.MustCompile(`^(optional|required|repeated)?\s*([a-zA-Z0-9_.]+)\s+([a-zA-Z0-9_]+)\s*=\s*([0-9]+)\s*(?:\[.*\])?\s*;`)
	protoEnumValReg = regexp.MustCompile(`^([a-zA-Z0-9_]+)\s*=\s*(-?[0-9]+)\s*(?:\[.*\])?\s*;`)
)

type protoScope struct {
	kind string // "message" or "enum" or "other"
	name string
}

func parseProtoSchema(protoStr string) protoSchemaParsed {
	res := protoSchemaParsed{
		messages: make(map[string]map[string]protoFieldInfo),
		enums:    make(map[string]map[string]string),
	}

	var stack []protoScope
	currentPath := func() string {
		parts := make([]string, 0, len(stack))
		for _, sc := range stack {
			if sc.name != "" {
				parts = append(parts, sc.name)
			}
		}
		return strings.Join(parts, ".")
	}
	currentKind := func() string {
		if len(stack) == 0 {
			return ""
		}
		return stack[len(stack)-1].kind
	}

	scanner := bufio.NewScanner(strings.NewReader(protoStr))
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		// Strip inline // comments
		if idx := strings.Index(line, "//"); idx >= 0 {
			line = strings.TrimSpace(line[:idx])
		}
		if line == "" || strings.HasPrefix(line, "/*") {
			continue
		}

		// Handle closing braces on their own line or trailing
		if line == "}" {
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
			continue
		}

		if m := protoMsgRegex.FindStringSubmatch(line); len(m) == 2 {
			stack = append(stack, protoScope{kind: "message", name: m[1]})
			path := currentPath()
			if res.messages[path] == nil {
				res.messages[path] = make(map[string]protoFieldInfo)
			}
			// Handle single-line empty message `message Foo {}`
			if strings.Contains(line, "}") && len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
			continue
		}

		if m := protoEnumRegex.FindStringSubmatch(line); len(m) == 2 {
			stack = append(stack, protoScope{kind: "enum", name: m[1]})
			path := currentPath()
			if res.enums[path] == nil {
				res.enums[path] = make(map[string]string)
			}
			if strings.Contains(line, "}") && len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
			continue
		}

		// Handle oneof or other brace-opening blocks
		if strings.HasSuffix(line, "{") {
			stack = append(stack, protoScope{kind: currentKind(), name: ""})
			continue
		}

		switch currentKind() {
		case "message":
			msgPath := currentPath()
			if m := protoMapRegex.FindStringSubmatch(line); len(m) == 5 {
				res.messages[msgPath][m[4]] = protoFieldInfo{
					tag:    m[4],
					name:   m[3],
					typ:    fmt.Sprintf("map<%s,%s>", m[1], m[2]),
					isMap:  true,
					mapKey: m[1],
					mapVal: m[2],
				}
			} else if m := protoFieldRegex.FindStringSubmatch(line); len(m) == 5 {
				res.messages[msgPath][m[4]] = protoFieldInfo{
					tag:      m[4],
					name:     m[3],
					typ:      m[2],
					repeated: m[1] == "repeated",
				}
			}

		case "enum":
			enumPath := currentPath()
			if m := protoEnumValReg.FindStringSubmatch(line); len(m) == 3 {
				res.enums[enumPath][m[1]] = m[2]
			}
		}

		if strings.HasSuffix(line, "}") && len(stack) > 0 {
			stack = stack[:len(stack)-1]
		}
	}
	return res
}

func protoFieldCompatible(a, b protoFieldInfo) bool {
	if a.isMap != b.isMap {
		return false
	}
	if a.isMap {
		return a.mapKey == b.mapKey && a.mapVal == b.mapVal
	}
	if a.repeated != b.repeated {
		return false
	}
	return a.typ == b.typ
}

func checkProtobufCompatibility(level CompatibilityLevel, oldStr, newStr string) (bool, error) {
	oldParsed := parseProtoSchema(oldStr)
	newParsed := parseProtoSchema(newStr)

	// 1. Check message-scoped field compatibility
	for msgPath, oldFields := range oldParsed.messages {
		newFields, exists := newParsed.messages[msgPath]
		if !exists {
			continue
		}
		for tag, oldF := range oldFields {
			if newF, ok := newFields[tag]; ok {
				if !protoFieldCompatible(oldF, newF) {
					return false, nil
				}
			}
		}
	}

	// 2. Check enum compatibility
	for enumPath, oldVals := range oldParsed.enums {
		newVals, exists := newParsed.enums[enumPath]
		if !exists {
			continue
		}
		switch level {
		case BACKWARD:
			// Existing enum symbols must keep their number and not be removed.
			for sym, oldNum := range oldVals {
				newNum, ok := newVals[sym]
				if !ok || newNum != oldNum {
					return false, nil
				}
			}
		case FORWARD:
			// New enum symbols cannot reassign existing numbers; existing common symbols must match.
			for sym, newNum := range newVals {
				if oldNum, ok := oldVals[sym]; ok && oldNum != newNum {
					return false, nil
				}
			}
		case FULL:
			for sym, oldNum := range oldVals {
				newNum, ok := newVals[sym]
				if !ok || newNum != oldNum {
					return false, nil
				}
			}
			for sym, newNum := range newVals {
				if oldNum, ok := oldVals[sym]; ok && oldNum != newNum {
					return false, nil
				}
			}
		default:
			return false, fmt.Errorf("unknown compatibility level: %s", level)
		}
	}

	return true, nil
}
