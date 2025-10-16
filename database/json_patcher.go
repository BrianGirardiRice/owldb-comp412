package database

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/RICE-COMP318-FALL25/owldb-p1group34/jsondata"
)

// PatchOperation represents a single JSON Patch operation, including the
// operation type ("ArrayAdd", "ArrayRemove", or "ObjectAdd"), the target path, and
// the required value for those operations.
type patchOperation struct {
	Op    string             `json:"op"`    // ArrayAdd, ArrayRemove, ObjectAdd
	Path  string             `json:"path"`  // Path of the object we want to change
	Value jsondata.JSONValue `json:"value"` // Value for the operation
}

// parseJSONPath parses a JSON path into tokens
// Example: "/foo/bar/0" -> ["foo", "bar", "0"]
func parseJSONPath(path string) []string {
	if path == "" || path == "/" {
		return []string{}
	}
	// Remove leading slash and split
	parts := strings.Split(strings.TrimPrefix(path, "/"), "/")
	for idx, part := range parts {
		part = strings.ReplaceAll(part, "~0", "~")
		part = strings.ReplaceAll(part, "~1", "/")
		parts[idx] = part
	}
	return parts
}

// patchVisitor handles the custom patch operations: ArrayAdd, ArrayRemove,
// ObjectAdd. It recursively navigates a database's hierarchy according to
// remaining pathTokens and applies the operation.
type patchVisitor struct {
	pathTokens []string           // Remaining path to target
	operation  string             // "ArrayAdd", "ArrayRemove", "ObjectAdd"
	value      jsondata.JSONValue // Value to add/remove
}

// Map applies the patch operation to a JSON object. Returns a modified object
// or an error if the operation cannot be applied. Idempotent for existing keys.
func (v patchVisitor) Map(m map[string]jsondata.JSONValue) (jsondata.JSONValue, error) {
	if len(v.pathTokens) == 0 {
		return jsondata.JSONValue{}, fmt.Errorf("cannot apply %s to map directly", v.operation)
	}

	key := v.pathTokens[0]

	if len(v.pathTokens) == 1 {
		// At target level
		switch v.operation {
		case "ObjectAdd":
			// For ObjectAdd, we're adding a property to THIS object
			// Only add if the property doesn't exist
			if _, exists := m[key]; exists {
				// Property already exists - this is success (idempotent)
				return jsondata.NewJSONValue(m)
			}
			newMap := make(map[string]jsondata.JSONValue)
			for k, val := range m {
				newMap[k] = val
			}
			newMap[key] = v.value
			return jsondata.NewJSONValue(newMap)

		case "ArrayAdd", "ArrayRemove":
			// For array operations, we need to operate on the array at this key
			// Get the child value (should be an array)
			childValue, exists := m[key]
			if !exists {
				return jsondata.JSONValue{}, fmt.Errorf("path not found: %s", key)
			}

			// Create a visitor with empty pathTokens to operate directly on the array
			childVisitor := patchVisitor{
				pathTokens: []string{},
				operation:  v.operation,
				value:      v.value,
			}

			modifiedChild, err := jsondata.Accept(childValue, childVisitor)
			if err != nil {
				return jsondata.JSONValue{}, err
			}

			// Reconstruct the map with the modified child
			newMap := make(map[string]jsondata.JSONValue)
			for k, val := range m {
				if k == key {
					newMap[k] = modifiedChild
				} else {
					newMap[k] = val
				}
			}
			return jsondata.NewJSONValue(newMap)

		default:
			return jsondata.JSONValue{}, fmt.Errorf("unsupported operation: %s", v.operation)
		}
	}

	// Navigate deeper
	childValue, exists := m[key]
	if !exists {
		return jsondata.JSONValue{}, fmt.Errorf("path not found: %s", key)
	}

	childVisitor := patchVisitor{
		pathTokens: v.pathTokens[1:],
		operation:  v.operation,
		value:      v.value,
	}

	modifiedChild, err := jsondata.Accept(childValue, childVisitor)
	if err != nil {
		return jsondata.JSONValue{}, err
	}

	newMap := make(map[string]jsondata.JSONValue)
	for k, val := range m {
		if k == key {
			newMap[k] = modifiedChild
		} else {
			newMap[k] = val
		}
	}

	return jsondata.NewJSONValue(newMap)
}

// Slice applies the patch operation to a JSON array. Supports adding/removing
// elements by value. Returns a modified array or an error if out-of-bounds or invalid.
func (v patchVisitor) Slice(s []jsondata.JSONValue) (jsondata.JSONValue, error) {
	if len(v.pathTokens) == 0 {
		// We're at the array level - apply the operation
		switch v.operation {
		case "ArrayAdd":
			// Check if value already exists in array
			for _, elem := range s {
				if elem.Equal(v.value) {
					// Value already exists - success (idempotent)
					return jsondata.NewJSONValue(s)
				}
			}
			// Value doesn't exist - add it
			newSlice := make([]jsondata.JSONValue, len(s)+1)
			copy(newSlice, s)
			newSlice[len(s)] = v.value
			return jsondata.NewJSONValue(newSlice)

		case "ArrayRemove":
			// Find and remove the value if it exists
			found := false
			newSlice := make([]jsondata.JSONValue, 0, len(s))
			for _, elem := range s {
				if !found && elem.Equal(v.value) {
					found = true
					// Skip this element
					continue
				}
				newSlice = append(newSlice, elem)
			}
			// Whether we found it or not, operation succeeds (idempotent)
			return jsondata.NewJSONValue(newSlice)

		case "ObjectAdd":
			return jsondata.JSONValue{}, fmt.Errorf("ObjectAdd requires path to an object, but found array")

		default:
			return jsondata.JSONValue{}, fmt.Errorf("unsupported operation: %s", v.operation)
		}
	}

	// Navigate deeper into the array
	index, err := strconv.Atoi(v.pathTokens[0])
	if err != nil {
		return jsondata.JSONValue{}, fmt.Errorf("invalid array index: %s", v.pathTokens[0])
	}
	if index < 0 || index >= len(s) {
		return jsondata.JSONValue{}, fmt.Errorf("array index out of bounds: %d", index)
	}

	childVisitor := patchVisitor{
		pathTokens: v.pathTokens[1:],
		operation:  v.operation,
		value:      v.value,
	}

	modifiedChild, err := jsondata.Accept(s[index], childVisitor)
	if err != nil {
		return jsondata.JSONValue{}, err
	}

	newSlice := make([]jsondata.JSONValue, len(s))
	for i, val := range s {
		if i == index {
			newSlice[i] = modifiedChild
		} else {
			newSlice[i] = val
		}
	}

	return jsondata.NewJSONValue(newSlice)
}

// Bool returns an error for patch operations targeting a boolean leaf.
func (v patchVisitor) Bool(b bool) (jsondata.JSONValue, error) {
	if len(v.pathTokens) > 0 {
		return jsondata.JSONValue{}, fmt.Errorf("cannot navigate into boolean value")
	}
	return jsondata.JSONValue{}, fmt.Errorf("%s cannot be applied to boolean value", v.operation)
}

// Float64 returns an error for patch operations targeting a numeric leaf.
func (v patchVisitor) Float64(f float64) (jsondata.JSONValue, error) {
	if len(v.pathTokens) > 0 {
		return jsondata.JSONValue{}, fmt.Errorf("cannot navigate into number value")
	}
	return jsondata.JSONValue{}, fmt.Errorf("%s cannot be applied to number value", v.operation)
}

// String returns an error for patch operations targeting a string leaf.
func (v patchVisitor) String(s string) (jsondata.JSONValue, error) {
	if len(v.pathTokens) > 0 {
		return jsondata.JSONValue{}, fmt.Errorf("cannot navigate into string value")
	}
	return jsondata.JSONValue{}, fmt.Errorf("%s cannot be applied to string value", v.operation)
}

// Null returns an error for patch operations targeting a null leaf.
func (v patchVisitor) Null() (jsondata.JSONValue, error) {
	if len(v.pathTokens) > 0 {
		return jsondata.JSONValue{}, fmt.Errorf("cannot navigate into null value")
	}
	return jsondata.JSONValue{}, fmt.Errorf("%s cannot be applied to null value", v.operation)
}

// applyPatchOperations applies a list of patchOperation (ArrayAdd, ArrayRemove,
// ObjectAdd) to a JSONValue document. If not all operations succeed, the patch
// fails atomically.
//
//	Returns the modified document or an error.
func applyPatchOperations(doc jsondata.JSONValue, operations []patchOperation) (jsondata.JSONValue, error) {
	result := doc

	for i, op := range operations {
		pathTokens := parseJSONPath(op.Path)

		switch op.Op {
		case "ArrayAdd", "ArrayRemove", "ObjectAdd":
			if op.Path == "" {
				return jsondata.JSONValue{}, fmt.Errorf("operation %d (%s): path cannot be empty", i, op.Op)
			}

			visitor := patchVisitor{
				pathTokens: pathTokens,
				operation:  op.Op,
				value:      op.Value,
			}

			modified, err := jsondata.Accept(result, visitor)
			if err != nil {
				return jsondata.JSONValue{}, fmt.Errorf("operation %d (%s): %w", i, op.Op, err)
			}
			result = modified

		default:
			return jsondata.JSONValue{}, fmt.Errorf("operation %d: unsupported operation for custom patch: %s", i, op.Op)
		}
	}

	return result, nil
}

// parsePatchOperations parses JSON bytes into a slice of patchOperation.
//
// Returns an error if the format is invalid, required fields are missing, or
// unsupported operations are provided.
func parsePatchOperations(data []byte) ([]patchOperation, error) {
	var operations []patchOperation
	if err := json.Unmarshal(data, &operations); err != nil {
		return nil, fmt.Errorf("invalid patch format: %w", err)
	}

	// Validate operations
	for i, op := range operations {
		if op.Op == "" {
			return nil, fmt.Errorf("operation %d: missing 'op' field", i)
		}
		if op.Path == "" {
			return nil, fmt.Errorf("operation %d: missing 'path' field", i)
		}
		switch op.Op {
		case "ArrayAdd", "ArrayRemove", "ObjectAdd":
			// All custom operations require a value field
			// The value will be validated when we try to unmarshal the JSONValue
		default:
			return nil, fmt.Errorf("operation %d: unsupported operation: %s (expected ArrayAdd, ArrayRemove, or ObjectAdd)", i, op.Op)
		}
	}

	return operations, nil
}
