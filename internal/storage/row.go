package storage

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	json "github.com/marcisbee/flop/internal/jsonx"
	"github.com/marcisbee/flop/internal/schema"
)

// SerializeRow encodes a row into binary format.
// Format: schemaVersion:u16, fieldCount:u8, fields...
func SerializeRow(row map[string]interface{}, cs *schema.CompiledSchema, schemaVersion uint16) ([]byte, error) {
	// Header: schemaVersion(2) + fieldCount(1)
	buf := make([]byte, 3, 256)
	binary.LittleEndian.PutUint16(buf[0:2], schemaVersion)
	buf[2] = byte(len(cs.Fields))

	for _, field := range cs.Fields {
		val := row[field.Name]
		var err error
		buf, err = appendField(buf, val, field.Kind)
		if err != nil {
			return nil, fmt.Errorf("field %q: %w", field.Name, err)
		}
	}
	return buf, nil
}

func appendField(buf []byte, value interface{}, kind schema.FieldKind) ([]byte, error) {
	if value == nil {
		return append(buf, byte(schema.TagNull)), nil
	}

	tag := schema.FieldTypeTag(kind)

	switch kind {
	case schema.KindString, schema.KindBcrypt, schema.KindRef, schema.KindEnum:
		s := toString(value)
		encoded := []byte(s)
		buf = append(buf, byte(tag))
		buf = appendUint32(buf, uint32(len(encoded)))
		buf = append(buf, encoded...)

	case schema.KindNumber, schema.KindTimestamp:
		buf = append(buf, byte(tag))
		buf = appendFloat64(buf, toFloat64(value))

	case schema.KindInteger:
		buf = append(buf, byte(tag))
		buf = appendInt32(buf, toInt32(value))

	case schema.KindBoolean:
		buf = append(buf, byte(tag))
		if toBool(value) {
			buf = append(buf, 1)
		} else {
			buf = append(buf, 0)
		}

	case schema.KindJson, schema.KindFileSingle, schema.KindFileMulti:
		var jsonBytes []byte
		var err error
		if object, ok := value.(map[string]any); ok {
			jsonBytes, err = json.MarshalObject(object)
		} else {
			jsonBytes, err = json.Marshal(value)
		}
		if err != nil {
			return nil, err
		}
		buf = append(buf, byte(tag))
		buf = appendUint32(buf, uint32(len(jsonBytes)))
		buf = append(buf, jsonBytes...)

	case schema.KindRoles, schema.KindRefMulti, schema.KindSet:
		buf = append(buf, byte(tag))
		// Encode directly from the caller's representation without building a
		// temporary string slice for interface-valued arrays.
		switch arr := value.(type) {
		case []string:
			buf = appendUint16(buf, uint16(len(arr)))
			for _, item := range arr {
				buf = appendUint16(buf, uint16(len(item)))
				buf = append(buf, item...)
			}
		case []interface{}:
			buf = appendUint16(buf, uint16(len(arr)))
			for _, item := range arr {
				s := toString(item)
				buf = appendUint16(buf, uint16(len(s)))
				buf = append(buf, s...)
			}
		default:
			buf = appendUint16(buf, 0)
		}

	case schema.KindVector:
		arr := toFloat64Slice(value)
		buf = append(buf, byte(tag))
		buf = appendUint16(buf, uint16(len(arr)))
		for _, v := range arr {
			buf = appendFloat64(buf, v)
		}

	default:
		buf = append(buf, byte(schema.TagNull))
	}

	return buf, nil
}

// DeserializeRow decodes a binary row into a map.
func DeserializeRow(buf []byte, offset int, cs *schema.CompiledSchema) (row map[string]interface{}, schemaVersion uint16, bytesRead int, err error) {
	return deserializeRow(buf, offset, cs, nil)
}

// RowProjection decodes selected fields into a reusable map for one validation
// pass. All fields are still checked, even when no values are requested.
type RowProjection struct {
	schema   *schema.CompiledSchema
	selected []bool
	row      map[string]any
}

func NewRowProjection(cs *schema.CompiledSchema, names ...string) *RowProjection {
	p := &RowProjection{schema: cs, selected: make([]bool, len(cs.Fields))}
	if len(names) > 0 {
		p.row = make(map[string]any, len(names))
		for i := range cs.Fields {
			p.selected[i] = slices.Contains(names, cs.Fields[i].Name)
		}
	}
	return p
}

// Decode returns a borrowed row valid only until the next call.
func (p *RowProjection) Decode(buf []byte) (map[string]any, uint16, int, error) {
	return deserializeRow(buf, 0, p.schema, p)
}

func deserializeRow(buf []byte, offset int, cs *schema.CompiledSchema, projection *RowProjection) (row map[string]interface{}, schemaVersion uint16, bytesRead int, err error) {
	start := offset
	if offset+3 > len(buf) {
		return nil, 0, 0, ErrShortBuffer
	}

	schemaVersion = binary.LittleEndian.Uint16(buf[offset : offset+2])
	offset += 2
	fieldCount := int(buf[offset])
	offset += 1

	if projection == nil {
		row = make(map[string]interface{}, fieldCount)
	} else {
		row = projection.row
		clear(row)
	}

	for i := 0; i < fieldCount && i < len(cs.Fields); i++ {
		field := &cs.Fields[i]
		keep := projection == nil || projection.selected[i]
		if offset >= len(buf) {
			return nil, 0, 0, ErrShortBuffer
		}
		tag := schema.TypeTag(buf[offset])
		offset++

		if tag == schema.TagNull {
			if keep {
				row[field.Name] = nil
			}
			continue
		}
		if expected := schema.FieldTypeTag(field.Kind); tag != expected {
			return nil, 0, 0, fmt.Errorf("invalid type tag for field %q: got=%d want=%d", field.Name, tag, expected)
		}

		switch tag {
		case schema.TagString:
			if offset+4 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			length := binary.LittleEndian.Uint32(buf[offset : offset+4])
			offset += 4
			if offset+int(length) > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			if keep {
				row[field.Name] = string(buf[offset : offset+int(length)])
			}
			offset += int(length)

		case schema.TagNumber:
			if offset+8 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			if keep {
				bits := binary.LittleEndian.Uint64(buf[offset : offset+8])
				row[field.Name] = math.Float64frombits(bits)
			}
			offset += 8

		case schema.TagInteger:
			if offset+4 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			if keep {
				row[field.Name] = int32(binary.LittleEndian.Uint32(buf[offset : offset+4]))
			}
			offset += 4

		case schema.TagBoolean:
			if offset >= len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			if buf[offset] > 1 {
				return nil, 0, 0, fmt.Errorf("invalid boolean encoding: %d", buf[offset])
			}
			if keep {
				row[field.Name] = buf[offset] == 1
			}
			offset++

		case schema.TagJson, schema.TagFileSingle, schema.TagFileMulti:
			if offset+4 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			length := binary.LittleEndian.Uint32(buf[offset : offset+4])
			offset += 4
			if length == 0 {
				if keep {
					row[field.Name] = nil
				}
			} else {
				if offset+int(length) > len(buf) {
					return nil, 0, 0, ErrShortBuffer
				}
				data := buf[offset : offset+int(length)]
				// For invalid input use the ordinary decoder to preserve the error.
				if keep || !json.ValidValue(data) {
					var v interface{}
					if err := json.Unmarshal(data, &v); err != nil {
						return nil, 0, 0, fmt.Errorf("invalid JSON field: %w", err)
					}
					if keep {
						row[field.Name] = v
					}
				}
			}
			offset += int(length)

		case schema.TagArray:
			if offset+2 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			count := binary.LittleEndian.Uint16(buf[offset : offset+2])
			offset += 2
			var arr []interface{}
			if keep {
				arr = make([]interface{}, 0, count)
			}
			for j := 0; j < int(count); j++ {
				if offset+2 > len(buf) {
					return nil, 0, 0, ErrShortBuffer
				}
				length := binary.LittleEndian.Uint16(buf[offset : offset+2])
				offset += 2
				if offset+int(length) > len(buf) {
					return nil, 0, 0, ErrShortBuffer
				}
				if keep {
					arr = append(arr, string(buf[offset:offset+int(length)]))
				}
				offset += int(length)
			}
			if keep {
				row[field.Name] = arr
			}

		case schema.TagVector:
			if offset+2 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			count := binary.LittleEndian.Uint16(buf[offset : offset+2])
			offset += 2
			if int(count) > (len(buf)-offset)/8 {
				return nil, 0, 0, ErrShortBuffer
			}
			if keep {
				vec := make([]interface{}, count)
				for j := range vec {
					bits := binary.LittleEndian.Uint64(buf[offset+j*8:])
					vec[j] = math.Float64frombits(bits)
				}
				row[field.Name] = vec
			}
			offset += int(count) * 8

		default:
			return nil, 0, 0, fmt.Errorf("invalid field type tag: %d", tag)
		}
	}

	return row, schemaVersion, offset - start, nil
}

// DeserializeRawFields decodes field values positionally (for migration).
func DeserializeRawFields(buf []byte, offset int) (values []interface{}, schemaVersion uint16, bytesRead int, err error) {
	start := offset
	if offset+3 > len(buf) {
		return nil, 0, 0, ErrShortBuffer
	}

	schemaVersion = binary.LittleEndian.Uint16(buf[offset : offset+2])
	offset += 2
	fieldCount := int(buf[offset])
	offset += 1

	values = make([]interface{}, 0, fieldCount)

	for i := 0; i < fieldCount; i++ {
		if offset >= len(buf) {
			return nil, 0, 0, ErrShortBuffer
		}
		tag := schema.TypeTag(buf[offset])
		offset++

		if tag == schema.TagNull {
			values = append(values, nil)
			continue
		}

		switch tag {
		case schema.TagString:
			if offset+4 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			length := binary.LittleEndian.Uint32(buf[offset : offset+4])
			offset += 4
			if offset+int(length) > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			values = append(values, string(buf[offset:offset+int(length)]))
			offset += int(length)

		case schema.TagNumber:
			if offset+8 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			bits := binary.LittleEndian.Uint64(buf[offset : offset+8])
			values = append(values, math.Float64frombits(bits))
			offset += 8

		case schema.TagInteger:
			if offset+4 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			values = append(values, int32(binary.LittleEndian.Uint32(buf[offset:offset+4])))
			offset += 4

		case schema.TagBoolean:
			if offset >= len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			if buf[offset] > 1 {
				return nil, 0, 0, fmt.Errorf("invalid boolean encoding: %d", buf[offset])
			}
			values = append(values, buf[offset] == 1)
			offset++

		case schema.TagJson, schema.TagFileSingle, schema.TagFileMulti:
			if offset+4 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			length := binary.LittleEndian.Uint32(buf[offset : offset+4])
			offset += 4
			if length == 0 {
				values = append(values, nil)
			} else {
				if offset+int(length) > len(buf) {
					return nil, 0, 0, ErrShortBuffer
				}
				var v interface{}
				if err := json.Unmarshal(buf[offset:offset+int(length)], &v); err != nil {
					return nil, 0, 0, fmt.Errorf("invalid JSON field: %w", err)
				}
				values = append(values, v)
			}
			offset += int(length)

		case schema.TagArray:
			if offset+2 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			count := binary.LittleEndian.Uint16(buf[offset : offset+2])
			offset += 2
			arr := make([]interface{}, 0, count)
			for j := 0; j < int(count); j++ {
				if offset+2 > len(buf) {
					return nil, 0, 0, ErrShortBuffer
				}
				length := binary.LittleEndian.Uint16(buf[offset : offset+2])
				offset += 2
				if offset+int(length) > len(buf) {
					return nil, 0, 0, ErrShortBuffer
				}
				arr = append(arr, string(buf[offset:offset+int(length)]))
				offset += int(length)
			}
			values = append(values, arr)

		case schema.TagVector:
			if offset+2 > len(buf) {
				return nil, 0, 0, ErrShortBuffer
			}
			count := binary.LittleEndian.Uint16(buf[offset : offset+2])
			offset += 2
			vec := make([]interface{}, 0, count)
			for j := 0; j < int(count); j++ {
				if offset+8 > len(buf) {
					return nil, 0, 0, ErrShortBuffer
				}
				bits := binary.LittleEndian.Uint64(buf[offset : offset+8])
				vec = append(vec, math.Float64frombits(bits))
				offset += 8
			}
			values = append(values, vec)

		default:
			return nil, 0, 0, fmt.Errorf("invalid field type tag: %d", tag)
		}
	}

	return values, schemaVersion, offset - start, nil
}

// --- helpers ---

func appendUint16(buf []byte, v uint16) []byte {
	b := [2]byte{}
	binary.LittleEndian.PutUint16(b[:], v)
	return append(buf, b[:]...)
}

func appendUint32(buf []byte, v uint32) []byte {
	b := [4]byte{}
	binary.LittleEndian.PutUint32(b[:], v)
	return append(buf, b[:]...)
}

func appendInt32(buf []byte, v int32) []byte {
	b := [4]byte{}
	binary.LittleEndian.PutUint32(b[:], uint32(v))
	return append(buf, b[:]...)
}

func appendFloat64(buf []byte, v float64) []byte {
	b := [8]byte{}
	binary.LittleEndian.PutUint64(b[:], math.Float64bits(v))
	return append(buf, b[:]...)
}

func toString(v interface{}) string {
	switch val := v.(type) {
	case string:
		return val
	case float64:
		if val == float64(int64(val)) {
			return fmt.Sprintf("%d", int64(val))
		}
		return fmt.Sprintf("%g", val)
	case json.Number:
		return string(val)
	default:
		b, _ := json.Marshal(v)
		return string(b)
	}
}

func toFloat64(v interface{}) float64 {
	switch val := v.(type) {
	case float64:
		return val
	case float32:
		return float64(val)
	case int:
		return float64(val)
	case int32:
		return float64(val)
	case int64:
		return float64(val)
	case json.Number:
		f, _ := val.Float64()
		return f
	default:
		return 0
	}
}

func toInt32(v interface{}) int32 {
	switch val := v.(type) {
	case float64:
		return int32(val)
	case int:
		return int32(val)
	case int32:
		return val
	case int64:
		return int32(val)
	case json.Number:
		n, _ := val.Int64()
		return int32(n)
	default:
		return 0
	}
}

func toBool(v interface{}) bool {
	switch val := v.(type) {
	case bool:
		return val
	case float64:
		return val != 0
	case string:
		return val != "" && val != "false"
	default:
		return false
	}
}

func toFloat64Slice(v interface{}) []float64 {
	switch val := v.(type) {
	case []float64:
		return val
	case []interface{}:
		result := make([]float64, len(val))
		for i, item := range val {
			result[i] = toFloat64(item)
		}
		return result
	default:
		return nil
	}
}
