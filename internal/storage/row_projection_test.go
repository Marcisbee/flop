package storage

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/marcisbee/flop/internal/schema"
)

func TestRowProjectionMatchesFullDecode(t *testing.T) {
	cs := schema.NewCompiledSchema([]schema.CompiledField{
		{Name: "id", Kind: schema.KindString},
		{Name: "number", Kind: schema.KindNumber},
		{Name: "rank", Kind: schema.KindInteger},
		{Name: "flag", Kind: schema.KindBoolean},
		{Name: "payload", Kind: schema.KindJson},
		{Name: "file", Kind: schema.KindFileSingle},
		{Name: "files", Kind: schema.KindFileMulti},
		{Name: "tags", Kind: schema.KindSet},
		{Name: "vec", Kind: schema.KindVector},
		{Name: "missing", Kind: schema.KindRef},
	})
	data, err := SerializeRow(map[string]any{
		"id": "a", "number": 3.5, "rank": -5, "flag": true,
		"payload": map[string]any{"items": []any{false, 1, "é", nil}},
		"file":    map[string]any{"name": "a b"}, "files": []any{},
		"tags": []string{"a", "b"}, "vec": []float64{1.25, 2.5},
	}, cs, 3)
	if err != nil {
		t.Fatal(err)
	}
	for _, names := range [][]string{nil, {"id", "rank", "tags", "missing"}, cs.FieldNames()} {
		p := NewRowProjection(cs, names...)
		check := func(raw []byte) {
			t.Helper()
			full, version, n, err := DeserializeRow(raw, 0, cs)
			got, gotVersion, gotN, gotErr := p.Decode(raw)
			if gotVersion != version || n != gotN || fmt.Sprint(gotErr) != fmt.Sprint(err) {
				t.Fatalf("fields %v, %x: decode = %d, %d, %v; want %d, %d, %v", names, raw, gotVersion, gotN, gotErr, version, n, err)
			}
			if err != nil {
				return
			}
			want := make(map[string]any)
			for _, name := range names {
				if v, ok := full[name]; ok {
					want[name] = v
				}
			}
			if len(got) != len(want) || len(want) > 0 && !reflect.DeepEqual(got, want) {
				t.Fatalf("projected values = %#v, want %#v", got, want)
			}
		}
		check(data)
		// Older field counts may omit trailing fields. A reused map must not
		// leak values from the preceding row.
		check([]byte{3, 0, 1, byte(schema.TagNull)})
		for n := range data {
			check(data[:n])
		}
		check([]byte{3, 0, 1, byte(schema.TagNumber)})
		check([]byte{3, 0, 4, 0, 0, 0, byte(schema.TagBoolean), 2})
		for _, s := range []string{"", "1e9999", "[", `{"a":1,"a":2}`} {
			raw := appendUint32([]byte{3, 0, 5, 0, 0, 0, 0, byte(schema.TagJson)}, uint32(len(s)))
			check(append(raw, s...))
		}
	}
}
