package flop

import (
	"fmt"
	"strings"
	"testing"

	"github.com/marcisbee/flop/internal/schema"
)

func TestStringConstraintsSurviveSchemaCompilation(t *testing.T) {
	app := New(Config{})
	Define(app, "profiles", func(s *SchemaBuilder) {
		s.String("id").Primary("uuidv7")
		s.String("name").MinLen(2).MaxLen(4).Pattern(`^[\p{L}]+$`)
		s.String("email").Email()
	})

	compiled := app.BuildEngineTableDefs()["profiles"].CompiledSchema
	name := compiled.FieldMap["name"]
	if name.MinLen == nil || *name.MinLen != 2 || name.MaxLen == nil || *name.MaxLen != 4 || name.Pattern != `^[\p{L}]+$` {
		t.Fatalf("compiled name constraints = %#v", name)
	}
	if email := compiled.FieldMap["email"]; email.Format != "email" {
		t.Fatalf("compiled email format = %q, want email", email.Format)
	}

	stored := schema.CompiledToStored(compiled)
	var storedName *schema.StoredColumnDef
	var storedEmail *schema.StoredColumnDef
	for i := range stored.Columns {
		switch stored.Columns[i].Name {
		case "name":
			storedName = &stored.Columns[i]
		case "email":
			storedEmail = &stored.Columns[i]
		}
	}
	if storedName == nil || storedName.MinLen == nil || *storedName.MinLen != 2 || storedName.MaxLen == nil || *storedName.MaxLen != 4 || storedName.Pattern != `^[\p{L}]+$` {
		t.Fatalf("stored name constraints = %#v", storedName)
	}
	if storedEmail == nil || storedEmail.Format != "email" {
		t.Fatalf("stored email format = %#v", storedEmail)
	}
	storedName.MinLen = nil
	if schema.SchemasEqual(stored, compiled) {
		t.Fatal("stored schema without a declared constraint compared equal")
	}

	spec := app.Spec()
	var generatedName *FieldSpec
	var generatedEmail *FieldSpec
	for i := range spec.Tables[0].Fields {
		field := &spec.Tables[0].Fields[i]
		switch field.JSONName {
		case "name":
			generatedName = field
		case "email":
			generatedEmail = field
		}
	}
	if generatedName == nil || generatedName.MinLen == nil || *generatedName.MinLen != 2 || generatedName.MaxLen == nil || *generatedName.MaxLen != 4 || generatedName.Pattern != `^[\p{L}]+$` {
		t.Fatalf("generated name constraints = %#v", generatedName)
	}
	if generatedEmail == nil || generatedEmail.Format != "email" {
		t.Fatalf("generated email format = %#v", generatedEmail)
	}
}

func TestStringConstraintsRejectInvalidWrites(t *testing.T) {
	app := New(Config{DataDir: t.TempDir(), SyncMode: "normal"})
	Define(app, "profiles", func(s *SchemaBuilder) {
		s.String("id").Primary("uuidv7")
		s.String("name").Required().MinLen(2).MaxLen(4).Pattern(`^[\p{L}]+$`)
		s.String("email").Required().Email()
	})
	db, err := app.Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	table := db.Table("profiles")

	valid, err := table.Insert(map[string]any{"name": "Åda", "email": "MixedCase@Example.com"})
	if err != nil {
		t.Fatalf("insert valid Unicode profile: %v", err)
	}
	if valid["name"] != "Åda" || valid["email"] != "MixedCase@Example.com" {
		t.Fatalf("valid values changed: %#v", valid)
	}

	invalid := []map[string]any{
		{"name": "A", "email": "short@example.com"},
		{"name": "界界界界界", "email": "long@example.com"},
		{"name": "A1", "email": "pattern@example.com"},
		{"name": "Ada", "email": "not-an-email"},
		{"name": "Ada", "email": strings.Repeat("a", 250) + "@x.io"},
	}
	for _, row := range invalid {
		if _, err := table.Insert(row); err == nil {
			t.Fatalf("invalid insert accepted: %#v", row)
		}
	}
	if got := table.Count(); got != 1 {
		t.Fatalf("row count after rejected inserts = %d, want 1", got)
	}
	if _, err := table.InsertMany([]map[string]any{{"name": "BulkTooLong", "email": "bulk@example.com"}}, 1); err == nil {
		t.Fatal("invalid bulk insert accepted")
	}
	if got := table.Count(); got != 1 {
		t.Fatalf("row count after rejected bulk insert = %d, want 1", got)
	}

	id := fmt.Sprint(valid["id"])
	if _, err := table.Update(id, map[string]any{"name": "123"}); err == nil {
		t.Fatal("invalid update accepted")
	}
	unchanged, err := table.Get(id)
	if err != nil || unchanged["name"] != "Åda" {
		t.Fatalf("rejected update changed row: row=%#v err=%v", unchanged, err)
	}
	updated, err := table.Update(id, map[string]any{"name": "Zoë", "email": "Next@Example.com"})
	if err != nil {
		t.Fatalf("valid update: %v", err)
	}
	if updated["name"] != "Zoë" || updated["email"] != "Next@Example.com" {
		t.Fatalf("valid update changed values: %#v", updated)
	}
}
