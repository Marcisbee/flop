package flop

import (
	"errors"
	"testing"
)

func TestTableAccessPolicies(t *testing.T) {
	app := New(Config{DataDir: t.TempDir(), SyncMode: "normal"})
	Define(app, "posts", func(s *SchemaBuilder) {
		s.String("id").Primary().Required()
		s.String("slug").Required().Unique()
		s.String("authorId").Required().Index()
		s.String("title").Required()
		s.String("internalNotes").Access(FieldAccess{
			Read: func(c *TableReadCtx) bool {
				return c.Auth != nil && c.Auth.HasRole("admin")
			},
			Write: func(c *FieldWriteCtx) bool {
				return c.Auth != nil && c.Auth.HasRole("admin")
			},
		})
		s.Access(TableAccess{
			Read: func(c *TableReadCtx) bool {
				if c.Auth == nil {
					return false
				}
				if c.Auth.HasRole("admin") {
					return true
				}
				return toString(c.Row["authorId"]) == c.Auth.ID
			},
			Insert: func(c *TableInsertCtx) bool {
				if c.Auth == nil {
					return false
				}
				if c.Auth.HasRole("admin") {
					return true
				}
				return toString(c.New["authorId"]) == c.Auth.ID
			},
			Update: func(c *TableUpdateCtx) bool {
				if c.Auth == nil {
					return false
				}
				if c.Auth.HasRole("admin") {
					return true
				}
				return toString(c.Old["authorId"]) == c.Auth.ID
			},
			Delete: func(c *TableDeleteCtx) bool {
				if c.Auth == nil {
					return false
				}
				if c.Auth.HasRole("admin") {
					return true
				}
				return toString(c.Row["authorId"]) == c.Auth.ID
			},
		})
	})

	db, err := app.Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	raw := db.Table("posts")
	if raw == nil {
		t.Fatal("posts table missing")
	}
	_, err = raw.Insert(map[string]any{
		"id":            "p1",
		"slug":          "post-1",
		"authorId":      "u1",
		"title":         "Post 1",
		"internalNotes": "note-1",
	})
	if err != nil {
		t.Fatalf("insert p1: %v", err)
	}
	_, err = raw.Insert(map[string]any{
		"id":            "p2",
		"slug":          "post-2",
		"authorId":      "u2",
		"title":         "Post 2",
		"internalNotes": "note-2",
	})
	if err != nil {
		t.Fatalf("insert p2: %v", err)
	}

	userPosts := db.trackedAccessor(nil, &AuthContext{
		ID:    "u1",
		Roles: []string{"user"},
	}).Table("posts")
	if userPosts == nil {
		t.Fatal("user posts table missing")
	}
	adminPosts := db.trackedAccessor(nil, &AuthContext{
		ID:    "admin-1",
		Roles: []string{"admin"},
	}).Table("posts")
	if adminPosts == nil {
		t.Fatal("admin posts table missing")
	}

	userRows, err := userPosts.Scan(10, 0)
	if err != nil {
		t.Fatalf("user scan: %v", err)
	}
	if len(userRows) != 1 {
		t.Fatalf("expected 1 visible row for user, got %d", len(userRows))
	}
	if got := toString(userRows[0]["id"]); got != "p1" {
		t.Fatalf("expected user to see p1, got %q", got)
	}
	if _, ok := userRows[0]["internalNotes"]; ok {
		t.Fatalf("expected internalNotes to be hidden for non-admin")
	}
	if got := userPosts.Count(); got != 1 {
		t.Fatalf("expected user count=1, got %d", got)
	}
	if _, ok := userPosts.FindByUniqueIndex("slug", "post-2"); ok {
		t.Fatalf("expected post-2 to be hidden for user")
	}

	if _, err := userPosts.Update("p2", map[string]any{"title": "forbidden"}); !errors.Is(err, ErrAccessDenied) {
		t.Fatalf("expected ErrAccessDenied for cross-owner update, got %v", err)
	}
	if _, err := userPosts.Update("p1", map[string]any{"internalNotes": "forbidden"}); !errors.Is(err, ErrAccessDenied) {
		t.Fatalf("expected ErrAccessDenied for protected field update, got %v", err)
	}
	if _, err := userPosts.Update("p1", map[string]any{"title": "allowed"}); err != nil {
		t.Fatalf("expected owner update to succeed, got %v", err)
	}

	adminRows, err := adminPosts.Scan(10, 0)
	if err != nil {
		t.Fatalf("admin scan: %v", err)
	}
	if len(adminRows) != 2 {
		t.Fatalf("expected 2 visible rows for admin, got %d", len(adminRows))
	}
	for _, row := range adminRows {
		if _, ok := row["internalNotes"]; !ok {
			t.Fatalf("expected internalNotes visible for admin")
		}
	}
	if _, err := adminPosts.Update("p1", map[string]any{"internalNotes": "admin-write"}); err != nil {
		t.Fatalf("expected admin field update to succeed, got %v", err)
	}
}

func TestPolicyAccessorRejectsSystemTablesWithoutCapability(t *testing.T) {
	app := New(Config{DataDir: t.TempDir(), SyncMode: "normal"})
	Define(app, "posts", func(s *SchemaBuilder) {
		s.String("id").Primary().Required()
	})
	db, err := app.Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	systemTables := []string{
		systemSuperadminTableName,
		systemAuthPurposeTableName,
		systemAuthSessionTableName,
		systemAuthIdentityTableName,
		systemAuthProviderFlowTableName,
		systemAuthProviderAppTableName,
		systemAuthProviderRegistrationTableName,
		systemAuthProviderGrantTableName,
		systemAuthProviderRevocationTableName,
		systemWorkflowTableName,
		systemWorkflowRunTableName,
	}
	requestAccessor := db.trackedAccessor(nil, &AuthContext{PrincipalType: principalTypeSuperadmin})
	if requestAccessor.Table("posts") == nil {
		t.Fatal("policy accessor rejected application table")
	}
	for _, name := range systemTables {
		if requestAccessor.Table(name) != nil {
			t.Fatalf("policy accessor resolved system table %q without capability", name)
		}
		if db.Table(name) == nil {
			t.Fatalf("trusted database accessor rejected system table %q", name)
		}
	}

	requestAccessor.allowSystemTables = true
	for _, name := range systemTables {
		if requestAccessor.Table(name) == nil {
			t.Fatalf("explicitly privileged accessor rejected system table %q", name)
		}
	}
}

func TestPolicyAccessorRejectsRawMaintenanceMethods(t *testing.T) {
	app := New(Config{DataDir: t.TempDir(), SyncMode: "normal"})
	Define(app, "posts", func(s *SchemaBuilder) {
		s.String("id").Primary().Required()
		s.String("title").Required()
		s.Access(TableAccess{
			Read:   func(*TableReadCtx) bool { return false },
			Insert: func(*TableInsertCtx) bool { return false },
			Update: func(*TableUpdateCtx) bool { return false },
			Delete: func(*TableDeleteCtx) bool { return false },
		})
	})
	db, err := app.Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	trusted := db.Table("posts")
	if _, err := trusted.Insert(map[string]any{"id": "p1", "title": "original"}); err != nil {
		t.Fatalf("trusted insert: %v", err)
	}
	record, err := trusted.Archive("p1")
	if err != nil {
		t.Fatalf("trusted archive: %v", err)
	}
	if record == nil {
		t.Fatal("trusted archive returned no record")
	}
	scoped := db.trackedAccessor(nil, nil).Table("posts")
	checks := []struct {
		name string
		run  func() error
	}{
		{name: "delete archive", run: func() error { return scoped.DeleteArchive(record.ArchiveID) }},
		{name: "restore archive", run: func() error { return scoped.RestoreArchive(record.ArchiveID) }},
		{name: "replace all", run: func() error {
			return scoped.ReplaceAll([]map[string]any{{"id": "p1", "title": "replaced"}})
		}},
		{name: "rebuild secondary indexes", run: scoped.RebuildSecondaryIndexes},
	}
	for _, check := range checks {
		t.Run(check.name, func(t *testing.T) {
			if err := check.run(); !errors.Is(err, ErrAccessDenied) {
				t.Fatalf("expected ErrAccessDenied, got %v", err)
			}
		})
	}

	if err := trusted.RestoreArchive(record.ArchiveID); err != nil {
		t.Fatalf("trusted restore: %v", err)
	}
	row, err := trusted.Get("p1")
	if err != nil || row == nil || row["title"] != "original" {
		t.Fatalf("maintenance denial changed archived row: row=%v err=%v", row, err)
	}
	if err := trusted.ReplaceAll([]map[string]any{{"id": "p1", "title": "replaced"}}); err != nil {
		t.Fatalf("trusted replace all: %v", err)
	}
	row, err = trusted.Get("p1")
	if err != nil || row == nil || row["title"] != "replaced" {
		t.Fatalf("trusted replace all did not update row: row=%v err=%v", row, err)
	}
	if err := trusted.RebuildSecondaryIndexes(); err != nil {
		t.Fatalf("trusted rebuild secondary indexes: %v", err)
	}
	record, err = trusted.Archive("p1")
	if err != nil {
		t.Fatalf("trusted rearchive: %v", err)
	}
	if err := trusted.DeleteArchive(record.ArchiveID); err != nil {
		t.Fatalf("trusted delete archive: %v", err)
	}
}
