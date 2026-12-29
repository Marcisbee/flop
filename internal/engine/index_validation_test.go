package engine

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/marcisbee/flop/internal/schema"
	"github.com/marcisbee/flop/internal/storage"
)

func TestRepairSecondaryPostingCoverage(t *testing.T) {
	for _, mapped := range []bool{false, true} {
		for _, damage := range []string{"missing", "duplicate", "duplicate-and-missing", "missing-unique"} {
			t.Run(fmt.Sprintf("mapped=%t/%s", mapped, damage), func(t *testing.T) {
				dir := t.TempDir()
				db := openTestDB(t, dir, false, true)
				seedMovies(t, mustTable(t, db), 6)
				if mapped {
					if err := db.Close(); err != nil {
						t.Fatal(err)
					}
					db = openTestDB(t, dir, false, true)
				}
				defer db.Close()
				ti := mustTable(t, db)
				idx := ti.secondaryIdxs["genre"].(*storage.MultiIndex)
				unique := ti.secondaryIdxs["slug"].(*storage.HashIndex)
				want := idx.GetAll("action")
				if len(want) != 3 {
					t.Fatalf("expected 3 postings, got %v", want)
				}
				switch damage {
				case "missing":
					idx.Delete("action", want[1])
				case "duplicate":
					idx.Add("action", want[0])
				case "duplicate-and-missing":
					idx.Delete("action", want[1])
					idx.Add("action", want[0])
				case "missing-unique":
					unique.Delete("slug-000000")
				}
				if err := ti.RepairIndexesIfNeeded(); err != nil {
					t.Fatal(err)
				}
				if got := idx.GetAll("action"); !slices.Equal(got, want) {
					t.Fatalf("posting list after repair = %v, want %v", got, want)
				}
				if got, ok := unique.Get("slug-000000"); !ok || got != want[0] {
					t.Fatalf("unique posting after repair = %v, %t", got, ok)
				}
			})
		}
	}
}

func TestSecondaryCoverageSkipsUnsetFieldsAndKeepsOrder(t *testing.T) {
	dir := t.TempDir()
	fields := []string{"genre", "title"}
	open := func() *Database {
		db := NewDatabase(DatabaseConfig{DataDir: dir, SyncMode: "full"})
		def := testMovieTableDef(false)
		def.Indexes = []schema.IndexDef{{Fields: fields}, {Fields: []string{"genre"}}}
		if err := db.Open(map[string]*schema.TableDef{"movies": def}); err != nil {
			t.Fatal(err)
		}
		return db
	}
	db := open()
	ti := mustTable(t, db)
	rows := make([]map[string]any, 180)
	for i := range rows {
		rows[i] = map[string]any{"id": fmt.Sprint(i), "slug": strings.Repeat("x", 700), "genre": "a", "title": "b"}
	}
	rows[0]["genre"], rows[0]["title"] = "  ", ""
	rows[1]["genre"] = nil
	if n, err := ti.BulkInsert(rows, 100); n != len(rows) || err != nil {
		t.Fatalf("inserted %d: %v", n, err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = open()
	defer db.Close()
	ti = mustTable(t, db)

	// Move a posting from a different group into the mapped overlay. An
	// unnecessary rebuild would move it from the end back to storage order.
	if _, err := ti.Update("0", map[string]any{"genre": "a"}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ti.Update("2", map[string]any{"genre": " ", "title": ""}, nil); err != nil {
		t.Fatal(err)
	}
	want := ti.FindAllByIndex([]string{"genre"}, "a")
	ptr, ok := ti.primaryIndex.Get("0")
	if !ok || len(want) != 178 || want[len(want)-1] != ptr {
		t.Fatalf("unexpected overlay: %v", want)
	}
	if good, err := ti.secondaryIndexesHealthy(); !good || err != nil {
		t.Fatalf("valid sparse indexes rejected: healthy=%v, err=%v", good, err)
	}
	if err := ti.RepairIndexesIfNeeded(); err != nil {
		t.Fatal(err)
	}
	if got := ti.FindAllByIndex([]string{"genre"}, "a"); !slices.Equal(got, want) {
		t.Fatalf("healthy posting order changed: %v", got)
	}

	// The partially populated composite is indexed, even with an unset genre.
	idx := ti.secondaryIdxs["genre,title"].(*storage.MultiIndex)
	p, ok := ti.primaryIndex.Get("1")
	if !ok {
		t.Fatal("missing row 1")
	}
	key := storage.CompositeKey([]any{nil, "b"})
	idx.Delete(key, p)
	if good, err := ti.secondaryIndexesHealthy(); good || err != nil {
		t.Fatalf("missing composite posting: healthy=%v, err=%v", good, err)
	}
}

func TestValidationRejectsCorruptNonIndexField(t *testing.T) {
	db := openTestDB(t, t.TempDir(), false, false)
	defer db.Close()
	ti := mustTable(t, db)
	seedMovies(t, ti, 1)
	ptr, raw, ok, err := ti.getRawUnlocked("id-000000")
	if !ok || err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	page, err := ti.tableFile.GetPage(ptr.PageNumber)
	if err != nil {
		t.Fatal(err)
	}
	if !page.UpdateRow(int(ptr.SlotIndex), raw[:len(raw)-1]) {
		t.Fatal("truncate fixture")
	}
	if err := ti.validateStoredRows(); !errors.Is(err, storage.ErrShortBuffer) {
		t.Fatalf("startup validation: %v", err)
	}
	if err := ti.RepairIndexesIfNeeded(); !errors.Is(err, storage.ErrShortBuffer) {
		t.Fatalf("index validation: %v", err)
	}
}

func TestRepairLeavesQueuedIndexForBuilder(t *testing.T) {
	db := openTestDB(t, t.TempDir(), false, true)
	defer db.Close()
	ti := mustTable(t, db)
	seedMovies(t, ti, 2)
	genre := ti.secondaryIdxs["genre"].(*storage.MultiIndex)
	genre.Clear()
	ti.setIndexesReady(false)
	ti.indexesToRebuild["genre"] = true
	if err := ti.RepairIndexesIfNeeded(); err != nil {
		t.Fatal(err)
	}
	if len(genre.GetAll("action")) != 0 {
		t.Fatal("queued index was rebuilt on the read path")
	}
	if got := ti.FindAllByIndex([]string{"genre"}, "action"); len(got) != 1 {
		t.Fatalf("fallback hits = %v", got)
	}
}
