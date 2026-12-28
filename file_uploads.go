package flop

import (
	"fmt"
	"net/http"
	"path/filepath"
	"strings"

	"github.com/marcisbee/flop/internal/schema"
	"github.com/marcisbee/flop/internal/storage"
)

// StoreFileForField validates and stores a file according to the field schema.
func (d *Database) StoreFileForField(tableName, rowID, fieldName, filename string, data []byte, mime string) (*FileRef, error) {
	if d == nil || d.db == nil {
		return nil, fmt.Errorf("flop: database is not open")
	}
	ti := d.db.GetTable(tableName)
	if ti == nil {
		return nil, fmt.Errorf("flop: table not found: %s", tableName)
	}
	field := ti.GetDef().CompiledSchema.FieldMap[fieldName]
	if field == nil || (field.Kind != schema.KindFileSingle && field.Kind != schema.KindFileMulti) {
		return nil, fmt.Errorf("flop: field %s.%s is not a file field", tableName, fieldName)
	}
	ref, err := storage.StoreFileWithField(d.db.GetDataDir(), tableName, rowID, fieldName, filename, data, mime, field)
	if err != nil {
		return nil, err
	}
	if ref == nil {
		return nil, nil
	}
	_ = d.applyMediaIndexOps(mediaIndexUpsertFileOp(*ref))
	return &FileRef{
		Path: ref.Path,
		Name: ref.Name,
		URL:  ref.URL,
		Mime: ref.Mime,
		Size: ref.Size,
	}, nil
}

func (p *EngineAdminProvider) AdminStoreFile(table, pk, field, filename string, data []byte) (*FileRef, error) {
	if isAdminHiddenSystemTable(table) {
		return nil, fmt.Errorf("system tables are engine-managed")
	}
	if ok, _, _ := p.DB.materializedStatus(table); ok {
		return nil, fmt.Errorf("materialized table is read-only: %s", table)
	}
	t := p.DB.Table(table)
	if t == nil {
		return nil, fmt.Errorf("table not found: %s", table)
	}
	row, err := t.Get(pk)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, fmt.Errorf("row not found: %s", pk)
	}
	mime, _, _ := strings.Cut(http.DetectContentType(data), ";")
	return p.DB.StoreFileForField(table, pk, field, filename, data, mime)
}

// AdminServeFile keeps previews private on applications without public file routes.
func (p *EngineAdminProvider) AdminServeFile(w http.ResponseWriter, r *http.Request, path string) {
	rel, ok := strings.CutPrefix(path, "_files/")
	parts := strings.Split(rel, "/")
	if !ok || len(parts) != 4 || isAdminHiddenSystemTable(parts[0]) {
		http.NotFound(w, r)
		return
	}
	for _, segment := range parts {
		if !storage.IsSafePathSegment(segment) {
			http.NotFound(w, r)
			return
		}
	}
	if !p.DB.filePathIsCurrentlyReferenced(rel) {
		http.NotFound(w, r)
		return
	}
	servePolicyMediaFile(w, r, filepath.Join(p.DB.db.GetDataDir(), path))
}
