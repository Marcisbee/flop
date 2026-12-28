package flop

import (
	"bytes"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/marcisbee/flop/internal/jsonx"
)

func TestBuiltInSuperadminSetupLoginAndAdminVisibility(t *testing.T) {
	app := New(Config{DataDir: t.TempDir(), SyncMode: "normal"})

	db, err := app.Open()
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if db.Table(systemSuperadminTableName) == nil {
		t.Fatalf("expected %s table to be available", systemSuperadminTableName)
	}
	if db.superadminService == nil {
		t.Fatal("expected built-in superadmin service")
	}
	if db.authService != nil {
		t.Fatal("did not expect app auth service when no auth table is defined")
	}
	for _, name := range db.tableNames {
		if name == systemSuperadminTableName {
			t.Fatalf("did not expect %s in public tableNames", systemSuperadminTableName)
		}
	}

	provider := &EngineAdminProvider{DB: db}
	tables, err := provider.AdminTables()
	if err != nil {
		t.Fatalf("admin tables: %v", err)
	}
	foundSystemTable := false
	for _, table := range tables {
		if table.Name == systemSuperadminTableName {
			foundSystemTable = true
			if !strings.Contains(string(table.Schema), "\"password\"") {
				t.Fatalf("expected %s schema to include password field", systemSuperadminTableName)
			}
		}
	}
	if !foundSystemTable {
		t.Fatalf("expected %s in admin table list", systemSuperadminTableName)
	}

	mux := http.NewServeMux()
	cfg := MountDefaultAdmin(mux, provider)
	if cfg == nil || cfg.SetupToken == "" {
		t.Fatal("expected setup token when no superadmin exists")
	}

	setupBody, _ := jsonx.Marshal(map[string]any{
		"token":    cfg.SetupToken,
		"email":    "Admin@Example.com",
		"password": "secret123",
	})
	setupReq := httptest.NewRequest(http.MethodPost, "/_/api/setup", bytes.NewReader(setupBody))
	setupReq.Header.Set("Content-Type", "application/json")
	setupResp := httptest.NewRecorder()
	mux.ServeHTTP(setupResp, setupReq)
	if setupResp.Code != http.StatusOK {
		t.Fatalf("setup status=%d body=%s", setupResp.Code, setupResp.Body.String())
	}

	if !provider.AdminHasSuperadmin() {
		t.Fatal("expected superadmin to exist after setup")
	}

	loginBody, _ := jsonx.Marshal(map[string]any{
		"email":    "admin@example.com",
		"password": "secret123",
	})
	loginReq := httptest.NewRequest(http.MethodPost, "/_/api/login", bytes.NewReader(loginBody))
	loginReq.Header.Set("Content-Type", "application/json")
	loginResp := httptest.NewRecorder()
	mux.ServeHTTP(loginResp, loginReq)
	if loginResp.Code != http.StatusOK {
		t.Fatalf("login status=%d body=%s", loginResp.Code, loginResp.Body.String())
	}

	rowsPage, found, err := provider.AdminRows(systemSuperadminTableName, 10, 0)
	if err != nil {
		t.Fatalf("admin rows: %v", err)
	}
	if !found {
		t.Fatalf("expected %s rows to be found", systemSuperadminTableName)
	}
	if rowsPage.Total != 1 || len(rowsPage.Rows) != 1 {
		t.Fatalf("expected one superadmin row, got total=%d len=%d", rowsPage.Total, len(rowsPage.Rows))
	}
	if rowsPage.Rows[0]["email"] != "admin@example.com" {
		t.Fatalf("expected normalized email, got %#v", rowsPage.Rows[0]["email"])
	}
	if rowsPage.Rows[0]["password"] != "[REDACTED]" {
		t.Fatalf("expected redacted password, got %#v", rowsPage.Rows[0]["password"])
	}
}

func TestAdminRowUpload(t *testing.T) {
	app := New(Config{DataDir: t.TempDir()})
	Define(app, "photos", func(s *SchemaBuilder) {
		s.String("id").Primary()
		s.FileSingle("image", "image/png")
	})
	db, err := app.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Table("photos").Insert(map[string]any{"id": "p1"}); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	cfg := MountDefaultAdmin(mux, &EngineAdminProvider{DB: db})
	token := setupAndLoginSuperadmin(t, mux, cfg.SetupToken)
	upload := func(auth, id string, data []byte) *httptest.ResponseRecorder {
		var body bytes.Buffer
		writer := multipart.NewWriter(&body)
		part, err := writer.CreateFormFile("file", "photo.png")
		if err != nil {
			t.Fatal(err)
		}
		part.Write(data)
		writer.Close()
		req := httptest.NewRequest("POST", "/_/api/tables/photos/rows/"+id+"/files/image", &body)
		req.Header.Set("Content-Type", writer.FormDataContentType())
		req.Header.Set("Authorization", "Bearer "+auth)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}
	png := makeSolidPNG(t, 20, 20)
	if rec := upload("", "p1", png); rec.Code != 401 {
		t.Fatal(rec.Code)
	}
	if rec := upload(token, "missing", png); rec.Code != 400 {
		t.Fatal(rec.Code)
	}
	if rec := upload(token, "p1", []byte("not an image")); rec.Code != 400 {
		t.Fatal(rec.Code)
	}
	rec := upload(token, "p1", png)
	if rec.Code != 200 {
		t.Fatal(rec.Body.String())
	}
	var ref FileRef
	if err := jsonx.Unmarshal(rec.Body.Bytes(), &ref); err != nil || ref.Mime != "image/png" || ref.Path == "" {
		t.Fatal(rec.Body.String())
	}
	req := httptest.NewRequest("PUT", "/_/api/tables/photos/rows/p1", strings.NewReader(`{"image":`+rec.Body.String()+"}"))
	req.Header.Set("Authorization", "Bearer "+token)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatal(rec.Body.String())
	}
	row, err := db.Table("photos").Get("p1")
	if err != nil || row["image"] == nil {
		t.Fatalf("expected attached image: %#v %v", row, err)
	}

	preview := func(auth, path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("GET", "/_/api/media/file?path="+path, nil)
		req.Header.Set("Authorization", "Bearer "+auth)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}
	if rec := preview("", ref.Path); rec.Code != 401 {
		t.Fatal(rec.Code)
	}
	if rec := preview(token, ref.Path); rec.Code != 200 || !bytes.Equal(rec.Body.Bytes(), png) || rec.Header().Get("Cache-Control") != "private, no-store" {
		t.Fatal(rec.Code)
	}
	if rec := preview(token, ref.Path+"/other"); rec.Code != 404 {
		t.Fatal(rec.Code)
	}
	if _, err := db.Table("photos").Update("p1", map[string]any{"image": nil}); err != nil {
		t.Fatal(err)
	}
	if rec := preview(token, ref.Path); rec.Code != 404 {
		t.Fatal(rec.Code)
	}
}

func TestAdminReadOnlyPage(t *testing.T) {
	app := New(Config{DataDir: t.TempDir()})
	db, err := app.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	// Limit the provider to the two read methods.
	mux := http.NewServeMux()
	MountDefaultAdmin(mux, struct{ AdminProvider }{&EngineAdminProvider{DB: db}})
	req := httptest.NewRequest("GET", "/_/api/tables", nil)
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != 200 || rec.Header().Get("X-Flop-Admin") != "tables" {
		t.Fatalf("expected read-only tools, got %d %v", rec.Code, rec.Header())
	}
	req = httptest.NewRequest("GET", "/_", nil)
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	page := rec.Body.String()
	if !strings.Contains(page, "'flop_admin_token','no-auth'") || strings.Contains(page, "@include ") || strings.Contains(page, "https://esm.sh/") {
		t.Fatal("expected a standalone admin page with no-auth bootstrap")
	}
}
