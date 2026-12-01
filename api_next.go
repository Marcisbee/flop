package flop

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/marcisbee/flop/internal/engine"
	json "github.com/marcisbee/flop/internal/jsonx"
	"github.com/marcisbee/flop/internal/reqtrace"
	"github.com/marcisbee/flop/internal/schema"
	"github.com/marcisbee/flop/internal/server"
)

type viewRuntime struct {
	name        string
	access      AccessPolicy
	decodeJSON  func([]byte) (any, error)
	decodeQuery func(url.Values) (any, error)
	run         func(*ViewCtx, any) (any, error)
}

type reducerRuntime struct {
	name       string
	access     AccessPolicy
	decodeJSON func([]byte) (any, error)
	run        func(*ReducerCtx, any) (any, error)
}

type builtinViewRuntime struct {
	name        string
	access      AccessPolicy
	decodeJSON  func([]byte) (any, error)
	decodeQuery func(url.Values) (any, error)
	run         func(*AuthContext) (any, []string, error)
}

func buildViewRuntime[In, Out any](
	name string,
	access AccessPolicy,
	handler func(*ViewCtx, In) (Out, error),
) viewRuntime {
	return viewRuntime{
		name:   name,
		access: access,
		decodeJSON: func(raw []byte) (any, error) {
			var in In
			if err := decodeStrictJSON(raw, &in); err != nil {
				return nil, err
			}
			return in, nil
		},
		decodeQuery: func(values url.Values) (any, error) {
			var in In
			if err := decodeQueryValues(values, &in); err != nil {
				return nil, err
			}
			return in, nil
		},
		run: func(ctx *ViewCtx, in any) (any, error) {
			typed, ok := in.(In)
			if !ok {
				return nil, fmt.Errorf("invalid view params type for %s", name)
			}
			return handler(ctx, typed)
		},
	}
}

func buildReducerRuntime[In, Out any](
	name string,
	access AccessPolicy,
	handler func(*ReducerCtx, In) (Out, error),
) reducerRuntime {
	return reducerRuntime{
		name:   name,
		access: access,
		decodeJSON: func(raw []byte) (any, error) {
			var in In
			if err := decodeStrictJSON(raw, &in); err != nil {
				return nil, err
			}
			return in, nil
		},
		run: func(ctx *ReducerCtx, in any) (any, error) {
			typed, ok := in.(In)
			if !ok {
				return nil, fmt.Errorf("invalid reducer params type for %s", name)
			}
			return handler(ctx, typed)
		},
	}
}

func decodeStrictJSON(raw []byte, out any) error {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		trimmed = []byte("{}")
	}
	return json.UnmarshalStrict(trimmed, out)
}

func decodeQueryValues(values url.Values, out any) error {
	target := reflect.ValueOf(out)
	if target.Kind() != reflect.Ptr || target.IsNil() {
		return fmt.Errorf("query decode target must be non-nil pointer")
	}
	target = target.Elem()
	typ := target.Type()

	switch typ.Kind() {
	case reflect.Struct:
		return decodeQueryStruct(values, target, typ)
	case reflect.Map:
		if typ.Key().Kind() != reflect.String {
			return fmt.Errorf("query decode map key must be string")
		}
		target.Set(reflect.MakeMap(typ))
		for key, raw := range values {
			if key == "_token" {
				continue
			}
			if len(raw) == 0 {
				continue
			}
			val := reflect.New(typ.Elem()).Elem()
			if err := setFieldFromStrings(val, raw); err != nil {
				return fmt.Errorf("invalid query param %q: %w", key, err)
			}
			target.SetMapIndex(reflect.ValueOf(key), val)
		}
		return nil
	default:
		return fmt.Errorf("query params must decode into struct or map")
	}
}

func decodeQueryStruct(values url.Values, target reflect.Value, typ reflect.Type) error {
	type fieldMeta struct {
		index int
		name  string
	}
	fields := make(map[string]fieldMeta)
	for i := 0; i < typ.NumField(); i++ {
		sf := typ.Field(i)
		if sf.PkgPath != "" && !sf.Anonymous {
			continue
		}
		jsonName, _, skip := parseJSONTag(sf)
		if skip {
			continue
		}
		if jsonName == "" {
			jsonName = lowerCamel(sf.Name)
		}
		fields[jsonName] = fieldMeta{index: i, name: sf.Name}
	}

	for key := range values {
		if key == "_token" {
			continue
		}
		if _, ok := fields[key]; !ok {
			return fmt.Errorf("unknown query parameter %q", key)
		}
	}

	for key, meta := range fields {
		raw := values[key]
		if len(raw) == 0 {
			continue
		}
		field := target.Field(meta.index)
		if !field.CanSet() {
			continue
		}
		if err := setFieldFromStrings(field, raw); err != nil {
			return fmt.Errorf("invalid query parameter %q: %w", key, err)
		}
	}

	return nil
}

func setFieldFromStrings(v reflect.Value, raw []string) error {
	for v.Kind() == reflect.Ptr {
		if v.IsNil() {
			v.Set(reflect.New(v.Type().Elem()))
		}
		v = v.Elem()
	}
	if len(raw) == 0 {
		return nil
	}
	first := raw[0]

	switch v.Kind() {
	case reflect.String:
		v.SetString(first)
		return nil
	case reflect.Bool:
		b, err := strconv.ParseBool(first)
		if err != nil {
			return err
		}
		v.SetBool(b)
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, err := strconv.ParseInt(first, 10, 64)
		if err != nil {
			return err
		}
		v.SetInt(n)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, err := strconv.ParseUint(first, 10, 64)
		if err != nil {
			return err
		}
		v.SetUint(n)
		return nil
	case reflect.Float32, reflect.Float64:
		f, err := strconv.ParseFloat(first, 64)
		if err != nil {
			return err
		}
		v.SetFloat(f)
		return nil
	case reflect.Slice:
		values := raw
		if len(values) == 1 && strings.Contains(values[0], ",") {
			values = strings.Split(values[0], ",")
		}
		slice := reflect.MakeSlice(v.Type(), 0, len(values))
		for _, item := range values {
			ev := reflect.New(v.Type().Elem()).Elem()
			if err := setFieldFromStrings(ev, []string{strings.TrimSpace(item)}); err != nil {
				return err
			}
			slice = reflect.Append(slice, ev)
		}
		v.Set(slice)
		return nil
	default:
		return fmt.Errorf("unsupported field type %s", v.Type())
	}
}

type tableAccessTracker struct {
	tableNames []string
	readMask   []uint64
	writeMask  []uint64
}

func newTableAccessTracker(tableNames []string) *tableAccessTracker {
	words := (len(tableNames) + 63) / 64
	if words <= 0 {
		words = 1
	}
	return &tableAccessTracker{
		tableNames: tableNames,
		readMask:   make([]uint64, words),
		writeMask:  make([]uint64, words),
	}
}

func (t *tableAccessTracker) markRead(id int) {
	if t == nil || id < 0 {
		return
	}
	word := id / 64
	bit := uint(id % 64)
	if word >= len(t.readMask) {
		return
	}
	t.readMask[word] |= 1 << bit
}

func (t *tableAccessTracker) markWrite(id int) {
	if t == nil || id < 0 {
		return
	}
	word := id / 64
	bit := uint(id % 64)
	if word >= len(t.writeMask) {
		return
	}
	t.writeMask[word] |= 1 << bit
}

func (t *tableAccessTracker) reads() []string {
	return t.tablesFromMask(t.readMask)
}

func (t *tableAccessTracker) writes() []string {
	return t.tablesFromMask(t.writeMask)
}

func (t *tableAccessTracker) tablesFromMask(mask []uint64) []string {
	if t == nil {
		return nil
	}
	out := make([]string, 0)
	for i := range t.tableNames {
		word := i / 64
		bit := uint(i % 64)
		if word >= len(mask) {
			break
		}
		if mask[word]&(1<<bit) != 0 {
			out = append(out, t.tableNames[i])
		}
	}
	sort.Strings(out)
	return out
}

type DBAccessor struct {
	transaction *archiveTxn

	db                *Database
	tracker           *tableAccessTracker
	auth              *AuthContext
	enforcePolicy     bool
	allowSystemTables bool
}

func (a *DBAccessor) Table(name string) *TableInstance {
	if a == nil || a.db == nil {
		return nil
	}
	spec, applicationTable := a.db.tableSpecs[name]
	if a.enforcePolicy && !applicationTable && !a.allowSystemTables {
		return nil
	}
	ti := a.db.db.GetTable(name)
	if ti == nil {
		return nil
	}
	tableID, ok := a.db.tableNameToID[name]
	if !ok {
		tableID = -1
	}
	return &TableInstance{
		transaction:   a.transaction,
		ti:            ti,
		db:            a.db,
		name:          name,
		tableID:       tableID,
		tracker:       a.tracker,
		auth:          a.auth,
		spec:          spec,
		policy:        a.db.tablePolicy[name],
		enforcePolicy: a.enforcePolicy,
	}
}

type APIHandler struct {
	app *App
	db  *Database
	// authRateLimit throttles unauthenticated credential endpoints (per
	// client IP, or IP+account for logins) against brute force and
	// reset-email bombing.
	authRateLimit *server.RateLimiter
}

const (
	apiSSEEventBufferSize = 1024
	apiSSEHeartbeat       = 15 * time.Second
)

// authRateLimitPerMinute bounds each credential endpoint bucket per minute
// per key. Generous enough for real users (including shared-NAT logins,
// which are keyed per account), far too slow for online guessing.
const authRateLimitPerMinute = 20

func (a *App) APIHandler(db *Database) *APIHandler {
	if a == nil {
		panic("flop: app is nil")
	}
	if db == nil {
		panic("flop: database is nil")
	}
	return &APIHandler{
		app:           a,
		db:            db,
		authRateLimit: server.NewRateLimiter(authRateLimitPerMinute, time.Minute),
	}
}

// allowAuthAttempt enforces the credential-endpoint rate limit.
func (h *APIHandler) allowAuthAttempt(w http.ResponseWriter, r *http.Request, bucket string) bool {
	if h.authRateLimit == nil {
		return true
	}
	if h.authRateLimit.Allow(server.ClientIP(r) + "|" + bucket) {
		return true
	}
	w.Header().Set("Retry-After", "60")
	jsonError(w, "too many attempts, try again later", http.StatusTooManyRequests)
	return false
}

func (h *APIHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}

	switch {
	case path == "/api/schema" || path == "/_schema":
		if r.Method != http.MethodGet {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		h.handleSchema(w)
		return
	case path == "/api/sse":
		h.handleSSE(w, r)
		return
	case strings.HasPrefix(path, "/api/auth/"):
		h.handleAuth(w, r)
		return
	case path == "/api/view/_batch":
		h.handleViewBatch(w, r)
		return
	case strings.HasPrefix(path, "/api/view/"):
		h.handleView(w, r)
		return
	case strings.HasPrefix(path, "/api/reduce/"):
		h.handleReducer(w, r)
		return
	default:
		jsonError(w, "not found", http.StatusNotFound)
		return
	}
}

func (h *APIHandler) handleSSE(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		jsonError(w, "sse not supported", http.StatusBadRequest)
		return
	}

	tables := parseCSVQuery(r.URL.Query().Get("tables"))
	if len(tables) == 0 {
		tables = append([]string(nil), h.db.tableNames...)
	}
	auth := h.authFromRequest(r)
	// System tables (auth sessions, superadmin accounts, workflow internals)
	// are never exposed over the public change stream. Their row IDs double
	// as session identifiers, so streaming them anonymously would leak live
	// credential material. A session-validated superadmin may subscribe.
	isSuperadmin := auth != nil && auth.PrincipalType == principalTypeSuperadmin
	if !isSuperadmin {
		filtered := tables[:0]
		for _, tableName := range tables {
			if strings.HasPrefix(tableName, "_") {
				continue
			}
			filtered = append(filtered, tableName)
		}
		tables = filtered
	}
	accessor := h.db.trackedAccessor(nil, auth)
	// The public callback accessors never receive this capability. Grant it only
	// to the session-validated superadmin change stream selected above.
	accessor.allowSystemTables = isSuperadmin
	seenTables := make(map[string]bool, len(tables))
	validTables := make([]string, 0, len(tables))
	for _, tableName := range tables {
		if _, seen := seenTables[tableName]; seen {
			continue
		}
		ti := accessor.Table(tableName)
		if ti == nil {
			continue
		}
		validTables = append(validTables, tableName)
		seenTables[tableName] = true
	}
	tables = validTables
	// Credentials and roles may change while a stream is open. Revalidate before
	// each delivery, and close on invalidation so the client must reconnect.
	refreshAuth := func() bool {
		if auth == nil {
			return true
		}
		current := h.authFromRequest(r)
		if current == nil {
			return false
		}
		accessor.auth = current
		return true
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	done := r.Context().Done()
	changeCh := make(chan engine.ChangeEvent, apiSSEEventBufferSize)
	unsubscribe := h.db.db.GetPubSub().Subscribe(tables, func(event engine.ChangeEvent) {
		select {
		case changeCh <- event:
		default:
			// Drop if subscriber cannot keep up; never block writes.
		}
	})
	defer unsubscribe()
	fmt.Fprint(w, ": connected\n\n")
	flusher.Flush()

	heartbeat := time.NewTicker(apiSSEHeartbeat)
	defer heartbeat.Stop()

	type changePayload struct {
		Table string `json:"table"`
		Op    string `json:"op"`
		RowID string `json:"rowId"`
	}
	// Authorize both sides of an update so clients can remove a row that
	// became private, including rows loaded before subscribing. Never emit a
	// touch for a row the subscriber could not read. This also avoids retaining
	// an ever-growing set of row IDs for each long-lived connection.
	shouldEmit := func(event engine.ChangeEvent) bool {
		ti := accessor.Table(event.Table)
		if ti == nil {
			return false
		}
		if !ti.requiresRowReadFiltering() {
			return true
		}
		if event.Data != nil && ti.allowRead(event.Data) {
			return true
		}
		return event.Op == "update" && event.PreviousData != nil && ti.allowRead(event.PreviousData)
	}

	for {
		select {
		case <-done:
			return
		case event := <-changeCh:
			if !refreshAuth() {
				return
			}
			if !shouldEmit(event) {
				continue
			}
			payload, _ := json.Marshal(changePayload{
				Table: event.Table,
				Op:    event.Op,
				RowID: event.RowID,
			})
			fmt.Fprintf(w, "event: change\ndata: %s\n\n", payload)
			flusher.Flush()
		case <-heartbeat.C:
			if !refreshAuth() {
				return
			}
			fmt.Fprint(w, ": heartbeat\n\n")
			flusher.Flush()
		}
	}
}

func (h *APIHandler) handleSchema(w http.ResponseWriter) {
	type endpoint struct {
		Name   string       `json:"name"`
		Method string       `json:"method"`
		Path   string       `json:"path"`
		Type   string       `json:"type"`
		Access AccessPolicy `json:"access"`
	}
	out := make([]endpoint, 0, len(h.app.views)+len(h.app.reducers))
	for _, v := range h.app.views {
		out = append(out, endpoint{
			Name: v.Name, Method: http.MethodGet, Path: "/api/view/" + v.Name, Type: "view", Access: v.Access,
		})
	}
	if h.hasBuiltinAuthMeView() {
		out = append(out, endpoint{
			Name: "auth_me", Method: http.MethodGet, Path: "/api/view/auth_me", Type: "view", Access: Authenticated(),
		})
	}
	for _, rd := range h.app.reducers {
		out = append(out, endpoint{
			Name: rd.Name, Method: http.MethodPost, Path: "/api/reduce/" + rd.Name, Type: "reducer", Access: rd.Access,
		})
	}
	if h.db != nil && h.db.providerAuth.configured() {
		out = append(out,
			endpoint{Name: "auth_provider_discovery", Method: http.MethodGet, Path: "/api/auth/providers", Type: "auth", Access: Public()},
			endpoint{Name: "auth_provider_start", Method: http.MethodPost, Path: "/api/auth/provider/start", Type: "auth", Access: Public()},
			endpoint{Name: "auth_provider_callback", Method: http.MethodGet, Path: "/api/auth/provider/callback", Type: "auth", Access: Public()},
			endpoint{Name: "auth_provider_signup_email", Method: http.MethodPost, Path: "/api/auth/provider/signup-email", Type: "auth", Access: Public()},
			endpoint{Name: "auth_provider_complete", Method: http.MethodPost, Path: "/api/auth/provider/complete", Type: "auth", Access: Public()},
			endpoint{Name: "auth_provider_identities", Method: http.MethodGet, Path: "/api/auth/provider/identities", Type: "auth", Access: Authenticated()},
			endpoint{Name: "auth_provider_unlink", Method: http.MethodDelete, Path: "/api/auth/provider/identities/{identityId}", Type: "auth", Access: Authenticated()},
			endpoint{Name: "auth_provider_grants", Method: http.MethodGet, Path: "/api/auth/provider/grants", Type: "auth", Access: Authenticated()},
			endpoint{Name: "auth_provider_revoke", Method: http.MethodDelete, Path: "/api/auth/provider/grants/{grantId}", Type: "auth", Access: Authenticated()},
			endpoint{Name: "auth_provider_backend_token", Method: http.MethodPost, Path: "/api/auth/provider/backend/token", Type: "auth", Access: Public()},
			endpoint{Name: "auth_provider_backend_identity", Method: http.MethodPost, Path: "/api/auth/provider/backend/identity", Type: "auth", Access: Public()},
		)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Type == out[j].Type {
			return out[i].Name < out[j].Name
		}
		return out[i].Type < out[j].Type
	})
	jsonResponse(w, http.StatusOK, map[string]any{"endpoints": out})
}

func (h *APIHandler) hasBuiltinAuthMeView() bool {
	return h.db != nil && h.db.authService != nil
}

func (h *APIHandler) builtinView(name string) (builtinViewRuntime, bool) {
	if name != "auth_me" || !h.hasBuiltinAuthMeView() {
		return builtinViewRuntime{}, false
	}
	return builtinViewRuntime{
		name:   "auth_me",
		access: Authenticated(),
		decodeJSON: func(raw []byte) (any, error) {
			var in struct{}
			if err := decodeStrictJSON(raw, &in); err != nil {
				return nil, err
			}
			return in, nil
		},
		decodeQuery: func(values url.Values) (any, error) {
			var in struct{}
			if err := decodeQueryValues(values, &in); err != nil {
				return nil, err
			}
			return in, nil
		},
		run: func(auth *AuthContext) (any, []string, error) {
			payload, err := h.db.BuildAuthMePayload(auth)
			if err != nil {
				return nil, nil, err
			}
			return payload, h.db.BuildAuthMeReads(auth), nil
		},
	}, true
}

func (h *APIHandler) execBuiltinView(def builtinViewRuntime, auth *AuthContext) (any, []string, int, error) {
	out, reads, err := def.run(auth)
	if err != nil {
		if errors.Is(err, ErrAccessDenied) {
			return nil, nil, http.StatusForbidden, err
		}
		return nil, nil, http.StatusBadRequest, err
	}
	return out, reads, http.StatusOK, nil
}

func (h *APIHandler) handleAuth(w http.ResponseWriter, r *http.Request) {
	if h.db.authService == nil {
		jsonError(w, "auth not configured", http.StatusNotFound)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/api/auth/provider/identities/") {
		h.handleProviderIdentityDelete(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/api/auth/provider/grants/") {
		h.handleProviderGrantDelete(w, r)
		return
	}
	switch r.URL.Path {
	case "/api/auth/providers":
		if r.Method != http.MethodGet {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		appID := r.URL.Query().Get("appID")
		if appID == "" {
			appID = r.URL.Query().Get("appId")
		}
		if appID == "" && len(h.db.providerAuth.apps) == 0 {
			jsonResponse(w, http.StatusOK, map[string]any{"providers": h.db.providerAuth.descriptors()})
			return
		}
		if appID == "" && len(h.db.providerAuth.apps) == 1 {
			for key := range h.db.providerAuth.apps {
				appID = key
			}
		}
		if appID == "legacy" {
			jsonResponse(w, http.StatusOK, map[string]any{"providers": h.db.providerAuth.descriptors()})
			return
		}
		if appID == "" {
			providerJSONError(w, providerError("app_required", "provider app ID required", http.StatusBadRequest))
			return
		}
		descriptors, err := h.db.providerAuth.descriptorsForApp(appID)
		if err != nil {
			providerJSONError(w, err)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{"appID": appID, "providers": descriptors})
	case "/api/auth/provider/start":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var in struct {
			AppID       string   `json:"appID"`
			LegacyAppID string   `json:"appId"`
			Provider    string   `json:"provider"`
			Intent      string   `json:"intent"`
			ReturnTo    string   `json:"returnTo"`
			Scopes      []string `json:"scopes"`
			GrantID     string   `json:"grantId"`
		}
		if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		if in.AppID == "" {
			in.AppID = in.LegacyAppID
		}
		if !h.allowAuthAttempt(w, r, "provider-start") {
			return
		}
		binding := providerBrowserBinding(r)
		if binding == "" {
			var err error
			binding, err = h.db.providerAuth.randomToken(32)
			if err != nil {
				jsonError(w, "could not start provider authentication", 500)
				return
			}
		}
		result, err := h.db.providerAuth.startForApp(r.Context(), in.AppID, in.Provider, in.Intent, in.ReturnTo, in.Scopes, in.GrantID, h.authFromRequest(r), binding)
		if err != nil {
			providerJSONError(w, err)
			return
		}
		http.SetCookie(w, &http.Cookie{Name: providerBrowserCookieName(r), Value: binding, Path: "/", HttpOnly: true, Secure: providerBrowserCookieName(r) == "__Host-flop-provider", SameSite: http.SameSiteLaxMode, MaxAge: 1800})
		w.Header().Set("Cache-Control", "no-store")
		jsonResponse(w, http.StatusOK, map[string]any{"authorizationUrl": result.AuthorizationURL})
	case "/api/auth/provider/callback":
		if r.Method != http.MethodGet {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		query := r.URL.Query()
		result, err := h.db.providerAuth.callback(r.Context(), query.Get("provider"), query.Get("state"), query.Get("code"), query.Get("error"), query, providerBrowserBinding(r))
		if err != nil {
			providerJSONError(w, err)
			return
		}
		if result.ReturnTo != "" {
			destination, err := url.Parse(result.ReturnTo)
			if err != nil {
				providerJSONError(w, providerError("provider_flow_invalid", "provider flow is invalid", http.StatusBadRequest, err))
				return
			}
			values := destination.Query()
			values.Set("completionCode", result.CompletionCode)
			values.Set("status", result.Status)
			destination.RawQuery = values.Encode()
			http.Redirect(w, r, destination.String(), http.StatusSeeOther)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{"completionCode": result.CompletionCode, "status": result.Status})
	case "/api/auth/provider/signup-email":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var in struct {
			CompletionCode string `json:"completionCode"`
			Email          string `json:"email"`
		}
		if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		if !h.allowAuthAttempt(w, r, "provider-signup-email") {
			return
		}
		if err := h.db.providerAuth.requestSignupEmail(in.CompletionCode, in.Email, providerBrowserBinding(r)); err != nil {
			providerJSONError(w, err)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		jsonResponse(w, http.StatusAccepted, map[string]any{"ok": true})
	case "/api/auth/provider/complete":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var in struct {
			Code                   string         `json:"code"`
			CompletionCode         string         `json:"completionCode"`
			SignupFields           map[string]any `json:"signupFields"`
			EmailVerificationToken string         `json:"emailVerificationToken"`
			Confirm                bool           `json:"confirm"`
		}
		if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		if in.Code != "" && in.CompletionCode != "" {
			jsonError(w, "provide only one completion code", http.StatusBadRequest)
			return
		}
		completionCode := in.Code
		if completionCode == "" {
			completionCode = in.CompletionCode
		}
		if !h.allowAuthAttempt(w, r, "provider-complete") {
			return
		}
		result, err := h.db.providerAuth.complete(completionCode, in.Confirm, h.authFromRequest(r), providerBrowserBinding(r), in.SignupFields, in.EmailVerificationToken)
		if err != nil {
			providerJSONError(w, err)
			return
		}
		if result.Linked != nil {
			jsonResponse(w, http.StatusOK, map[string]any{"ok": true, "identity": result.Linked, "grant": result.Grant})
			return
		}
		if result.Auth == nil {
			jsonResponse(w, http.StatusOK, map[string]any{"ok": true, "grant": result.Grant})
			return
		}
		appAuth := authContextFromSchema(result.Auth)
		userPayload, err := h.db.BuildAuthUserPayload(appAuth)
		if err != nil {
			jsonError(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mePayload, err := h.db.BuildAuthMePayload(appAuth)
		if err != nil {
			jsonError(w, err.Error(), http.StatusInternalServerError)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{
			"token": result.Token, "refreshToken": result.RefreshToken, "user": userPayload, "me": mePayload, "identity": result.Identity, "grant": result.Grant,
		})
	case "/api/auth/provider/identities":
		if r.Method != http.MethodGet {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		auth := h.authFromRequest(r)
		if auth == nil {
			providerJSONError(w, providerError("authentication_required", "authentication required", http.StatusUnauthorized))
			return
		}
		identities, err := h.db.providerAuth.listIdentities(auth.ID)
		if err != nil {
			providerJSONError(w, err)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{"identities": identities})
	case "/api/auth/provider/grants":
		if r.Method != http.MethodGet {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		auth := h.authFromRequest(r)
		if auth == nil {
			providerJSONError(w, providerError("authentication_required", "authentication required", 401))
			return
		}
		appID := r.URL.Query().Get("appID")
		if appID == "" {
			appID = r.URL.Query().Get("appId")
		}
		grants, err := h.db.providerAuth.listGrants(auth.ID, appID)
		if err != nil {
			providerJSONError(w, err)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{"grants": grants})
	case "/api/auth/provider/backend/token":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		var in struct {
			AppID          string   `json:"appID"`
			LegacyAppID    string   `json:"appId"`
			GrantID        string   `json:"grantId"`
			RequiredScopes []string `json:"requiredScopes"`
		}
		if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		if in.AppID == "" {
			in.AppID = in.LegacyAppID
		}
		if !h.allowAuthAttempt(w, r, "provider-backend") {
			return
		}
		credential := r.Header.Get("X-Flop-Backend-Credential")
		if credential == "" {
			credential = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		}
		lease, err := h.db.ProviderToken(r.Context(), in.AppID, credential, in.GrantID, in.RequiredScopes...)
		if err != nil {
			providerJSONError(w, err)
			return
		}
		jsonResponse(w, http.StatusOK, lease)
	case "/api/auth/provider/backend/identity":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		var in struct {
			AppID   string `json:"appID"`
			GrantID string `json:"grantId"`
		}
		if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		if !h.allowAuthAttempt(w, r, "provider-backend") {
			return
		}
		credential := r.Header.Get("X-Flop-Backend-Credential")
		if credential == "" {
			credential = strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		}
		identity, err := h.db.ProviderIdentity(r.Context(), in.AppID, credential, in.GrantID)
		if err != nil {
			providerJSONError(w, err)
			return
		}
		jsonResponse(w, http.StatusOK, identity)
	case "/api/auth/register":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var body map[string]any
		if err := decodeStrictJSONBody(r, &body, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		email, _ := body["email"].(string)
		password, _ := body["password"].(string)
		name, _ := body["name"].(string)
		if strings.TrimSpace(email) == "" || password == "" {
			jsonError(w, "email and password required", http.StatusBadRequest)
			return
		}
		if !h.allowAuthAttempt(w, r, "register") {
			return
		}
		extraFields := map[string]any{}
		for key, value := range body {
			switch key {
			case "email", "password", "name":
				continue
			default:
				extraFields[key] = value
			}
		}
		token, refreshToken, auth, err := h.db.authService.Register(email, password, name, extraFields)
		if err != nil {
			jsonError(w, err.Error(), http.StatusBadRequest)
			return
		}
		appAuth := authContextFromSchema(auth)
		userPayload, err := h.db.BuildAuthUserPayload(appAuth)
		if err != nil {
			jsonError(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mePayload, err := h.db.BuildAuthMePayload(&AuthContext{
			ID:            appAuth.ID,
			Email:         appAuth.Email,
			Roles:         append([]string(nil), appAuth.Roles...),
			PrincipalType: appAuth.PrincipalType,
			SessionID:     appAuth.SessionID,
			InstanceID:    appAuth.InstanceID,
		})
		if err != nil {
			jsonError(w, err.Error(), http.StatusInternalServerError)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{
			"token":        token,
			"refreshToken": refreshToken,
			"user":         userPayload,
			"me":           mePayload,
		})
	case "/api/auth/password":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var in struct {
			Email    string `json:"email"`
			Password string `json:"password"`
		}
		if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		if strings.TrimSpace(in.Email) == "" || in.Password == "" {
			jsonError(w, "email and password required", http.StatusBadRequest)
			return
		}
		// Keyed per account as well so shared-NAT users do not starve each
		// other, while guessing against one account stays slow per client.
		if !h.allowAuthAttempt(w, r, "login|"+strings.ToLower(strings.TrimSpace(in.Email))) {
			return
		}
		token, refresh, auth, err := h.db.authService.Login(in.Email, in.Password)
		if err != nil {
			jsonError(w, err.Error(), http.StatusUnauthorized)
			return
		}
		appAuth := authContextFromSchema(auth)
		userPayload, err := h.db.BuildAuthUserPayload(appAuth)
		if err != nil {
			jsonError(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mePayload, err := h.db.BuildAuthMePayload(&AuthContext{
			ID:            appAuth.ID,
			Email:         appAuth.Email,
			Roles:         append([]string(nil), appAuth.Roles...),
			PrincipalType: appAuth.PrincipalType,
			SessionID:     appAuth.SessionID,
			InstanceID:    appAuth.InstanceID,
		})
		if err != nil {
			jsonError(w, err.Error(), http.StatusInternalServerError)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{
			"token":        token,
			"refreshToken": refresh,
			"user":         userPayload,
			"me":           mePayload,
		})
	case "/api/auth/request-email-change":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		auth := h.authFromRequest(r)
		if auth == nil {
			jsonError(w, "authentication required", http.StatusUnauthorized)
			return
		}
		var in struct {
			NewEmail string `json:"newEmail"`
			Password string `json:"password"`
		}
		if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		if strings.TrimSpace(in.NewEmail) == "" || in.Password == "" {
			jsonError(w, "new email and password required", http.StatusBadRequest)
			return
		}
		changeToken, err := h.db.authService.RequestEmailChange(auth.ID, in.NewEmail, in.Password)
		if err != nil {
			jsonError(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := h.db.sendAuthTemplateEmail("email-change", in.NewEmail, in.NewEmail, changeToken); err != nil {
			jsonError(w, "email delivery unavailable", http.StatusServiceUnavailable)
			return
		}
		jsonResponse(w, http.StatusAccepted, map[string]any{"ok": true})
	case "/api/auth/confirm-email-change":
		var token string
		switch r.Method {
		case http.MethodPost:
			var in struct {
				Token string `json:"token"`
			}
			if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
				writeJSONBodyError(w, err)
				return
			}
			token = in.Token
		case http.MethodGet:
			token = r.URL.Query().Get("token")
		default:
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if strings.TrimSpace(token) == "" {
			jsonError(w, "token required", http.StatusBadRequest)
			return
		}
		newAuthToken, refreshToken, appAuth, err := h.db.authService.ConfirmEmailChange(token)
		if err != nil {
			jsonError(w, err.Error(), http.StatusBadRequest)
			return
		}
		mePayload, err := h.db.BuildAuthMePayload(&AuthContext{
			ID:            appAuth.ID,
			Email:         appAuth.Email,
			Roles:         append([]string(nil), appAuth.Roles...),
			PrincipalType: appAuth.PrincipalType,
			SessionID:     appAuth.SessionID,
			InstanceID:    appAuth.InstanceID,
		})
		if err != nil {
			jsonError(w, err.Error(), http.StatusInternalServerError)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{
			"ok":           true,
			"token":        newAuthToken,
			"refreshToken": refreshToken,
			"me":           mePayload,
		})
	case "/api/auth/request-verification":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		auth := h.authFromRequest(r)
		if auth == nil {
			jsonError(w, "authentication required", http.StatusUnauthorized)
			return
		}
		verifyToken, err := h.db.authService.RequestVerification(auth.ID)
		if err != nil {
			jsonError(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := h.db.sendAuthTemplateEmail("verification", auth.Email, auth.Email, verifyToken); err != nil {
			jsonError(w, "email delivery unavailable", http.StatusServiceUnavailable)
			return
		}
		jsonResponse(w, http.StatusAccepted, map[string]any{"ok": true})
	case "/api/auth/confirm-verification":
		var token string
		switch r.Method {
		case http.MethodPost:
			var in struct {
				Token string `json:"token"`
			}
			if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
				writeJSONBodyError(w, err)
				return
			}
			token = in.Token
		case http.MethodGet:
			token = r.URL.Query().Get("token")
		default:
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if strings.TrimSpace(token) == "" {
			jsonError(w, "token required", http.StatusBadRequest)
			return
		}
		newAuthToken, refreshToken, appAuth, err := h.db.authService.ConfirmVerification(token)
		if err != nil {
			jsonError(w, err.Error(), http.StatusBadRequest)
			return
		}
		mePayload, err := h.db.BuildAuthMePayload(&AuthContext{
			ID:            appAuth.ID,
			Email:         appAuth.Email,
			Roles:         append([]string(nil), appAuth.Roles...),
			PrincipalType: appAuth.PrincipalType,
			SessionID:     appAuth.SessionID,
			InstanceID:    appAuth.InstanceID,
		})
		if err != nil {
			jsonError(w, err.Error(), http.StatusInternalServerError)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{
			"ok":           true,
			"token":        newAuthToken,
			"refreshToken": refreshToken,
			"me":           mePayload,
		})
	case "/api/auth/request-password-reset":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var in struct {
			Email string `json:"email"`
		}
		if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		if strings.TrimSpace(in.Email) == "" {
			jsonError(w, "email required", http.StatusBadRequest)
			return
		}
		if !h.allowAuthAttempt(w, r, "request-password-reset") {
			return
		}
		resetToken, _ := h.db.authService.RequestPasswordReset(in.Email)
		if resetToken != "" {
			// Send asynchronously so the response time does not reveal
			// whether the email address is registered (SMTP round-trips are
			// far slower than a failed lookup).
			go func() {
				_ = h.db.sendAuthTemplateEmail("password-reset", in.Email, in.Email, resetToken)
			}()
		}
		jsonResponse(w, http.StatusAccepted, map[string]any{"ok": true})
	case "/api/auth/confirm-password-reset":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var in struct {
			Token    string `json:"token"`
			Password string `json:"password"`
		}
		if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		if strings.TrimSpace(in.Token) == "" || in.Password == "" {
			jsonError(w, "token and password required", http.StatusBadRequest)
			return
		}
		if !h.allowAuthAttempt(w, r, "confirm-password-reset") {
			return
		}
		if err := h.db.authService.ConfirmPasswordReset(in.Token, in.Password); err != nil {
			jsonError(w, err.Error(), http.StatusBadRequest)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{"ok": true})
	case "/api/auth/refresh":
		if r.Method != http.MethodPost {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var in struct {
			RefreshToken string `json:"refreshToken"`
		}
		if err := decodeStrictJSONBody(r, &in, authRequestBodyLimit); err != nil {
			writeJSONBodyError(w, err)
			return
		}
		if strings.TrimSpace(in.RefreshToken) == "" {
			jsonError(w, "refresh token required", http.StatusBadRequest)
			return
		}
		token, nextRefreshToken, err := h.db.authService.Refresh(in.RefreshToken)
		if err != nil {
			jsonError(w, err.Error(), http.StatusUnauthorized)
			return
		}
		jsonResponse(w, http.StatusOK, map[string]any{"token": token, "refreshToken": nextRefreshToken})
	case "/api/auth/me":
		if r.Method != http.MethodGet {
			jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		auth := h.authFromRequest(r)
		if auth == nil {
			jsonError(w, "authentication required", http.StatusUnauthorized)
			return
		}
		mePayload, err := h.db.BuildAuthMePayload(auth)
		if err != nil {
			jsonError(w, err.Error(), http.StatusBadRequest)
			return
		}
		jsonResponse(w, http.StatusOK, mePayload)
	default:
		jsonError(w, "unknown auth endpoint", http.StatusNotFound)
	}
}

func (h *APIHandler) handleProviderIdentityDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	auth := h.authFromRequest(r)
	if auth == nil {
		providerJSONError(w, providerError("authentication_required", "authentication required", http.StatusUnauthorized))
		return
	}
	identityID := strings.TrimPrefix(r.URL.Path, "/api/auth/provider/identities/")
	if identityID == "" || strings.Contains(identityID, "/") {
		providerJSONError(w, providerError("identity_required", "identity required", http.StatusBadRequest))
		return
	}
	if err := h.db.providerAuth.unlink(auth.ID, identityID); err != nil {
		providerJSONError(w, err)
		return
	}
	jsonResponse(w, http.StatusOK, map[string]any{"ok": true})
}

func (h *APIHandler) handleProviderGrantDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodDelete {
		jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	auth := h.authFromRequest(r)
	if auth == nil {
		providerJSONError(w, providerError("authentication_required", "authentication required", http.StatusUnauthorized))
		return
	}
	grantID := strings.TrimPrefix(r.URL.Path, "/api/auth/provider/grants/")
	if grantID == "" || strings.Contains(grantID, "/") {
		providerJSONError(w, providerError("grant_required", "grant required", http.StatusBadRequest))
		return
	}
	err := h.db.providerAuth.revokeGrant(r.Context(), auth.ID, grantID)
	if err != nil {
		var providerErr *AuthProviderError
		if errors.As(err, &providerErr) && providerErr.Status == http.StatusAccepted {
			jsonResponse(w, http.StatusAccepted, map[string]any{"ok": true, "status": "revocation_pending"})
			return
		}
		providerJSONError(w, err)
		return
	}
	jsonResponse(w, http.StatusOK, map[string]any{"ok": true, "status": "revoked"})
}

func providerJSONError(w http.ResponseWriter, err error) {
	var providerErr *AuthProviderError
	if errors.As(err, &providerErr) {
		status := providerErr.Status
		if status <= 0 {
			status = http.StatusBadRequest
		}
		jsonResponse(w, status, map[string]any{"error": providerErr.Error(), "code": providerErr.Code})
		return
	}
	jsonResponse(w, http.StatusInternalServerError, map[string]any{"error": "provider authentication failed", "code": "provider_auth_failed"})
}

func (h *APIHandler) handleView(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	traceCollector := reqtrace.Start()
	defer traceCollector.End()

	statusCode := http.StatusOK
	errMessage := ""
	paramBytes := 0
	hasAuth := false
	defer func() {
		h.recordAnalyticsEvent(analyticsEventInput{
			start:          start,
			traceCollector: traceCollector,
			routeType:      "view",
			routeName:      strings.TrimPrefix(r.URL.Path, "/api/view/"),
			method:         r.Method,
			path:           r.URL.Path,
			transport:      "http",
			statusCode:     statusCode,
			errMessage:     errMessage,
			userID:         ternaryUserID(h.authFromRequest(r)),
			details: map[string]any{
				"queryBytes": len(r.URL.RawQuery),
				"paramBytes": paramBytes,
				"hasAuth":    hasAuth,
				"source":     "api-handler",
			},
		})
	}()

	if r.Method != http.MethodGet {
		statusCode = http.StatusMethodNotAllowed
		errMessage = "method not allowed"
		jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/api/view/")
	if builtin, ok := h.builtinView(name); ok {
		auth, status, err := h.enforceAccess(r, builtin.access)
		hasAuth = auth != nil
		if err != nil {
			statusCode = status
			errMessage = err.Error()
			jsonError(w, err.Error(), status)
			return
		}
		paramBytes = len(r.URL.RawQuery)
		if _, err := builtin.decodeQuery(r.URL.Query()); err != nil {
			statusCode = http.StatusBadRequest
			errMessage = err.Error()
			jsonError(w, err.Error(), http.StatusBadRequest)
			return
		}
		result, reads, status, err := h.execBuiltinView(builtin, auth)
		if err != nil {
			statusCode = status
			errMessage = err.Error()
			jsonError(w, err.Error(), status)
			return
		}
		if len(reads) > 0 {
			w.Header().Set("X-Flop-Reads", strings.Join(reads, ","))
		}
		jsonResponse(w, http.StatusOK, map[string]any{"ok": true, "data": result})
		return
	}
	def, ok := h.app.viewDefs[name]
	if !ok {
		statusCode = http.StatusNotFound
		errMessage = "view not found"
		jsonError(w, "view not found", http.StatusNotFound)
		return
	}
	auth, status, err := h.enforceAccess(r, def.access)
	hasAuth = auth != nil
	if err != nil {
		statusCode = status
		errMessage = err.Error()
		jsonError(w, err.Error(), status)
		return
	}
	paramBytes = len(r.URL.RawQuery)
	input, err := def.decodeQuery(r.URL.Query())
	if err != nil {
		statusCode = http.StatusBadRequest
		errMessage = err.Error()
		jsonError(w, err.Error(), http.StatusBadRequest)
		return
	}
	result, reads, status, err := h.execView(def, input, auth)
	if err != nil {
		statusCode = status
		errMessage = err.Error()
		jsonError(w, err.Error(), status)
		return
	}
	if len(reads) > 0 {
		w.Header().Set("X-Flop-Reads", strings.Join(reads, ","))
	}
	jsonResponse(w, http.StatusOK, map[string]any{"ok": true, "data": result})
}

func (h *APIHandler) handleViewBatch(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	type call struct {
		ID     string          `json:"id"`
		Name   string          `json:"name"`
		Params json.RawMessage `json:"params"`
	}
	type req struct {
		Calls []call `json:"calls"`
	}
	type result struct {
		ID    string   `json:"id"`
		Data  any      `json:"data,omitempty"`
		Reads []string `json:"reads,omitempty"`
		Error string   `json:"error,omitempty"`
	}

	var in req
	if err := decodeStrictJSONBody(r, &in, h.maxRequestBodyBytes()); err != nil {
		writeJSONBodyError(w, err)
		return
	}
	if len(in.Calls) > maxBatchCalls {
		jsonError(w, "too many calls in batch", http.StatusRequestEntityTooLarge)
		return
	}
	if len(in.Calls) == 0 {
		jsonResponse(w, http.StatusOK, map[string]any{"ok": true, "results": []result{}})
		return
	}
	auth := h.authFromRequest(r)
	out := make([]result, 0, len(in.Calls))
	for _, c := range in.Calls {
		start := time.Now()
		traceCollector := reqtrace.Start()
		statusCode := http.StatusOK
		errMessage := ""
		details := map[string]any{
			"paramBytes": len(c.Params),
			"hasAuth":    auth != nil,
			"source":     "api-handler",
			"batch":      true,
			"callID":     c.ID,
			"batchSize":  len(in.Calls),
		}

		if builtin, ok := h.builtinView(c.Name); ok {
			if _, status, err := h.enforceAccessFromAuth(builtin.access, auth); err != nil {
				if status == http.StatusUnauthorized {
					statusCode = status
					errMessage = "authentication required"
					out = append(out, result{ID: c.ID, Error: "authentication required"})
				} else {
					statusCode = status
					errMessage = err.Error()
					out = append(out, result{ID: c.ID, Error: err.Error()})
				}
				traceCollector.End()
				h.recordAnalyticsEvent(analyticsEventInput{
					start:          start,
					traceCollector: traceCollector,
					routeType:      "view",
					routeName:      c.Name,
					method:         http.MethodPost,
					path:           "/api/view/" + c.Name,
					transport:      "http",
					statusCode:     statusCode,
					errMessage:     errMessage,
					userID:         ternaryUserID(auth),
					details:        details,
				})
				continue
			}
			if _, err := builtin.decodeJSON(c.Params); err != nil {
				statusCode = http.StatusBadRequest
				errMessage = err.Error()
				out = append(out, result{ID: c.ID, Error: err.Error()})
				traceCollector.End()
				h.recordAnalyticsEvent(analyticsEventInput{
					start:          start,
					traceCollector: traceCollector,
					routeType:      "view",
					routeName:      c.Name,
					method:         http.MethodPost,
					path:           "/api/view/" + c.Name,
					transport:      "http",
					statusCode:     statusCode,
					errMessage:     errMessage,
					userID:         ternaryUserID(auth),
					details:        details,
				})
				continue
			}
			data, reads, _, err := h.execBuiltinView(builtin, auth)
			if err != nil {
				statusCode = http.StatusBadRequest
				errMessage = err.Error()
				out = append(out, result{ID: c.ID, Error: err.Error()})
				traceCollector.End()
				h.recordAnalyticsEvent(analyticsEventInput{
					start:          start,
					traceCollector: traceCollector,
					routeType:      "view",
					routeName:      c.Name,
					method:         http.MethodPost,
					path:           "/api/view/" + c.Name,
					transport:      "http",
					statusCode:     statusCode,
					errMessage:     errMessage,
					userID:         ternaryUserID(auth),
					details:        details,
				})
				continue
			}
			out = append(out, result{ID: c.ID, Data: data, Reads: reads})
			traceCollector.End()
			h.recordAnalyticsEvent(analyticsEventInput{
				start:          start,
				traceCollector: traceCollector,
				routeType:      "view",
				routeName:      c.Name,
				method:         http.MethodPost,
				path:           "/api/view/" + c.Name,
				transport:      "http",
				statusCode:     statusCode,
				userID:         ternaryUserID(auth),
				details:        details,
			})
			continue
		}
		def, ok := h.app.viewDefs[c.Name]
		if !ok {
			statusCode = http.StatusNotFound
			errMessage = "view not found: " + c.Name
			out = append(out, result{ID: c.ID, Error: "view not found: " + c.Name})
			traceCollector.End()
			h.recordAnalyticsEvent(analyticsEventInput{
				start:          start,
				traceCollector: traceCollector,
				routeType:      "view",
				routeName:      c.Name,
				method:         http.MethodPost,
				path:           "/api/view/" + c.Name,
				transport:      "http",
				statusCode:     statusCode,
				errMessage:     errMessage,
				userID:         ternaryUserID(auth),
				details:        details,
			})
			continue
		}
		if _, status, err := h.enforceAccessFromAuth(def.access, auth); err != nil {
			if status == http.StatusUnauthorized {
				statusCode = status
				errMessage = "authentication required"
				out = append(out, result{ID: c.ID, Error: "authentication required"})
			} else {
				statusCode = status
				errMessage = err.Error()
				out = append(out, result{ID: c.ID, Error: err.Error()})
			}
			traceCollector.End()
			h.recordAnalyticsEvent(analyticsEventInput{
				start:          start,
				traceCollector: traceCollector,
				routeType:      "view",
				routeName:      c.Name,
				method:         http.MethodPost,
				path:           "/api/view/" + c.Name,
				transport:      "http",
				statusCode:     statusCode,
				errMessage:     errMessage,
				userID:         ternaryUserID(auth),
				details:        details,
			})
			continue
		}
		params, err := def.decodeJSON(c.Params)
		if err != nil {
			statusCode = http.StatusBadRequest
			errMessage = err.Error()
			out = append(out, result{ID: c.ID, Error: err.Error()})
			traceCollector.End()
			h.recordAnalyticsEvent(analyticsEventInput{
				start:          start,
				traceCollector: traceCollector,
				routeType:      "view",
				routeName:      c.Name,
				method:         http.MethodPost,
				path:           "/api/view/" + c.Name,
				transport:      "http",
				statusCode:     statusCode,
				errMessage:     errMessage,
				userID:         ternaryUserID(auth),
				details:        details,
			})
			continue
		}
		data, reads, _, err := h.execView(def, params, auth)
		if err != nil {
			statusCode = http.StatusBadRequest
			errMessage = err.Error()
			out = append(out, result{ID: c.ID, Error: err.Error()})
			traceCollector.End()
			h.recordAnalyticsEvent(analyticsEventInput{
				start:          start,
				traceCollector: traceCollector,
				routeType:      "view",
				routeName:      c.Name,
				method:         http.MethodPost,
				path:           "/api/view/" + c.Name,
				transport:      "http",
				statusCode:     statusCode,
				errMessage:     errMessage,
				userID:         ternaryUserID(auth),
				details:        details,
			})
			continue
		}
		out = append(out, result{ID: c.ID, Data: data, Reads: reads})
		traceCollector.End()
		h.recordAnalyticsEvent(analyticsEventInput{
			start:          start,
			traceCollector: traceCollector,
			routeType:      "view",
			routeName:      c.Name,
			method:         http.MethodPost,
			path:           "/api/view/" + c.Name,
			transport:      "http",
			statusCode:     statusCode,
			userID:         ternaryUserID(auth),
			details:        details,
		})
	}
	jsonResponse(w, http.StatusOK, map[string]any{"ok": true, "results": out})
}

func (h *APIHandler) handleReducer(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	traceCollector := reqtrace.Start()
	defer traceCollector.End()

	statusCode := http.StatusOK
	errMessage := ""
	paramBytes := 0
	hasAuth := false
	defer func() {
		h.recordAnalyticsEvent(analyticsEventInput{
			start:          start,
			traceCollector: traceCollector,
			routeType:      "reducer",
			routeName:      strings.TrimPrefix(r.URL.Path, "/api/reduce/"),
			method:         r.Method,
			path:           r.URL.Path,
			transport:      "http",
			statusCode:     statusCode,
			errMessage:     errMessage,
			userID:         ternaryUserID(h.authFromRequest(r)),
			details: map[string]any{
				"paramBytes": paramBytes,
				"hasAuth":    hasAuth,
				"source":     "api-handler",
			},
		})
	}()

	if r.Method != http.MethodPost {
		statusCode = http.StatusMethodNotAllowed
		errMessage = "method not allowed"
		jsonError(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/api/reduce/")
	def, ok := h.app.reduceDefs[name]
	if !ok {
		statusCode = http.StatusNotFound
		errMessage = "reducer not found"
		jsonError(w, "reducer not found", http.StatusNotFound)
		return
	}
	auth, status, err := h.enforceAccess(r, def.access)
	hasAuth = auth != nil
	if err != nil {
		statusCode = status
		errMessage = err.Error()
		jsonError(w, err.Error(), status)
		return
	}
	body, err := readAllAndClose(r, h.maxRequestBodyBytes())
	if err != nil {
		if errors.Is(err, errRequestBodyTooLarge) {
			statusCode = http.StatusRequestEntityTooLarge
			errMessage = errRequestBodyTooLarge.Error()
			jsonError(w, errMessage, statusCode)
			return
		}
		statusCode = http.StatusBadRequest
		errMessage = "failed to read body"
		jsonError(w, "failed to read body", http.StatusBadRequest)
		return
	}
	paramBytes = len(body)
	input, err := def.decodeJSON(body)
	if err != nil {
		statusCode = http.StatusBadRequest
		errMessage = err.Error()
		jsonError(w, err.Error(), http.StatusBadRequest)
		return
	}
	result, writes, status, err := h.execReducer(def, input, auth)
	if err != nil {
		statusCode = status
		errMessage = err.Error()
		jsonError(w, err.Error(), status)
		return
	}
	if len(writes) > 0 {
		w.Header().Set("X-Flop-Writes", strings.Join(writes, ","))
	}
	jsonResponse(w, http.StatusOK, map[string]any{"ok": true, "data": result})
}

type analyticsEventInput struct {
	start          time.Time
	traceCollector *reqtrace.Collector
	routeType      string
	routeName      string
	method         string
	path           string
	transport      string
	statusCode     int
	errMessage     string
	userID         string
	details        map[string]any
}

func (h *APIHandler) recordAnalyticsEvent(in analyticsEventInput) {
	if h == nil || h.db == nil {
		return
	}
	analytics := h.db.RequestAnalytics()
	if analytics == nil {
		return
	}
	details := in.details
	if details == nil {
		details = map[string]any{}
	}
	event := server.AnalyticsEvent{
		Timestamp:    time.Now(),
		RouteType:    in.routeType,
		RouteName:    in.routeName,
		Method:       in.method,
		Path:         in.path,
		Transport:    in.transport,
		Duration:     time.Since(in.start),
		OK:           in.statusCode < 400,
		StatusCode:   in.statusCode,
		ErrorMessage: in.errMessage,
		UserID:       in.userID,
		Details:      details,
	}
	event.CaptureTrace(in.traceCollector)
	analytics.Record(event)
}

func ternaryUserID(auth *AuthContext) string {
	if auth == nil {
		return ""
	}
	return auth.ID
}

func (h *APIHandler) execView(def viewRuntime, input any, auth *AuthContext) (any, []string, int, error) {
	tracker := newTableAccessTracker(h.db.tableNames)
	ctx := &ViewCtx{
		Request: RequestContext{Auth: auth},
		DB:      h.db.trackedAccessor(tracker, auth),
	}
	out, err := def.run(ctx, input)
	if err != nil {
		if errors.Is(err, ErrAccessDenied) {
			return nil, nil, http.StatusForbidden, err
		}
		return nil, nil, http.StatusBadRequest, err
	}
	return out, tracker.reads(), http.StatusOK, nil
}

func (h *APIHandler) execReducer(def reducerRuntime, input any, auth *AuthContext) (any, []string, int, error) {
	tracker := newTableAccessTracker(h.db.tableNames)
	ctx := &ReducerCtx{
		Request: RequestContext{Auth: auth},
		DB:      h.db.trackedAccessor(tracker, auth),
	}
	out, err := def.run(ctx, input)
	if err != nil {
		if errors.Is(err, ErrAccessDenied) {
			return nil, nil, http.StatusForbidden, err
		}
		return nil, nil, http.StatusBadRequest, err
	}
	return out, tracker.writes(), http.StatusOK, nil
}

func (h *APIHandler) authFromRequest(r *http.Request) *AuthContext {
	token := server.ExtractBearerToken(r.Header.Get("Authorization"), r.URL.Query().Get("_token"))
	if token == "" {
		return nil
	}
	payload := server.VerifyJWT(token, h.db.jwtSecret)
	if payload != nil && payload.Purpose != "" {
		// Purpose tokens (verification, email change, password reset) are
		// single-intent credentials for their confirm endpoints only. They
		// have no session row, skip ban/instance checks, and cannot be
		// revoked, so accepting them as access tokens would bypass session
		// revocation and account-state enforcement.
		return nil
	}
	if payload == nil {
		return nil
	}
	switch payload.PrincipalType {
	case principalTypeUser:
		if h.db.authService == nil {
			return nil
		}
		if auth, err := h.db.authService.ValidateAccessToken(token); err == nil && auth != nil {
			return authContextFromSchema(auth)
		}
		return nil
	case principalTypeSuperadmin:
		if h.db.superadminService == nil {
			return nil
		}
		if auth, err := h.db.superadminService.ValidateAccessToken(token); err == nil && auth != nil {
			return authContextFromSchema(auth)
		}
		return nil
	case "":
		if payload.SessionID != "" || payload.InstanceID != "" {
			return nil
		}
	default:
		return nil
	}
	return &AuthContext{
		ID:            payload.Sub,
		Email:         payload.Email,
		Roles:         append([]string(nil), payload.Roles...),
		PrincipalType: payload.PrincipalType,
		SessionID:     payload.SessionID,
		InstanceID:    payload.InstanceID,
	}
}

func (h *APIHandler) enforceAccess(r *http.Request, policy AccessPolicy) (*AuthContext, int, error) {
	return h.enforceAccessFromAuth(policy, h.authFromRequest(r))
}

func (h *APIHandler) enforceAccessFromAuth(policy AccessPolicy, auth *AuthContext) (*AuthContext, int, error) {
	switch policy.Type {
	case "", "authenticated":
		if auth == nil {
			return nil, http.StatusUnauthorized, fmt.Errorf("authentication required")
		}
		return auth, http.StatusOK, nil
	case "public":
		return auth, http.StatusOK, nil
	case "roles":
		if auth == nil {
			return nil, http.StatusUnauthorized, fmt.Errorf("authentication required")
		}
		for _, role := range auth.Roles {
			if role == "superadmin" {
				return auth, http.StatusOK, nil
			}
		}
		for _, need := range policy.Roles {
			for _, have := range auth.Roles {
				if strings.EqualFold(need, have) {
					return auth, http.StatusOK, nil
				}
			}
		}
		return nil, http.StatusForbidden, fmt.Errorf("insufficient role")
	default:
		return nil, http.StatusForbidden, fmt.Errorf("invalid access policy")
	}
}

func authContextFromSchema(auth *schema.AuthContext) *AuthContext {
	if auth == nil {
		return nil
	}
	return &AuthContext{
		ID:            auth.ID,
		Email:         auth.Email,
		Roles:         append([]string(nil), auth.Roles...),
		PrincipalType: auth.PrincipalType,
		SessionID:     auth.SessionID,
		InstanceID:    auth.InstanceID,
	}
}

func decodeStrictJSONBody(r *http.Request, out any, limit int64) error {
	body, err := readAllAndClose(r, limit)
	if err != nil {
		return err
	}
	return decodeStrictJSON(body, out)
}

// errRequestBodyTooLarge is returned when a request body exceeds the
// configured limit.
var errRequestBodyTooLarge = errors.New("request body too large")

// authRequestBodyLimit caps credential and account-management payloads.
// None of these endpoints has a legitimate use for large bodies.
const authRequestBodyLimit = 1 << 20

// defaultMaxRequestBodyBytes bounds JSON request bodies when the app does
// not configure Config.MaxRequestBodyBytes. It is generous enough for
// base64 file uploads through reducers while stopping trivial multi-GB
// memory exhaustion.
const defaultMaxRequestBodyBytes = 32 << 20

// maxBatchCalls bounds the number of view calls a single batch request may
// fan out to. Browser clients batch per animation frame (tens of calls).
const maxBatchCalls = 1000

func (h *APIHandler) maxRequestBodyBytes() int64 {
	if h != nil && h.app != nil && h.app.config.MaxRequestBodyBytes > 0 {
		return h.app.config.MaxRequestBodyBytes
	}
	return defaultMaxRequestBodyBytes
}

func readAllAndClose(r *http.Request, limit int64) ([]byte, error) {
	defer r.Body.Close()
	if limit > 0 && r.ContentLength > limit {
		// Drain a small amount so the connection can be reused, then refuse.
		_, _ = io.CopyN(io.Discard, r.Body, 1<<20)
		return nil, errRequestBodyTooLarge
	}
	reader := io.Reader(r.Body)
	if limit > 0 {
		reader = io.LimitReader(r.Body, limit+1)
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	if limit > 0 && int64(len(data)) > limit {
		return nil, errRequestBodyTooLarge
	}
	return data, nil
}

// writeJSONBodyError reports a body read/decode failure, mapping oversized
// bodies to 413.
func writeJSONBodyError(w http.ResponseWriter, err error) {
	if errors.Is(err, errRequestBodyTooLarge) {
		jsonError(w, errRequestBodyTooLarge.Error(), http.StatusRequestEntityTooLarge)
		return
	}
	jsonError(w, err.Error(), http.StatusBadRequest)
}

func jsonResponse(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.MarshalWrite(w, payload)
}

func jsonError(w http.ResponseWriter, message string, status int) {
	jsonResponse(w, status, map[string]any{"error": message})
}

func parseCSVQuery(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	seen := map[string]struct{}{}
	out := make([]string, 0)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		if _, ok := seen[part]; ok {
			continue
		}
		seen[part] = struct{}{}
		out = append(out, part)
	}
	return out
}

func providerBrowserCookieName(r *http.Request) string {
	host := r.URL.Hostname()
	if host == "" {
		host = r.Host
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
	}
	if isLoopbackHost(host) {
		return "flop-provider-local"
	}
	return "__Host-flop-provider"
}

func providerBrowserBinding(r *http.Request) string {
	c, err := r.Cookie(providerBrowserCookieName(r))
	if err != nil || len(c.Value) != 43 {
		return ""
	}
	return c.Value
}
