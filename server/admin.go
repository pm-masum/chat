/******************************************************************************
 *
 *  Description :
 *
 *    Admin console backend and "system" (official notices) support.
 *
 *    - /v0/sys/*   endpoints available to any authenticated user:
 *        GET  info          system user + official channel IDs, caller's auth level
 *        GET  admins?topic= list of admins/owners of a group the caller belongs to
 *    - /v0/admin/* endpoints available to root users only:
 *        GET  stats, users, groups, members?topic=, broadcasts
 *        POST user, group, broadcast, channel
 *
 *    Read-only listings go straight to the database (PostgreSQL only).
 *    Every mutation goes through the regular Tinode protocol using an
 *    in-process root session, so the in-memory topic state stays consistent.
 *
 *****************************************************************************/

package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/tinode/chat/server/auth"
	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

const (
	// Persistent cache keys holding IDs of the system user and the official channel.
	sysPCacheUserKey    = "sys:official-user"
	sysPCacheChannelKey = "sys:official-channel"

	// Default names; can be changed later from the admin console.
	sysDefaultUserName    = "Official"
	sysDefaultChannelName = "Official Notices"
	sysDefaultChannelNote = "Announcements and official messages from the administration."

	// Access mode the system user gets in groups it posts to.
	sysGroupMode = "JRWPASD"

	// Timeout for a single internal protocol request.
	internalCallTimeout = 15 * time.Second
)

// Member roles exposed in the admin console mapped to access modes.
var adminRoleModes = map[string]string{
	"admin":     "JRWPASD",
	"moderator": "JRWPSD",
	"member":    "JRWPS",
	"readonly": "JRP",
}

// Default access of the system account: 'J' lets it accept group invitations while nobody
// can exchange messages with it in a P2P chat.
var sysUserAccess = types.DefaultAccess{Auth: types.ModeJoin, Anon: types.ModeNone}

var sysState struct {
	sync.Mutex
	user    types.Uid
	channel string // grpXXX name of the official channel.
}

// systemUid returns the system user ID if it's already known. Does not block on bootstrap.
func systemUid() types.Uid {
	sysState.Lock()
	defer sysState.Unlock()
	return sysState.user
}

/******************************************************************************
 * In-process protocol client.
 *****************************************************************************/

// noopResponseWriter lets the session store create an LPOLL-type session which is never polled.
type noopResponseWriter struct{ h http.Header }

func (w *noopResponseWriter) Header() http.Header {
	if w.h == nil {
		w.h = http.Header{}
	}
	return w.h
}
func (w *noopResponseWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w *noopResponseWriter) WriteHeader(int)             {}

type internalClient struct {
	sess    *Session
	seq     int64
	lock    sync.Mutex
	waiters map[string]chan *MsgServerCtrl
	done    chan struct{}
}

// newInternalClient creates a root-level session acting as uid. Must be closed with close().
func newInternalClient(uid types.Uid) (*internalClient, error) {
	sess, _ := globals.sessionStore.NewSession(&noopResponseWriter{}, "")
	sess.remoteAddr = "internal"
	c := &internalClient{
		sess:    sess,
		waiters: make(map[string]chan *MsgServerCtrl),
		done:    make(chan struct{}),
	}
	go c.pump()

	if _, err := c.call(map[string]any{"hi": map[string]any{"ver": currentVersion}}, types.ZeroUid); err != nil {
		c.close()
		return nil, err
	}
	sess.uid = uid
	sess.authLvl = auth.LevelRoot
	return c, nil
}

func (c *internalClient) pump() {
	for {
		select {
		case <-c.done:
			return
		case topic := <-c.sess.detach:
			c.sess.delSub(topic)
		case raw := <-c.sess.send:
			var msg *ServerComMessage
			switch v := raw.(type) {
			case *ServerComMessage:
				msg = v
			case []byte:
				msg = &ServerComMessage{}
				if json.Unmarshal(v, msg) != nil {
					continue
				}
			}
			if msg == nil || msg.Ctrl == nil || msg.Ctrl.Id == "" {
				continue
			}
			c.lock.Lock()
			if ch, ok := c.waiters[msg.Ctrl.Id]; ok {
				delete(c.waiters, msg.Ctrl.Id)
				ch <- msg.Ctrl
			}
			c.lock.Unlock()
		}
	}
}

// call sends one client message, e.g. {"sub": {...}}, optionally on behalf of user 'obo',
// and waits for the {ctrl} response.
func (c *internalClient) call(msg map[string]any, obo types.Uid) (*MsgServerCtrl, error) {
	id := "i" + strconv.FormatInt(atomic.AddInt64(&c.seq, 1), 10)
	for _, v := range msg {
		if body, ok := v.(map[string]any); ok {
			body["id"] = id
		}
	}
	if !obo.IsZero() {
		msg["extra"] = map[string]any{"obo": obo.UserId(), "authlevel": "root"}
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}

	ch := make(chan *MsgServerCtrl, 1)
	c.lock.Lock()
	c.waiters[id] = ch
	c.lock.Unlock()

	c.sess.dispatchRaw(raw)

	select {
	case ctrl := <-ch:
		if ctrl.Code >= 300 && ctrl.Code != http.StatusNotModified {
			return ctrl, fmt.Errorf("%d %s", ctrl.Code, ctrl.Text)
		}
		return ctrl, nil
	case <-time.After(internalCallTimeout):
		c.lock.Lock()
		delete(c.waiters, id)
		c.lock.Unlock()
		return nil, errors.New("internal request timed out")
	}
}

// leave detaches from the topic ignoring errors.
func (c *internalClient) leave(topic string, obo types.Uid) {
	c.call(map[string]any{"leave": map[string]any{"topic": topic}}, obo)
}

func (c *internalClient) close() {
	close(c.done)
	c.sess.cleanUp(false)
}

/******************************************************************************
 * Database helpers (PostgreSQL).
 *****************************************************************************/

func adminDB() (*pgxpool.Pool, error) {
	if pool, ok := store.Store.GetAdapter().GetTestDB().(*pgxpool.Pool); ok && pool != nil {
		return pool, nil
	}
	return nil, errors.New("admin console requires the PostgreSQL adapter")
}

func dbCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 10*time.Second)
}

func uidFromDb(id int64) string {
	return store.EncodeUid(id).UserId()
}

func jsonOrNil(raw []byte) any {
	if len(raw) == 0 {
		return nil
	}
	var v any
	if json.Unmarshal(raw, &v) != nil {
		return nil
	}
	return v
}

/******************************************************************************
 * System user and official channel bootstrap.
 *****************************************************************************/

func randomSecret() string {
	b := make([]byte, 24)
	rand.Read(b)
	return base64.RawURLEncoding.EncodeToString(b)
}

// ensureSystem makes sure the system user and the official channel exist.
func ensureSystem() (types.Uid, string, error) {
	sysState.Lock()
	defer sysState.Unlock()

	if !sysState.user.IsZero() && sysState.channel != "" {
		return sysState.user, sysState.channel, nil
	}

	if sysState.user.IsZero() {
		if val, err := store.PCache.Get(sysPCacheUserKey); err == nil && val != "" {
			uid := types.ParseUserId(val)
			if user, err := store.Users.Get(uid); err == nil && user != nil {
				sysState.user = uid
				if user.Access.Auth != sysUserAccess.Auth {
					store.Users.Update(uid, map[string]any{"Access": sysUserAccess})
				}
			}
		}
	}

	if sysState.user.IsZero() {
		user := &types.User{
			State:   types.StateOK,
			Access:  sysUserAccess,
			Public:  map[string]any{"fn": sysDefaultUserName},
			Trusted: map[string]any{"verified": true, "staff": true},
		}
		if _, err := store.Users.Create(user, nil); err != nil {
			return types.ZeroUid, "", err
		}
		// Unusable random password: the account is only driven from inside the server.
		if authhdl := store.Store.GetLogicalAuthHandler("basic"); authhdl != nil {
			login := "official-" + strings.ToLower(randomSecret()[:6])
			authhdl.AddRecord(&auth.Rec{Uid: user.Uid(), AuthLevel: auth.LevelAuth},
				[]byte(login+":"+randomSecret()), "internal")
		}
		if err := store.PCache.Upsert(sysPCacheUserKey, user.Uid().UserId(), false); err != nil {
			return types.ZeroUid, "", err
		}
		sysState.user = user.Uid()
		logs.Info.Println("admin: created system user", user.Uid().UserId())
	}

	if sysState.channel == "" {
		if val, err := store.PCache.Get(sysPCacheChannelKey); err == nil && val != "" {
			if topic, err := store.Topics.Get(val); err == nil && topic != nil {
				sysState.channel = val
			}
		}
	}

	if sysState.channel == "" {
		cl, err := newInternalClient(sysState.user)
		if err != nil {
			return types.ZeroUid, "", err
		}
		defer cl.close()
		ctrl, err := cl.call(map[string]any{"sub": map[string]any{
			"topic": "nch",
			"set": map[string]any{
				"desc": map[string]any{
					"public":  map[string]any{"fn": sysDefaultChannelName, "note": sysDefaultChannelNote},
					"trusted": map[string]any{"verified": true},
					"defacs":  map[string]any{"auth": "JR", "anon": "N"},
				},
			},
		}}, types.ZeroUid)
		if err != nil {
			return types.ZeroUid, "", err
		}
		cl.leave(ctrl.Topic, types.ZeroUid)
		if err := store.PCache.Upsert(sysPCacheChannelKey, ctrl.Topic, false); err != nil {
			return types.ZeroUid, "", err
		}
		sysState.channel = ctrl.Topic
		logs.Info.Println("admin: created official channel", ctrl.Topic)
	}

	return sysState.user, sysState.channel, nil
}

/******************************************************************************
 * HTTP plumbing.
 *****************************************************************************/

type adminCaller struct {
	uid  types.Uid
	root bool
}

func adminAuthenticate(req *http.Request) (*adminCaller, error) {
	if isValid, _ := checkAPIKey(getAPIKey(req)); !isValid {
		return nil, types.ErrPermissionDenied
	}
	method, secret := getHttpAuth(req)
	if method == "" || secret == "" {
		return nil, types.ErrPermissionDenied
	}
	decoded, err := base64.StdEncoding.DecodeString(secret)
	if err != nil {
		return nil, types.ErrMalformed
	}
	authhdl := store.Store.GetLogicalAuthHandler(method)
	if authhdl == nil {
		return nil, types.ErrMalformed
	}
	rec, _, err := authhdl.Authenticate(decoded, getRemoteAddr(req))
	if err != nil || rec == nil {
		return nil, types.ErrPermissionDenied
	}
	return &adminCaller{uid: rec.Uid, root: rec.AuthLevel == auth.LevelRoot}, nil
}

func writeJSON(wrt http.ResponseWriter, code int, v any) {
	wrt.Header().Set("Content-Type", "application/json; charset=utf-8")
	wrt.Header().Set("Cache-Control", "no-store")
	wrt.WriteHeader(code)
	json.NewEncoder(wrt).Encode(v)
}

func writeErr(wrt http.ResponseWriter, code int, err error) {
	writeJSON(wrt, code, map[string]any{"error": err.Error()})
}

func intParam(req *http.Request, name string, def, maxVal int) int {
	v, err := strconv.Atoi(req.URL.Query().Get(name))
	if err != nil || v < 0 {
		return def
	}
	if maxVal > 0 && v > maxVal {
		return maxVal
	}
	return v
}

// adminHandler returns the handler mounted at <api_path>v0/sys/ and <api_path>v0/admin/.
func adminHandler(apiPath string) http.HandlerFunc {
	return func(wrt http.ResponseWriter, req *http.Request) {
		serveAdmin(wrt, req, apiPath)
	}
}

func serveAdmin(wrt http.ResponseWriter, req *http.Request, apiPath string) {
	// The branch list is needed by the sign-up form, before the user has an account.
	if req.Method == http.MethodGet && strings.Trim(strings.TrimPrefix(req.URL.Path, apiPath), "/") == "v0/sys/branches" {
		if isValid, _ := checkAPIKey(getAPIKey(req)); !isValid {
			writeErr(wrt, http.StatusUnauthorized, types.ErrPermissionDenied)
			return
		}
		sysBranches(wrt, req)
		return
	}

	caller, err := adminAuthenticate(req)
	if err != nil {
		writeErr(wrt, http.StatusUnauthorized, err)
		return
	}

	path := strings.TrimPrefix(req.URL.Path, apiPath)
	parts := strings.Split(strings.Trim(path, "/"), "/")
	// parts: ["v0", "sys"|"admin", action]
	if len(parts) != 3 {
		writeErr(wrt, http.StatusNotFound, errors.New("not found"))
		return
	}
	area, action := parts[1], parts[2]

	if area == "sys" {
		switch action {
		case "info":
			sysInfo(wrt, caller)
		case "admins":
			sysTopicAdmins(wrt, req, caller)
		case "lookup":
			sysLookup(wrt, req, caller)
		default:
			writeErr(wrt, http.StatusNotFound, errors.New("not found"))
		}
		return
	}

	if !caller.root {
		writeErr(wrt, http.StatusForbidden, errors.New("root access required"))
		return
	}

	type handler func(http.ResponseWriter, *http.Request, *adminCaller)
	routes := map[string]map[string]handler{
		http.MethodGet: {
			"stats":      adminStats,
			"users":      adminUsers,
			"groups":     adminGroups,
			"members":    adminMembers,
			"usergroups": adminUserGroups,
			"broadcasts": adminBroadcasts,
			"branches":   adminBranches,
			"branch":     adminBranch,
			"audience":   adminAudience,
			"messages":   adminMessages,
		},
		http.MethodPost: {
			"user":      adminUserAction,
			"group":     adminGroupAction,
			"broadcast": adminBroadcast,
			"channel":   adminChannelAction,
			"branch":    adminBranchAction,
			"message":   adminMessageAction,
		},
	}
	if h, ok := routes[req.Method][action]; ok {
		h(wrt, req, caller)
		return
	}
	writeErr(wrt, http.StatusNotFound, errors.New("not found"))
}

func decodeBody(req *http.Request, dst any) error {
	req.Body = http.MaxBytesReader(nil, req.Body, 1<<20)
	return json.NewDecoder(req.Body).Decode(dst)
}

/******************************************************************************
 * /v0/sys endpoints.
 *****************************************************************************/

func sysInfo(wrt http.ResponseWriter, caller *adminCaller) {
	sysUid, channel, err := ensureSystem()
	if err != nil {
		logs.Warn.Println("admin: system bootstrap failed", err)
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	ensureFollower(caller.uid, sysUid, channel)
	syncAutoGroupsAsync(caller.uid)
	writeJSON(wrt, http.StatusOK, map[string]any{
		"user":    sysUid.UserId(),
		"channel": types.GrpToChn(channel),
		"group":   channel,
		"root":    caller.root,
	})
}

// ensureFollower subscribes the user to the official channel unless already subscribed.
// Users can neither leave nor mute the channel.
func ensureFollower(uid, sysUid types.Uid, channel string) {
	if uid.IsZero() || uid == sysUid {
		return
	}
	chn := types.GrpToChn(channel)
	sub := map[string]any{"topic": chn}
	if s, err := store.Subs.Get(chn, uid, false); err == nil && s != nil {
		if s.ModeWant.IsPresencer() {
			return
		}
		// The channel was muted earlier: official notices cannot be muted, turn notifications back on.
		sub["set"] = map[string]any{"sub": map[string]any{"mode": (s.ModeWant | types.ModePres).String()}}
	}
	cl, err := newInternalClient(sysUid)
	if err != nil {
		logs.Warn.Println("admin: follow channel", err)
		return
	}
	defer cl.close()
	if _, err := cl.call(map[string]any{"sub": sub}, uid); err != nil {
		logs.Warn.Println("admin: follow channel", uid.UserId(), err)
		return
	}
	cl.leave(chn, uid)
}

// sysTopicAdmins returns IDs of users with admin or owner rights in a group the caller belongs to.
// Used by clients to implement "admins only" in-app notifications.
func sysTopicAdmins(wrt http.ResponseWriter, req *http.Request, caller *adminCaller) {
	topic := req.URL.Query().Get("topic")
	if !strings.HasPrefix(topic, "grp") {
		writeErr(wrt, http.StatusBadRequest, errors.New("group topic expected"))
		return
	}
	db, err := adminDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()

	var member bool
	db.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM subscriptions WHERE topic=$1 AND userid=$2 AND deletedat IS NULL)",
		topic, store.DecodeUid(caller.uid)).Scan(&member)
	if !member && !caller.root {
		writeErr(wrt, http.StatusForbidden, types.ErrPermissionDenied)
		return
	}

	rows, err := db.Query(ctx, "SELECT userid, modewant, modegiven FROM subscriptions WHERE topic=$1 AND deletedat IS NULL", topic)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()
	admins := []string{}
	for rows.Next() {
		var id int64
		var want, given string
		if rows.Scan(&id, &want, &given) != nil {
			continue
		}
		if modeIsAdmin(want, given) {
			admins = append(admins, uidFromDb(id))
		}
	}
	if sys := systemUid(); !sys.IsZero() {
		admins = append(admins, sys.UserId())
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"topic": topic, "admins": admins})
}

func parseMode(s string) types.AccessMode {
	var m types.AccessMode
	m.UnmarshalText([]byte(s))
	return m
}

func modeIsAdmin(want, given string) bool {
	m := parseMode(want) & parseMode(given)
	return m.IsAdmin() || m.IsOwner()
}

func roleFromModes(want, given string, owner bool) string {
	if owner {
		return "owner"
	}
	m := parseMode(want) & parseMode(given)
	switch {
	case m.IsAdmin():
		return "admin"
	case m.IsDeleter() && m.IsWriter():
		return "moderator"
	case m.IsWriter():
		return "member"
	case m.IsReader():
		return "readonly"
	}
	return "pending"
}

/******************************************************************************
 * /v0/admin read-only endpoints.
 *****************************************************************************/

func adminStats(wrt http.ResponseWriter, _ *http.Request, _ *adminCaller) {
	db, err := adminDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()

	stats := map[string]any{}
	queries := map[string]string{
		"users":          "SELECT COUNT(*) - 1 FROM users WHERE state<>20",
		"suspended":      "SELECT COUNT(*) FROM users WHERE state=10",
		"newUsers7d":     "SELECT COUNT(*) FROM users WHERE state<>20 AND createdat > now() - interval '7 days'",
		"activeUsers24h": "SELECT COUNT(*) FROM users WHERE state<>20 AND lastseen > now() - interval '24 hours'",
		"groups":         "SELECT COUNT(*) FROM topics WHERE name LIKE 'grp%' AND state<>20 AND NOT usebt",
		"channels":       "SELECT COUNT(*) FROM topics WHERE name LIKE 'grp%' AND state<>20 AND usebt",
		"messages":       "SELECT COUNT(*) FROM messages WHERE delid=0",
		"messages24h":    "SELECT COUNT(*) FROM messages WHERE delid=0 AND createdat > now() - interval '24 hours'",
		"newGroups7d":    "SELECT COUNT(*) FROM topics WHERE name LIKE 'grp%' AND state<>20 AND createdat > now() - interval '7 days'",
	}
	if sysUid, _, err := ensureSystem(); err == nil {
		queries["memberGroups"] = fmt.Sprintf(`SELECT COUNT(*) FROM topics t WHERE t.name LIKE 'grp%%' AND t.state<>20
			AND t.owner<>%d AND NOT EXISTS(SELECT 1 FROM auth a WHERE a.userid=t.owner AND a.authlvl=%d)`,
			store.DecodeUid(sysUid), int(auth.LevelRoot))
	}
	for key, q := range queries {
		var n int64
		if err := db.QueryRow(ctx, q).Scan(&n); err == nil {
			stats[key] = n
		}
	}

	// Messages per day over the last 14 days.
	daily := []map[string]any{}
	if rows, err := db.Query(ctx, `SELECT d::date, COALESCE(c.n, 0) FROM generate_series(current_date - 13, current_date, '1 day') d
		LEFT JOIN (SELECT createdat::date AS day, COUNT(*) AS n FROM messages
			WHERE createdat >= current_date - 13 GROUP BY 1) c ON c.day = d::date ORDER BY 1`); err == nil {
		for rows.Next() {
			var day time.Time
			var n int64
			if rows.Scan(&day, &n) == nil {
				daily = append(daily, map[string]any{"day": day.Format("2006-01-02"), "messages": n})
			}
		}
		rows.Close()
	}
	stats["daily"] = daily

	online := 0
	globals.sessionStore.Range(func(_ string, s *Session) bool {
		if !s.uid.IsZero() && s.remoteAddr != "internal" {
			online++
		}
		return true
	})
	stats["sessions"] = online
	writeJSON(wrt, http.StatusOK, stats)
}

func adminUsers(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	db, err := adminDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()

	limit := intParam(req, "limit", 50, 200)
	offset := intParam(req, "offset", 0, 0)
	q := strings.TrimSpace(req.URL.Query().Get("q"))
	filter := req.URL.Query().Get("filter")

	where := []string{"u.state<>20"}
	args := []any{}
	if q != "" {
		args = append(args, "%"+strings.ToLower(q)+"%")
		n := len(args)
		where = append(where, fmt.Sprintf(`(LOWER(u.public->>'fn') LIKE $%d OR EXISTS(SELECT 1 FROM auth a WHERE a.userid=u.id AND LOWER(a.uname) LIKE $%d)
			OR EXISTS(SELECT 1 FROM credentials c WHERE c.userid=u.id AND c.deletedat IS NULL AND LOWER(c.value) LIKE $%d))`, n, n, n))
	}
	switch filter {
	case "suspended":
		where = append(where, "u.state=10")
	case "admins":
		where = append(where, "EXISTS(SELECT 1 FROM auth a WHERE a.userid=u.id AND a.authlvl=30)")
	case "verified":
		where = append(where, "(u.trusted->>'verified')='true'")
	}
	// Organisation filters: designation ("none" = not set), branch number, district.
	switch d := req.URL.Query().Get("designation"); {
	case d == "none":
		where = append(where, "COALESCE("+sqlOrgDesignation+", '')=''")
	case validDesignation(d):
		args = append(args, d)
		where = append(where, fmt.Sprintf("%s=$%d", sqlOrgDesignation, len(args)))
	}
	if b := strings.TrimSpace(req.URL.Query().Get("branch")); b != "" {
		args = append(args, strings.ToLower(b))
		where = append(where, fmt.Sprintf("%s=$%d", sqlOrgBranch, len(args)))
	}
	if d := strings.TrimSpace(req.URL.Query().Get("district")); d != "" {
		args = append(args, strings.ToLower(d))
		where = append(where, fmt.Sprintf("%s=$%d", sqlOrgDistrict, len(args)))
	}
	if sys := systemUid(); !sys.IsZero() {
		args = append(args, store.DecodeUid(sys))
		where = append(where, fmt.Sprintf("u.id<>$%d", len(args)))
	}
	cond := strings.Join(where, " AND ")

	var total int64
	db.QueryRow(ctx, "SELECT COUNT(*) FROM users u WHERE "+cond, args...).Scan(&total)

	args = append(args, limit, offset)
	rows, err := db.Query(ctx, `SELECT u.id, u.createdat, u.state, u.lastseen, u.useragent, u.public, u.trusted,
		(SELECT a.uname FROM auth a WHERE a.userid=u.id AND a.scheme='basic' LIMIT 1),
		COALESCE((SELECT MAX(a.authlvl) FROM auth a WHERE a.userid=u.id), 0),
		(SELECT string_agg(c.method || ':' || c.value, ',') FROM credentials c WHERE c.userid=u.id AND c.deletedat IS NULL),
		(SELECT COUNT(*) FROM subscriptions s WHERE s.userid=u.id AND s.deletedat IS NULL AND (s.topic LIKE 'grp%' OR s.topic LIKE 'chn%'))
		FROM users u WHERE `+cond+fmt.Sprintf(" ORDER BY u.createdat DESC LIMIT $%d OFFSET $%d", len(args)-1, len(args)), args...)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()

	users := []map[string]any{}
	for rows.Next() {
		var id int64
		var created time.Time
		var state int
		var lastSeen *time.Time
		var ua *string
		var public, trusted []byte
		var uname, creds *string
		var authLvl int
		var groups int64
		if err := rows.Scan(&id, &created, &state, &lastSeen, &ua, &public, &trusted, &uname, &authLvl, &creds, &groups); err != nil {
			logs.Warn.Println("admin: users scan", err)
			continue
		}
		u := map[string]any{
			"id":      uidFromDb(id),
			"created": created,
			"state":   types.ObjState(state).String(),
			"public":  jsonOrNil(public),
			"trusted": jsonOrNil(trusted),
			"root":    authLvl == int(auth.LevelRoot),
			"groups":  groups,
		}
		if lastSeen != nil {
			u["lastSeen"] = *lastSeen
		}
		if ua != nil {
			u["ua"] = *ua
		}
		if uname != nil {
			u["login"] = strings.TrimPrefix(*uname, "basic:")
		}
		if creds != nil {
			u["creds"] = strings.Split(*creds, ",")
		}
		users = append(users, u)
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"total": total, "users": users})
}

func adminGroups(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	db, err := adminDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()

	limit := intParam(req, "limit", 50, 500)
	offset := intParam(req, "offset", 0, 0)
	q := strings.TrimSpace(req.URL.Query().Get("q"))
	kind := req.URL.Query().Get("kind")

	where := []string{"t.name LIKE 'grp%'", "t.state<>20"}
	args := []any{}
	if q != "" {
		args = append(args, "%"+strings.ToLower(q)+"%")
		where = append(where, fmt.Sprintf("(LOWER(t.public->>'fn') LIKE $%d OR LOWER(t.name) LIKE $%d)", len(args), len(args)))
	}
	switch kind {
	case "group":
		where = append(where, "NOT t.usebt")
	case "channel":
		where = append(where, "t.usebt")
	}
	sysUid, sysChan, _ := ensureSystem()
	// Who created the group: the official account or a root admin ("admin") vs. a regular member.
	// The system id is a server-side integer, inlined so that the COUNT query does not get an unused parameter.
	byAdmin := fmt.Sprintf("(t.owner=%d OR EXISTS(SELECT 1 FROM auth a WHERE a.userid=t.owner AND a.authlvl=%d))",
		store.DecodeUid(sysUid), int(auth.LevelRoot))
	switch req.URL.Query().Get("origin") {
	case "member":
		where = append(where, "NOT "+byAdmin)
	case "admin":
		where = append(where, byAdmin)
	}
	cond := strings.Join(where, " AND ")

	order := "t.touchedat DESC NULLS LAST"
	switch req.URL.Query().Get("sort") {
	case "newest":
		order = "t.createdat DESC"
	case "members":
		order = "members DESC, t.touchedat DESC NULLS LAST"
	case "messages":
		order = "t.seqid DESC"
	case "name":
		order = "LOWER(t.public->>'fn')"
	}

	var total int64
	db.QueryRow(ctx, "SELECT COUNT(*) FROM topics t WHERE "+cond, args...).Scan(&total)

	args = append(args, limit, offset)
	rows, err := db.Query(ctx, `SELECT t.name, t.createdat, t.touchedat, t.usebt, t.owner, t.seqid, t.state, t.public, t.access, t.trusted,
		(SELECT COUNT(*) FROM subscriptions s WHERE s.topic=t.name AND s.deletedat IS NULL) AS members,
		(SELECT COUNT(*) FROM subscriptions s WHERE s.topic='chn' || substr(t.name, 4) AND s.deletedat IS NULL),
		(SELECT u.public->>'fn' FROM users u WHERE u.id=t.owner),
		(SELECT a.uname FROM auth a WHERE a.userid=t.owner AND a.scheme='basic' LIMIT 1),
		`+byAdmin+`
		FROM topics t WHERE `+cond+fmt.Sprintf(" ORDER BY %s LIMIT $%d OFFSET $%d", order, len(args)-1, len(args)), args...)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()

	groups := []map[string]any{}
	for rows.Next() {
		var name string
		var created time.Time
		var touched *time.Time
		var isChan bool
		var owner int64
		var seq, state int
		var public, access, trusted []byte
		var members, readers int64
		var ownerName, ownerLogin *string
		var adminMade bool
		if err := rows.Scan(&name, &created, &touched, &isChan, &owner, &seq, &state, &public, &access, &trusted,
			&members, &readers, &ownerName, &ownerLogin, &adminMade); err != nil {
			logs.Warn.Println("admin: groups scan", err)
			continue
		}
		origin := "member"
		if name == sysChan {
			origin = "official"
		} else if adminMade {
			origin = "admin"
		}
		var defacs struct{ Auth string }
		json.Unmarshal(access, &defacs)
		tr := jsonOrNil(trusted)
		g := map[string]any{
			"official": name == sysChan || trustedFlag(tr, "official"),
			"origin":   origin,
			"private":  defacs.Auth == "N",
			"id":       name,
			"created":  created,
			"channel":  isChan,
			"owner":    uidFromDb(owner),
			"messages": seq,
			"state":    types.ObjState(state).String(),
			"public":   jsonOrNil(public),
			"access":   jsonOrNil(access),
			"members":  members,
			"readers":  readers,
			"system":   name == sysChan,
		}
		if m, ok := tr.(map[string]any); ok && m["autoadd"] != nil {
			g["autoadd"] = m["autoadd"]
		}
		if touched != nil {
			g["touched"] = *touched
		}
		if ownerName != nil {
			g["ownerName"] = *ownerName
		}
		if ownerLogin != nil {
			g["ownerLogin"] = strings.TrimPrefix(*ownerLogin, "basic:")
		}
		groups = append(groups, g)
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"total": total, "groups": groups})
}

func adminMembers(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	topic := req.URL.Query().Get("topic")
	if !strings.HasPrefix(topic, "grp") {
		writeErr(wrt, http.StatusBadRequest, errors.New("group topic expected"))
		return
	}
	db, err := adminDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()

	var owner int64
	db.QueryRow(ctx, "SELECT owner FROM topics WHERE name=$1", topic).Scan(&owner)

	rows, err := db.Query(ctx, `SELECT s.userid, s.createdat, s.modewant, s.modegiven, s.topic LIKE 'chn%', u.public, u.trusted, u.state, u.lastseen
		FROM subscriptions s JOIN users u ON u.id=s.userid
		WHERE (s.topic=$1 OR s.topic=$2) AND s.deletedat IS NULL AND u.state<>20
		ORDER BY s.createdat LIMIT 1000`, topic, types.GrpToChn(topic))
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()
	members := []map[string]any{}
	for rows.Next() {
		var id int64
		var joined time.Time
		var want, given string
		var reader bool
		var public, trusted []byte
		var state int
		var lastSeen *time.Time
		if rows.Scan(&id, &joined, &want, &given, &reader, &public, &trusted, &state, &lastSeen) != nil {
			continue
		}
		role := roleFromModes(want, given, id == owner)
		if reader {
			role = "reader"
		}
		m := map[string]any{
			"id":      uidFromDb(id),
			"joined":  joined,
			"role":    role,
			"want":    want,
			"given":   given,
			"public":  jsonOrNil(public),
			"trusted": jsonOrNil(trusted),
			"state":   types.ObjState(state).String(),
		}
		if lastSeen != nil {
			m["lastSeen"] = *lastSeen
		}
		members = append(members, m)
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"topic": topic, "members": members})
}

// adminUserGroups lists groups and channels a user belongs to, with the user's role in each.
func adminUserGroups(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	uid := types.ParseUserId(req.URL.Query().Get("user"))
	if uid.IsZero() {
		writeErr(wrt, http.StatusBadRequest, types.ErrMalformed)
		return
	}
	db, err := adminDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	_, sysChan, _ := ensureSystem()
	ctx, cancel := dbCtx()
	defer cancel()

	rows, err := db.Query(ctx, `SELECT t.name, t.usebt, t.owner, t.public, t.touchedat, s.createdat, s.modewant, s.modegiven,
		s.topic LIKE 'chn%',
		(SELECT COUNT(*) FROM subscriptions m WHERE m.topic=t.name AND m.deletedat IS NULL)
		FROM subscriptions s JOIN topics t ON t.name = 'grp' || substr(s.topic, 4)
		WHERE s.userid=$1 AND s.deletedat IS NULL AND (s.topic LIKE 'grp%' OR s.topic LIKE 'chn%') AND t.state<>20
		ORDER BY t.touchedat DESC NULLS LAST`, store.DecodeUid(uid))
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()
	groups := []map[string]any{}
	for rows.Next() {
		var name, want, given string
		var isChan, reader bool
		var owner, members int64
		var public []byte
		var touched *time.Time
		var joined time.Time
		if err := rows.Scan(&name, &isChan, &owner, &public, &touched, &joined, &want, &given, &reader, &members); err != nil {
			logs.Warn.Println("admin: user groups scan", err)
			continue
		}
		role := roleFromModes(want, given, owner == store.DecodeUid(uid))
		if reader {
			role = "reader"
		}
		g := map[string]any{
			"id":      name,
			"channel": isChan,
			"public":  jsonOrNil(public),
			"joined":  joined,
			"role":    role,
			"members": members,
			"system":  name == sysChan,
		}
		if touched != nil {
			g["touched"] = *touched
		}
		groups = append(groups, g)
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"user": uid.UserId(), "groups": groups})
}

func adminBroadcasts(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	sysUid, sysChan, err := ensureSystem()
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	db, err := adminDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()

	limit := intParam(req, "limit", 30, 100)
	rows, err := db.Query(ctx, `SELECT m.head->>'bcast', MIN(m.createdat), COUNT(*),
		BOOL_OR(m.topic=$2), (ARRAY_AGG(m.content::text))[1], MIN(m.head->>'bcby')
		FROM messages m WHERE m."from"=$1 AND m.delid=0 AND m.head->>'bcast' IS NOT NULL
		GROUP BY 1 ORDER BY 2 DESC LIMIT $3`, store.DecodeUid(sysUid), sysChan, limit)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()
	list := []map[string]any{}
	for rows.Next() {
		var id string
		var at time.Time
		var count int64
		var toChannel bool
		var content string
		var by *string
		if rows.Scan(&id, &at, &count, &toChannel, &content, &by) != nil {
			continue
		}
		item := map[string]any{
			"id":      id,
			"at":      at,
			"count":   count,
			"channel": toChannel,
			"content": jsonOrNil([]byte(content)),
		}
		if by != nil {
			item["by"] = *by
		}
		list = append(list, item)
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"broadcasts": list})
}

/******************************************************************************
 * /v0/admin mutations.
 *****************************************************************************/

func protectedUser(uid types.Uid, caller *adminCaller) error {
	if uid.IsZero() {
		return types.ErrMalformed
	}
	if uid == caller.uid {
		return errors.New("you cannot apply this action to your own account")
	}
	if uid == systemUid() {
		return errors.New("the system account cannot be modified")
	}
	return nil
}

func adminUserAction(wrt http.ResponseWriter, req *http.Request, caller *adminCaller) {
	var body struct {
		User   string `json:"user"`
		Action string `json:"action"`
		// Work details for the "org" action.
		Org map[string]string `json:"org"`
	}
	if err := decodeBody(req, &body); err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	uid := types.ParseUserId(body.User)
	if err := protectedUser(uid, caller); err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	sysUid, _, err := ensureSystem()
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	cl, err := newInternalClient(sysUid)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer cl.close()

	setTrusted := func(key string, val any) error {
		me := "me"
		if _, err := cl.call(map[string]any{"sub": map[string]any{"topic": me}}, uid); err != nil {
			return err
		}
		defer cl.leave(me, uid)
		_, err := cl.call(map[string]any{"set": map[string]any{
			"topic": me, "desc": map[string]any{"trusted": map[string]any{key: val}}}}, uid)
		return err
	}
	setAuthLevel := func(lvl auth.Level) error {
		db, err := adminDB()
		if err != nil {
			return err
		}
		ctx, cancel := dbCtx()
		defer cancel()
		_, err = db.Exec(ctx, "UPDATE auth SET authlvl=$1 WHERE userid=$2", int(lvl), store.DecodeUid(uid))
		return err
	}

	switch body.Action {
	case "suspend", "restore":
		state := "susp"
		if body.Action == "restore" {
			state = "ok"
		}
		_, err = cl.call(map[string]any{"acc": map[string]any{"user": uid.UserId(), "status": state}}, types.ZeroUid)
	case "delete":
		_, err = cl.call(map[string]any{"del": map[string]any{"what": "user", "user": uid.UserId(), "hard": true}}, types.ZeroUid)
	case "verify", "unverify":
		if body.Action == "verify" {
			err = setTrusted("verified", true)
		} else {
			err = setTrusted("verified", nullValue)
		}
	case "staff", "unstaff":
		if body.Action == "staff" {
			err = setTrusted("staff", true)
		} else {
			err = setTrusted("staff", nullValue)
		}
	case "org":
		org := map[string]any{}
		for _, key := range []string{"branch", "designation", "district", "thana"} {
			val := strings.TrimSpace(body.Org[key])
			if key == "designation" && val != "" && !validDesignation(val) {
				err = errors.New("unknown designation")
				break
			}
			if r := []rune(val); len(r) > 64 {
				val = string(r[:64])
			}
			if val == "" {
				org[key] = nullValue
			} else {
				org[key] = val
			}
		}
		if err == nil {
			me := "me"
			if _, err = cl.call(map[string]any{"sub": map[string]any{"topic": me}}, uid); err == nil {
				_, err = cl.call(map[string]any{"set": map[string]any{"topic": me,
					"desc": map[string]any{"public": map[string]any{"org": org}}}}, uid)
				cl.leave(me, uid)
			}
		}
		if err == nil {
			// New designation may qualify the member for auto-add groups.
			syncAutoGroupsAsync(uid)
		}
	case "make-root":
		err = setAuthLevel(auth.LevelRoot)
	case "revoke-root":
		err = setAuthLevel(auth.LevelAuth)
	default:
		err = errors.New("unknown action")
	}
	if err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"ok": true})
}

// groupOwner returns the owner of a group topic.
func groupOwner(topic string) (types.Uid, error) {
	t, err := store.Topics.Get(topic)
	if err != nil {
		return types.ZeroUid, err
	}
	if t == nil {
		return types.ZeroUid, types.ErrNotFound
	}
	return types.ParseUid(t.Owner), nil
}

// withGroupAsOwner attaches to the group on behalf of its owner, runs fn and detaches.
func withGroupAsOwner(cl *internalClient, topic string, fn func(owner types.Uid) error) error {
	owner, err := groupOwner(topic)
	if err != nil {
		return err
	}
	if owner.IsZero() {
		return errors.New("group has no owner")
	}
	if _, err := cl.call(map[string]any{"sub": map[string]any{"topic": topic}}, owner); err != nil {
		return err
	}
	err = fn(owner)
	cl.leave(topic, owner)
	return err
}

// applyRole sets both the given (by owner) and the wanted (by the user) access modes so the role
// takes effect immediately. Must be called while attached to the topic as the owner.
func applyRole(cl *internalClient, topic string, owner types.Uid, user, mode string) error {
	if _, err := cl.call(map[string]any{"set": map[string]any{"topic": topic,
		"sub": map[string]any{"user": user, "mode": mode}}}, owner); err != nil {
		return err
	}
	uid := types.ParseUserId(user)
	if uid.IsZero() || uid == owner {
		return nil
	}
	_, err := cl.call(map[string]any{"set": map[string]any{"topic": topic,
		"sub": map[string]any{"mode": mode}}}, uid)
	return err
}

func adminGroupAction(wrt http.ResponseWriter, req *http.Request, caller *adminCaller) {
	var body struct {
		Topic   string   `json:"topic"`
		Action  string   `json:"action"`
		User    string   `json:"user"`
		Users   []string `json:"users"`
		Role    string   `json:"role"`
		Name    string   `json:"name"`
		Note    string   `json:"note"`
		Channel bool     `json:"channel"`
		Private bool     `json:"private"`
		// Official group: members cannot mute it.
		Official bool `json:"official"`
		// Members selected by designation; with AutoAdd people who match later are added too.
		Audience *orgAudience `json:"audience"`
		AutoAdd  bool         `json:"autoAdd"`
	}
	if err := decodeBody(req, &body); err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	sysUid, sysChan, err := ensureSystem()
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	if body.Action != "create" && !strings.HasPrefix(body.Topic, "grp") {
		writeErr(wrt, http.StatusBadRequest, errors.New("group topic expected"))
		return
	}
	cl, err := newInternalClient(sysUid)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer cl.close()

	if body.Audience != nil {
		body.Audience.clean()
	}
	// People matching the designation audience.
	audience := []string{}
	if body.Audience != nil && !body.Audience.empty() {
		db, e := adminDB()
		if e == nil {
			audience, e = audienceUsers(db, body.Audience)
		}
		if e != nil {
			writeErr(wrt, http.StatusInternalServerError, e)
			return
		}
	}
	autoAddRule := func() any {
		if body.AutoAdd && body.Audience != nil && !body.Audience.empty() {
			return body.Audience
		}
		return nullValue
	}

	result := map[string]any{"ok": true}
	switch body.Action {
	case "create":
		// The admin who creates the group becomes its owner. The system account joins as an admin
		// so that broadcasts can be delivered without extra steps.
		name := strings.TrimSpace(body.Name)
		if name == "" {
			err = errors.New("group name is required")
			break
		}
		prefix := "new"
		defacs := map[string]any{"auth": "JRWPS", "anon": "N"}
		if body.Channel {
			prefix = "nch"
		}
		if body.Private {
			defacs["auth"] = "N"
		}
		desc := map[string]any{"public": map[string]any{"fn": name}, "defacs": defacs}
		if body.Note != "" {
			desc["public"].(map[string]any)["note"] = body.Note
		}
		var ctrl *MsgServerCtrl
		ctrl, err = cl.call(map[string]any{"sub": map[string]any{"topic": prefix, "set": map[string]any{"desc": desc}}}, caller.uid)
		if err != nil {
			break
		}
		topic := ctrl.Topic
		result["topic"] = topic
		invite := append([]string{sysUid.UserId()}, body.Users...)
		seen := map[string]bool{caller.uid.UserId(): true}
		for _, u := range audience {
			invite = append(invite, u)
		}
		added := 0
		for _, u := range invite {
			if seen[u] {
				continue
			}
			seen[u] = true
			mode := adminRoleModes["member"]
			if u == sysUid.UserId() {
				mode = sysGroupMode
			}
			if e := applyRole(cl, topic, caller.uid, u, mode); e != nil {
				logs.Warn.Println("admin: invite failed", topic, u, e)
			} else if u != sysUid.UserId() {
				added++
			}
		}
		result["added"] = added
		trusted := map[string]any{}
		if body.Official {
			trusted["official"] = true
		}
		if rule := autoAddRule(); rule != nullValue {
			trusted["autoadd"] = rule
		}
		if len(trusted) > 0 {
			if _, e := cl.call(map[string]any{"set": map[string]any{"topic": topic,
				"desc": map[string]any{"trusted": trusted}}}, caller.uid); e != nil {
				logs.Warn.Println("admin: group rules failed", topic, e)
			}
		}
		cl.leave(topic, caller.uid)

	case "privacy":
		// Public: anyone signed in can find and join. Private: invite only.
		auth := adminRoleModes["member"]
		if body.Private {
			auth = "N"
		}
		err = withGroupAsOwner(cl, body.Topic, func(owner types.Uid) error {
			_, e := cl.call(map[string]any{"set": map[string]any{"topic": body.Topic,
				"desc": map[string]any{"defacs": map[string]any{"auth": auth, "anon": "N"}}}}, owner)
			return e
		})

	case "official":
		if body.Topic == sysChan {
			err = errors.New("the official channel is always official")
			break
		}
		var val any = nullValue
		if body.Official {
			val = true
		}
		err = setGroupTrusted(cl, body.Topic, map[string]any{"official": val})

	case "audience":
		// Add everyone matching the designations now and optionally keep adding new matches.
		if body.Topic == sysChan {
			err = errors.New("everyone already follows the official channel")
			break
		}
		if len(audience) > 0 {
			result["failed"] = addUsersAsOwner(cl, body.Topic, audience, adminRoleModes["member"])
		}
		result["matched"] = len(audience)
		err = setGroupTrusted(cl, body.Topic, map[string]any{"autoadd": autoAddRule()})

	case "delete":
		if body.Topic == sysChan {
			err = errors.New("the official channel cannot be deleted")
			break
		}
		err = withGroupAsOwner(cl, body.Topic, func(owner types.Uid) error {
			_, e := cl.call(map[string]any{"del": map[string]any{"topic": body.Topic, "what": "topic", "hard": true}}, owner)
			return e
		})

	case "rename":
		public := map[string]any{}
		if n := strings.TrimSpace(body.Name); n != "" {
			public["fn"] = n
		}
		public["note"] = body.Note
		if body.Note == "" {
			public["note"] = nullValue
		}
		err = withGroupAsOwner(cl, body.Topic, func(owner types.Uid) error {
			_, e := cl.call(map[string]any{"set": map[string]any{"topic": body.Topic,
				"desc": map[string]any{"public": public}}}, owner)
			return e
		})

	case "add":
		users := body.Users
		if body.User != "" {
			users = append(users, body.User)
		}
		mode, ok := adminRoleModes[body.Role]
		if !ok {
			mode = adminRoleModes["member"]
		}
		failed := []string{}
		err = withGroupAsOwner(cl, body.Topic, func(owner types.Uid) error {
			for _, u := range users {
				if e := applyRole(cl, body.Topic, owner, u, mode); e != nil {
					logs.Warn.Println("admin: add member failed", body.Topic, u, e)
					failed = append(failed, u)
				}
			}
			return nil
		})
		result["failed"] = failed

	case "remove":
		target := types.ParseUserId(body.User)
		if target.IsZero() {
			err = types.ErrMalformed
			break
		}
		err = withGroupAsOwner(cl, body.Topic, func(owner types.Uid) error {
			if owner == target {
				return errors.New("the owner cannot be removed")
			}
			_, e := cl.call(map[string]any{"del": map[string]any{"topic": body.Topic, "what": "sub", "user": body.User}}, owner)
			return e
		})

	case "role":
		mode, ok := adminRoleModes[body.Role]
		if !ok {
			err = errors.New("unknown role")
			break
		}
		err = withGroupAsOwner(cl, body.Topic, func(owner types.Uid) error {
			if owner == types.ParseUserId(body.User) {
				return errors.New("the owner's role cannot be changed")
			}
			return applyRole(cl, body.Topic, owner, body.User, mode)
		})

	default:
		err = errors.New("unknown action")
	}

	if err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	writeJSON(wrt, http.StatusOK, result)
}

// adminChannelAction updates the official channel's name and description.
func adminChannelAction(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	var body struct {
		Name string `json:"name"`
		Note string `json:"note"`
	}
	if err := decodeBody(req, &body); err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	sysUid, sysChan, err := ensureSystem()
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	cl, err := newInternalClient(sysUid)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer cl.close()

	public := map[string]any{}
	if n := strings.TrimSpace(body.Name); n != "" {
		public["fn"] = n
	}
	public["note"] = body.Note
	if _, err = cl.call(map[string]any{"sub": map[string]any{"topic": sysChan}}, types.ZeroUid); err == nil {
		_, err = cl.call(map[string]any{"set": map[string]any{"topic": sysChan, "desc": map[string]any{"public": public}}}, types.ZeroUid)
		cl.leave(sysChan, types.ZeroUid)
	}
	if err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"ok": true})
}

// adminBroadcast posts a message as the system account to the official channel and/or groups.
func adminBroadcast(wrt http.ResponseWriter, req *http.Request, caller *adminCaller) {
	var body struct {
		// Message content: plain string or Drafty object.
		Content any `json:"content"`
		// Post to the official channel.
		Channel bool `json:"channel"`
		// Post to all groups (channels excluded).
		AllGroups bool `json:"allGroups"`
		// Post to these specific groups.
		Groups []string `json:"groups"`
	}
	if err := decodeBody(req, &body); err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	if body.Content == nil || body.Content == "" {
		writeErr(wrt, http.StatusBadRequest, errors.New("message is empty"))
		return
	}
	sysUid, sysChan, err := ensureSystem()
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	db, err := adminDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}

	targets := []string{}
	seen := map[string]bool{}
	add := func(t string) {
		if strings.HasPrefix(t, "grp") && !seen[t] {
			seen[t] = true
			targets = append(targets, t)
		}
	}
	if body.Channel {
		add(sysChan)
	}
	if body.AllGroups {
		ctx, cancel := dbCtx()
		rows, err := db.Query(ctx, "SELECT name FROM topics WHERE name LIKE 'grp%' AND state=0 AND NOT usebt ORDER BY name")
		if err == nil {
			for rows.Next() {
				var name string
				if rows.Scan(&name) == nil {
					add(name)
				}
			}
			rows.Close()
		}
		cancel()
	}
	for _, t := range body.Groups {
		add(t)
	}
	if len(targets) == 0 {
		writeErr(wrt, http.StatusBadRequest, errors.New("no recipients selected"))
		return
	}

	head := map[string]any{"bcast": strconv.FormatInt(time.Now().UnixMilli(), 36), "bcby": caller.uid.UserId()}
	if _, isString := body.Content.(string); !isString {
		head["mime"] = "text/x-drafty"
	}

	sent, failed := []string{}, []map[string]string{}
	for _, topic := range targets {
		if err := broadcastToTopic(db, sysUid, topic, head, body.Content); err != nil {
			logs.Warn.Println("admin: broadcast failed", topic, err)
			failed = append(failed, map[string]string{"topic": topic, "error": err.Error()})
		} else {
			sent = append(sent, topic)
		}
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"sent": sent, "failed": failed, "id": head["bcast"]})
}

func broadcastToTopic(db *pgxpool.Pool, sysUid types.Uid, topic string, head map[string]any, content any) error {
	cl, err := newInternalClient(sysUid)
	if err != nil {
		return err
	}
	defer cl.close()

	// Make sure the system account is a member with write access.
	ctx, cancel := dbCtx()
	var want, given string
	err = db.QueryRow(ctx, "SELECT modewant, modegiven FROM subscriptions WHERE topic=$1 AND userid=$2 AND deletedat IS NULL",
		topic, store.DecodeUid(sysUid)).Scan(&want, &given)
	cancel()
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if !(parseMode(want) & parseMode(given)).IsWriter() {
		// Owner invites the system account.
		if err := withGroupAsOwner(cl, topic, func(owner types.Uid) error {
			if owner == sysUid {
				return nil
			}
			_, e := cl.call(map[string]any{"set": map[string]any{"topic": topic,
				"sub": map[string]any{"user": sysUid.UserId(), "mode": sysGroupMode}}}, owner)
			return e
		}); err != nil {
			return err
		}
	}

	sub := map[string]any{"topic": topic}
	if !parseMode(want).IsWriter() {
		sub["set"] = map[string]any{"sub": map[string]any{"mode": sysGroupMode}}
	}
	if _, err := cl.call(map[string]any{"sub": sub}, types.ZeroUid); err != nil {
		return err
	}
	defer cl.leave(topic, types.ZeroUid)

	h := make(map[string]any, len(head))
	for k, v := range head {
		h[k] = v
	}
	_, err = cl.call(map[string]any{"pub": map[string]any{"topic": topic, "noecho": false, "head": h, "content": content}}, types.ZeroUid)
	return err
}
