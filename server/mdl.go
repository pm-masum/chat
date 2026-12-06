/******************************************************************************
 *
 *  Description :
 *
 *    MDL Connect organisation features, on top of admin.go:
 *
 *    - Member profile: public.org = {branch, designation, district, thana}.
 *      Designation is optional: team_leader | cashier | team_member | other.
 *    - Branches managed by admins (table mdl_branches).
 *    - Phone lookup: tells whether a phone number belongs to a member.
 *    - Groups built from designations (optionally kept in sync: members who
 *      match later are added when they next open the app).
 *    - Official groups: members cannot mute them.
 *    - Admin moderation of posts in any group.
 *
 *    Endpoints (mounted by serveAdmin):
 *      GET  /v0/sys/branches              branch list for the sign-up form (API key only)
 *      GET  /v0/sys/lookup?phone=         is this number a member?
 *      GET  /v0/admin/branches            branches with member counts
 *      GET  /v0/admin/branch?number=      full details of one branch
 *      POST /v0/admin/branch              create | update | delete
 *      GET  /v0/admin/audience            preview of people matching designation filters
 *      GET  /v0/admin/messages?topic=     recent posts of a group
 *      POST /v0/admin/message             delete posts of a group
 *
 *****************************************************************************/

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/tinode/chat/server/logs"
	"github.com/tinode/chat/server/store"
	"github.com/tinode/chat/server/store/types"
)

// Designations a member can pick in the profile.
var orgDesignations = []string{"team_leader", "cashier", "team_member", "other"}

func validDesignation(d string) bool {
	return slices.Contains(orgDesignations, d)
}

// SQL expressions for the member's organisation fields.
const (
	sqlOrgBranch      = "LOWER(TRIM(u.public->'org'->>'branch'))"
	sqlOrgDesignation = "(u.public->'org'->>'designation')"
	sqlOrgDistrict    = "LOWER(TRIM(u.public->'org'->>'district'))"
)

/******************************************************************************
 * Branches table.
 *****************************************************************************/

var branchesSchema struct {
	sync.Mutex
	ready bool
}

func ensureBranchesTable(db *pgxpool.Pool) error {
	branchesSchema.Lock()
	defer branchesSchema.Unlock()
	if branchesSchema.ready {
		return nil
	}
	ctx, cancel := dbCtx()
	defer cancel()
	_, err := db.Exec(ctx, `CREATE TABLE IF NOT EXISTS mdl_branches(
		id        SERIAL PRIMARY KEY,
		number    VARCHAR(32) NOT NULL,
		name      VARCHAR(128) NOT NULL DEFAULT '',
		district  VARCHAR(64) NOT NULL DEFAULT '',
		thana     VARCHAR(64) NOT NULL DEFAULT '',
		address   TEXT NOT NULL DEFAULT '',
		phone     VARCHAR(32) NOT NULL DEFAULT '',
		manager   VARCHAR(128) NOT NULL DEFAULT '',
		note      TEXT NOT NULL DEFAULT '',
		active    BOOLEAN NOT NULL DEFAULT TRUE,
		createdat TIMESTAMP(3) NOT NULL DEFAULT now(),
		updatedat TIMESTAMP(3) NOT NULL DEFAULT now()
	);
	CREATE UNIQUE INDEX IF NOT EXISTS mdl_branches_number ON mdl_branches(LOWER(number));`)
	if err == nil {
		branchesSchema.ready = true
	}
	return err
}

func branchesDB() (*pgxpool.Pool, error) {
	db, err := adminDB()
	if err != nil {
		return nil, err
	}
	if err := ensureBranchesTable(db); err != nil {
		return nil, err
	}
	return db, nil
}

type branchRow struct {
	ID       int64     `json:"id"`
	Number   string    `json:"number"`
	Name     string    `json:"name"`
	District string    `json:"district"`
	Thana    string    `json:"thana"`
	Address  string    `json:"address"`
	Phone    string    `json:"phone"`
	Manager  string    `json:"manager"`
	Note     string    `json:"note"`
	Active   bool      `json:"active"`
	Created  time.Time `json:"created"`
	Updated  time.Time `json:"updated"`
}

const branchColumns = "b.id, b.number, b.name, b.district, b.thana, b.address, b.phone, b.manager, b.note, b.active, b.createdat, b.updatedat"

func scanBranch(row interface{ Scan(...any) error }, extra ...any) (*branchRow, error) {
	b := &branchRow{}
	dst := append([]any{&b.ID, &b.Number, &b.Name, &b.District, &b.Thana, &b.Address, &b.Phone, &b.Manager,
		&b.Note, &b.Active, &b.Created, &b.Updated}, extra...)
	if err := row.Scan(dst...); err != nil {
		return nil, err
	}
	return b, nil
}

// sysBranches: public list of active branches for the sign-up and profile forms.
func sysBranches(wrt http.ResponseWriter, _ *http.Request) {
	db, err := branchesDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()
	rows, err := db.Query(ctx, "SELECT b.number, b.name, b.district, b.thana FROM mdl_branches b WHERE b.active ORDER BY b.district, b.thana, b.number")
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()
	list := []map[string]string{}
	for rows.Next() {
		var number, name, district, thana string
		if rows.Scan(&number, &name, &district, &thana) == nil {
			list = append(list, map[string]string{"number": number, "name": name, "district": district, "thana": thana})
		}
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"branches": list, "designations": orgDesignations})
}

// adminBranches lists branches with member statistics, plus branch numbers members entered
// which are not in the list yet.
func adminBranches(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	db, err := branchesDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()

	q := strings.TrimSpace(strings.ToLower(req.URL.Query().Get("q")))
	district := strings.TrimSpace(strings.ToLower(req.URL.Query().Get("district")))
	where := []string{"TRUE"}
	args := []any{}
	if q != "" {
		args = append(args, "%"+q+"%")
		n := len(args)
		where = append(where, fmt.Sprintf(`(LOWER(b.number) LIKE $%d OR LOWER(b.name) LIKE $%d OR LOWER(b.thana) LIKE $%d
			OR LOWER(b.district) LIKE $%d OR LOWER(b.manager) LIKE $%d)`, n, n, n, n, n))
	}
	if district != "" {
		args = append(args, district)
		where = append(where, fmt.Sprintf("LOWER(b.district)=$%d", len(args)))
	}

	rows, err := db.Query(ctx, `WITH m AS (
			SELECT `+sqlOrgBranch+` AS branch, `+sqlOrgDesignation+` AS designation, u.lastseen
			FROM users u WHERE u.state=0 AND `+sqlOrgBranch+` <> '')
		SELECT `+branchColumns+`,
			(SELECT COUNT(*) FROM m WHERE m.branch=LOWER(b.number)),
			(SELECT COUNT(*) FROM m WHERE m.branch=LOWER(b.number) AND m.designation='team_leader'),
			(SELECT COUNT(*) FROM m WHERE m.branch=LOWER(b.number) AND m.designation='cashier'),
			(SELECT COUNT(*) FROM m WHERE m.branch=LOWER(b.number) AND m.designation='team_member'),
			(SELECT COUNT(*) FROM m WHERE m.branch=LOWER(b.number) AND m.designation='other'),
			(SELECT COUNT(*) FROM m WHERE m.branch=LOWER(b.number) AND m.lastseen > now() - interval '7 days')
		FROM mdl_branches b WHERE `+strings.Join(where, " AND ")+`
		ORDER BY b.district, b.thana, b.number`, args...)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	list := []map[string]any{}
	for rows.Next() {
		var members, leaders, cashiers, teamMembers, others, active int64
		b, err := scanBranch(rows, &members, &leaders, &cashiers, &teamMembers, &others, &active)
		if err != nil {
			logs.Warn.Println("admin: branches scan", err)
			continue
		}
		list = append(list, map[string]any{
			"branch":   b,
			"members":  members,
			"active7d": active,
			"designations": map[string]int64{
				"team_leader": leaders, "cashier": cashiers, "team_member": teamMembers, "other": others,
			},
		})
	}
	rows.Close()

	// Branch numbers used by members but not registered by an admin.
	unlisted := []map[string]any{}
	if rows, err := db.Query(ctx, `SELECT MIN(TRIM(u.public->'org'->>'branch')), COUNT(*) FROM users u
		WHERE u.state=0 AND `+sqlOrgBranch+` <> ''
		AND NOT EXISTS(SELECT 1 FROM mdl_branches b WHERE LOWER(b.number)=`+sqlOrgBranch+`)
		GROUP BY `+sqlOrgBranch+` ORDER BY 2 DESC LIMIT 100`); err == nil {
		for rows.Next() {
			var number string
			var n int64
			if rows.Scan(&number, &n) == nil {
				unlisted = append(unlisted, map[string]any{"number": number, "members": n})
			}
		}
		rows.Close()
	}

	var noBranch int64
	db.QueryRow(ctx, "SELECT COUNT(*) FROM users u WHERE u.state=0 AND COALESCE("+sqlOrgBranch+", '')=''").Scan(&noBranch)
	if sys := systemUid(); !sys.IsZero() && noBranch > 0 {
		// The system account never has a branch.
		noBranch--
	}

	writeJSON(wrt, http.StatusOK, map[string]any{"branches": list, "unlisted": unlisted, "noBranch": noBranch})
}

// adminBranch returns full details of a branch: the record (if registered), its members,
// designation breakdown, activity and the groups its members belong to.
func adminBranch(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	number := strings.TrimSpace(req.URL.Query().Get("number"))
	if number == "" {
		writeErr(wrt, http.StatusBadRequest, errors.New("branch number expected"))
		return
	}
	db, err := branchesDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()
	key := strings.ToLower(number)

	result := map[string]any{"number": number}
	if b, err := scanBranch(db.QueryRow(ctx, "SELECT "+branchColumns+" FROM mdl_branches b WHERE LOWER(b.number)=$1", key)); err == nil {
		result["branch"] = b
	}

	rows, err := db.Query(ctx, `SELECT u.id, u.createdat, u.state, u.lastseen, u.public, u.trusted,
		(SELECT a.uname FROM auth a WHERE a.userid=u.id AND a.scheme='basic' LIMIT 1),
		(SELECT string_agg(c.method || ':' || c.value, ',') FROM credentials c WHERE c.userid=u.id AND c.deletedat IS NULL),
		(SELECT COUNT(*) FROM messages m WHERE m."from"=u.id AND m.delid=0 AND m.createdat > now() - interval '30 days')
		FROM users u WHERE u.state<>20 AND `+sqlOrgBranch+`=$1
		ORDER BY CASE `+sqlOrgDesignation+` WHEN 'team_leader' THEN 0 WHEN 'cashier' THEN 1 WHEN 'team_member' THEN 2 WHEN 'other' THEN 3 ELSE 4 END,
			LOWER(u.public->>'fn') LIMIT 2000`, key)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	members := []map[string]any{}
	counts := map[string]int64{"team_leader": 0, "cashier": 0, "team_member": 0, "other": 0, "none": 0}
	var active7d, messages30d int64
	weekAgo := time.Now().Add(-7 * 24 * time.Hour)
	for rows.Next() {
		var id int64
		var created time.Time
		var state int
		var lastSeen *time.Time
		var public, trusted []byte
		var uname, creds *string
		var msgs int64
		if err := rows.Scan(&id, &created, &state, &lastSeen, &public, &trusted, &uname, &creds, &msgs); err != nil {
			logs.Warn.Println("admin: branch members scan", err)
			continue
		}
		m := map[string]any{
			"id":       uidFromDb(id),
			"created":  created,
			"state":    types.ObjState(state).String(),
			"public":   jsonOrNil(public),
			"trusted":  jsonOrNil(trusted),
			"messages": msgs,
		}
		if lastSeen != nil {
			m["lastSeen"] = *lastSeen
			if lastSeen.After(weekAgo) {
				active7d++
			}
		}
		if uname != nil {
			m["login"] = strings.TrimPrefix(*uname, "basic:")
		}
		if creds != nil {
			m["creds"] = strings.Split(*creds, ",")
		}
		d := orgField(m["public"], "designation")
		if !validDesignation(d) {
			d = "none"
		}
		counts[d]++
		messages30d += msgs
		members = append(members, m)
	}
	rows.Close()
	result["members"] = members
	result["designations"] = counts
	result["active7d"] = active7d
	result["messages30d"] = messages30d

	// Groups with the most members from this branch.
	groups := []map[string]any{}
	if rows, err := db.Query(ctx, `SELECT t.name, t.usebt, t.public, COUNT(*) AS n,
		(SELECT COUNT(*) FROM subscriptions s2 WHERE s2.topic=t.name AND s2.deletedat IS NULL)
		FROM subscriptions s JOIN users u ON u.id=s.userid JOIN topics t ON t.name=s.topic
		WHERE s.deletedat IS NULL AND s.topic LIKE 'grp%' AND t.state=0 AND u.state=0 AND `+sqlOrgBranch+`=$1
		GROUP BY t.name, t.usebt, t.public ORDER BY n DESC LIMIT 20`, key); err == nil {
		for rows.Next() {
			var name string
			var isChan bool
			var public []byte
			var n, total int64
			if rows.Scan(&name, &isChan, &public, &n, &total) == nil {
				groups = append(groups, map[string]any{"id": name, "channel": isChan, "public": jsonOrNil(public),
					"branchMembers": n, "members": total})
			}
		}
		rows.Close()
	}
	result["groups"] = groups
	writeJSON(wrt, http.StatusOK, result)
}

// orgField extracts public.org[key] as a string.
func orgField(public any, key string) string {
	if p, ok := public.(map[string]any); ok {
		if org, ok := p["org"].(map[string]any); ok {
			if v, ok := org[key].(string); ok {
				return v
			}
		}
	}
	return ""
}

func adminBranchAction(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	var body struct {
		Action   string `json:"action"`
		ID       int64  `json:"id"`
		Number   string `json:"number"`
		Name     string `json:"name"`
		District string `json:"district"`
		Thana    string `json:"thana"`
		Address  string `json:"address"`
		Phone    string `json:"phone"`
		Manager  string `json:"manager"`
		Note     string `json:"note"`
		Active   *bool  `json:"active"`
	}
	if err := decodeBody(req, &body); err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	db, err := branchesDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()

	trim := func(s string, n int) string {
		s = strings.TrimSpace(s)
		if r := []rune(s); len(r) > n {
			s = string(r[:n])
		}
		return s
	}
	number := trim(body.Number, 32)
	active := body.Active == nil || *body.Active
	fields := []any{number, trim(body.Name, 128), trim(body.District, 64), trim(body.Thana, 64),
		trim(body.Address, 1000), trim(body.Phone, 32), trim(body.Manager, 128), trim(body.Note, 2000), active}

	isDup := func(err error) bool {
		return err != nil && strings.Contains(err.Error(), "mdl_branches_number")
	}

	switch body.Action {
	case "create":
		if number == "" {
			writeErr(wrt, http.StatusBadRequest, errors.New("branch number is required"))
			return
		}
		var id int64
		err = db.QueryRow(ctx, `INSERT INTO mdl_branches(number, name, district, thana, address, phone, manager, note, active)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING id`, fields...).Scan(&id)
		if isDup(err) {
			err = errors.New("a branch with this number already exists")
		}
		if err == nil {
			writeJSON(wrt, http.StatusOK, map[string]any{"ok": true, "id": id})
			return
		}

	case "update":
		if number == "" || body.ID == 0 {
			writeErr(wrt, http.StatusBadRequest, errors.New("branch id and number are required"))
			return
		}
		var old string
		if err = db.QueryRow(ctx, "SELECT number FROM mdl_branches WHERE id=$1", body.ID).Scan(&old); err != nil {
			err = errors.New("branch not found")
			break
		}
		if !strings.EqualFold(old, number) {
			// Members store the number in their profile: renumbering would detach them.
			var n int64
			db.QueryRow(ctx, "SELECT COUNT(*) FROM users u WHERE u.state<>20 AND "+sqlOrgBranch+"=LOWER($1)", old).Scan(&n)
			if n > 0 {
				err = fmt.Errorf("%d member(s) use branch number %s; it cannot be changed", n, old)
				break
			}
		}
		_, err = db.Exec(ctx, `UPDATE mdl_branches SET number=$1, name=$2, district=$3, thana=$4, address=$5, phone=$6,
			manager=$7, note=$8, active=$9, updatedat=now() WHERE id=$10`, append(fields, body.ID)...)
		if isDup(err) {
			err = errors.New("a branch with this number already exists")
		}

	case "delete":
		_, err = db.Exec(ctx, "DELETE FROM mdl_branches WHERE id=$1", body.ID)

	default:
		err = errors.New("unknown action")
	}
	if err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"ok": true})
}

/******************************************************************************
 * Phone lookup.
 *****************************************************************************/

var nonDigits = regexp.MustCompile(`\D`)

// phoneKey returns the last 10 digits of a phone number, which identify a number regardless of
// how the country code / trunk prefix was typed: "01712-345678", "+8801712345678" -> "1712345678".
func phoneKey(phone string) string {
	digits := nonDigits.ReplaceAllString(phone, "")
	if len(digits) < 8 {
		return ""
	}
	if len(digits) > 10 {
		digits = digits[len(digits)-10:]
	}
	return digits
}

var mdlIDPattern = regexp.MustCompile(`^mdl[0-9]{4,12}$`)

// sysLookup tells whether a phone number belongs to a member, like "on WhatsApp" in a contact.
// Only confirmed phone numbers of active accounts count.
func sysLookup(wrt http.ResponseWriter, req *http.Request, caller *adminCaller) {
	phone := req.URL.Query().Get("phone")
	// Or the public member ID, "mdl" + digits.
	mdlID := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(req.URL.Query().Get("id"), "@")))
	key := phoneKey(phone)
	if mdlID != "" {
		if !mdlIDPattern.MatchString(mdlID) {
			writeErr(wrt, http.StatusBadRequest, errors.New("member ID expected, like mdl12345678"))
			return
		}
	} else if key == "" {
		writeErr(wrt, http.StatusBadRequest, errors.New("phone number expected"))
		return
	}
	db, err := adminDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()

	const columns = `SELECT u.id, u.public, u.trusted,
		(SELECT t FROM json_array_elements_text(COALESCE(u.tags, '[]'::json)) t WHERE t LIKE 'alias:%' LIMIT 1)`
	var rows pgx.Rows
	if mdlID != "" {
		rows, err = db.Query(ctx, columns+` FROM users u
			WHERE u.state=0 AND COALESCE(u.tags::jsonb, '[]'::jsonb) ? ('alias:' || $1) LIMIT 1`, mdlID)
	} else {
		rows, err = db.Query(ctx, columns+` FROM credentials c JOIN users u ON u.id=c.userid
			WHERE c.method='tel' AND c.done AND c.deletedat IS NULL AND u.state=0
			AND RIGHT(regexp_replace(c.value, '\D', '', 'g'), 10)=$1 LIMIT 5`, key)
	}
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()
	users := []map[string]any{}
	seen := map[int64]bool{}
	for rows.Next() {
		var id int64
		var public, trusted []byte
		var alias *string
		if rows.Scan(&id, &public, &trusted, &alias) != nil || seen[id] {
			continue
		}
		seen[id] = true
		uid := store.EncodeUid(id)
		if uid == systemUid() {
			continue
		}
		u := map[string]any{"id": uid.UserId(), "public": jsonOrNil(public), "trusted": jsonOrNil(trusted),
			"self": uid == caller.uid}
		if alias != nil {
			u["mdlId"] = strings.TrimPrefix(*alias, "alias:")
		}
		users = append(users, u)
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"phone": phone, "id": mdlID, "registered": len(users) > 0, "users": users})
}

/******************************************************************************
 * Designation audiences and group rules.
 *****************************************************************************/

// Audience: members selected by designation, optionally narrowed to a branch or district.
type orgAudience struct {
	Designations []string `json:"designations,omitempty"`
	Branch       string   `json:"branch,omitempty"`
	District     string   `json:"district,omitempty"`
}

func (a *orgAudience) clean() {
	ds := []string{}
	for _, d := range a.Designations {
		if validDesignation(d) && !slices.Contains(ds, d) {
			ds = append(ds, d)
		}
	}
	a.Designations = ds
	a.Branch = strings.TrimSpace(a.Branch)
	a.District = strings.TrimSpace(a.District)
}

func (a *orgAudience) empty() bool {
	return len(a.Designations) == 0
}

// where returns the SQL condition on users "u" and its arguments, numbered from argBase+1.
func (a *orgAudience) where(argBase int) (string, []any) {
	conds := []string{"u.state=0"}
	args := []any{a.Designations}
	conds = append(conds, fmt.Sprintf("%s = ANY($%d)", sqlOrgDesignation, argBase+1))
	if a.Branch != "" {
		args = append(args, strings.ToLower(a.Branch))
		conds = append(conds, fmt.Sprintf("%s=$%d", sqlOrgBranch, argBase+len(args)))
	}
	if a.District != "" {
		args = append(args, strings.ToLower(a.District))
		conds = append(conds, fmt.Sprintf("%s=$%d", sqlOrgDistrict, argBase+len(args)))
	}
	if sys := systemUid(); !sys.IsZero() {
		conds = append(conds, fmt.Sprintf("u.id<>%d", store.DecodeUid(sys)))
	}
	return strings.Join(conds, " AND "), args
}

// matches checks a single member's public data against the audience.
func (a *orgAudience) matches(public any) bool {
	if a.empty() || !slices.Contains(a.Designations, orgField(public, "designation")) {
		return false
	}
	if a.Branch != "" && !strings.EqualFold(strings.TrimSpace(orgField(public, "branch")), a.Branch) {
		return false
	}
	if a.District != "" && !strings.EqualFold(strings.TrimSpace(orgField(public, "district")), a.District) {
		return false
	}
	return true
}

func audienceUsers(db *pgxpool.Pool, a *orgAudience) ([]string, error) {
	if a.empty() {
		return nil, nil
	}
	ctx, cancel := dbCtx()
	defer cancel()
	cond, args := a.where(0)
	rows, err := db.Query(ctx, "SELECT u.id FROM users u WHERE "+cond+" LIMIT 5000", args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var id int64
		if rows.Scan(&id) == nil {
			ids = append(ids, uidFromDb(id))
		}
	}
	return ids, nil
}

func audienceFromQuery(req *http.Request) *orgAudience {
	q := req.URL.Query()
	a := &orgAudience{Branch: q.Get("branch"), District: q.Get("district")}
	if d := q.Get("designations"); d != "" {
		a.Designations = strings.Split(d, ",")
	}
	a.clean()
	return a
}

// adminAudience previews how many people match a designation filter.
func adminAudience(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	a := audienceFromQuery(req)
	db, err := adminDB()
	if err != nil {
		writeErr(wrt, http.StatusNotImplemented, err)
		return
	}
	if a.empty() {
		writeJSON(wrt, http.StatusOK, map[string]any{"total": 0, "sample": []any{}})
		return
	}
	ctx, cancel := dbCtx()
	defer cancel()
	cond, args := a.where(0)
	var total int64
	db.QueryRow(ctx, "SELECT COUNT(*) FROM users u WHERE "+cond, args...).Scan(&total)
	rows, err := db.Query(ctx, "SELECT u.id, COALESCE(u.public->>'fn', '') FROM users u WHERE "+cond+" ORDER BY LOWER(u.public->>'fn') LIMIT 8", args...)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()
	sample := []map[string]any{}
	for rows.Next() {
		var id int64
		var fn string
		if rows.Scan(&id, &fn) == nil {
			sample = append(sample, map[string]any{"id": uidFromDb(id), "public": map[string]any{"fn": fn}})
		}
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"total": total, "sample": sample})
}

// Group rules live in the topic's trusted data:
//   trusted.official: members cannot mute the group.
//   trusted.autoadd:  orgAudience; matching members are added automatically.

func trustedFlag(trusted any, key string) bool {
	if m, ok := trusted.(map[string]any); ok {
		v, _ := m[key].(bool)
		return v
	}
	return false
}

// isOfficialTopic: the official channel or a group marked official by an admin.
func (t *Topic) isOfficialTopic() bool {
	if t.cat != types.TopicCatGrp {
		return false
	}
	sysState.Lock()
	ch := sysState.channel
	sysState.Unlock()
	return t.name == ch || trustedFlag(t.trusted, "official")
}

// setGroupTrusted merges values into a group's trusted data, acting as its owner.
// Use nullValue to remove a key.
func setGroupTrusted(cl *internalClient, topic string, values map[string]any) error {
	return withGroupAsOwner(cl, topic, func(owner types.Uid) error {
		_, err := cl.call(map[string]any{"set": map[string]any{"topic": topic,
			"desc": map[string]any{"trusted": values}}}, owner)
		return err
	})
}

// currentMembers returns IDs of the users subscribed to a group (or its channel readers).
func currentMembers(topic string) map[string]bool {
	members := map[string]bool{}
	db, err := adminDB()
	if err != nil {
		return members
	}
	ctx, cancel := dbCtx()
	defer cancel()
	rows, err := db.Query(ctx, "SELECT userid FROM subscriptions WHERE (topic=$1 OR topic=$2) AND deletedat IS NULL",
		topic, types.GrpToChn(topic))
	if err != nil {
		return members
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if rows.Scan(&id) == nil {
			members[uidFromDb(id)] = true
		}
	}
	return members
}

// addUsersAsOwner adds users who are not members yet to a group with the given mode.
// Existing members keep their role. Returns IDs which failed.
func addUsersAsOwner(cl *internalClient, topic string, users []string, mode string) []string {
	failed := []string{}
	existing := currentMembers(topic)
	withGroupAsOwner(cl, topic, func(owner types.Uid) error {
		for _, u := range users {
			if u == owner.UserId() || existing[u] {
				continue
			}
			if e := applyRole(cl, topic, owner, u, mode); e != nil {
				logs.Warn.Println("admin: add member failed", topic, u, e)
				failed = append(failed, u)
			}
		}
		return nil
	})
	return failed
}

// syncAutoGroups adds the user to groups whose auto-add rule matches the user's profile.
// A user who was a member before (left or was removed) is not added again.
func syncAutoGroups(uid types.Uid) {
	sysUid := systemUid()
	if uid.IsZero() || uid == sysUid {
		return
	}
	db, err := adminDB()
	if err != nil {
		return
	}
	user, err := store.Users.Get(uid)
	if err != nil || user == nil || orgField(user.Public, "designation") == "" {
		return
	}
	ctx, cancel := dbCtx()
	rows, err := db.Query(ctx, `SELECT t.name, t.trusted::text FROM topics t
		WHERE t.name LIKE 'grp%' AND t.state=0 AND (t.trusted->'autoadd') IS NOT NULL
		AND NOT EXISTS(SELECT 1 FROM subscriptions s WHERE s.userid=$1 AND (s.topic=t.name OR s.topic='chn' || substr(t.name, 4)))`,
		store.DecodeUid(uid))
	if err != nil {
		cancel()
		logs.Warn.Println("mdl: auto groups query", err)
		return
	}
	targets := []string{}
	for rows.Next() {
		var name, raw string
		if rows.Scan(&name, &raw) != nil {
			continue
		}
		var trusted struct {
			AutoAdd *orgAudience `json:"autoadd"`
		}
		if json.Unmarshal([]byte(raw), &trusted) == nil && trusted.AutoAdd != nil && trusted.AutoAdd.matches(user.Public) {
			targets = append(targets, name)
		}
	}
	rows.Close()
	cancel()
	if len(targets) == 0 {
		return
	}
	cl, err := newInternalClient(sysUid)
	if err != nil {
		return
	}
	defer cl.close()
	for _, topic := range targets {
		if failed := addUsersAsOwner(cl, topic, []string{uid.UserId()}, adminRoleModes["member"]); len(failed) == 0 {
			logs.Info.Println("mdl: auto-added", uid.UserId(), "to", topic)
		}
	}
}

// Serialize auto-group syncs per user: the app may call sys/info from several tabs at once.
var autoSyncBusy sync.Map

func syncAutoGroupsAsync(uid types.Uid) {
	if _, busy := autoSyncBusy.LoadOrStore(uid, true); busy {
		return
	}
	go func() {
		defer autoSyncBusy.Delete(uid)
		syncAutoGroups(uid)
	}()
}

/******************************************************************************
 * Post moderation.
 *****************************************************************************/

func adminMessages(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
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

	limit := intParam(req, "limit", 30, 100)
	args := []any{topic}
	cond := "m.topic=$1 AND m.delid=0 AND m.deletedat IS NULL"
	if before := intParam(req, "before", 0, 0); before > 0 {
		args = append(args, before)
		cond += fmt.Sprintf(" AND m.seqid<$%d", len(args))
	}
	args = append(args, limit)
	rows, err := db.Query(ctx, `SELECT m.seqid, m.createdat, m."from", m.head::text, m.content::text, u.public
		FROM messages m LEFT JOIN users u ON u.id=m."from"
		WHERE `+cond+fmt.Sprintf(" ORDER BY m.seqid DESC LIMIT $%d", len(args)), args...)
	if err != nil {
		writeErr(wrt, http.StatusInternalServerError, err)
		return
	}
	defer rows.Close()
	list := []map[string]any{}
	for rows.Next() {
		var seq int
		var at time.Time
		var from int64
		var head, content *string
		var public []byte
		if err := rows.Scan(&seq, &at, &from, &head, &content, &public); err != nil {
			logs.Warn.Println("admin: messages scan", err)
			continue
		}
		m := map[string]any{"seq": seq, "at": at, "from": uidFromDb(from), "public": jsonOrNil(public)}
		if head != nil {
			m["head"] = jsonOrNil([]byte(*head))
		}
		if content != nil {
			m["content"] = jsonOrNil([]byte(*content))
		}
		list = append(list, m)
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"topic": topic, "messages": list})
}

// adminMessageAction deletes posts in a group for everyone. Done on the owner's behalf so that
// members' clients are notified and remove the messages immediately.
func adminMessageAction(wrt http.ResponseWriter, req *http.Request, _ *adminCaller) {
	var body struct {
		Topic string `json:"topic"`
		Seqs  []int  `json:"seqs"`
	}
	if err := decodeBody(req, &body); err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	topic := body.Topic
	if strings.HasPrefix(topic, "chn") {
		topic = types.ChnToGrp(topic)
	}
	if !strings.HasPrefix(topic, "grp") || len(body.Seqs) == 0 || len(body.Seqs) > 500 {
		writeErr(wrt, http.StatusBadRequest, errors.New("group topic and message ids expected"))
		return
	}
	seqs := []int{}
	replaces := []string{}
	for _, s := range body.Seqs {
		if s > 0 && !slices.Contains(seqs, s) {
			seqs = append(seqs, s)
			replaces = append(replaces, ":"+strconv.Itoa(s))
		}
	}
	// Edited posts are stored as the original plus edits pointing at it ("replace": ":seq").
	if db, err := adminDB(); err == nil && len(replaces) > 0 {
		ctx, cancel := dbCtx()
		if rows, err := db.Query(ctx, "SELECT seqid FROM messages WHERE topic=$1 AND delid=0 AND head->>'replace' = ANY($2)",
			topic, replaces); err == nil {
			for rows.Next() {
				var s int
				if rows.Scan(&s) == nil && !slices.Contains(seqs, s) {
					seqs = append(seqs, s)
				}
			}
			rows.Close()
		}
		cancel()
	}
	ranges := []map[string]any{}
	for _, s := range seqs {
		ranges = append(ranges, map[string]any{"low": s})
	}
	if len(ranges) == 0 {
		writeErr(wrt, http.StatusBadRequest, errors.New("message ids expected"))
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
	err = withGroupAsOwner(cl, topic, func(owner types.Uid) error {
		_, e := cl.call(map[string]any{"del": map[string]any{"topic": topic, "what": "msg", "delseq": ranges, "hard": true}}, owner)
		return e
	})
	if err != nil {
		writeErr(wrt, http.StatusBadRequest, err)
		return
	}
	writeJSON(wrt, http.StatusOK, map[string]any{"ok": true, "deleted": len(ranges)})
}

/******************************************************************************
 * Group roles.
 *
 *   owner      O + everything
 *   admin      JRWPASD  adds and removes people, approves, deletes posts
 *   moderator  JRWPSD   deletes posts for everyone
 *   member     JRWPS    (S lets members invite to public groups only)
 *
 *   - In a private group (members cannot join by themselves) only the owner and
 *     admins can add people.
 *   - Only the owner grants or revokes admin (A) and moderator (D) rights and
 *     changes or removes admins.
 *****************************************************************************/

// Permission bits which only the owner may grant or revoke.
const ownerOnlyBits = types.ModeApprove | types.ModeDelete

// promotedBits: role bits (admin, moderator) newly given to a group member. Only the owner
// can give them (checkMemberChange), so they need no consent from the member.
func promotedBits(t *Topic, given, before types.AccessMode) types.AccessMode {
	if t.cat != types.TopicCatGrp {
		return 0
	}
	return given & ownerOnlyBits &^ before
}

// checkMemberChange validates an invite or a change of another member's access by asUid.
func (t *Topic) checkMemberChange(asUid, target types.Uid, hostMode, modeGiven types.AccessMode) error {
	if t.cat != types.TopicCatGrp || t.owner == asUid {
		return nil
	}
	current, found := t.perUser[target]
	isNew := !found || current.deleted
	if isNew && !t.accessAuth.IsJoiner() && !hostMode.IsAdmin() {
		return errors.New("only the owner and admins can add people to a private group")
	}
	if !isNew && (current.modeGiven & current.modeWant).IsAdmin() &&
		modeGiven != types.ModeUnset && modeGiven != current.modeGiven {
		return errors.New("only the owner can change an admin's rights")
	}
	if modeGiven != types.ModeUnset {
		before := types.AccessMode(0)
		if !isNew {
			before = current.modeGiven & ownerOnlyBits
		}
		if modeGiven&ownerOnlyBits != before {
			return errors.New("only the owner can make admins or moderators")
		}
	}
	return nil
}

/******************************************************************************
 * People search by name or login.
 *****************************************************************************/

// searchWords: the free-text words of a 'fnd' query. Plain words and the values of alias:/basic:
// terms count; other tagged terms (email:, tel:) are matched by the tag search already.
func searchWords(query string) []string {
	words := []string{}
	for _, term := range strings.FieldsFunc(query, func(r rune) bool { return r == ',' || unicode.IsSpace(r) }) {
		if i := strings.IndexByte(term, ':'); i >= 0 {
			prefix := strings.ToLower(term[:i])
			if prefix != "alias" && prefix != "basic" {
				continue
			}
			term = term[i+1:]
		}
		term = strings.ToLower(strings.TrimPrefix(strings.TrimSpace(term), "@"))
		if utf8.RuneCountInString(term) >= 2 && !slices.Contains(words, term) {
			words = append(words, term)
		}
		if len(words) == 5 {
			break
		}
	}
	return words
}

// nameSearch finds active members whose full name contains every word of the query, or whose
// login or public ID equals it. Tinode's own search only matches tags, so names were not found.
func nameSearch(caller types.Uid, query string, activeOnly bool) []types.Subscription {
	words := searchWords(query)
	if len(words) == 0 {
		return nil
	}
	db, err := adminDB()
	if err != nil {
		return nil
	}
	ctx, cancel := dbCtx()
	defer cancel()

	args := []any{store.DecodeUid(caller), store.DecodeUid(systemUid())}
	where := []string{"u.id<>$1", "u.id<>$2"}
	if activeOnly {
		where = append(where, "u.state=0")
	}
	like := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	for _, w := range words {
		args = append(args, "%"+like.Replace(w)+"%", w)
		p, e := len(args)-1, len(args)
		where = append(where, fmt.Sprintf(`(COALESCE(u.public->>'fn','') ILIKE $%d
			OR EXISTS (SELECT 1 FROM auth a WHERE a.userid=u.id AND a.scheme='basic' AND a.uname='basic:' || $%d)
			OR COALESCE(u.tags::jsonb, '[]'::jsonb) ? ('alias:' || $%d))`, p, e, e))
	}
	rows, err := db.Query(ctx, `SELECT u.id, u.createdat, u.updatedat, u.access, u.public, u.trusted
		FROM users u WHERE `+strings.Join(where, " AND ")+`
		ORDER BY LOWER(u.public->>'fn') LIMIT 30`, args...)
	if err != nil {
		logs.Warn.Println("fnd: name search", err)
		return nil
	}
	defer rows.Close()
	var subs []types.Subscription
	for rows.Next() {
		var id int64
		var sub types.Subscription
		var access types.DefaultAccess
		var public, trusted []byte
		if err := rows.Scan(&id, &sub.CreatedAt, &sub.UpdatedAt, &access, &public, &trusted); err != nil {
			logs.Warn.Println("fnd: name search scan", err)
			continue
		}
		sub.Topic = store.EncodeUid(id).UserId()
		sub.SetPublic(jsonOrNil(public))
		sub.SetTrusted(jsonOrNil(trusted))
		sub.SetDefaultAccess(access.Auth, access.Anon)
		sub.ModeGiven = types.ModeUnset
		sub.ModeWant = types.ModeUnset
		subs = append(subs, sub)
	}
	return subs
}

// addNameMatches appends name matches not already found by tags.
func addNameMatches(subs, more []types.Subscription) []types.Subscription {
	if len(more) == 0 {
		return subs
	}
	seen := map[string]bool{}
	for _, s := range subs {
		seen[s.Topic] = true
	}
	for _, s := range more {
		if !seen[s.Topic] {
			subs = append(subs, s)
		}
	}
	return subs
}

/******************************************************************************
 * Sign in with a phone number.
 *****************************************************************************/

var phoneLoginPattern = regexp.MustCompile(`^\+?[0-9(][0-9 ()\-]{8,20}$`)

// phoneLoginSecret: a basic-auth secret "login:password" whose login is a phone number is
// rewritten to the login of the member with that phone. A real login equal to the text wins.
func phoneLoginSecret(secret []byte) []byte {
	i := strings.IndexByte(string(secret), ':')
	if i <= 0 {
		return secret
	}
	login, password := strings.TrimSpace(string(secret[:i])), secret[i+1:]
	if !phoneLoginPattern.MatchString(login) {
		return secret
	}
	key := phoneKey(login)
	if key == "" {
		return secret
	}
	db, err := adminDB()
	if err != nil {
		return secret
	}
	ctx, cancel := dbCtx()
	defer cancel()

	var exists bool
	// Logins are stored with their scheme: "basic:alice".
	if db.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM auth WHERE scheme='basic' AND uname='basic:' || $1)`,
		strings.ToLower(login)).Scan(&exists) == nil && exists {
		return secret
	}
	rows, err := db.Query(ctx, `SELECT DISTINCT a.uname, c.done FROM credentials c
		JOIN auth a ON a.userid=c.userid AND a.scheme='basic'
		JOIN users u ON u.id=c.userid
		WHERE c.method='tel' AND c.deletedat IS NULL AND u.state=0
		AND RIGHT(regexp_replace(c.value, '\D', '', 'g'), 10)=$1`, key)
	if err != nil {
		logs.Warn.Println("login: phone lookup", err)
		return secret
	}
	defer rows.Close()
	var confirmed, pending []string
	for rows.Next() {
		var uname string
		var done bool
		if rows.Scan(&uname, &done) != nil {
			continue
		}
		if done {
			confirmed = append(confirmed, uname)
		} else {
			pending = append(pending, uname)
		}
	}
	// Only an unambiguous match is used: a confirmed phone first, else a single pending one.
	var uname string
	if len(confirmed) == 1 {
		uname = confirmed[0]
	} else if len(confirmed) == 0 && len(pending) == 1 {
		uname = pending[0]
	} else {
		return secret
	}
	return append([]byte(strings.TrimPrefix(uname, "basic:")+":"), password...)
}

// legacyPhoneExempt: accounts made while email was the required credential (a confirmed email
// and no phone at all) are not stopped at sign-in to confirm a phone; they can add one later.
func legacyPhoneExempt(uid types.Uid, missing []string) []string {
	if !slices.Contains(missing, "tel") {
		return missing
	}
	db, err := adminDB()
	if err != nil {
		return missing
	}
	ctx, cancel := dbCtx()
	defer cancel()
	var hasTel, hasEmail bool
	if db.QueryRow(ctx, `SELECT
		EXISTS (SELECT 1 FROM credentials WHERE userid=$1 AND method='tel' AND deletedat IS NULL),
		EXISTS (SELECT 1 FROM credentials WHERE userid=$1 AND method='email' AND done AND deletedat IS NULL)`,
		store.DecodeUid(uid)).Scan(&hasTel, &hasEmail) != nil || hasTel || !hasEmail {
		return missing
	}
	return slices.DeleteFunc(slices.Clone(missing), func(m string) bool { return m == "tel" })
}
