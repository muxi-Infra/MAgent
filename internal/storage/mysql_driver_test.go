package storage

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"maps"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// 只解释 DAO 使用的 SQL 子集。列名、主键、唯一键和自增列来自实际 DDL。
// 每个连接独立暂存事务写集，FOR UPDATE 和写操作持有主键行锁直到提交或回滚。
type testDatabase struct {
	mu              sync.Mutex
	tables          map[string]*testTable
	locks           map[rowID]chan struct{}
	creates         int
	commits         int
	rollbacks       int
	duplicates      int
	deadlocksLeft   int
	changedRowsOnly bool
	waiting         chan rowID
}

type testRow map[string]driver.Value
type rowID struct{ table, key string }
type testTable struct {
	name       string
	columns    map[string]bool
	collations map[string]string
	keys       [][]string
	auto       string
	seq        int64
	rows       map[string]testRow
}

type testConn struct {
	db *testDatabase
	tx *testTx
}

type testTx struct {
	conn   *testConn
	writes map[rowID]testRow
	held   map[rowID]bool
}

func newTestDatabase() (*sql.DB, *testDatabase) {
	d := &testDatabase{tables: make(map[string]*testTable), locks: make(map[rowID]chan struct{})}
	return sql.OpenDB(d), d
}
func (d *testDatabase) Driver() driver.Driver                        { return d }
func (d *testDatabase) Open(string) (driver.Conn, error)             { return &testConn{db: d}, nil }
func (d *testDatabase) Connect(context.Context) (driver.Conn, error) { return d.Open("") }
func (*testConn) Close() error                                       { return nil }
func (*testConn) Prepare(string) (driver.Stmt, error)                { return nil, errors.New("unexpected Prepare") }
func (c *testConn) Begin() (driver.Tx, error) {
	c.tx = &testTx{conn: c, writes: make(map[rowID]testRow), held: make(map[rowID]bool)}
	return c.tx, nil
}
func (tx *testTx) Commit() error   { return tx.finish(true) }
func (tx *testTx) Rollback() error { return tx.finish(false) }
func (tx *testTx) finish(commit bool) error {
	db := tx.conn.db
	db.mu.Lock()
	defer db.mu.Unlock()
	if commit {
		db.commits++
		for id, row := range tx.writes {
			db.tables[id.table].write(id.key, row)
		}
	} else {
		db.rollbacks++
	}
	for id := range tx.held {
		close(db.locks[id])
		delete(db.locks, id)
	}
	tx.conn.tx = nil
	return nil
}

// 调用者持有 db.mu；等待其他事务释放该行时，其他连接仍可以读写不同的行。
func (c *testConn) lock(ctx context.Context, id rowID) error {
	if c.tx != nil && c.tx.held[id] {
		return nil
	}
	for c.db.locks[id] != nil {
		done := c.db.locks[id]
		select {
		case c.db.waiting <- id:
		default:
		}
		c.db.mu.Unlock()
		select {
		case <-ctx.Done():
			c.db.mu.Lock()
			return ctx.Err()
		case <-done:
			c.db.mu.Lock()
		}
	}
	if c.tx != nil {
		c.db.locks[id] = make(chan struct{})
		c.tx.held[id] = true
	}
	return nil
}

func (t *testTable) write(key string, row testRow) {
	if row == nil {
		delete(t.rows, key)
	} else {
		t.rows[key] = row
	}
}

func (c *testConn) write(id rowID, row testRow) {
	if c.tx != nil {
		c.tx.writes[id] = row
	} else {
		c.db.tables[id.table].write(id.key, row)
	}
}

func (c *testConn) visible(t *testTable) map[string]testRow {
	rows := maps.Clone(t.rows)
	if c.tx != nil {
		for id, row := range c.tx.writes {
			if id.table == t.name {
				if row == nil {
					delete(rows, id.key)
				} else {
					rows[id.key] = row
				}
			}
		}
	}
	return rows
}

func splitNames(list string) []string {
	fields := strings.Split(list, ",")
	for i := range fields {
		fields[i] = strings.TrimSpace(fields[i])
	}
	return fields
}

var collateSQL = regexp.MustCompile(`(?i)\bCOLLATE\s*=?\s*(\w+)`)

func (d *testDatabase) create(ddl string) error {
	d.creates++
	name := strings.Fields(ddl)[5]
	if d.tables[name] != nil {
		return nil
	}
	t := &testTable{name: name, columns: map[string]bool{}, collations: map[string]string{}, rows: map[string]testRow{}}
	var tableCollation string
	if m := collateSQL.FindStringSubmatch(ddl[strings.LastIndexByte(ddl, ')')+1:]); m != nil {
		tableCollation = m[1]
	}
	for line := range strings.Lines(ddl) {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "PRIMARY KEY"), strings.HasPrefix(line, "UNIQUE KEY"):
			t.keys = append(t.keys, splitNames(line[strings.IndexByte(line, '(')+1:strings.LastIndexByte(line, ')')]))
		case strings.HasPrefix(line, "KEY "), strings.HasPrefix(line, "CHECK "), strings.HasPrefix(line, ")"),
			strings.HasPrefix(line, "CREATE "), line == "":
			continue
		default:
			name := strings.Fields(line)[0]
			t.columns[name] = true
			if m := collateSQL.FindStringSubmatch(line); m != nil {
				t.collations[name] = m[1]
			} else if strings.Contains(line, "CHAR(") || strings.Contains(line, "TEXT") {
				t.collations[name] = tableCollation
			}
			if strings.Contains(line, "PRIMARY KEY") {
				t.keys = append(t.keys, []string{name})
			}
			if strings.Contains(line, "AUTO_INCREMENT") {
				t.auto = name
			}
		}
	}
	if len(t.keys) == 0 {
		return fmt.Errorf("missing primary key for %s", name)
	}
	d.tables[name] = t
	return nil
}

func rowKey(row testRow, columns []string) string {
	var buf strings.Builder
	for _, col := range columns {
		fmt.Fprintf(&buf, "%q/", fmt.Sprint(row[col]))
	}
	return buf.String()
}

func (c *testConn) unique(t *testTable, id rowID, row testRow) error {
	for key, existing := range c.visible(t) {
		if key == id.key {
			continue
		}
		for _, index := range t.keys[1:] {
			if rowKey(existing, index) == rowKey(row, index) {
				return c.duplicate()
			}
		}
	}
	return nil
}

func (c *testConn) duplicate() error {
	c.db.duplicates++
	return &mysqldriver.MySQLError{Number: 1062, Message: "duplicate key"}
}

type testResult struct{ lastID, affected int64 }

func (r testResult) RowsAffected() (int64, error) { return r.affected, nil }
func (r testResult) LastInsertId() (int64, error) { return r.lastID, nil }

var (
	insertSQL = regexp.MustCompile(`^INSERT INTO (\w+) \(([^)]+)\) VALUES \(([?, ]+)\)(?: ON DUPLICATE KEY UPDATE (.+))?$`)
	updateSQL = regexp.MustCompile(`^(?:UPDATE|DELETE FROM) (\w+)(?: SET (.+))? WHERE (.+)$`)
	selectSQL = regexp.MustCompile(`^SELECT (.+?) FROM (\w+)(?: WHERE (.+?))?(?: ORDER BY (.+?))?( LIMIT \? OFFSET \?)?( FOR UPDATE)?$`)
)

func sqlText(q string) string {
	return strings.Join(strings.Fields(q), " ")
}

func (c *testConn) ExecContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Result, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	if strings.HasPrefix(q, "CREATE TABLE IF NOT EXISTS ") {
		return testResult{}, c.db.create(q)
	}
	if strings.HasPrefix(q, "ALTER TABLE ") {
		fields := strings.Fields(q)
		if len(fields) == 6 && strings.EqualFold(fields[3], "DROP") && strings.EqualFold(fields[4], "COLUMN") {
			if t := c.db.tables[fields[2]]; t != nil {
				delete(t.columns, fields[5])
				delete(t.collations, fields[5])
				return testResult{affected: 1}, nil
			}
		}
		return nil, fmt.Errorf("unsupported alter: %s", q)
	}
	q = sqlText(q)
	if strings.Count(q, "?") != len(args) {
		return nil, fmt.Errorf("wrong placeholder count: %s", q)
	}
	if m := insertSQL.FindStringSubmatch(q); m != nil {
		if m[1] == "platform_daily_usage" && c.db.deadlocksLeft > 0 {
			c.db.deadlocksLeft--
			return nil, &mysqldriver.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"}
		}
		return c.insert(ctx, c.db.tables[m[1]], splitNames(m[2]), args, m[4])
	}
	if m := updateSQL.FindStringSubmatch(q); m != nil {
		return c.modify(ctx, c.db.tables[m[1]], m[2], m[3], args)
	}
	return nil, fmt.Errorf("unsupported exec: %s", q)
}

func (c *testConn) insert(ctx context.Context, t *testTable, cols []string, args []driver.NamedValue, upsert string) (driver.Result, error) {
	var updates []string
	if upsert != "" {
		updates = splitNames(upsert)
	}
	if t == nil || len(cols)+len(updates) != len(args) {
		return nil, errors.New("invalid insert")
	}
	row := testRow{}
	for i, col := range cols {
		if !t.columns[col] {
			return nil, fmt.Errorf("unknown insert column %s", col)
		}
		row[col] = args[i].Value
	}
	if t.auto != "" {
		t.seq++
		row[t.auto] = t.seq
	}
	id := rowID{t.name, rowKey(row, t.keys[0])}
	if err := c.lock(ctx, id); err != nil {
		return nil, err
	}
	result := testResult{lastID: t.seq, affected: 1}
	if old := c.visible(t)[id.key]; old != nil {
		if upsert == "" {
			return nil, c.duplicate()
		}
		merged := maps.Clone(old)
		for i, part := range updates {
			col, expr, _ := strings.Cut(part, " = ")
			if !t.columns[col] {
				return nil, fmt.Errorf("unknown upsert column %s", col)
			}
			value := args[len(cols)+i].Value
			switch expr {
			case "?":
				merged[col] = value
			case col + " + ?":
				merged[col] = old[col].(int64) + value.(int64)
			default:
				return nil, fmt.Errorf("unsupported upsert %s", part)
			}
		}
		row = merged
		result.affected = 2
	}
	if err := c.unique(t, id, row); err != nil {
		return nil, err
	}
	c.write(id, row)
	return result, nil
}

type condition struct {
	column, op string
	value      driver.Value
}

func parseConditions(t *testTable, parts []string, args []driver.NamedValue) ([]condition, error) {
	var conditions []condition
	for _, part := range parts {
		if part == "" {
			continue
		}
		f := strings.Fields(part)
		if len(f) != 3 || !t.columns[f[0]] || (f[1] != "=" && f[1] != "<") {
			return nil, fmt.Errorf("invalid clause: %s", part)
		}
		var v driver.Value
		switch {
		case f[2] == "?" && len(args) > 0:
			v, args = args[0].Value, args[1:]
		case strings.HasPrefix(f[2], "'"):
			v = strings.Trim(f[2], "'")
		default:
			return nil, fmt.Errorf("unsupported value: %s", part)
		}
		conditions = append(conditions, condition{f[0], f[1], v})
	}
	if len(args) != 0 {
		return nil, errors.New("unused arguments")
	}
	return conditions, nil
}

func matches(row testRow, filters []condition) bool {
	for _, f := range filters {
		v := row[f.column]
		if f.op == "=" && v != f.value || f.op == "<" && !v.(time.Time).Before(f.value.(time.Time)) {
			return false
		}
	}
	return true
}

// 锁等待结束后重新检查最新已提交行，避免基于旧值执行 PATCH。
func (c *testConn) filtered(ctx context.Context, t *testTable, where string, args []driver.NamedValue, lock bool) (map[string]testRow, error) {
	filters, err := parseConditions(t, strings.Split(where, " AND "), args)
	if err != nil {
		return nil, err
	}
	result := map[string]testRow{}
	for key, row := range c.visible(t) {
		if !matches(row, filters) {
			continue
		}
		if lock {
			if err := c.lock(ctx, rowID{t.name, key}); err != nil {
				return nil, err
			}
			row = c.visible(t)[key]
			if row == nil || !matches(row, filters) {
				continue
			}
		}
		result[key] = row
	}
	return result, nil
}

func (c *testConn) modify(ctx context.Context, t *testTable, set, where string, args []driver.NamedValue) (driver.Result, error) {
	n := strings.Count(set, "?")
	assignments, err := parseConditions(t, splitNames(set), args[:n])
	if err != nil {
		return nil, err
	}
	rows, err := c.filtered(ctx, t, where, args[n:], true)
	if err != nil {
		return nil, err
	}
	affected := len(rows)
	for key, row := range rows {
		id := rowID{t.name, key}
		if set == "" {
			c.write(id, nil)
			continue
		}
		updated := maps.Clone(row)
		for _, a := range assignments {
			updated[a.column] = a.value
		}
		if c.db.changedRowsOnly && maps.Equal(row, updated) {
			affected--
			continue
		}
		if err := c.unique(t, id, updated); err != nil {
			return nil, err
		}
		c.write(id, updated)
	}
	return driver.RowsAffected(affected), nil
}

type testRows struct {
	columns []string
	rows    []testRow
}

func (r *testRows) Columns() []string { return r.columns }
func (*testRows) Close() error        { return nil }
func (r *testRows) Next(dst []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	for i, col := range r.columns {
		dst[i] = r.rows[0][col]
	}
	r.rows = r.rows[1:]
	return nil
}

func compareValues(a, b driver.Value) int {
	switch x := a.(type) {
	case time.Time:
		return x.Compare(b.(time.Time))
	case int64:
		return cmp.Compare(x, b.(int64))
	default:
		return cmp.Compare(a.(string), b.(string))
	}
}

func (c *testConn) QueryContext(ctx context.Context, q string, args []driver.NamedValue) (driver.Rows, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	q = sqlText(q)
	const metadataPrefix = "SELECT TABLE_NAME, COLUMN_NAME, COLLATION_NAME FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND "
	if strings.HasPrefix(q, metadataPrefix) {
		rest := strings.TrimPrefix(q, metadataPrefix)
		if strings.Contains(rest, "IN (") {
			return nil, errors.New("tuple IN on information_schema.COLUMNS breaks MySQL 5.7")
		}
		const cond = "TABLE_NAME = ? AND COLUMN_NAME = ?"
		if len(args) == 0 || len(args)%2 != 0 || strings.Count(rest, cond)*2 != len(args) {
			return nil, errors.New("invalid information_schema column predicates")
		}
		result := &testRows{columns: []string{"TABLE_NAME", "COLUMN_NAME", "COLLATION_NAME"}}
		for i := 0; i < len(args); i += 2 {
			table, column := args[i].Value.(string), args[i+1].Value.(string)
			if t := c.db.tables[table]; t != nil && t.columns[column] {
				result.rows = append(result.rows, testRow{
					"TABLE_NAME": table, "COLUMN_NAME": column, "COLLATION_NAME": t.collations[column],
				})
			}
		}
		return result, nil
	}
	m := selectSQL.FindStringSubmatch(q)
	if m == nil || strings.Count(q, "?") != len(args) || c.db.tables[m[2]] == nil {
		return nil, fmt.Errorf("unsupported query: %s", q)
	}
	t := c.db.tables[m[2]]
	var limit, offset int
	if m[5] != "" {
		i := len(args) - 2
		limit, offset = int(args[i].Value.(int64)), int(args[i+1].Value.(int64))
		args = args[:i]
	}
	if m[6] != "" && c.tx == nil {
		return nil, errors.New("FOR UPDATE outside transaction")
	}
	rows, err := c.filtered(ctx, t, m[3], args, m[6] != "")
	if err != nil {
		return nil, err
	}
	result := &testRows{columns: splitNames(m[1])}
	if m[1] == "COUNT(*)" {
		result.rows = []testRow{{"COUNT(*)": int64(len(rows))}}
		return result, nil
	}
	for _, col := range result.columns {
		if !t.columns[col] {
			return nil, fmt.Errorf("unknown column %s", col)
		}
	}
	result.rows = slices.Collect(maps.Values(rows))
	if m[4] != "" {
		order := splitNames(m[4])
		slices.SortFunc(result.rows, func(a, b testRow) int {
			for _, part := range order {
				col, dir, _ := strings.Cut(part, " ")
				if diff := compareValues(a[col], b[col]); diff != 0 {
					if dir == "DESC" {
						return -diff
					}
					return diff
				}
			}
			return 0
		})
	}
	if m[5] != "" {
		result.rows = result.rows[min(offset, len(result.rows)):]
		result.rows = result.rows[:min(len(result.rows), limit)]
	}
	return result, nil
}
