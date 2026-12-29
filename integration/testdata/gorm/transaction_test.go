package reports

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"github.com/hwwadmin/yomi-spot/protocol"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// Only the host knows GORM. Clone the statement before binding the borrowed transaction.
// Use this session for every projection write. Never close, commit or retain the borrowed tx.
func inTransaction(ctx context.Context, db *gorm.DB, tx *sql.Tx) *gorm.DB {
	local := db.Session(&gorm.Session{NewDB: true, Context: ctx, SkipDefaultTransaction: true})
	local.Statement.ConnPool = tx
	return local
}

func TestReports(t *testing.T) {
	ctx := t.Context()
	db, err := gorm.Open(postgres.Open(os.Getenv("YOMI_SPOT_TEST_DSN")))
	if err != nil {
		t.Fatal(err)
	}
	conn, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	name := "reports_" + strings.ToLower(protocol.NewID())
	b := pgqueue.Binding{DB: conn, Schema: name}
	if _, err = conn.Exec("CREATE SCHEMA " + name); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := conn.Exec("DROP SCHEMA " + name + " CASCADE"); err != nil {
			t.Error(err)
		}
	}()
	if err = pgqueue.Migrate(ctx, b); err != nil {
		t.Fatal(err)
	}
	if _, err = conn.Exec("CREATE TABLE " + name + ".reports(id text PRIMARY KEY, revision int); CREATE TABLE " + name + ".audit(id text PRIMARY KEY); INSERT INTO " + name + ".reports VALUES ('demo',1)"); err != nil {
		t.Fatal(err)
	}
	scope, err := pgqueue.Scope(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	q := protocol.QueueRef{Pool: protocol.Pool{Namespace: "examples", Name: "report"}, Scope: scope}
	m, err := pgqueue.OpenTableManager(ctx, b, q)
	if err != nil {
		t.Fatal(err)
	}
	for _, rev := range []int{99, 1} {
		round, err := m.Restart(ctx, "demo", 1, func(ctx context.Context, tx *sql.Tx) (sql.Result, error) {
			g := inTransaction(ctx, db, tx)
			if err := g.Exec("INSERT INTO "+name+".audit VALUES (?)", "demo").Error; err != nil {
				return nil, err
			}
			res := g.Exec("UPDATE "+name+".reports SET revision=revision+1 WHERE id='demo' AND revision=?", rev)
			return pgqueue.Affected(res.RowsAffected, res.Error)
		})
		if rev == 99 && (!errors.Is(err, pgqueue.ErrConflict) || round != 0) || rev == 1 && (err != nil || round != 2) {
			t.Fatal(rev, round, err)
		}
		var audit, current int
		if err := db.Raw("SELECT count(*) FROM " + name + ".audit").Row().Scan(&audit); err != nil {
			t.Fatal(err)
		}
		if err := conn.QueryRow("SELECT revision FROM " + name + ".reports").Scan(&current); err != nil {
			t.Fatal(err)
		}
		status, err := m.Inspect(ctx, "demo")
		if err != nil || status.Recorded != (rev == 1) || audit != int(round/2) || current != audit+1 {
			t.Fatal(audit, current, status, err)
		}
	}
}
