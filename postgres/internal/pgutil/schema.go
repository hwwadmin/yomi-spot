// Package pgutil 只处理两个存储共用的 schema 名和迁移事务。
package pgutil

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"io/fs"
	"regexp"
	"strings"
)

var identifier = regexp.MustCompile("^[a-zA-Z_][a-zA-Z0-9_]{0,62}$")

func Schema(name, def string) (string, error) {
	if name == "" {
		name = def
	}
	if !identifier.MatchString(name) {
		return "", errors.New("invalid postgres schema")
	}
	return `"` + name + `"`, nil
}

// Migrate 每个组件独立记录版本。版本与 DDL 一起提交，重复启动只执行新的文件。
func Migrate(ctx context.Context, db *sql.DB, schema, component string, files embed.FS) error {
	if db == nil {
		return errors.New("missing database")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtext($1))", schema); err != nil {
		return err
	}
	table := schema + "." + component + "_migrations"
	if _, err = tx.ExecContext(ctx, "CREATE SCHEMA IF NOT EXISTS "+schema+"; CREATE TABLE IF NOT EXISTS "+table+" (version text PRIMARY KEY, installed_at timestamptz NOT NULL DEFAULT clock_timestamp())"); err != nil {
		return err
	}
	names, err := fs.Glob(files, "migrations/*.sql")
	if err != nil {
		return err
	}
	for _, name := range names {
		r, err := tx.ExecContext(ctx, "INSERT INTO "+table+"(version) VALUES ($1) ON CONFLICT DO NOTHING", name)
		if err != nil {
			return err
		}
		if n, _ := r.RowsAffected(); n == 0 {
			continue
		}
		data, err := files.ReadFile(name)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, strings.ReplaceAll(string(data), "@schema@", schema)); err != nil {
			return err
		}
	}
	return tx.Commit()
}
