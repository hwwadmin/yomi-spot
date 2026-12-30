package pgstate

import (
	"context"
	"encoding/json"

	"github.com/hwwadmin/yomi-spot/protocol"
	"github.com/hwwadmin/yomi-spot/state"
)

var _ state.SessionArchive = (*store)(nil)

func (s *store) ResidentBootUsed(ctx context.Context, w protocol.WorkerID, boot string) (bool, error) {
	if w.Source != protocol.Resident || boot == "" {
		return false, ErrConflict
	}
	ctx, cancel := context.WithTimeout(ctx, s.TransactionTimeout)
	defer cancel()
	var used bool
	err := s.DB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM `+s.schema+`.pool_records
	WHERE namespace=$1 AND pool=$2 AND kind='session' AND id#>>'{Worker,Source}'='resident'
	AND id#>>'{Worker,ID}'=$3 AND id->>'BootID'<>'' AND id->>'BootID'=$4)`, w.Pool.Namespace, w.Pool.Name, w.ID, boot).Scan(&used)
	return used, err
}

// ArchivedSessions 按原登记顺序倒序翻页，游标不依赖归档时刻或客户端时钟。
func (s *store) ArchivedSessions(ctx context.Context, p protocol.Pool, before int64, limit int) (state.SessionPage, error) {
	if p.Namespace == "" || p.Name == "" || before < 0 || limit < 1 || limit > 500 {
		return state.SessionPage{}, ErrConflict
	}
	ctx, cancel := context.WithTimeout(ctx, s.TransactionTimeout)
	defer cancel()
	rows, err := s.DB.QueryContext(ctx, `SELECT seq,body,archived_at FROM `+s.schema+`.pool_records
	WHERE namespace=$1 AND pool=$2 AND archived_at IS NOT NULL AND ($3::bigint=0 OR seq<$3)
	ORDER BY seq DESC LIMIT $4`, p.Namespace, p.Name, before, limit+1)
	if err != nil {
		return state.SessionPage{}, err
	}
	defer rows.Close()
	var page state.SessionPage
	var cursor int64
	for rows.Next() {
		if len(page.Rows) == limit {
			page.Next = cursor
			break
		}
		var item state.ArchivedSession
		var data []byte
		if err := rows.Scan(&cursor, &data, &item.ArchivedAt); err != nil {
			return state.SessionPage{}, err
		}
		if err := json.Unmarshal(data, &item.Session); err != nil {
			return state.SessionPage{}, err
		}
		page.Rows = append(page.Rows, item)
	}
	return page, rows.Err()
}
