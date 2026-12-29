package pghost

import (
	"github.com/hwwadmin/yomi-spot/postgres/pgqueue"
	"testing"
)

func TestInvalidPreparation(t *testing.T) {
	var p Prepared
	if p.Validate() == nil {
		t.Fatal("empty configuration")
	}
	if _, err := p.Apply(t.Context(), nil); err == nil {
		t.Fatal("nil controller")
	}
	c := Config{}
	c.Pool.Routing.Queue.Pool.Name = "unexpected"
	if _, err := PrepareMapped(t.Context(), c, pgqueue.Table{}, pgqueue.Mapping[int, int]{}); err == nil || err.Error() != "conflicting pool and table routes" {
		t.Fatal(err)
	}
}
