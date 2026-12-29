package task

import (
	"github.com/hwwadmin/yomi-spot/protocol"
	"testing"
)

type rawCodec struct{}

func (rawCodec) Encode(s string) ([]byte, error) { return []byte(s), nil }
func (rawCodec) Decode(b []byte) (string, error) { return string(b), nil }

type scopedOnly struct{}

func (scopedOnly) Scope() protocol.QueueScope { return "db" }

func TestCodecDefaultsAndSchedulerFor(t *testing.T) {
	for _, c := range []Codec[string]{nil, rawCodec{}} {
		b, err := Encode(c, "hi")
		if err != nil || c == nil && string(b) != `"hi"` || c != nil && string(b) != "hi" {
			t.Fatal(string(b), err)
		}
		v, err := Decode(c, b)
		if err != nil || v != "hi" {
			t.Fatal(v, err)
		}
	}
	if _, err := Decode[int](nil, []byte("bad")); err == nil {
		t.Fatal("bad json")
	}
	s, err := SchedulerFor(scopedOnly{})
	if err != nil || s != (Scheduler{}) {
		t.Fatal(s, err)
	}
	if _, err = SchedulerFor(nil); err == nil {
		t.Fatal("nil scope")
	}
}
