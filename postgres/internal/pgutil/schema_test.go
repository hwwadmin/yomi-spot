package pgutil

import "testing"

func TestSchema(t *testing.T) {
	if s, err := Schema("", "spot"); err != nil || s != "\"spot\"" {
		t.Fatal(s, err)
	}
	for _, name := range []string{"other.tbl", "quoted\"name", "1name", "x,y", "test;", "bad\x00"} {
		if _, err := Schema(name, "spot"); err == nil {
			t.Fatalf("accepted %q", name)
		}
	}
}
