package main

import "testing"

func TestMixed(t *testing.T) {
	if err := run(); err != nil {
		t.Fatal(err)
	}
}
