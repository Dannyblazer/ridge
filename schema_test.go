package main

import "testing"

func TestSchema(t *testing.T) {
	if _, err := loadConfig("ridge.yaml"); err != nil {
		t.Fatal(err)
	}
	if validate([]byte("base_url: http://x\nmax_rps: 0\nflows: []")) == nil {
		t.Fatal("bad config accepted")
	}
}
