package main

import (
	"strings"
	"testing"
)

func TestCount_SeparatesTopLevelAndSubtests(t *testing.T) {
	in := strings.Join([]string{
		`{"Action":"start","Package":"p"}`,
		`{"Action":"run","Package":"p","Test":"TestA"}`,
		`{"Action":"run","Package":"p","Test":"TestA/one"}`,
		`{"Action":"pass","Package":"p","Test":"TestA/one"}`,
		`{"Action":"run","Package":"p","Test":"TestA/two"}`,
		`{"Action":"skip","Package":"p","Test":"TestA/two"}`,
		`{"Action":"pass","Package":"p","Test":"TestA"}`,
		`{"Action":"run","Package":"p","Test":"TestB"}`,
		`{"Action":"fail","Package":"p","Test":"TestB"}`,
		`{"Action":"pass","Package":"p"}`,
		`not json is ignored`,
	}, "\n")
	got, err := Count(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	want := Tally{
		TopLevel: Counts{Run: 2, Pass: 1, Fail: 1},
		Subtests: Counts{Run: 2, Pass: 1, Skip: 1},
	}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
