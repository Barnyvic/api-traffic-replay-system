package config

import (
	"strings"
	"testing"
	"time"
)

func TestDefaultsAndValues(t *testing.T) {
	e := FromMap(map[string]string{"S": " hello ", "I": "7", "I64": "9000000000", "B": "true", "D": "45s"})

	if e.String("S", "x") != "hello" || e.String("MISSING", "x") != "x" {
		t.Error("String")
	}
	if e.Int("I", 1) != 7 || e.Int("MISSING", 1) != 1 {
		t.Error("Int")
	}
	if e.Int64("I64", 1) != 9_000_000_000 || e.Int64("MISSING", 5) != 5 {
		t.Error("Int64")
	}
	if !e.Bool("B", false) || e.Bool("MISSING", true) != true {
		t.Error("Bool")
	}
	if e.Duration("D", time.Second) != 45*time.Second || e.Duration("MISSING", time.Second) != time.Second {
		t.Error("Duration")
	}
	if e.Err() != nil {
		t.Fatalf("unexpected error: %v", e.Err())
	}
}

func TestBlankValuesCountAsUnset(t *testing.T) {
	e := FromMap(map[string]string{"A": "   ", "B": ""})
	if e.String("A", "fallback") != "fallback" || e.Int("B", 3) != 3 {
		t.Fatal("blank must fall back to the default")
	}
	e.Required("A")
	if e.Err() == nil {
		t.Fatal("a blank required value is missing")
	}
}

func TestAllProblemsAreReportedTogether(t *testing.T) {
	e := FromMap(map[string]string{"I": "abc", "B": "maybe", "D": "-5s", "I64": "1.5"})
	e.Required("NEEDED")
	e.Int("I", 0)
	e.Bool("B", false)
	e.Duration("D", time.Second)
	e.Int64("I64", 0)

	err := e.Err()
	if err == nil {
		t.Fatal("expected an error")
	}
	for _, want := range []string{"NEEDED is required", "I must be an integer", "B must be true or false", "D must be a positive duration", "I64 must be an integer"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("missing %q in %q", want, err)
		}
	}
}

func TestDurationMustBePositive(t *testing.T) {
	for _, v := range []string{"0s", "-1m", "soon", "10"} {
		e := FromMap(map[string]string{"D": v})
		e.Duration("D", time.Second)
		if e.Err() == nil {
			t.Errorf("%q should be rejected", v)
		}
	}
}

func TestFromOS(t *testing.T) {
	t.Setenv("REPLAYFLOW_CONFIG_TEST", "from-os")
	if got := FromOS().String("REPLAYFLOW_CONFIG_TEST", ""); got != "from-os" {
		t.Fatalf("got %q", got)
	}
}
