package demoapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func do(t *testing.T, h http.Handler, method, path, body string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec, out
}

func TestUsers(t *testing.T) {
	src, tgt := New(Source), New(Target)

	rec, user := do(t, src, "GET", "/users/42", "")
	if rec.Code != 200 || user["name"] != "User 42" || user["email"] != "user42@example.com" {
		t.Fatalf("source user = %d %v", rec.Code, user)
	}
	if _, ok := user["tier"]; ok {
		t.Fatal("source must not return the target-only tier field")
	}
	if _, err := time.Parse(time.RFC3339Nano, user["requestedAt"].(string)); err != nil {
		t.Fatalf("requestedAt is not RFC3339: %v", err)
	}

	_, tuser := do(t, tgt, "GET", "/users/42", "")
	if tuser["tier"] != "standard" {
		t.Fatalf("target must add tier=standard, got %v", tuser)
	}

	for path, want := range map[string]int{"/users/0": 404, "/users/abc": 400, "/users/-1": 400} {
		if rec, _ := do(t, src, "GET", path, ""); rec.Code != want {
			t.Errorf("GET %s = %d, want %d", path, rec.Code, want)
		}
	}
}

func TestPayments(t *testing.T) {
	body := `{"accountId":"acc_1","amount":2500.5,"currency":"ngn"}`

	rec, p := do(t, New(Source), "POST", "/payments", body)
	if rec.Code != 201 || p["status"] != "ACCEPTED" || p["currency"] != "NGN" || !strings.HasPrefix(p["id"].(string), "pay_") {
		t.Fatalf("source payment = %d %v", rec.Code, p)
	}
	_, tp := do(t, New(Target), "POST", "/payments", body)
	if tp["status"] != "PENDING_REVIEW" {
		t.Fatalf("target status = %v", tp["status"])
	}

	_, a := do(t, New(Source), "POST", "/payments", body)
	_, b := do(t, New(Source), "POST", "/payments", body)
	if a["id"] == b["id"] {
		t.Fatal("payment ids must be unique (they are the dynamic field comparisons must ignore)")
	}
}

func TestPaymentAcceptsAnOptionalPin(t *testing.T) {
	rec, _ := do(t, New(Source), "POST", "/payments", `{"accountId":"a","amount":1,"currency":"NGN","pin":"1234"}`)
	if rec.Code != 201 {
		t.Fatalf("a payment with a pin = %d, want 201", rec.Code)
	}
}

func TestPaymentValidation(t *testing.T) {
	h := New(Source)
	cases := map[string]string{
		"malformed":       `{"accountId":`,
		"unknown field":   `{"accountId":"a","amount":1,"currency":"NGN","nickname":"x"}`,
		"missing account": `{"amount":1,"currency":"NGN"}`,
		"zero amount":     `{"accountId":"a","amount":0,"currency":"NGN"}`,
		"negative amount": `{"accountId":"a","amount":-5,"currency":"NGN"}`,
		"bad currency":    `{"accountId":"a","amount":1,"currency":"NAIRA"}`,
		"empty body":      ``,
	}
	for name, body := range cases {
		if rec, _ := do(t, h, "POST", "/payments", body); rec.Code != 400 {
			t.Errorf("%s: got %d, want 400", name, rec.Code)
		}
	}
}

func TestPaymentBodyTooLarge(t *testing.T) {
	big := `{"accountId":"` + strings.Repeat("a", 2<<20) + `","amount":1,"currency":"NGN"}`
	if rec, _ := do(t, New(Source), "POST", "/payments", big); rec.Code != 413 {
		t.Fatalf("oversized body = %d, want 413", rec.Code)
	}
}

func TestErrorAndHealth(t *testing.T) {
	if rec, _ := do(t, New(Source), "GET", "/error", ""); rec.Code != 500 {
		t.Fatalf("/error = %d", rec.Code)
	}
	rec, h := do(t, New(Target), "GET", "/healthz", "")
	if rec.Code != 200 || h["variant"] != "target" {
		t.Fatalf("healthz = %d %v", rec.Code, h)
	}
	if rec, _ := do(t, New(Source), "POST", "/users/1", ""); rec.Code != 405 {
		t.Fatalf("wrong method = %d, want 405", rec.Code)
	}
}

func TestSlow(t *testing.T) {
	h := New(Source)
	if rec, out := do(t, h, "GET", "/slow?ms=20", ""); rec.Code != 200 || out["sleptMs"] != float64(20) {
		t.Fatalf("slow = %d %v", rec.Code, out)
	}
	if rec, _ := do(t, h, "GET", "/slow?ms=x", ""); rec.Code != 400 {
		t.Fatalf("bad ms = %d", rec.Code)
	}
}

func TestSlowStopsWhenClientGivesUp(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	req := httptest.NewRequest("GET", "/slow?ms=5000", nil).WithContext(ctx)
	rec := httptest.NewRecorder()

	start := time.Now()
	New(Source).ServeHTTP(rec, req)

	if time.Since(start) > 2*time.Second {
		t.Fatal("handler kept sleeping after the client's context was cancelled (replay timeouts would hang)")
	}
}
