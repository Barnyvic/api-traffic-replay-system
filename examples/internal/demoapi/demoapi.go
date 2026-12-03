package demoapi

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Variant string

const (
	Source Variant = "source"
	Target Variant = "target"
)

const (
	maxBodyBytes = 1 << 20
	maxSlow      = 10 * time.Second
)

func New(v Variant) http.Handler {
	a := &api{variant: v, now: time.Now}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "variant": string(v)})
	})
	mux.HandleFunc("GET /users/{id}", a.getUser)
	mux.HandleFunc("POST /payments", a.createPayment)
	mux.HandleFunc("GET /slow", a.slow)
	mux.HandleFunc("GET /error", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "simulated upstream failure"})
	})
	return mux
}

type api struct {
	variant Variant
	now     func() time.Time
}

func (a *api) getUser(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	n, err := strconv.Atoi(id)
	if err != nil || n < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id must be a non-negative integer"})
		return
	}
	if n == 0 {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "user not found"})
		return
	}
	user := map[string]any{
		"id":          n,
		"name":        "User " + id,
		"email":       "user" + id + "@example.com",
		"requestedAt": a.now().UTC().Format(time.RFC3339Nano),
	}
	if a.variant == Target {
		user["tier"] = "standard" // a field the source API does not return
	}
	writeJSON(w, http.StatusOK, user)
}

type paymentRequest struct {
	AccountID string  `json:"accountId"`
	Amount    float64 `json:"amount"`
	Currency  string  `json:"currency"`
	Pin       string  `json:"pin"`
}

func (a *api) createPayment(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBodyBytes)
	var req paymentRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "body too large"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "malformed JSON body"})
		return
	}
	switch {
	case strings.TrimSpace(req.AccountID) == "":
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "accountId is required"})
		return
	case req.Amount <= 0:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "amount must be greater than zero"})
		return
	case len(req.Currency) != 3:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "currency must be a 3-letter code"})
		return
	}

	status := "ACCEPTED"
	if a.variant == Target {
		status = "PENDING_REVIEW" // a changed value for the comparison engine to find
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"id":        "pay_" + randomHex(8),
		"accountId": req.AccountID,
		"amount":    req.Amount,
		"currency":  strings.ToUpper(req.Currency),
		"status":    status,
		"createdAt": a.now().UTC().Format(time.RFC3339Nano),
	})
}

func (a *api) slow(w http.ResponseWriter, r *http.Request) {
	ms, err := strconv.Atoi(r.URL.Query().Get("ms"))
	if err != nil || ms < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "ms must be a non-negative integer"})
		return
	}
	d := time.Duration(ms) * time.Millisecond
	if d > maxSlow {
		d = maxSlow
	}
	select {
	case <-time.After(d):
		writeJSON(w, http.StatusOK, map[string]any{"sleptMs": d.Milliseconds()})
	case <-r.Context().Done():
		// client gave up (e.g. a replay timeout); nothing to write
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
