package main

import (
	"embed"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"time"

	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/types"
)

//go:embed web
var webFS embed.FS

// ── API types ─────────────────────────────────────────────────────────────────

type StateResponse struct {
	Symbol        string      `json:"symbol"`
	Spread        float64     `json:"spread"`
	OrderSize     string      `json:"orderSize"`
	MinProfitRate float64     `json:"minProfitRate"`
	Mid           float64     `json:"mid"`
	Long          PositionLeg `json:"long"`
	Short         PositionLeg `json:"short"`
	UpdatedAt     time.Time   `json:"updatedAt"`
	Events        []Event     `json:"events"`
	Configured    bool        `json:"configured"`
	Running       bool        `json:"running"`
}

// ConfigRequest is shared between the HTTP handler and applyConfig().
type ConfigRequest struct {
	APIKey        string  `json:"apiKey"`
	SecretKey     string  `json:"secretKey"` // empty = keep existing
	Symbol        string  `json:"symbol"`
	Spread        float64 `json:"spread"`
	OrderSize     string  `json:"orderSize"`
	MinProfitRate float64 `json:"minProfitRate"`
}

type ConfigResponse struct {
	APIKey        string  `json:"apiKey"`
	HasSecret     bool    `json:"hasSecret"`
	Symbol        string  `json:"symbol"`
	Spread        float64 `json:"spread"`
	OrderSize     string  `json:"orderSize"`
	MinProfitRate float64 `json:"minProfitRate"`
	Configured    bool    `json:"configured"`
}

// ── server ────────────────────────────────────────────────────────────────────

func (b *Bot) startServer(addr string) {
	sub, err := fs.Sub(webFS, "web")
	if err != nil {
		slog.Error("embed sub failed", "err", err)
		return
	}

	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.FS(sub)))
	mux.HandleFunc("/api/state", b.handleState)
	mux.HandleFunc("/api/config", b.handleConfig)
	mux.HandleFunc("/api/start", b.handleStart)
	mux.HandleFunc("/api/stop", b.handleStop)
	mux.HandleFunc("/api/balances", b.handleBalances)
	mux.HandleFunc("/api/fills", b.handleFills)

	srv := &http.Server{
		Addr:         addr,
		Handler:      mux,
		ReadTimeout:  10 * time.Second,
		WriteTimeout: 15 * time.Second,
	}

	go func() {
		slog.Info("dashboard listening", "url", "http://"+addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			slog.Error("dashboard server error", "err", err)
		}
	}()
}

// ── helpers ───────────────────────────────────────────────────────────────────

func writeJSON(
	w http.ResponseWriter,
	v any,
) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(
	w http.ResponseWriter,
	status int,
	msg string,
) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

// ── handlers ─────────────────────────────────────────────────────────────────

func (b *Bot) handleState(
	w http.ResponseWriter,
	_ *http.Request,
) {
	b.mu.RLock()
	strategy := b.strategy
	cfg := b.cfg
	updatedAt := b.updatedAt
	configured := b.client != nil
	running := b.running
	evCopy := make([]Event, len(b.events))
	for i, e := range b.events {
		evCopy[len(b.events)-1-i] = e
	}
	b.mu.RUnlock()

	var long, short PositionLeg
	var mid float64
	if strategy != nil {
		long, short, mid = strategy.State()
	} else {
		long = PositionLeg{IsLong: true}
		short = PositionLeg{IsLong: false}
	}

	writeJSON(w, StateResponse{
		Symbol:        cfg.Symbol,
		Spread:        cfg.Spread,
		OrderSize:     cfg.OrderSize,
		MinProfitRate: cfg.MinProfitRate,
		Mid:           mid,
		Long:          long,
		Short:         short,
		UpdatedAt:     updatedAt,
		Events:        evCopy,
		Configured:    configured,
		Running:       running,
	})
}

func (b *Bot) handleConfig(
	w http.ResponseWriter,
	r *http.Request,
) {
	switch r.Method {
	case http.MethodGet:
		b.mu.RLock()
		resp := ConfigResponse{
			APIKey:        b.apiKey,
			HasSecret:     b.secretKey != "",
			Symbol:        b.cfg.Symbol,
			Spread:        b.cfg.Spread,
			OrderSize:     b.cfg.OrderSize,
			MinProfitRate: b.cfg.MinProfitRate,
			Configured:    b.client != nil,
		}
		b.mu.RUnlock()
		writeJSON(w, resp)

	case http.MethodPost:
		var req ConfigRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, "invalid JSON: "+err.Error())
			return
		}
		if err := validateConfigRequest(req); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		if err := b.applyConfig(r.Context(), req); err != nil {
			writeErr(w, http.StatusBadRequest, err.Error())
			return
		}
		writeJSON(w, map[string]string{"status": "ok"})

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func validateConfigRequest(req ConfigRequest) error {
	if req.APIKey == "" {
		return fmt.Errorf("apiKey is required")
	}
	if req.Symbol == "" {
		return fmt.Errorf("symbol is required")
	}
	if req.Spread <= 0 || req.Spread >= 1 {
		return fmt.Errorf("spread must be between 0 and 1 (e.g. 0.002 for 0.2%%)")
	}
	if req.OrderSize == "" {
		return fmt.Errorf("orderSize is required")
	}
	if req.MinProfitRate <= 0 || req.MinProfitRate >= 1 {
		return fmt.Errorf("minProfitRate must be between 0 and 1 (e.g. 0.002 for 0.2%%)")
	}
	return nil
}

func (b *Bot) handleStart(
	w http.ResponseWriter,
	r *http.Request,
) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	b.mu.RLock()
	configured := b.client != nil
	b.mu.RUnlock()
	if !configured {
		writeErr(w, http.StatusBadRequest, "bot is not configured – save settings first")
		return
	}
	b.startTrading()
	writeJSON(w, map[string]string{"status": "running"})
}

func (b *Bot) handleStop(
	w http.ResponseWriter,
	r *http.Request,
) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	b.stopTrading(r.Context())
	writeJSON(w, map[string]string{"status": "stopped"})
}

func (b *Bot) handleBalances(
	w http.ResponseWriter,
	r *http.Request,
) {
	b.mu.RLock()
	client := b.client
	b.mu.RUnlock()
	if client == nil {
		writeErr(w, http.StatusServiceUnavailable, "bot not configured")
		return
	}
	balances, err := client.Capital.GetBalances(r.Context())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, balances)
}

func (b *Bot) handleFills(
	w http.ResponseWriter,
	r *http.Request,
) {
	b.mu.RLock()
	client := b.client
	symbol := b.cfg.Symbol
	b.mu.RUnlock()
	if client == nil {
		writeErr(w, http.StatusServiceUnavailable, "bot not configured")
		return
	}
	fills, err := client.History.GetFillHistory(r.Context(), &types.FillHistoryParams{
		Symbol: symbol,
		Limit:  25,
	})
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, fills)
}
