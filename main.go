package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/solomeowl/backpack-exchange-sdk-go/backpack"
)

const maxEvents = 100

// Event is a timestamped log entry kept in the bot's ring buffer.
type Event struct {
	Time    string `json:"time"`
	Level   string `json:"level"` // "info" | "warn" | "error"
	Message string `json:"message"`
}

// Config holds all tunable trading parameters.
type Config struct {
	Symbol          string
	Spread          float64 // entry offset from mid, applied to each side
	OrderSize       string
	RefreshInterval time.Duration
	MinProfitRate   float64 // minimum profit fraction to trigger exit (e.g. 0.002 = 0.2%)
}

// Bot is the bracket-strategy state machine.
type Bot struct {
	mu        sync.RWMutex
	apiKey    string
	secretKey string
	client    *backpack.Client
	running   bool
	cfg       Config
	tickSize  float64
	strategy  *BracketStrategy

	updatedAt time.Time
	events    []Event
	trigger   chan struct{}
}

// ── .env loader ───────────────────────────────────────────────────────────────

func loadDotEnv() {
	exe, err := os.Executable()
	if err != nil {
		return
	}
	path := filepath.Join(filepath.Dir(exe), ".env")
	f, err := os.Open(path)
	if err != nil {
		return // .env is optional
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, val, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		if len(val) >= 2 {
			if (val[0] == '"' && val[len(val)-1] == '"') ||
				(val[0] == '\'' && val[len(val)-1] == '\'') {
				val = val[1 : len(val)-1]
			}
		}
		if os.Getenv(key) == "" {
			_ = os.Setenv(key, val)
		}
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

func envOr(
	key string,
	def string,
) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envFloat(
	key string,
	def float64,
) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return def
}

func envDuration(
	key string,
	def time.Duration,
) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}

// ── main ──────────────────────────────────────────────────────────────────────

func main() {
	loadDotEnv()

	apiKey := flag.String("api-key", envOr("BP_API_KEY", ""), "Backpack API key (env: BP_API_KEY)")
	secretKey := flag.String("secret-key", envOr("BP_SECRET_KEY", ""), "Backpack secret key (env: BP_SECRET_KEY)")
	symbol := flag.String("symbol", envOr("BP_SYMBOL", "SOL_USDC"), "Trading pair symbol (env: BP_SYMBOL)")
	spread := flag.Float64("spread", envFloat("BP_SPREAD", 0.002), "Entry offset from mid, each side (env: BP_SPREAD)")
	size := flag.String("size", envOr("BP_ORDER_SIZE", "0.1"), "Order quantity (env: BP_ORDER_SIZE)")
	interval := flag.Duration("interval", envDuration("BP_REFRESH_INTERVAL", 10*time.Second), "Refresh interval (env: BP_REFRESH_INTERVAL)")
	minProfit := flag.Float64("min-profit", envFloat("BP_MIN_PROFIT", 0.002), "Min profit fraction to close a leg (env: BP_MIN_PROFIT)")
	addr := flag.String("addr", envOr("BP_ADDR", "127.0.0.1:8080"), "Dashboard listen address (env: BP_ADDR)")
	debug := flag.Bool("debug", false, "Enable SDK debug logging")
	flag.Parse()

	logLevel := slog.LevelInfo
	if *debug {
		logLevel = slog.LevelDebug
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: logLevel})))

	bot := &Bot{
		trigger: make(chan struct{}, 1),
		cfg: Config{
			Symbol:          *symbol,
			Spread:          *spread,
			OrderSize:       *size,
			RefreshInterval: *interval,
			MinProfitRate:   *minProfit,
		},
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	if *apiKey != "" && *secretKey != "" {
		if err := bot.applyConfig(ctx, ConfigRequest{
			APIKey:        *apiKey,
			SecretKey:     *secretKey,
			Symbol:        *symbol,
			Spread:        *spread,
			OrderSize:     *size,
			MinProfitRate: *minProfit,
		}); err != nil {
			slog.Error("initial config failed", "err", err)
			os.Exit(1)
		}
	} else {
		slog.Info("no credentials supplied – configure via the dashboard", "url", "http://"+*addr)
	}

	bot.startServer(*addr)
	slog.Info("bot running", "symbol", bot.cfg.Symbol, "dashboard", "http://"+*addr)
	bot.run(ctx)
}

// ── applyConfig ───────────────────────────────────────────────────────────────

// applyConfig validates credentials and symbol, resets any open positions, then
// atomically installs a fresh strategy. Safe to call from any goroutine.
func (b *Bot) applyConfig(
	ctx context.Context,
	req ConfigRequest,
) error {
	b.mu.RLock()
	oldClient := b.client
	oldStrategy := b.strategy
	oldSymbol := b.cfg.Symbol
	curSecret := b.secretKey
	b.mu.RUnlock()

	secret := req.SecretKey
	if secret == "" {
		secret = curSecret
	}
	if secret == "" {
		return fmt.Errorf("secret key is required")
	}
	if req.APIKey == "" {
		return fmt.Errorf("API key is required")
	}

	newClient, err := backpack.NewClient(
		backpack.WithCredentials(req.APIKey, secret),
	)
	if err != nil {
		return fmt.Errorf("create client: %w", err)
	}

	market, err := newClient.Markets.GetMarket(ctx, req.Symbol)
	if err != nil {
		return fmt.Errorf("invalid symbol %q: %w", req.Symbol, err)
	}
	tickSize, err := strconv.ParseFloat(market.Filters.Price.TickSize, 64)
	if err != nil {
		return fmt.Errorf("parse tick_size: %w", err)
	}

	// Cancel any open orders/positions with the old client before switching.
	if oldClient != nil && oldStrategy != nil {
		oldStrategy.Reset(ctx, oldClient, oldSymbol)
	}

	newStrategy := newBracketStrategy(req.MinProfitRate)

	b.mu.Lock()
	b.apiKey = req.APIKey
	b.secretKey = secret
	b.client = newClient
	b.cfg.Symbol = req.Symbol
	b.cfg.Spread = req.Spread
	b.cfg.OrderSize = req.OrderSize
	b.cfg.MinProfitRate = req.MinProfitRate
	b.tickSize = tickSize
	b.strategy = newStrategy
	b.updatedAt = time.Now()
	b.mu.Unlock()

	b.addEvent("info", fmt.Sprintf("config applied symbol=%s spread=%.3f%% size=%s min-profit=%.3f%%",
		req.Symbol, req.Spread*100, req.OrderSize, req.MinProfitRate*100))
	slog.Info("config applied",
		"symbol", req.Symbol, "tick_size", tickSize,
		"spread_pct", req.Spread*100, "size", req.OrderSize,
		"min_profit_pct", req.MinProfitRate*100)
	return nil
}

// ── run / tick ────────────────────────────────────────────────────────────────

func (b *Bot) run(ctx context.Context) {
	ticker := time.NewTicker(b.cfg.RefreshInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			slog.Info("shutting down, cancelling open orders")
			b.cancelAll(context.Background())
			return
		case <-b.trigger:
			if err := b.tick(ctx); err != nil {
				slog.Error("tick error", "err", err)
				b.addEvent("error", fmt.Sprintf("tick: %v", err))
			}
		case <-ticker.C:
			if err := b.tick(ctx); err != nil {
				slog.Error("tick error", "err", err)
				b.addEvent("error", fmt.Sprintf("tick: %v", err))
			}
		}
	}
}

func (b *Bot) startTrading() {
	b.mu.Lock()
	b.running = true
	b.mu.Unlock()

	b.addEvent("info", "bot started")
	slog.Info("bot started")

	select {
	case b.trigger <- struct{}{}:
	default:
	}
}

func (b *Bot) stopTrading(ctx context.Context) {
	b.mu.Lock()
	b.running = false
	b.mu.Unlock()

	b.cancelAll(ctx)
	b.addEvent("info", "bot stopped")
	slog.Info("bot stopped")
}

func (b *Bot) tick(ctx context.Context) error {
	b.mu.RLock()
	client := b.client
	running := b.running
	cfg := b.cfg
	tickSize := b.tickSize
	strategy := b.strategy
	b.mu.RUnlock()

	if client == nil || !running || strategy == nil {
		return nil
	}

	if err := strategy.Tick(ctx, client, cfg, tickSize, b.addEvent); err != nil {
		return err
	}

	b.mu.Lock()
	b.updatedAt = time.Now()
	b.mu.Unlock()
	return nil
}

func (b *Bot) cancelAll(ctx context.Context) {
	b.mu.RLock()
	client := b.client
	symbol := b.cfg.Symbol
	strategy := b.strategy
	b.mu.RUnlock()

	if client == nil || strategy == nil {
		return
	}
	strategy.Reset(ctx, client, symbol)
}

func (b *Bot) addEvent(
	level string,
	msg string,
) {
	b.mu.Lock()
	b.events = append(b.events, Event{
		Time:    time.Now().Format("15:04:05"),
		Level:   level,
		Message: msg,
	})
	if len(b.events) > maxEvents {
		b.events = b.events[len(b.events)-maxEvents:]
	}
	b.mu.Unlock()
}
