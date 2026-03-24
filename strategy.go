package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"sync"

	"github.com/solomeowl/backpack-exchange-sdk-go/backpack"
	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/enums"
	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/services"
	"github.com/solomeowl/backpack-exchange-sdk-go/backpack/types"
)

// LegPhase is the lifecycle state of one bracket leg.
type LegPhase uint8

const (
	LegIdle     LegPhase = iota // no order, no position
	LegEntering                 // entry limit order pending fill
	LegActive                   // entry filled; position open
	LegExiting                  // exit limit order pending fill
)

func (p LegPhase) MarshalJSON() ([]byte, error) {
	switch p {
	case LegEntering:
		return []byte(`"entering"`), nil
	case LegActive:
		return []byte(`"active"`), nil
	case LegExiting:
		return []byte(`"exiting"`), nil
	default:
		return []byte(`"idle"`), nil
	}
}

// PositionLeg tracks one side of a bracket position.
type PositionLeg struct {
	IsLong     bool     `json:"isLong"`
	Phase      LegPhase `json:"phase"`
	OrderID    string   `json:"orderId"`
	EntryPrice float64  `json:"entryPrice"`
	PnlPct     float64  `json:"pnlPct"` // unrealised PnL %, updated each tick
}

// BracketStrategy opens simultaneous long and short positions and closes
// each leg as soon as its unrealised profit covers the round-trip commission.
//
// Entry: post-only limit orders placed at mid ± spread/2.
// Exit:  limit order at mid once PnL ≥ minProfitRate.
type BracketStrategy struct {
	mu            sync.Mutex
	long          PositionLeg
	short         PositionLeg
	lastMid       float64
	minProfitRate float64 // e.g. 0.002 = 0.2%
}

func newBracketStrategy(minProfitRate float64) *BracketStrategy {
	if minProfitRate <= 0 {
		minProfitRate = 0.002
	}
	return &BracketStrategy{
		minProfitRate: minProfitRate,
		long:          PositionLeg{IsLong: true},
		short:         PositionLeg{IsLong: false},
	}
}

// State returns a snapshot of current legs and the last mid price.
func (s *BracketStrategy) State() (long, short PositionLeg, mid float64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.long, s.short, s.lastMid
}

// Reset cancels all pending orders and clears leg state.
func (s *BracketStrategy) Reset(
	ctx context.Context,
	client *backpack.Client,
	symbol string,
) {
	s.mu.Lock()
	long := s.long
	short := s.short
	s.mu.Unlock()

	if long.OrderID != "" {
		doCancel(ctx, client, symbol, long.OrderID, "long")
	}
	if short.OrderID != "" {
		doCancel(ctx, client, symbol, short.OrderID, "short")
	}

	s.mu.Lock()
	s.long = PositionLeg{IsLong: true}
	s.short = PositionLeg{IsLong: false}
	s.lastMid = 0
	s.mu.Unlock()
}

// Tick runs one strategy iteration. Thread-safe.
func (s *BracketStrategy) Tick(
	ctx context.Context,
	client *backpack.Client,
	cfg Config,
	tickSize float64,
	addEvent func(string, string),
) error {
	mid, err := getMid(ctx, client, cfg.Symbol)
	if err != nil {
		return fmt.Errorf("get mid price: %w", err)
	}

	s.mu.Lock()
	long := s.long
	short := s.short
	s.mu.Unlock()

	// ── sync order status from exchange ──────────────────────────────────────
	long = syncLeg(ctx, client, cfg.Symbol, long, addEvent)
	short = syncLeg(ctx, client, cfg.Symbol, short, addEvent)

	// ── check profit thresholds, place exit if met ───────────────────────────
	if long.Phase == LegActive {
		pnl := (mid - long.EntryPrice) / long.EntryPrice
		long.PnlPct = pnl * 100
		if pnl >= s.minProfitRate {
			msg := fmt.Sprintf("long profit %.4f%% ≥ %.4f%% threshold – placing exit",
				pnl*100, s.minProfitRate*100)
			slog.Info(msg)
			addEvent("info", msg)
			long = placeLegExit(ctx, client, cfg, tickSize, long, mid, addEvent)
		}
	}
	if short.Phase == LegActive {
		pnl := (short.EntryPrice - mid) / short.EntryPrice
		short.PnlPct = pnl * 100
		if pnl >= s.minProfitRate {
			msg := fmt.Sprintf("short profit %.4f%% ≥ %.4f%% threshold – placing exit",
				pnl*100, s.minProfitRate*100)
			slog.Info(msg)
			addEvent("info", msg)
			short = placeLegExit(ctx, client, cfg, tickSize, short, mid, addEvent)
		}
	}

	// ── open new legs if idle ─────────────────────────────────────────────────
	half := cfg.Spread / 2
	if long.Phase == LegIdle {
		entryPrice := roundTo(mid*(1-half), tickSize)
		long = placeLegEntry(ctx, client, cfg, tickSize, entryPrice, true, addEvent)
	}
	if short.Phase == LegIdle {
		entryPrice := roundTo(mid*(1+half), tickSize)
		short = placeLegEntry(ctx, client, cfg, tickSize, entryPrice, false, addEvent)
	}

	slog.Debug("tick",
		"mid", mid,
		"long", long.Phase, "long_entry", long.EntryPrice, "long_pnl_pct", long.PnlPct,
		"short", short.Phase, "short_entry", short.EntryPrice, "short_pnl_pct", short.PnlPct,
	)

	s.mu.Lock()
	s.long = long
	s.short = short
	s.lastMid = mid
	s.mu.Unlock()
	return nil
}

// syncLeg refreshes a leg by querying its current order status on the exchange.
func syncLeg(
	ctx context.Context,
	client *backpack.Client,
	symbol string,
	leg PositionLeg,
	addEvent func(string, string),
) PositionLeg {
	if leg.OrderID == "" {
		return leg
	}
	label := legLabel(leg.IsLong)
	order, err := client.Orders.GetOrder(ctx, types.GetOrderParams{Symbol: symbol, OrderID: leg.OrderID})
	if err != nil {
		slog.Debug("syncLeg: get order failed", "side", label, "id", leg.OrderID, "err", err)
		return leg
	}

	switch order.Status {
	case enums.OrderStatusFilled:
		switch leg.Phase {
		case LegEntering:
			if p, err := strconv.ParseFloat(order.Price, 64); err == nil && p > 0 {
				leg.EntryPrice = p
			}
			leg.Phase = LegActive
			leg.OrderID = ""
			msg := fmt.Sprintf("%s entry filled at %.4f", label, leg.EntryPrice)
			slog.Info(msg)
			addEvent("info", msg)
		case LegExiting:
			msg := fmt.Sprintf("%s position closed", label)
			slog.Info(msg)
			addEvent("info", msg)
			isLong := leg.IsLong
			leg = PositionLeg{IsLong: isLong} // back to Idle
		}
	case enums.OrderStatusCancelled, enums.OrderStatusExpired:
		switch leg.Phase {
		case LegEntering:
			slog.Info("entry order gone, will retry", "side", label, "status", order.Status)
			addEvent("warn", fmt.Sprintf("%s entry %s – will retry", label, order.Status))
			isLong := leg.IsLong
			leg = PositionLeg{IsLong: isLong} // back to Idle
		case LegExiting:
			slog.Warn("exit order gone, retrying next tick", "side", label, "status", order.Status)
			addEvent("warn", fmt.Sprintf("%s exit %s – retrying", label, order.Status))
			leg.Phase = LegActive
			leg.OrderID = ""
		}
	}
	return leg
}

// placeLegEntry places a post-only GTC limit entry order.
func placeLegEntry(
	ctx context.Context,
	client *backpack.Client,
	cfg Config,
	tickSize float64,
	entryPrice float64,
	isLong bool,
	addEvent func(string, string),
) PositionLeg {
	label := legLabel(isLong)
	side := enums.SideAsk
	if isLong {
		side = enums.SideBid
	}
	postOnly := true
	order, err := client.Orders.ExecuteOrder(ctx, types.ExecuteOrderParams{
		Symbol:      cfg.Symbol,
		Side:        side,
		OrderType:   enums.OrderTypeLimit,
		Price:       formatPrice(entryPrice, tickSize),
		Quantity:    cfg.OrderSize,
		TimeInForce: enums.TimeInForceGTC,
		PostOnly:    &postOnly,
	})
	if err != nil {
		slog.Error("place entry failed", "side", label, "price", entryPrice, "err", err)
		addEvent("error", fmt.Sprintf("%s entry %.4f: %v", label, entryPrice, err))
		return PositionLeg{IsLong: isLong} // remain Idle
	}
	slog.Info("entry placed", "side", label, "id", order.ID, "price", order.Price)
	addEvent("info", fmt.Sprintf("%s entry placed price=%s id=%s", label, order.Price, order.ID))
	return PositionLeg{
		IsLong:     isLong,
		Phase:      LegEntering,
		OrderID:    order.ID,
		EntryPrice: entryPrice,
	}
}

// placeLegExit places a GTC limit exit order at mid to close an active position.
// Close long → sell at mid; close short → buy at mid.
func placeLegExit(
	ctx context.Context,
	client *backpack.Client,
	cfg Config,
	tickSize float64,
	leg PositionLeg,
	mid float64,
	addEvent func(string, string),
) PositionLeg {
	label := legLabel(leg.IsLong)
	side := enums.SideBid // buy to close short
	if leg.IsLong {
		side = enums.SideAsk // sell to close long
	}
	exitPrice := roundTo(mid, tickSize)
	order, err := client.Orders.ExecuteOrder(ctx, types.ExecuteOrderParams{
		Symbol:      cfg.Symbol,
		Side:        side,
		OrderType:   enums.OrderTypeLimit,
		Price:       formatPrice(exitPrice, tickSize),
		Quantity:    cfg.OrderSize,
		TimeInForce: enums.TimeInForceGTC,
	})
	if err != nil {
		slog.Error("place exit failed", "side", label, "price", exitPrice, "err", err)
		addEvent("error", fmt.Sprintf("%s exit %.4f: %v", label, exitPrice, err))
		return leg // remain Active; retry next tick
	}
	slog.Info("exit placed", "side", label, "id", order.ID, "price", order.Price)
	addEvent("info", fmt.Sprintf("%s exit placed price=%s id=%s", label, order.Price, order.ID))
	leg.Phase = LegExiting
	leg.OrderID = order.ID
	return leg
}

// ── exchange helpers ──────────────────────────────────────────────────────────

func getMid(
	ctx context.Context,
	client *backpack.Client,
	symbol string,
) (float64, error) {
	book, err := client.Markets.GetDepth(ctx, services.GetDepthParams{
		Symbol: symbol,
		Limit:  enums.DepthLimit5,
	})
	if err != nil {
		return 0, err
	}
	if len(book.Bids) == 0 || len(book.Asks) == 0 {
		return 0, fmt.Errorf("order book empty for %s", symbol)
	}
	bid, err := strconv.ParseFloat(book.Bids[0][0], 64)
	if err != nil {
		return 0, err
	}
	ask, err := strconv.ParseFloat(book.Asks[0][0], 64)
	if err != nil {
		return 0, err
	}
	return (bid + ask) / 2, nil
}

func doCancel(
	ctx context.Context,
	client *backpack.Client,
	symbol string,
	id string,
	label string,
) {
	if id == "" {
		return
	}
	if _, err := client.Orders.CancelOrder(ctx, types.CancelOrderParams{Symbol: symbol, OrderID: id}); err != nil {
		slog.Debug("cancel skipped", "side", label, "id", id, "err", err)
	} else {
		slog.Debug("cancelled", "side", label, "id", id)
	}
}

// ── math helpers ──────────────────────────────────────────────────────────────

func roundTo(
	v float64,
	tick float64,
) float64 {
	if tick <= 0 {
		return v
	}
	return math.Round(v/tick) * tick
}

func formatPrice(
	price float64,
	tick float64,
) string {
	decimals := 0
	t := tick
	for t < 1 && decimals < 10 {
		decimals++
		t *= 10
	}
	return strconv.FormatFloat(price, 'f', decimals, 64)
}

func legLabel(isLong bool) string {
	if isLong {
		return "long"
	}
	return "short"
}
