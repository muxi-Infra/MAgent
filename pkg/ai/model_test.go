package ai_test

import (
	"math"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestUsageWithCost(t *testing.T) {
	reasoning := 100_000
	u := ai.Usage{
		Input:      1_000_000,
		Output:     500_000,
		CacheRead:  250_000,
		CacheWrite: 100_000,
		Reasoning:  &reasoning, // Output 的子集，不应重复计费
	}
	cost := ai.ModelCost{
		Input:      2.0,
		Output:     8.0,
		CacheRead:  0.5,
		CacheWrite: 2.5,
	}

	got := u.WithCost(cost)
	if got.Total != 1_850_000 {
		t.Fatalf("Total = %d, want 1850000", got.Total)
	}
	assertClose(t, "Input", got.Cost.Input, 2.0)
	assertClose(t, "Output", got.Cost.Output, 4.0)
	assertClose(t, "CacheRead", got.Cost.CacheRead, 0.125)
	assertClose(t, "CacheWrite", got.Cost.CacheWrite, 0.25)
	assertClose(t, "Total", got.Cost.Total, 6.375)
}

func TestUsageWithTieredCost(t *testing.T) {
	u := ai.Usage{
		Input:  300_000,
		Output: 100_000,
	}
	cost := ai.ModelCost{
		Input:  2.0,
		Output: 8.0,
		Tiers: []ai.ModelCostTier{
			{InputTokensAbove: 200_000, Input: 4.0, Output: 16.0},
		},
	}

	got := u.WithCost(cost)
	assertClose(t, "Input", got.Cost.Input, 1.2)
	assertClose(t, "Output", got.Cost.Output, 1.6)
	assertClose(t, "Total", got.Cost.Total, 2.8)
}

func assertClose(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-9 {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
}
