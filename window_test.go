package main

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAnalyze(t *testing.T) {
	// Alternating 99 and 101 gives an exact mean of 100 and population sigma of 1.
	history := func(n int, current float64, constant bool) []string {
		rows := []string{fmt.Sprintf(`{"cpu":50,"rps":%v}`, current)}
		for i := 0; i < n; i++ {
			value := 100
			if !constant {
				value = 99 + 2*(i%2)
			}
			rows = append(rows, fmt.Sprintf(`{"cpu":50,"rps":%d}`, value))
		}
		return rows
	}
	tt := []struct {
		name    string
		rows    []string
		ready   bool
		anomaly bool
		zeroStd bool
		z       float64
		wantErr bool
	}{
		{name: "empty", wantErr: true},
		{name: "error.invalid_json", rows: []string{"broken"}, wantErr: true},
		{name: "error.damaged_history", rows: []string{`{"cpu":1,"rps":1}`, "broken"}, wantErr: true},
		{name: "error.oversized_window", rows: history(51, 100, true), wantErr: true},
		{name: "success.warmup", rows: history(49, 130, true)},
		{name: "success.two_sigma_upper", rows: history(50, 102, false), ready: true, z: 2},
		{name: "success.two_sigma_lower", rows: history(50, 98, false), ready: true, z: -2},
		{name: "success.outside_band", rows: history(50, 102.01, false), ready: true, anomaly: true, z: 2.01},
		{name: "success.constant", rows: history(50, 100, true), ready: true, zeroStd: true},
		{name: "success.step_from_constant", rows: history(50, 101, true), ready: true, anomaly: true, zeroStd: true},
	}
	t.Parallel()
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := Analyze(tc.rows)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, len(tc.rows)-1, got.Samples)
			assert.Equal(t, tc.ready, got.Ready)
			assert.Equal(t, tc.anomaly, got.Anomaly)
			assert.Equal(t, 100.0, got.RPSMean)
			if tc.zeroStd || !tc.ready {
				assert.Nil(t, got.RPSZ)
			} else {
				require.NotNil(t, got.RPSZ)
				assert.InDelta(t, tc.z, *got.RPSZ, 1e-12)
			}
		})
	}
}
