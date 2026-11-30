package main

import (
	"encoding/json"
	"errors"
	"math"
	"time"
)

const window = 50

type Event struct {
	Timestamp time.Time `json:"timestamp"`
	CPU       float64   `json:"cpu"`
	RPS       float64   `json:"rps"`
}

type Result struct {
	Event
	Samples int      `json:"samples"`
	Ready   bool     `json:"ready"`
	CPUMean float64  `json:"cpu_mean"`
	RPSMean float64  `json:"rps_mean"`
	CPUZ    *float64 `json:"cpu_z"`
	RPSZ    *float64 `json:"rps_z"`
	Anomaly bool     `json:"anomaly"`
}

type moments struct {
	count int
	mean  float64
	m2    float64
}

// Welford's update avoids subtracting two nearly equal squared values.
func (m *moments) add(x float64) {
	m.count++
	delta := x - m.mean
	m.mean += delta / float64(m.count)
	m.m2 += delta * (x - m.mean)
}

func (m moments) score(x float64) (*float64, bool) {
	if m.m2 <= 0 {
		// With a constant baseline any nonzero deviation exceeds two sigmas.
		return nil, x != m.mean
	}
	z := (x - m.mean) / math.Sqrt(m.m2/float64(m.count))
	return &z, math.Abs(z) > 2
}

// Analyze computes a snapshot. Redis returns the newest event first. Its own value never enters its baseline.
func Analyze(rows []string) (Result, error) {
	var result Result
	if len(rows) < 1 || len(rows) > window+1 {
		return result, errors.New("expected 1..51 events")
	}
	if err := json.Unmarshal([]byte(rows[0]), &result.Event); err != nil {
		return result, err
	}
	var cpu, rps moments
	for _, row := range rows[1:] {
		var e Event
		if err := json.Unmarshal([]byte(row), &e); err != nil {
			return result, err
		}
		cpu.add(e.CPU)
		rps.add(e.RPS)
	}
	result.Samples, result.Ready = cpu.count, cpu.count == window
	result.CPUMean, result.RPSMean = cpu.mean, rps.mean
	if result.Ready {
		cz, ca := cpu.score(result.CPU)
		rz, ra := rps.score(result.RPS)
		result.CPUZ, result.RPSZ, result.Anomaly = cz, rz, ca || ra
	}
	return result, nil
}
