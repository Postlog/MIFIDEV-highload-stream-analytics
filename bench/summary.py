#!/usr/bin/env python3
"""Пересчитывает качество по строкам CSV и печатает сводку сохранённого нагрузочного прогона."""
import argparse
import csv
import json
import re
from pathlib import Path


def quality(paths):
    keys = ("tp", "fp", "tn", "fn", "both", "n", "cpu_abs", "rps_abs", "cpu_mape", "rps_mape")
    total = dict.fromkeys(keys, 0)
    def show(name, r):
        print(f"{name:12s} {r['n']:5d} {r['both']:5d} {r['tp']:3d} {r['fp']:3d} "
              f"{r['tn']:5d} {r['fn']:3d} {100*r['both']/r['n']:7.2f} "
              f"{100*r['fp']/(r['tn']+r['fp']):6.2f} {r['cpu_abs']/r['n']:8.3f} "
              f"{r['rps_abs']/r['n']:8.3f}")
    print("series           N  hits  TP  FP    TN  FN  hit, % FPR, %   MAEcpu   MAErps")
    for path in paths:
        summary = json.loads((path / "quality.json").read_text())
        r = dict.fromkeys(keys, 0)
        with (path / "events.csv").open() as f:
            for row in csv.DictReader(f):
                if row["ready"] != "True":
                    continue
                expected, detected = row["label"] != "normal", row["detected"] == "True"
                cell = ("t" if expected == detected else "f") + ("p" if detected else "n")
                r[cell] += 1
                success = True
                for k in ("cpu", "rps"):
                    actual = float(row[k])
                    err = abs(float(row["forecast_" + k]) - actual)
                    r[k + "_abs"] += err
                    r[k + "_mape"] += err / actual
                    success &= err <= summary["relative_tolerance"] * actual
                r["n"] += 1
                r["both"] += success
        assert r["n"] == summary["evaluated"] and r["both"] == summary["forecast_hits"]["both"]
        assert all(r[k] == summary["detector"][k] for k in ("tp", "fp", "tn", "fn"))
        show(path.name, r)
        for k in keys:
            total[k] += r[k]
    show("combined", total)
    print("MAPE: CPU {:.2f}%, RPS {:.2f}%. Допуск для каждого прогноза: ±10%.".format(
        100 * total["cpu_mape"] / total["n"], 100 * total["rps_mape"] / total["n"]))


def load(path):
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    config, result = rows[0], rows[-1]
    assert result["kind"] == "total"
    print(f"{config['mode']} | target {config['offered_rps']} RPS | {config['duration_s']} s | {config['streams']} streams")
    print("offered      success    failed    dropped    successful RPS")
    print(f"{result['offered']:7d} {result['success']:12d} {result['failed']:9d} {result['dropped']:10d} "
          f"{result['successful_rps']:17.2f}")
    print("latency, ms        mean      p50      p95      p99      max")
    for group in ("service_ms", "scheduled_ms"):
        lat = result[group]
        print(f"{group:15s} " + " ".join(f"{lat[k]:8.3f}" for k in ("mean", "p50", "p95", "p99", "max")))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    sub = p.add_subparsers(dest="command", required=True)
    sub.add_parser("quality").add_argument("paths", type=Path, nargs="+")
    sub.add_parser("load").add_argument("path", type=Path)
    sub.add_parser("cache").add_argument("path", type=Path)
    sub.add_parser("locust").add_argument("path", type=Path)
    args = p.parse_args()
    if args.command == "quality":
        quality(args.paths)
    elif args.command == "load":
        load(args.path)
    elif args.command == "locust":
        raw = args.path.read_text()
        rows = [line.split() for line in raw.splitlines() if line.lstrip().startswith("Aggregated")]
        stats, percentiles = rows
        print(re.search(r"Starting Locust [0-9.]+", raw).group())
        print(f"requests {stats[1]}, failures {stats[2]}, rate {stats[9]} req/s")
        print(f"latency p50 {percentiles[1]} ms; p95 {percentiles[6]} ms; p99 {percentiles[8]} ms")
    else:
        data = json.loads(args.path.read_text())
        print("pair   mode  HTTP 200   mean ms    p95 ms")
        for r in data["runs"]:
            print(f"{r['pair']:4d}   {r['mode']:4s} {r['responses']:8d} {r['mean_ms']:9.3f} {r['p95_ms']:9.3f}")
        print(f"Mean off: {data['mean_off_ms']:.3f} ms; hot: {data['mean_hot_ms']:.3f} ms")
        print(f"Reduction: {data['mean_reduction_pct']:.1f}%")
