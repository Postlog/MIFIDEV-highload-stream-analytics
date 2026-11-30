#!/usr/bin/env python3
"""Сравнивает ответы работающего сервиса с размеченным синтетическим потоком."""
import argparse
import csv
from datetime import datetime, timedelta, timezone
import http.client
import json
import math
from pathlib import Path
import random
from urllib.parse import urlencode, urlsplit


def observations(seed, count, scenario):
    rng = random.Random(seed)
    next_outlier = 65
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    for i in range(count):
        wave = (math.sin(i / 36) + 0.45 * math.sin(i / 127)) if scenario == "periodic" else 0.0
        cpu = 45 + 2.6 * wave + rng.gauss(0, 0.7)
        rps = 500 + 23 * wave + rng.gauss(0, 8)
        label = "normal"
        if i == next_outlier:
            label = rng.choice(["cpu+", "rps+", "both+", "both-"])
            if label in ("cpu+", "both+"):
                cpu += 35
            if label in ("rps+", "both+"):
                rps += 325
            if label == "both-":
                cpu -= 32
                rps -= 300
            next_outlier += rng.randint(55, 95)
        yield label, {"timestamp": (start + timedelta(seconds=i)).isoformat(),
                      "cpu": round(cpu, 4), "rps": round(rps, 4)}


def evaluate(args):
    target = urlsplit(args.url)
    connection = (http.client.HTTPSConnection if target.scheme == "https" else
                  http.client.HTTPConnection)(target.netloc, timeout=4)
    headers = {"Content-Type": "application/json"}
    if args.host:
        headers["Host"] = args.host
    path = target.path.rstrip("/") + "/analyze?" + urlencode({"stream": args.stream})
    args.out.mkdir(exist_ok=True, parents=True)
    correct = {"cpu": 0, "rps": 0, "both": 0}
    matrix = dict(tp=0, fp=0, tn=0, fn=0)
    ready_count = 0
    try:
        with (args.out / "events.csv").open("w", newline="") as data:
            writer = csv.writer(data)
            writer.writerow(("i", "timestamp", "label", "cpu", "rps", "history", "ready",
                             "forecast_cpu", "forecast_rps", "detected"))
            for i, (label, event) in enumerate(observations(args.seed, args.count, args.scenario)):
                connection.request("POST", path, json.dumps(event), headers)
                response = connection.getresponse()
                body = response.read()
                if response.status != 200:
                    raise ValueError(f"event {i}, HTTP {response.status}: {body[:200]!r}")
                a = json.loads(body)
                if a["samples"] != min(i, 50) or a["ready"] != (i >= 50):
                    raise ValueError(f"event {i}: unexpected history size or readiness; use a fresh stream")
                writer.writerow((i, event["timestamp"], label, event["cpu"], event["rps"],
                                 a["samples"], a["ready"], a["cpu_mean"], a["rps_mean"], a["anomaly"]))
                if not a["ready"]:
                    continue
                ready_count += 1
                # The response forecast is based only on earlier events.
                passed = {}
                for key in ("cpu", "rps"):
                    passed[key] = abs(a[key + "_mean"] - event[key]) <= args.tolerance * event[key]
                    correct[key] += passed[key]
                correct["both"] += passed["cpu"] and passed["rps"]
                expected = label != "normal"
                matrix[("t" if a["anomaly"] == expected else "f") + ("p" if a["anomaly"] else "n")] += 1
    finally:
        connection.close()
    if not ready_count or not matrix["tp"] + matrix["fn"]:
        raise ValueError("too few labeled events to measure detection")
    result = {"scenario": args.scenario, "seed": args.seed, "stream": args.stream, "events": args.count, "warmup": 50,
              "evaluated": ready_count, "relative_tolerance": args.tolerance,
              "forecast_hits": correct, "forecast_pct": {k: 100 * v / ready_count for k, v in correct.items()},
              "detector": matrix, "fpr_pct": 100 * matrix["fp"] / (matrix["fp"] + matrix["tn"]),
              "recall_pct": 100 * matrix["tp"] / (matrix["tp"] + matrix["fn"])}
    (args.out / "quality.json").write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n")
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--host")
    parser.add_argument("--stream", required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=20261130)
    parser.add_argument("--scenario", choices=["steady", "periodic"], default="steady")
    parser.add_argument("--count", type=int, default=2500)
    parser.add_argument("--tolerance", type=float, default=0.10)
    evaluate(parser.parse_args())
