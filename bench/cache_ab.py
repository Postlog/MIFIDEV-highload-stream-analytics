#!/usr/bin/env python3
"""Четыре пары замеров одного и того же снимка в порядке AB, BA, AB, BA."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
from urllib.parse import urlencode
from urllib.request import Request, urlopen


def snapshot(base, stream, mode):
    query = {"stream": stream}
    if mode == "off":
        query["cache"] = "off"
    with urlopen(base.rstrip("/") + "/analyze?" + urlencode(query), timeout=5) as response:
        return response.read()


def measure(args):
    args.out.mkdir(parents=True, exist_ok=True)
    args_url = args.url.rstrip("/") + "/analyze?" + urlencode({"stream":args.stream})
    for i in range(52):
        event = {"timestamp": f"2026-01-01T00:00:{i:02d}Z", "cpu": 40 + i % 4, "rps": 495 + i % 11}
        body = json.dumps(event).encode()
        with urlopen(Request(args_url, data=body, headers={"Content-Type":"application/json"})) as resp:
            result = json.load(resp)
            if result["samples"] != min(i, 50):
                raise ValueError("choose a fresh stream for each run")
    bypass = snapshot(args.url, args.stream, "off")
    if bypass != snapshot(args.url, args.stream, "hot"):
        raise ValueError("cache returned different snapshot")
    digest = hashlib.sha256(bypass).hexdigest()
    data = []
    for i, pair in enumerate([("off","hot"), ("hot","off"), ("off","hot"), ("hot","off")], start=1):
        for mode in pair:
            if snapshot(args.url, args.stream, mode) != bypass:
                raise ValueError("snapshot changed")
            log = args.out / f"pair-{i}-{mode}.jsonl"
            subprocess.run([str(args.driver.resolve()), "-url", args.url, "-mode", mode, "-stream", args.stream,
                            "-rps", str(args.rps), "-duration", f"{args.seconds}s", "-out", str(log)],
                            check=True, stdout=subprocess.DEVNULL)
            total = json.loads(log.read_text().splitlines()[-1])
            if total["offered"] != total["success"]:
                raise ValueError(f"{log}: requests failed")
            data.append({"pair": i, "mode": mode, "responses": total["success"],
                         "mean_ms": total["service_ms"]["mean"], "p95_ms": total["service_ms"]["p95"]})
    def mean(mode):
        rows = [r for r in data if r["mode"] == mode]
        return sum(r["mean_ms"] * r["responses"] for r in rows) / sum(r["responses"] for r in rows)
    hot, off = mean("hot"), mean("off")
    summary = {"stream": args.stream, "snapshot_sha256": digest, "runs": data, "mean_off_ms": off,
               "mean_hot_ms": hot, "mean_reduction_pct": 100 * (1 - hot / off)}
    (args.out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print("pair mode   responses   mean ms    p95 ms")
    for r in data:
        print(f"{r['pair']:4} {r['mode']:4} {r['responses']:10} {r['mean_ms']:9.3f} {r['p95_ms']:9.3f}")
    print(f"Среднее off {off:.3f} ms, hot {hot:.3f} ms, снижение {summary['mean_reduction_pct']:.1f}%")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--driver", type=Path, required=True)
    p.add_argument("--url", required=True)
    p.add_argument("--stream", required=True)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--rps", type=int, default=500)
    p.add_argument("--seconds", type=int, default=8)
    measure(p.parse_args())
