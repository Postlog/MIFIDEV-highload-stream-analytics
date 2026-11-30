from datetime import datetime, timezone
from itertools import count
from math import sin
import os

from locust import HttpUser, constant_throughput, task


class Sensor(HttpUser):
    wait_time = constant_throughput(20)
    ids = count()

    def on_start(self):
        self.stream = f"{os.environ.get('STREAM_PREFIX', 'locust')}-{next(self.ids)}"
        self.seq = 0

    @task
    def send_event(self):
        i = self.seq
        self.seq += 1
        wave = sin(i * 0.19)
        spike = i >= 50 and i % 97 == 0
        self.client.post("/analyze", params={"stream": self.stream}, name="POST /analyze",
                         json={"timestamp": datetime.now(timezone.utc).isoformat(),
                               "cpu": 90 if spike else 42 + 2 * wave,
                               "rps": 940 if spike else 500 + 10 * wave})
