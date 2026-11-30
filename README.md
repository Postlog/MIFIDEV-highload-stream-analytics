# Потоковая аналитика на Go

Сервис принимает CPU и RPS. Среднее по 50 предыдущим событиям сглаживает поток, а отклонение больше двух стандартных отклонений отмечается как аномалия. Redis хранит окно и кэш последней оценки для всех реплик.

## Запуск

Нужны Docker, Minikube, kubectl и Helm. Команды выполняются в корне репозитория.

```sh
minikube start --driver=docker --cpus=2 --memory=4096
minikube addons enable ingress
minikube addons enable metrics-server

helm repo add bitnami https://charts.bitnami.com/bitnami
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm upgrade --install redis bitnami/redis --version 20.11.2 \
  -n stream-analytics --create-namespace -f k8s/redis-values.yaml
helm upgrade --install monitor prometheus-community/kube-prometheus-stack \
  --version 94.2.0 -n monitoring --create-namespace -f monitoring/stack-values.yaml

docker build -t stream-analytics:local .
minikube image load stream-analytics:local
kubectl apply -f k8s/app.yaml
kubectl apply -k monitoring
kubectl -n stream-analytics rollout status deploy/stream-api

kubectl -n ingress-nginx port-forward svc/ingress-nginx-controller 18080:80
```

В другом терминале:

```sh
curl -fsS http://localhost:18080/analyze?stream=demo \
  -H 'Host: stream.test' -H 'Content-Type: application/json' \
  --data '{"timestamp":"2026-11-30T10:00:00Z","cpu":42,"rps":500}'
curl -fsS http://localhost:18080/metrics -H 'Host: stream.test'
kubectl -n stream-analytics get hpa,pods
```

Первые 50 событий заполняют окно. GET /analyze возвращает последнюю оценку, параметр `cache=off` включает пересчёт для сравнения. `/healthz` и `/readyz` используются внутри кластера. pprof доступен через прямой проброс порта пода на `/debug/pprof/`.

## Проверки

```sh
go test ./...
python3 bench/quality.py --url http://localhost:18080 --host stream.test \
  --stream quality-demo --out quality-out
go run ./bench/load --url http://localhost:18080 --host stream.test \
  --mode ingest --rps 500 --duration 5m --out steady.jsonl
```

Для повторной проверки точности выбери новый `stream`. Redis хранит ограниченное окно событий и вытесняет давно не использованные ключи по `allkeys-lru`. Учебный стенд рассчитан на локальную сеть.

В Grafana открой дашборды трафика и аналитики, а алерт `StreamAnomalyBurst` проверь в Alertmanager. Он срабатывает при более пяти аномалиях за минуту.
