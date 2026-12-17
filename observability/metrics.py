from prometheus_client import Counter, Gauge, Histogram

# Для кэша важны единицы миллисекунд, для модели нужны границы у таймаута и до 6 с
BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.4,
           0.5, 0.75, 1, 2, 3, 4, 5, 6, 8)

http_requests = Counter("http_requests_total", "Запросы к API", ["method", "path", "status"])
http_duration = Histogram(
    "http_request_duration_seconds", "Время ответа API", ["method", "path"], buckets=BUCKETS
)
http_in_flight = Gauge("http_in_flight_requests", "Запросы в обработке")
model_predictions = Counter("model_predictions_total", "Вызовы модели", ["result"])
model_duration = Histogram(
    "model_prediction_duration_seconds", "Время работы модели", buckets=BUCKETS
)
model_in_flight = Gauge("model_in_flight", "Одновременные вызовы модели")
model_rejected = Counter("model_rejected_total", "Отказы в очереди модели")
cache_requests = Counter("cache_requests_total", "Обращения к Redis", ["result"])
pool_in_use = Gauge("pg_pool_in_use", "Занятые соединения PostgreSQL")

for result in ("violation", "ok", "error", "timeout"):
    model_predictions.labels(result)
for result in ("hit", "miss", "error"):
    cache_requests.labels(result)
