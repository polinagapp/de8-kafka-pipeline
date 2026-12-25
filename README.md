<img width="1920" height="1200" alt="image" src="https://github.com/user-attachments/assets/3da910b6-592a-4ce7-a512-52fe2ab39154" /># DE-8. Потоковая обработка заказов в Kafka

Практика по потоковой обработке: `producer.py` шлет события заказов в Kafka,
`consumer.py` проверяет схему, дедуплицирует, считает минутные агрегаты и пишет в PostgreSQL.

## Схема пайплайна

producer.py -> Kafka (topic orders, 3 partitions, key = customer_id) -> consumer.py -> PostgreSQL
                                                                               |-> orders_dlq (битые)
                                                                               |-> orders_late (опоздавшие > 2 мин)

Мониторинг: Streamlit поверх PostgreSQL (`dashboard.py`).

## Запуск

1. Поднять Kafka (KRaft, без ZooKeeper) и PostgreSQL:

   docker compose up -d

2. Создать топики:

   docker exec de8-kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:9092 \
     --create --topic orders --partitions 3 --replication-factor 1
   docker exec de8-kafka /opt/kafka/bin/kafka-topics.sh \
     --bootstrap-server localhost:9092 \
     --create --topic orders_dlq --partitions 1 --replication-factor 1

3. Применить схему БД:

   Get-Content .\sql\init.sql | docker exec -i de8-postgres psql -U de8 -d de8db

4. Скопировать `.env.example` в `.env`:

   Copy-Item .env.example .env

5. Создать venv и установить зависимости:

   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt

6. Запустить в разных терминалах:

   python producer.py
   python consumer.py
   streamlit run dashboard.py

## Что где лежит

- `producer.py` - генератор: 5–20 событий/с, 1% дублей, 2% опоздавших
  (`event_ts` на 1–3 минуты в прошлом), 0.5% битых (невалидный JSON или
  отсутствует обязательное поле). Ключ сообщения - `customer_id`.
- `consumer.py` - читает `orders`, валидирует JSON и поля. Битые уходят в
  `orders_dlq` с причиной (`invalid_json` / `missing_field:*`).
  Валидные проверяются на дубль по `order_id` (в `orders_raw` и `orders_late`).
  Если окно ещё открыто (допустимое опоздание 2 минуты) - пишем в `orders_raw`
  и пересчитываем окно в `agg_orders_1m` через UPSERT. Если позже - в `orders_late`.
- `sql/init.sql` - таблицы `orders_raw`, `agg_orders_1m`, `orders_late`, `pipeline_metrics`.
- `dashboard.py` - Streamlit с автообновлением (Streamlit autorefresh, 5 сек):
  processed, доля дублей, доля DLQ, late, выручка по минутам, таблица агрегатов.
- `verify.py` - сверка БД и метрик.

## Принятые решения

- Дедупликация по `order_id`: проверка наличия в `orders_raw` / `orders_late` + `PRIMARY KEY`.
- Агрегаты по `date_trunc('minute', event_ts)` в UTC. `agg_orders_1m` пересчитывается
  целиком для окна через `INSERT ... ON CONFLICT (window_start) DO UPDATE`, так идемпотентно.
- Топ-3 товара считаются по суммарному `qty`.
- Ручной коммит офсетов: `enable.auto.commit=false`, `consumer.commit(message=msg, asynchronous=False)`
  только после успешной записи в БД / DLQ.
- Опоздавшие позже 2 минут пишутся в `orders_late` и не попадают в `agg_orders_1m`.
  При этом `orders_raw + orders_late` дает все уникальные валидные события.

## Проверка надёжности

Генератор работал ~18 минут (с 17:08 до 17:26). Консьюмер дважды останавливался
и перезапускался во время потока.

Итоги прогона:

- `producer.py`:
  - unique valid events: 16538
  - unique valid revenue: 209674240.93
  - duplicates sent: 179
  - late sent: 325
  - broken sent: 94

- `verify.py` после остановки генератора и обработки очереди:
  - orders_raw: count=16447, revenue=208604771.31
  - agg_orders_1m: windows=36, revenue=208604771.31
  - orders_late: count=91, revenue=1069469.62
  - metrics: processed=16447, duplicates=179, dlq=94, late=91
  - raw == agg: True
  - raw + late: 209674240.93

Сверка: `208604771.31 + 1069469.62 = 209674240.93` - совпадает со счетчиком
уникальной валидной выручки генератора. `16447 + 91 = 16538` - совпадает с числом
уникальных валидных событий. Потерь и задвоений после перезапусков нет.
Дубли (179) и битые (94) не попали в агрегаты.

## Дашборд

Скриншот дашборда приложен ниже (Streamlit показывает processed, долю дублей ~1.02%,
DLQ ~0.49%, late и график выручки по минутам).
<img width="1920" height="881" alt="Снимок экрана (365)" src="https://github.com/user-attachments/assets/12456457-34fc-4c34-a3ed-d2c3b625a8d5" />
<img width="1920" height="1051" alt="Снимок экрана (366)" src="https://github.com/user-attachments/assets/d290e91d-6fd9-4e09-99f3-d52fbe94ebe3" />


