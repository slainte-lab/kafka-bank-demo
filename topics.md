# Топики Kafka — настрой сам

## Созданные автоматически
- `bank-transactions` — все транзакции (3 партиции)

## Создай сам через UI или команду

```bash
# Подключиться к серверу
ssh slainte@130.255.170.252

# Перейти в kafka
cd C:\kafka\kafka_2.13-3.9.0
set JAVA_HOME=C:\kafka\jdk\jdk-21.0.7+6
set PATH=%JAVA_HOME%\bin;%PATH%
set JMX_PORT=

# Создать топик
bin\windows\kafka-topics.bat --create \
  --topic <имя> \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1

# Список топиков
bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092

# Описание топика
bin\windows\kafka-topics.bat --describe --topic bank-transactions --bootstrap-server localhost:9092

# Читать топик в реальном времени (консоль)
bin\windows\kafka-console-consumer.bat --topic bank-transactions --bootstrap-server localhost:9092 --from-beginning
```

## Идеи для экспериментов

| Топик                  | Кто пишет              | Кто читает              |
|------------------------|------------------------|-------------------------|
| `bank-transactions`    | бэкенд (POST /api/transaction) | SSE стрим, fraud detector |
| `bank-fraud-alerts`    | бэкенд (если amount > 50k) | Telegram уведомления?  |
| `bank-notifications`   | fraud detector         | пуш на фронт            |
| `bank-audit-log`       | все сервисы            | аналитика, архив        |

## Consumer groups

Каждый консьюмер с уникальным `group.id` читает топик независимо.
Несколько инстансов с одинаковым `group.id` — балансировка нагрузки по партициям.
