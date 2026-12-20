# evcharge

Сервис для сети зарядных станций электромобилей. Сервисы на Go,
общаются через RabbitMQ:

- gateway - HTTP-вход
- sessions - сессии зарядки, хранит их в PostgreSQL
- stations - станции

## Запуск

```
docker compose up --build -d
```

Создать сессию зарядки:

```
POST http://localhost:8080/api/v1/sessions

{"lat": 53.3474, "lon": 83.7784, "connector": "CCS2", "power_kw": 50}
```

Веб-интерфейс RabbitMQ: `http://localhost:15672`, логин и пароль `evcharge`

## Тесты

Тесты отправляют запросы в stations через RabbitMQ, перед запуском
система должна быть поднята:

```
go test -v ./services/stations
```

## Команды и ответы

Примеры сессий и станций используют один обменник `evcharge.commands` типа
`direct`. Отправитель указывает ключ команды. По привязке ключа RabbitMQ
выбирает очередь, а сервис по `d.RoutingKey` выбирает функцию.

| Отправитель | Ключ | Очередь | Функция |
|---|---|---|---|
| gateway | sessions.create | sessions.commands | createSession |
| gateway | sessions.get | sessions.commands | getSession |
| gateway | sessions.finish | sessions.commands | finishSession |
| sessions | stations.find | stations.commands | findStation |
| gateway | stations.list | stations.commands | listStations |
| gateway | stations.status | stations.commands | setStatus |

Например, просмотр и завершение сессии передают одинаковый JSON
`{"session_id":1}`. Разницу между ними задают ключи `sessions.get`
и `sessions.finish`. Каждый экземпляр sessions умеет обработать обе
команды, поэтому при запуске ещё одного экземпляра он подписывается
на ту же очередь. Каждую доставку получает один потребитель.

Для ответов у каждого экземпляра gateway одна временная очередь. Её имя
передаётся в `reply_to`, номер запроса в `correlation_id`. Обработчик HTTP
ждёт ответ в своём канале Go. Если время ожидания вышло, поздний ответ
игнорируется.

Поиск станции выполняется асинхронно. При создании сессии gateway получает
статус `searching`. Результат поиска приходит в `sessions.assign`.
Сервис sessions обновляет запись по `session_id`. Статус можно узнать
запросом `GET /api/v1/sessions/{id}`.

Привязки объявляются при запуске в `internal/messaging/commands.go`.
В AsyncAPI канал отправителя соответствует ключу, канал получателя —
очереди. В операции получения ключ записан в `x-routing-key`.
