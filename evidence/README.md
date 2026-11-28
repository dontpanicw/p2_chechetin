# Результаты фактической проверки

Проверка выполнена 28 ноября 2026 года. Метки времени API и приложения указаны в UTC; местное время автора — UTC+3. Это сохранённый вывод работающего стенда, а не пример ожидаемого результата.

| Файл | Что проверено |
|---|---|
| [docker-up.txt](docker-up.txt) | `docker compose up -d --build --wait`: успешная сборка и готовность обоих контейнеров |
| [docker-ps.txt](docker-ps.txt) | Настоящий `docker ps` с фильтром `label=com.docker.compose.project=lab2-streaming` |
| [compose-ps.txt](compose-ps.txt) | `docker compose ps` |
| [versions.txt](versions.txt) | Версии движка Docker, Compose, Python и PostgreSQL |
| [tests.txt](tests.txt) | 6 успешно выполненных тестов, включая 2 интеграционных теста транзакций |
| [demo.txt](demo.txt) | Первый запуск: 8 принятых событий, 2 дубля, исправление прошлых суток и отказы 400/409 |
| [restart.txt](restart.txt) | Перезапуск `db` и `app`, затем ожидание `healthy` |
| [demo-after-restart.txt](demo-after-restart.txt) | Повтор: все 10 запросов распознаны как дубли, показатели сохранены |
| [api.json](api.json) | `/health`, `/status`, `/metrics`, `/reports` после перезапуска |
| [sql.txt](sql.txt) | Прямой запрос в PostgreSQL: 8 исходных и обработанных событий, сумма 192, 4 агрегата |
| [app-logs.txt](app-logs.txt) | Последние 30 строк журнала приложения на момент проверки |

Тесты создают отдельные временные схемы PostgreSQL и удаляют их после завершения; данные демонстрации не очищаются. Проверка отката использует исключение перед COMMIT, а проверка перезапуска — обычный restart контейнеров.
