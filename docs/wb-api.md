# Контракт клиента WB

Клиент использует настройки `WB_CONTENT_API_URL`, `WB_MARKETPLACE_API_URL` и `WB_API_TOKEN` из [.env.example](../.env.example). Значение токена передаётся в заголовке `Authorization` и маскируется в журнале. `WB_COMMON_API_URL` пока зарезервирован.

## Методы и ограничения

- [Список карточек](https://dev.wildberries.ru/docs/openapi/item-management#tag/listings/paths/~1content~1v2~1get~1cards~1list/post): POST `/content/v2/get/cards/list` на Content API, JSON `settings.cursor.limit` до 100 и `settings.filter.withPhoto = -1`. Каждая следующая страница использует `cursor.updatedAt` и `cursor.nmID`; окончание определяется по `cursor.total < limit`. Из `cards[].sizes[].chrtID` и `skus` строится отображение баркода на множество размеров. Ошибка страницы прерывает чтение всего каталога.
- Получение остатков выполняется методом POST `/api/v3/stocks/{warehouseId}` с JSON `{"chrtIds":[123]}` и принимает до 1000 идентификаторов. В ответе `stocks` содержит пары `chrtId` и `amount`. Отсутствие позиции отличается от явного нуля. [WB API](https://dev.wildberries.ru/docs/openapi/item-management#tag/sellerWarehousesInventory/paths/~1api~1v3~1stocks~1%7BwarehouseId%7D/post)
- Для обновления остатков используется PUT того же пути с JSON `{"stocks":[{"chrtId":123,"amount":0}]}` и пакетом до 1000 позиций. Успешный ответ — HTTP 204. Для первого раунда разрешён склад `176488`, для второго — `176488` и `454567`. [WB API](https://dev.wildberries.ru/docs/openapi/item-management#tag/sellerWarehousesInventory/paths/~1api~1v3~1stocks~1%7BwarehouseId%7D/put)

Лимит карточек — 80 запросов в минуту на продавца, интервал 750 мс, burst 5. Чтение и запись остатков делят лимит 300 запросов в минуту на продавца, интервал 200 мс, burst 20; по документации каждый 4xx учитывается как 10 запросов. Лимиты и заголовки `X-Ratelimit-Retry`, `X-Ratelimit-Reset`, `X-Ratelimit-Limit`, `X-Ratelimit-Remaining` описаны в [документации WB](https://dev.wildberries.ru/en/docs/openapi/api-information#tag/Request-Limits). Заголовки Retry и Reset задают время в секундах до повтора и до восстановления полного burst; Limit и Remaining — максимальный и доступный burst. В официальной песочнице действует ограничение один запрос в секунду на группу методов; учебный стенд может отличаться. Клиент передаёт вызывающему коду ошибки HTTP, лимиты и таймауты; общий ограничитель, повтор, сверка после таймаута и отмена старых пакетов реализованы отдельным координатором B5.

При чтении клиент объединяет строки с одинаковыми `chrtId` и `amount`. Если значения расходятся, клиент отклоняет весь ответ. Место применения лимита и поведение сверки описаны в [архитектуре](architecture.md#отправка-и-восстановление).

Для полного перечня остатков Marketplace требует собрать идентификаторы размеров из каталога и читать их пакетами. Отдельный [аналитический отчёт](https://dev.wildberries.ru/news/336/wb-api-digest-august-2026) обновляется с задержкой и требует токен аналитики, поэтому для контрольного чтения B3 не используется. Ответ 204 не подтверждает момент фактического изменения; WB также предупреждает, что ошибочные имена полей могут привести к 204 без изменения остатка.

## Сборочные задания FBS во втором раунде

Клиент читает новые задания через GET `/api/v3/orders/new` и создаёт открытую поставку через POST `/api/v3/supplies`. WB возвращает ID поставки с HTTP 201. PATCH `/api/marketplace/v3/supplies/{supplyId}/orders` принимает список идентификаторов в поле `orders`. Добавление в поставку переводит задания в сборку. [WB API](https://dev.wildberries.ru/docs/openapi/orders-fbs)

Для маркировки используется PUT `/api/v3/orders/{orderId}/meta/sgtin` с полем `sgtins`. Разделитель GS передаётся как управляющий символ, который JSON-кодировщик экранирует. POST `/api/marketplace/v3/orders/meta` принимает список идентификаторов в поле `orders` и возвращает метаданные для сверки кода. Учебный WB подтвердил наличие маршрута добавления заданий в поставку и доступность чтения метаданных. Запрос списка поставок на учебном WB возвращает HTTP 405. [WB API](https://dev.wildberries.ru/docs/openapi/orders-fbs)
