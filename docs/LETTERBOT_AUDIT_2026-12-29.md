# Letterbot. Проверка надёжности и план исправлений

29 декабря 2026 года · [проверенная версия 6d868a6](https://github.com/SergioTheFirst/letterbot/commit/6d868a64cee7a96efe43d3fe648877e2ecadfa62) · [проверки и план в PR №141](https://github.com/SergioTheFirst/letterbot/pull/141)

**Найдено 12 дефектов.** Шесть имеют приоритет P1 из-за риска неверного получателя, пропуска письма, остановки опроса, подмены содержимого или повтора уведомления. Ещё шесть относятся к запуску, управлению каналами и диагностике. Для 11 дефектов воспроизведено поведение функций в изолированных тестах. Пункт 12 установлен по коду. Возможные последствия отделены от наблюдавшегося результата. Рабочий код остался без изменений.

**Главный риск сейчас.** После правки логина или состава ящиков дашборд может сообщить об успешном сохранении MAX, хотя рабочий процесс продолжит использовать предыдущий канал. До исправления при такой смене остановить процесс обработки почты, проверить сохранённые настройки и запустить его заново. Перед работой с реальной почтой проверить маршрут на тестовом ящике. Если сервер IMAP был недоступен при запуске, после восстановления связи перезапустить Letterbot и проверить время последнего опроса каждого ящика.

| Приоритет | Пункты | Что исправить |
| --- | --- | --- |
| P1 | 01 | Исключить отправку прежнему получателю после отклонённой смены маршрута |
| P1 | 02–05 | Восстановить повторный опрос и надёжную идентификацию писем |
| P1 | 06 | Исключить повтор и ложное подтверждение напоминаний |
| P2 | 07–08 | Согласовать запуск с дашбордом и упростить возврат в Telegram |
| P2 | 09–12 | Показывать верное состояние предупреждений, ящиков и мессенджера |

## Что проверено

| Проверка | Результат |
| --- | --- |
| [Штатные проверки исходной версии](https://github.com/SergioTheFirst/letterbot/actions/runs/52595486714) | Python 3.10. Linux — 3 117 прошли, 9 пропущены. [Windows, идентичное дерево файлов 9326258](https://github.com/SergioTheFirst/letterbot/actions/runs/52593417321/job/162740493131) — 3 124 прошли, 2 пропущены |
| [Контрольный набор](https://github.com/SergioTheFirst/letterbot/actions/runs/52595486714/job/162747610576) | 138 из 138 примеров. Проверены тип документа, сумма, срок и действие |
| [Сборка Windows](https://github.com/SergioTheFirst/letterbot/actions/runs/52595486963/job/162747611888) | Проверка комплекта поставки `VERIFY_DIST PASS` |
| [Дополнительные сценарии](https://github.com/SergioTheFirst/letterbot/actions/runs/52596450827) | [Linux](https://github.com/SergioTheFirst/letterbot/actions/runs/52596450827/job/162750933943) — 3 131 тест пройден, 9 пропущены. [Windows](https://github.com/SergioTheFirst/letterbot/actions/runs/52596450827/job/162750934723) — 3 138 пройдены, 2 пропущены. На каждой системе добавилось 14 пройденных проверок |
| Интерфейс MAX | Реальный код формы, имитация страницы и ответов сервера в JavaScript. Результаты ниже |

[Временный файл проверок](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py) содержит 11 тестовых функций, 14 вариантов с учётом параметров. Они проверяют, что на исходной версии **воспроизводится ошибка**. Поэтому успешный прогон этих тестов подтверждает наблюдение. В рабочий набор такие утверждения не включены. Для исправлений нужно заменить их проверками правильного результата.

<details>
<summary>Как воспроизвести 14 проверок локально без изменения рабочей копии</summary>

Выполнить в клоне репозитория с настроенным окружением Python 3.10. Команды создают отдельную папку рядом с рабочей копией. Использовать свободное имя папки. В проверочной ревизии менялся только временный файл тестов.

```powershell
git fetch origin refs/pull/141/head
if ($LASTEXITCODE -ne 0) { throw 'Не удалось получить ревизию проверки' }
git worktree add --detach ../letterbot-check-20261229 cb3a5196352bedc76679ba97b179a9854bbc5feb
if ($LASTEXITCODE -ne 0) { throw 'Не удалось создать отдельную рабочую копию' }
Push-Location ../letterbot-check-20261229 -ErrorAction Stop
try {
    python -m pytest -q mailbot_v26/tests/test_letterbot_audit_20261229.py
} finally {
    Pop-Location
}
```

Ожидаемый вывод для проверочной ревизии — `14 passed`. Запуск этого файла отдельно от общего набора на рабочей станции не проводился.

</details>

**Границы проверки.** Проверялись репозиторий, временные INI, тестовые хранилища, имитация IMAP и отправителя. На рабочей станции PowerShell завершался до выполнения команд из-за ошибки совместимости с CET. Использованы журналы GitHub Actions. Реальные учётные записи, действующая база и доставка в живые чаты не проверялись. Данных о фактической потере писем или отправке постороннему получателю нет.

## P1. Исправить в первую очередь

### 01. После смены логина остаётся прежний получатель

**Сценарий.** В режиме двух INI изменить логин работающего ящика, затем включить MAX. Обе записи через API возвращают 200. На диске выбран MAX, но попытка обновления возвращает `None`. В процессе остаётся прежний маршрут. Есть риск отправки следующего уведомления в старый чат. Реальную отправку этому чату не проверяли.

**Причина.** Поиск по старой паре «идентификатор ящика, логин» в новой конфигурации вызывает `KeyError`. Отказ и отсутствие изменений дают одинаковый результат. При этом интерфейс обещает переключение при следующей проверке, а `applied` и `applied_at` всегда пусты.

**Исправить.** Отделить сохранённую версию от применённой. Проверять состав ящиков при смене маршрута. Если безопасное применение невозможно, остановить отправку по отозванному маршруту, сохранить очередь и показать «Нужен перезапуск» с причиной. Не подменять логины или пароли работающих ящиков. Показывать подтверждение от процесса с временем и активным каналом.

**Приёмка.** Проверить смену логина, удаление одного из двух ящиков, смену получателя MAX и возврат в Telegram. После обнаружения конфликта нет новых отправок на прежний адрес. После перезапуска в очереди ничего не пропало, доставленное ранее не отправилось повторно.

[Проверка 31–42](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L31-L42) · [start.py 456–478](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L456-L478) · [start.py 2652–2673](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L2652-L2673) · [settings_api.py 1338–1348](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/settings_api.py#L1338-L1348) · [settings_text.py 909–911](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/settings_text.py#L909-L911)

### 02. Пропуск письма после сбоя первой загрузки

**Сценарий.** В выборку за последние 24 часа попало письмо, полученное за 59 минут до запуска. На первом опросе сервер не отдаёт тело UID 1. На втором сервер исправен. Обе выборки пусты, курсор уже равен 1, счётчик попыток удалён. Письмо осталось на сервере, но Letterbot прошёл мимо него.

**Причина.** Первый опрос сохраняет время проверки даже при неудачной загрузке. Следующий уже применяет границу времени запуска. UID попадает в число пропущенных по правилам и считается обработанным.

**Исправить.** Для каждого ящика сохранять номера уже отобранных писем (UID), обработка которых ещё не завершилась. Привязывать этот ограниченный список к версии нумерации IMAP (`UIDVALIDITY`). Повторять их независимо от новой временной границы. Не расширять окно на весь архив. Завершать UID после сохранения, подтверждённого дубля или явной регистрации исчерпанных попыток.

**Приёмка.** Два опроса с перезапуском и без, затем отдельная проверка при смене `UIDVALIDITY`. После восстановления сервера ровно одна запись и одно уведомление. При постоянном отказе видна причина пропуска. Отдельно проверить сбой сохранения и отложенные UID при серии ошибок.

[Проверка 76–96](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L76-L96) · [start.py 546–556](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L546-L556) · [start.py 2887–2897](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L2887-L2897) · [imap_client.py 445–457](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/imap_client.py#L445-L457) · [imap_client.py 768–775](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/imap_client.py#L768-L775) · [imap_client.py 1061–1089](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/imap_client.py#L1061-L1089)

### 03. После временного отказа при запуске ящик выпадает из опроса

**Сценарий.** Единственный IMAP-сервер не ответил вовремя при входе. Стартовая проверка возвращает `FAILED` и пустой список опроса. По коду в режиме двух INI дальнейшие повторы идут только по этому списку. Даже смена канала сохраняет отфильтрованный состав. Если сеть восстановится, одного ожидания недостаточно.

**Исправить.** Сохранять перечень всех настроенных ящиков. Для сетевых ошибок назначать следующую попытку через существующий механизм задержек. Ошибки пароля показывать отдельно и ограничить повторные входы. После успешного подключения автоматически вернуть ящик в опрос и обновить статус.

**Приёмка.** Проверить отказ одного из двух ящиков и отказ всех. Восстановление без перезапуска, исправный ящик не задерживается. Дашборд показывает время следующей попытки и последнего успешного опроса каждого ящика.

[Проверка 126–136](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L126-L136) · [mail_accounts.py 240–245](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/health/mail_accounts.py#L240-L245) · [mail_accounts.py 327–344](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/health/mail_accounts.py#L327-L344) · [start.py 2440–2457](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L2440-L2457) · [start.py 2659–2663](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L2659-L2663) · [start.py 2723–2729](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L2723-L2729)

### 04. При восстановлении очереди можно получить другое письмо

**Сценарий.** В очереди сохранены UID 7 и `UIDVALIDITY=100` без `Message-ID`. После перезапуска сервер не сообщает текущую версию нумерации. В тесте под UID 7 задано другое письмо. Функция возвращает его как найденное. Смену нумерации на реальном сервере тест не моделирует. Затем обработчик использует прежний внутренний идентификатор письма.

**Исправить.** Использовать подтверждённую версию нумерации текущего подключения, в том числе из ответа на выбор папки. Если её нет, требовать точное совпадение известного `Message-ID`. Когда обе проверки невозможны, отложить восстановление с явной причиной и ограничением попыток. Не отмечать временную ошибку как удаление письма.

**Приёмка.** Без подтверждения не загружать тело. Проверить совпавшую, изменившуюся и неизвестную версию, отсутствие ID, единственное и неоднозначное совпадение. Запись очереди сохраняет связь с исходным письмом.

[Проверка 99–106](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L99-L106) · [imap_client.py 415–443](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/imap_client.py#L415-L443) · [imap_client.py 1012–1027](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/imap_client.py#L1012-L1027) · [start.py 1383–1408](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L1383-L1408)

### 05. Большое письмо теряет исходный идентификатор и дату

**Сценарий.** При лимите 1 МБ сервер сообщает размер 3 МБ. IMAP уже получил `Message-ID`, но в укороченной копии нет ни его, ни `Date`. Именно эту копию рабочий процесс читает при сохранении. После перенумерации ящика возможны дубли или невозможность найти оригинал. Полный цикл повторной доставки здесь не моделировался.

**Исправить.** Переносить проверенный ID и дату из заголовков, использовать уже прочитанный ID по UID при отсутствии его в копии. Сохранить ограничение размера и текущее правило дедупликации при повторной синхронизации. Не загружать тело ради метаданных.

**Приёмка.** Большое письмо с прежним ID и новым UID после смены `UIDVALIDITY` не создаёт второе уведомление. Очередь восстанавливает недоставленное письмо. Некорректный или отсутствующий ID обрабатывается по правилам пункта 04.

[Проверка 109–115](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L109-L115) · [imap_client.py 955–976](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/imap_client.py#L955-L976) · [start.py 2940–2972](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L2940-L2972) · [start.py 812–827](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L812-L827)

### 06. Напоминание может прийти дважды или ошибочно считаться доставленным

**Сценарий.** У напоминания три проблемных исхода. При потере ответа (`maybe_delivered=True`) резерв снимается, повтор получает другой ключ из-за изменения времени. Когда запись снова попадает в выборку, отправитель вызывается второй раз. При недоступном журнале SQLite отправка всё равно начинается. При совпадении ключа напоминание сразу считается доставленным, хотя прежний резерв мог остаться без подтверждения.

**Исправить.** Привязать ключ к неизменному ID конкретного напоминания. Различать резерв, подтверждение, однозначный отказ и неизвестный результат. При недоступном журнале повторять только резервирование. При неизвестном результате сохранить резерв и показать статус без автоматической повторной отправки. Согласовать переход со старыми ключами. За основу взять уже действующую защиту обычных писем.

**Приёмка.** Для MAX и Telegram проверить два цикла и перезапуск. Потеря ответа даёт одну попытку отправки и статус «Результат неизвестен». При сбое SQLite отправок нет. При подтверждённом временном отказе допустим повтор. Два разных напоминания по одному письму остаются независимыми.

[Проверка 140–163](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L140-L163) · [start.py 1059–1071](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L1059-L1071) · [start.py 2272–2325](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L2272-L2325) · [storage.py 368–396](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/bot_core/storage.py#L368-L396) · [max_sender.py 151–158](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/worker/max_sender.py#L151-L158) · [test_max_integration.py 175–211](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/tests/test_max_integration.py#L175-L211)

## P2. Исправить после защиты доставки и очереди

### 07. Мастер настройки ждёт, когда дашборд уже разрешает запуск

**Сценарий.** Поочерёдно убрать `port` и `use_ssl` из работающего INI с MAX. В обоих случаях `/api/accounts/status` возвращает `startup_blocked=false`, а `_ready()` возвращает `False`. При таком расхождении временный сервер продолжает ждать. Дашборд и загрузчик используют 993 и SSL по умолчанию, а отдельная проверка требует явного указания обоих значений.

**Исправить и проверить.** Вынести общую проверку готовности. При отсутствии ключей использовать те же значения по умолчанию. При ошибочно заполненном поле показать конкретную причину и открыть его для правки. Проверить отдельно пропуск каждого ключа, обоих, неверный порт и неверное логическое значение. Дашборд, мастер и рабочий процесс должны согласованно разрешать или блокировать запуск.

[Проверка 45–51](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L45-L51) · [accounts_status.py 367–397](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/accounts_status.py#L367-L397) · [config_loader.py 269–278](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/config_loader.py#L269-L278) · [config_bootstrap.py 473–486](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/tools/config_bootstrap.py#L473-L486) · [dashboard_setup.py 18–24](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/tools/dashboard_setup.py#L18-L24) · [dashboard_setup.py 48–54](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/tools/dashboard_setup.py#L48-L54)

### 08. Заглушка чата блокирует возврат из MAX в Telegram

**Сценарий.** Есть рабочий общий чат и токен Telegram, в одном ящике осталось `telegram_chat_id=CHANGE_ME` из шаблона. MAX включается, возврат даёт HTTP 422. В режиме MAX поле индивидуального чата скрыто, а при редактировании ящика исключено из запроса.

**Исправить и проверить.** До смены канала показать конкретный ящик и выбор «Использовать общий чат» или «Указать другой чат». Применять исправление и переключение одной записью после подтверждения. Проверить два ящика, один с заглушкой, второй с действующим собственным чатом. Отмена оставляет MAX включённым, второй чат не меняется. Отказ при действительно ненастроенном Telegram сохранить.

[Проверка 54–59](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L54-L59) · [config_bootstrap.py 258–270](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/tools/config_bootstrap.py#L258-L270) · [accounts_status.py 435–453](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/accounts_status.py#L435-L453) · [settings_api.py 837–841](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/settings_api.py#L837-L841) · [settings.js 438–460](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/static/settings.js#L438-L460)

### 09. Предупреждение о сбое IMAP считается отправленным до ответа мессенджера

**Сценарий.** Менеджер записывает `last_alert_sent_at_utc` сразу при принятии решения. Даже без вызова отправителя через минуту такое же событие подавляется. Если отправитель вернёт явный отказ, рабочий цикл лишь запишет результат в журнал. Интервал подавления уже отсчитывается.

**Исправить и проверить.** Разделить «нужно уведомить» и «доставка подтверждена». Хранить одно ожидающее предупреждение на тип сбоя и ящик. Предусмотреть ограниченный повтор при однозначном временном отказе независимо от опроса IMAP. Для неизвестного результата исключить автоматический дубль. Проверить отказ 429, перезапуск и успешный повтор. Отдельно проверить восстановление почты до повтора, чтобы не отправить устаревшую тревогу.

[Проверка 118–123](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L118-L123) · [runtime_health.py 134–158](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/mail_health/runtime_health.py#L134-L158) · [start.py 3041–3046](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L3041-L3046) · [start.py 3097–3110](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L3097-L3110)

### 10. Диагностика принимает служебные разделы за почтовые ящики

**Сценарий.** В тестовой конфигурации Telegram загрузчик видит один ящик, а проверка `accounts.ini` в Doctor добавляет к нему `telegram` и `gigachat`, затем возвращает `WARN`. Служебные разделы исключаются целиком только при активном MAX. Отдельная проверка подключения IMAP использует другой список.

**Исправить и проверить.** Применить единое правило отбора ящиков и наследования общего чата. Проверить Telegram с общим чатом, индивидуальный чат и MAX, добавить служебные разделы. Список реальных ящиков совпадает с загрузчиком, лишних предупреждений нет.

[Проверка 62–67](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L62-L67) · [doctor.py 450–458](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/doctor.py#L450-L458) · [doctor.py 499–521](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/doctor.py#L499-L521) · [config_loader.py 252–279](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/config_loader.py#L252-L279)

### 11. Отсутствие пароля в Doctor даёт предупреждение вместо ошибки

**Сценарий.** Удалить пароль единственного ящика. Компонент `accounts.ini` возвращает `WARN`. Внутренний список содержит русские строки, а признак критичности проверяется сравнением с английскими. То же расхождение видно для логина, сервера и отдельных ошибок порта и SSL. Итоговый код завершения всей команды Doctor отдельно не проверялся.

**Исправить и проверить.** Определять критичность по кодам ошибок до перевода текста. В обеих локалях проверить пропуск логина, пароля, сервера, порт вне диапазона и ошибочное значение SSL. Критическая ошибка даёт `FAIL`, тексты локализованы, значения секретов в отчёт не попадают.

[Проверка 70–73](https://github.com/SergioTheFirst/letterbot/blob/cb3a5196352bedc76679ba97b179a9854bbc5feb/mailbot_v26/tests/test_letterbot_audit_20261229.py#L70-L73) · [doctor.py 522–578](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/doctor.py#L522-L578) · [doctor.py 604–609](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/doctor.py#L604-L609)

### 12. Сбой MAX отражается в диагностике Telegram

**Установлено по коду.** Стартовая проверка читает состояние MAX, а сохраняет его в компоненте Telegram. В обычной очереди успешная доставка записывается с номером попытки без признака канала. Дашборд для этого компонента советует проверять Telegram. В расширенном обработчике при успехе уже передаётся режим доставки, но в обработчике исключения стоит `html`. Это мешает найти причину сбоя. Само имя события не доказывает отправку сообщения в Telegram.

**Исправить и проверить.** Передавать явный канал в состоянии и событиях, сохранить чтение исторических записей и текущие имена событий. Не угадывать канал старой записи по сегодняшним настройкам. На тестовом отказе MAX проверить карточку «MAX», текст причины и отсутствие ошибки у Telegram. Повторить для обоих обработчиков после обратного переключения.

[startup_health.py 96–112](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/system/startup_health.py#L96-L112) · [start.py 1102–1118](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L1102-L1118) · [start.py 1249–1263](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/start.py#L1249-L1263) · [processor.py 9689–9718](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/pipeline/processor.py#L9689-L9718) · [app.py 1335–1355](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/app.py#L1335-L1355)

## Три сценария для отдельной проверки

Они не входят в число 12 дефектов. Для первого нужна договорённость о поведении интерфейса, для остальных нужен сквозной тест.

1. **Можно включить MAX даже после неудачного теста.** В тесте исходного `settings.js` использовалась имитация страницы и ответов API. После `max_auth`, `max_target` и `max_unknown` форма всё ещё отправляла `max.enabled=true`. Сервер проверяет формат, но не факт доставки. Предлагаю по умолчанию сохранять непроверенные настройки как черновик, оставлять текущий канал и после успешного теста предложить «Получил сообщение, включить MAX». При изменении бота или получателя сбрасывать подтверждение. Тест отправлять только по явному нажатию. Проверить отдельно ручной ID и привязку по ссылке. [settings.js 634–641](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/static/settings.js#L634-L641) · [settings.js 692–717](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/static/settings.js#L692-L717) · [settings_api.py 732–758](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/settings_api.py#L732-L758)
2. **Старая вкладка после первого запуска Windows.** Временная панель перезагружает страницу после записи, затем сервер закрывается. Рабочий сервер при стандартной настройке использует новый ключ сессии. Проверить сразу вторую правку в той же вкладке, в том числе при медленном старте. Если она отклонена, дождаться готовности рабочего сервера и загрузить новую сессию. Защиту запросов сохранить. [settings.js 282–285](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/static/settings.js#L282-L285) · [dashboard_setup.py 48–54](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/tools/dashboard_setup.py#L48-L54) · [letterbot.bat 85](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/letterbot.bat#L85) · [app.py 2709–2720](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/web_observability/app.py#L2709-L2720)
3. **Пустой дайджест до объединения ящиков.** В Telegram у А нет данных, у Б есть данные, но дайджест его чата отключён. В том же временном окне объединить оба ящика в MAX с включёнными дайджестами. Проверить, не подавит ли отметка «пусто» для А сводку всей группы. Повторить для дня и недели. При подтверждении учитывать получателя и состав группы в ключе пустой выборки. Для прежнего состава сохранить правило одной проверки за окно. Не сбрасывать защиту уже отправленных сводок. [digest_scheduler.py 527–528](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/pipeline/digest_scheduler.py#L527-L528) · [digest_scheduler.py 870–896](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/pipeline/digest_scheduler.py#L870-L896) · [digest_scheduler.py 1056–1060](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/pipeline/digest_scheduler.py#L1056-L1060) · [digest_scheduler.py 1261–1264](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/mailbot_v26/pipeline/digest_scheduler.py#L1261-L1264)

## План внедрения

| Очередь | Объём | Условие завершения |
| --- | --- | --- |
| 1 | Маршрут и подтверждение применения, 01. Отдельно согласовать поведение черновика MAX | При отказе новый статус виден в дашборде. После отклонённой смены прежний чат не получает новых сообщений |
| 2 | Получение и восстановление почты, 02, 04, 05 | После двух циклов и перезапуска нет пропусков, подмены письма или дублей при перенумерации |
| 3 | Повтор подключения и предупреждения, 03, 09 | Ящик сам возвращается в работу. Подтверждение предупреждения записывается после ответа |
| 4 | Отложенные напоминания, 06 | При потере ответа нет повтора. При недоступном журнале отправка не начинается |
| 5 | Настройка, переходы между каналами и диагностика, 07, 08, 10–12. Отдельно проверить вкладку и дайджесты | Настройка из чистой папки и обновление прежней конфигурации проходят без ручной правки INI. Отчёт указывает правильный канал |

Этапы 2–4 можно вести независимо после фиксации проверок. На каждом этапе сначала добавить тест ожидаемого результата и подтвердить сбой на исходной версии. После правки проверить оба канала, смену состояния и перезапуск. Изменения схемы хранения делать отдельно, если без них нельзя обеспечить сохранность очереди.

### Проверка на рабочей станции

Запускать из корня репозитория в подготовленном окружении Python 3.10. Первые три команды проверяют отдельные группы. Последние три нужны для общей проверки на изолированных тестовых данных перед объединением правок кода.

```powershell
python -m pytest -q mailbot_v26/tests/test_max_integration.py mailbot_v26/tests/test_settings_editor_api.py mailbot_v26/tests/test_settings_accounts_status.py mailbot_v26/tests/test_config_bootstrap.py mailbot_v26/tests/test_doctor_mode.py
python -m pytest -q mailbot_v26/tests/test_imap_cursor_commit.py mailbot_v26/tests/test_imap_refetch.py mailbot_v26/tests/test_ingest_message_id_dedup.py mailbot_v26/tests/test_mail_account_healthcheck.py mailbot_v26/tests/test_runtime_health.py
python -m pytest -q mailbot_v26/tests/test_delivery_invariants.py mailbot_v26/tests/test_snooze_return_delay.py mailbot_v26/tests/test_digest_account_scope.py mailbot_v26/tests/test_system_health_modes.py
python -m compileall mailbot_v26 -q
python -m pytest -q --tb=short
python -m mailbot_v26.tools.eval_golden_corpus
```

**Перед выпуском.** В отдельном профиле Windows с тестовым ящиком и тестовыми чатами пройти первичную настройку, получить одно уведомление, сменить канал, отключить сеть, восстановить её и перезапустить приложение. Сверить фактического получателя, журнал и дашборд. Использовать только синтетическую почту. Действующее ограничение на выпуск из [журнала проекта](https://github.com/SergioTheFirst/letterbot/blob/6d868a64cee7a96efe43d3fe648877e2ecadfa62/CONTINUITY.md#L77) остаётся в силе.

**Условия остановки и отката.** Любая отправка на прежний маршрут после отклонённого переключения, пропущенное письмо, подмена содержимого или повтор при неизвестном результате блокируют выпуск. Остановить отправку, сохранить актуальную очередь, журнал подтверждений и состояние IMAP. Вернуть совместимую версию приложения и проверенную конфигурацию. Перед возобновлением сверить адресата и неопределённые отправки. Не сбрасывать курсор и не откатывать журнал доставок вслепую.
