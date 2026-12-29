# LetterBot

> **[EN]** A local email assistant that sends one notification per email to Telegram or MAX. The selected messenger receives the notification text.
>
> **[RU]** Локальный почтовый ассистент. На каждое письмо приходит одно уведомление в Telegram или MAX. Выбранный мессенджер получает текст уведомления.

[![License: AGPL-3.0](https://img.shields.io/badge/License-AGPL--3.0-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue.svg)](https://www.python.org/)
[![Platform: Windows](https://img.shields.io/badge/Platform-Windows%2010%2F11-lightgrey.svg)]()
[![CI](https://github.com/SergioTheFirst/letterbot/actions/workflows/ci.yml/badge.svg)](https://github.com/SergioTheFirst/letterbot/actions/workflows/ci.yml)
[![Version](https://img.shields.io/badge/Version-28.0.0-orange.svg)](https://github.com/SergioTheFirst/letterbot/releases)

---

## 🇬🇧 English

### What is LetterBot?

LetterBot is a **self-hosted email triage assistant** that connects to your mailboxes via IMAP, classifies incoming mail, and sends each message to Telegram as one clear notification — with priority, a short summary, and a suggested next action.

Think of it as a **smart filter between your inbox and your attention**.

### Why LetterBot?

Modern email is not a communication tool — it is an unstructured stream of interruptions. Your brain performs hundreds of micro-decisions per day just to triage the inbox. Psychologists call this *decision fatigue*. By evening, your capacity for good decisions has measurably declined.

LetterBot removes the triage step from your plate:

- You stop checking email every 15 minutes
- Important messages surface to you with context — not just a subject line
- You respond intentionally instead of reactively
- All of it runs on your own machine. No data leaves your control

### Who it is for

| If you are... | LetterBot solves... |
|---|---|
| A freelancer or sole trader | Missing invoices, contracts, or urgent replies buried in noise |
| A developer or sysadmin | Routing multiple mailboxes to separate Telegram chats, keeping everything local |
| A small business owner | Keeping correspondence off foreign cloud servers |
| Anyone drowning in email | Replacing compulsive inbox-checking with intentional responses |

### How it looks in Telegram

```
🟡💰 Invoice — MacroHard LLC
Pay the invoice
87,500 ₽ · due Apr 15 · 📎 invoice.xlsx

[🔵 Low] [🟡 Medium] [🔴 High]
[Snooze 2h] [Tomorrow]
```

One message. Everything you need to decide. No noise.

### Features

| Feature | Description |
|---|---|
| **Telegram notifications** | One email → one message. Priority, summary, suggested action |
| **Deterministic core** | Classification and priorities are rule-based and reproducible — no AI required |
| **AI-ready** | GigaChat (Sber) and Cloudflare Workers AI connectors with a single-request lock and automatic fallback; per-email AI summaries are on the roadmap |
| **Multi-inbox routing** | N mailboxes → N separate Telegram chats |
| **Priority learning** | Tap a priority button in Telegram — the system learns from your correction |
| **Snooze with memory** | Snooze an email — it returns at the right time with full context |
| **Daily & weekly digest** | Structured overview: invoices, contracts, commitments, anomalies — never sent when there is nothing to report |
| **Local web dashboard** | Cockpit, archive, health, events — read-only observability on your machine |
| **Degraded mode** | If an external service is unavailable, the system keeps working and tells you exactly why |
| **Open source** | Code is public, auditable, AGPL-3.0 |

### Architecture

```
IMAP mailbox
     │
     ▼
  PARSE  →  classify type, extract facts, detect amounts/deadlines
     │
     ▼
  SCORE  →  priority engine (deterministic rules, learns from your corrections)
     │
     ▼
 DELIVER →  single Telegram message  ←──  user corrections feed back
     │
     ▼
  STORE  →  local SQLite (events, priorities, sender profiles)
     │
     ▼
 WEB UI  →  read-only dashboard at http://127.0.0.1:8787
```

Everything runs locally. No relay servers.

### Connect MAX from the dashboard

Open [Mail accounts](http://127.0.0.1:8787/accounts#settings-editor-title) and select **MAX**. On first launch from source, run `letterbot.bat` to open this page. Set up MAX before adding the first mailbox.

1. [Create a MAX bot](https://dev.max.ru/docs/chatbots/bots-create/create) and paste its token from [MAX for Business](https://business.max.ru/).
2. Open the link the dashboard creates, start the bot in MAX and return to the dashboard to find your user ID. The link expires after ten minutes. Use a dedicated bot for pairing. If you use a webhook, enter the recipient ID manually.
3. Send a test, check **where it arrived**, then enable MAX. For a group, grant the bot write access and choose the chat ID manually.

**All mailboxes share this destination**, including summaries and mail alerts. The bot sends text only. Telegram buttons and commands stay in Telegram. Saved Telegram routes are retained for switching back. The dashboard shows when the running INI worker applies the channel. A failed test leaves delivery unchanged. Correct the settings and retry. If you skip testing, switching requires a separate confirmation. On first launch the worker starts automatically once the channel and mailbox are configured.

If you also change a mailbox, Letterbot pauses delivery until you restart it. When switching back to Telegram, you can replace an invalid mailbox chat ID or leave it blank to use the displayed default. Other valid chat IDs are preserved.

### Quick Start (Windows — no Python required)

**1. Download and extract**

Download [`Letterbot.zip`](https://github.com/SergioTheFirst/letterbot/releases/latest) and extract it to any folder, for example `C:\letterbot`.
Alternatively run `Letterbot-Setup.exe` from the same release page: it installs to `%LOCALAPPDATA%\Letterbot` (close Letterbot first when upgrading).

**2. Create your Telegram bot**

- Open Telegram → find **@BotFather** → send `/newbot`
- Copy the **bot token** (looks like `1234567890:AAF-xxxxxxxxxxxx`)
- Send `/start` to your new bot
- Open `https://api.telegram.org/bot<YOUR_TOKEN>/getUpdates` in a browser
- Find the numeric `id` value — this is your **chat_id**

**3. Configure**

Open `mailbot_v26\config\accounts.ini` in Notepad and fill in:

```ini
[my_inbox]
login    = you@example.com
password = YOUR_APP_PASSWORD
host     = imap.gmail.com
port     = 993
use_ssl  = true
telegram_chat_id = 123456789

[telegram]
bot_token = 1234567890:AAF-xxxxxxxxxxxx
chat_id   = 123456789
```

**4. Run**

Double-click `run.bat`. Wait for `[OK] Ready to work`.

Send yourself a test email. A Telegram notification should arrive within a few minutes.

**5. Open the web dashboard**

Navigate to `http://127.0.0.1:8787` in your browser.

> **SmartScreen warning:** Click "More info" → "Run anyway". This is normal for unsigned executables. The source code is fully public and auditable.

### IMAP settings for common providers

| Provider | host | port | Notes |
|---|---|---|---|
| Gmail | `imap.gmail.com` | 993 | Requires app password + 2FA enabled |
| Yandex Mail | `imap.yandex.ru` | 993 | Create app password in account security |
| Mail.ru | `imap.mail.ru` | 993 | Works for @bk.ru, @list.ru, @internet.ru |
| Outlook.com / Microsoft 365 | — | — | Not supported: Microsoft no longer accepts passwords for IMAP (OAuth only since Sept 2024). Forward mail to a supported mailbox. |

### Bot commands

| Command | Description |
|---|---|
| `/help` | List all commands |
| `/status` | System status and delivery metrics |
| `/doctor` | Run diagnostics |
| `/digest on\|off` | Enable or disable daily digest |
| `/stats` | Auto-priority quality report |
| `/week` | 7-day summary |
| `/lang en\|ru` | Switch interface language |

### Source mode (for developers)

```bash
git clone https://github.com/SergioTheFirst/letterbot.git
cd letterbot
letterbot.bat          # creates .venv, installs deps, starts worker + web
```

Config files (`settings.ini`, `accounts.ini`) are created in the repository folder on first run.

```bash
# Health check
python -m mailbot_v26 doctor --config-dir .

# Validate config
python -m mailbot_v26 validate-config --config-dir .

# Run tests
python -m pytest -q --tb=short

# Golden corpus evaluation
python -m mailbot_v26.tools.eval_golden_corpus
```

### Privacy

LetterBot runs **entirely locally**:

- Emails are never sent to any LetterBot server (there isn't one)
- All data is stored in SQLite on your machine
- IMAP connection is **read-only** — your mailbox is never modified, messages are not marked as read
- The web dashboard never shows email subjects or sender addresses, and your bot token is masked in logs
- External AI (GigaChat, Cloudflare) is used **only if you explicitly enable it**
- Zero telemetry

### Roadmap

| Version | Focus |
|---|---|
| v28 (current) | Behavioral patterns, EN/RU locale, digest quality |
| v29 | Attention economics — measure and reduce cognitive cost per email |
| v30 | Predictive intelligence — anticipate what needs attention before it arrives |

### Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for contribution guidelines.

Found a bug? [Open an issue](https://github.com/SergioTheFirst/letterbot/issues).
Have an idea? Start a [discussion](https://github.com/SergioTheFirst/letterbot/discussions).

Good first issues are labeled [`good first issue`](https://github.com/SergioTheFirst/letterbot/issues?q=label%3A%22good+first+issue%22).

### Support the project

LetterBot is free and will stay free.

- [Boosty](https://boosty.to/personalbot/donate?qr=true)
- [CloudTips](https://pay.cloudtips.ru/p/00d77c6a)

### Links

| | |
|---|---|
| 🌐 Website | [letterbot.ru](https://letterbot.ru) |
| 💬 Telegram community | [t.me/+1xHH6NwJONVlZTA6](https://t.me/+1xHH6NwJONVlZTA6) |
| 📧 Email | [master@letterbot.ru](mailto:master@letterbot.ru) |
| 📦 Releases | [Latest release](https://github.com/SergioTheFirst/letterbot/releases/latest) |

### License

[AGPL-3.0](LICENSE) — free to use and modify. If you run a modified version as a network service, you must publish the source code.

---

## 🇷🇺 Русский

### Что такое LetterBot?

LetterBot — **локальный ассистент для работы с почтой**, который подключается к вашим ящикам через IMAP, классифицирует входящие письма и присылает каждое в Telegram одним понятным уведомлением — с приоритетом, кратким содержанием и рекомендованным действием.

Думайте о нём как об **умном фильтре между вашим почтовым ящиком и вашим вниманием**.

### Почему LetterBot?

Современная почта — это не инструмент общения, а неструктурированный поток прерываний. Каждый день ваш мозг выполняет сотни мини-решений только для того, чтобы разобрать входящие. Психологи называют это *усталостью от решений* — к вечеру способность принимать качественные решения заметно снижается.

LetterBot снимает с вас этап сортировки:

- Вы перестаёте проверять почту каждые 15 минут
- Важные письма сами находят вас — с контекстом, а не просто темой
- Вы реагируете обдуманно, а не рефлекторно
- Всё работает на вашей машине. Данные не выходят за её пределы

### Для кого

| Если вы... | LetterBot решает... |
|---|---|
| Фрилансер или ИП | Пропущенные счета, договоры или срочные ответы, утонувшие в спаме |
| Разработчик или сисадмин | Маршрутизация нескольких ящиков в разные Telegram-чаты, всё локально |
| Малый бизнес | Переписка не уходит в чужое облако |
| Любой, кто тонет в письмах | Замена навязчивой проверки почты на осознанные ответы |

### Как это выглядит в Telegram

```
🟡💰 Счёт — ООО «Поставщик»
Оплатить счёт
87 500 ₽ · срок до 15.04 · 📎 invoice.xlsx

[🔵 Low] [🟡 Medium] [🔴 High]
[Отложить на 2 часа] [Завтра]
```

Одно сообщение. Всё что нужно для решения. Без шума.

### Возможности

| Функция | Описание |
|---|---|
| **Telegram-уведомления** | Одно письмо → одно сообщение. Приоритет, суть, рекомендованное действие |
| **Детерминированное ядро** | Классификация и приоритеты по правилам, воспроизводимо — AI не обязателен |
| **Готовность к AI** | Коннекторы GigaChat (Сбер) и Cloudflare Workers AI с блокировкой «один запрос за раз» и автоматическим фолбэком; AI-сводки по каждому письму — в планах |
| **Multi-inbox роутинг** | N ящиков → N разных Telegram-чатов |
| **Обучение на коррекциях** | Нажали кнопку приоритета в Telegram — система учится на вашем выборе |
| **Snooze с памятью** | Отложили письмо — вернётся в нужный момент с полным контекстом |
| **Дайджест** | Дневная и недельная сводка: счета, договоры, обязательства, аномалии — пустые сводки не отправляются |
| **Локальная веб-панель** | Кокпит, архив, health, события — наблюдаемость на вашей машине, только чтение |
| **Degraded mode** | Если внешний сервис недоступен — система продолжает работать и честно сообщает почему |
| **Открытый код** | Код публичен, проверяем, лицензия AGPL-3.0 |

### Архитектура

```
IMAP-ящик
     │
     ▼
  PARSE  →  классификация типа, извлечение фактов, суммы/дедлайны
     │
     ▼
  SCORE  →  движок приоритетов (детерминированные правила, учится на ваших коррекциях)
     │
     ▼
DELIVER →  одно Telegram-сообщение  ←──  коррекции пользователя
     │
     ▼
  STORE  →  локальный SQLite (события, приоритеты, профили отправителей)
     │
     ▼
 WEB UI  →  панель только для чтения http://127.0.0.1:8787
```

Всё работает локально. Никаких промежуточных серверов.

### Как подключить MAX

Откройте [Почтовые ящики](http://127.0.0.1:8787/accounts#settings-editor-title) и нажмите **MAX**. При первом запуске из исходников эту страницу откроет `letterbot.bat`. Сначала подключите MAX, затем добавьте почтовый ящик.

1. [Создайте бота MAX](https://dev.max.ru/docs/chatbots/bots-create/create). Скопируйте токен из [MAX для бизнеса](https://business.max.ru/) в поле настроек бота.
2. Откройте ссылку из дашборда, запустите бота в MAX и вернитесь в дашборд. Нажмите «Найти меня». Ссылка действует 10 минут. Для автоматического поиска нужен отдельный бот. Если у бота уже есть Webhook, введите ID вручную.
3. Отправьте тест и проверьте, **в какой чат он пришёл**. Включите MAX. Для группы дайте боту право писать и укажите ID чата вручную.

**В один чат пойдут уведомления всех ящиков**, включая сводки и предупреждения о работе почты. Участники группы увидят текст уведомлений. Кнопки и команды Telegram доступны только в Telegram. Прежние настройки Telegram сохраняются. Дашборд покажет, когда Letterbot применит новый канал. Если тест не прошёл, прежний канал останется активным. Исправьте настройки и повторите тест. Если пропустить тест, потребуется отдельное подтверждение. При первом запуске Letterbot стартует автоматически, когда настроены канал и ящик.

Если одновременно изменить параметры ящика, Letterbot приостановит доставку до перезапуска. При возврате в Telegram можно заменить неверный ID чата ящика или оставить поле пустым для показанного общего чата. Остальные настроенные чаты сохранятся.

Если проверка сообщает об ошибке сертификата, проверьте доверенные сертификаты Windows по [инструкции MAX](https://dev.max.ru/docs-api). Проверка TLS остаётся включённой.

### Быстрый старт (Windows — Python не нужен)

**1. Скачать и распаковать**

Скачайте [`Letterbot.zip`](https://github.com/SergioTheFirst/letterbot/releases/latest) и распакуйте в любую папку, например `C:\letterbot`.
Либо запустите `Letterbot-Setup.exe` со страницы релиза: он устанавливает в `%LOCALAPPDATA%\Letterbot` (перед обновлением закройте Letterbot).

**2. Создать Telegram-бота**

- Откройте Telegram → найдите **@BotFather** → отправьте `/newbot`
- Скопируйте **токен бота** (вида `1234567890:AAF-xxxxxxxxxxxx`)
- Напишите своему боту `/start`
- Откройте в браузере `https://api.telegram.org/bot<ТОКЕН>/getUpdates`
- Найдите числовое значение `id` — это ваш **chat_id**

**3. Настроить**

Откройте `mailbot_v26\config\accounts.ini` в Блокноте и заполните:

```ini
[my_inbox]
login    = you@example.com
password = ПАРОЛЬ_ПРИЛОЖЕНИЯ
host     = imap.yandex.ru
port     = 993
use_ssl  = true
telegram_chat_id = 123456789

[telegram]
bot_token = 1234567890:AAF-xxxxxxxxxxxx
chat_id   = 123456789
```

**4. Запустить**

Дважды кликните `run.bat`. Дождитесь `[OK] Ready to work`.

Отправьте себе тестовое письмо. Уведомление в Telegram должно прийти в течение нескольких минут.

**5. Открыть веб-панель**

Перейдите на `http://127.0.0.1:8787` в браузере.

> **Предупреждение SmartScreen:** нажмите «Подробнее» → «Выполнить в любом случае». Это стандартное поведение для неподписанных exe-файлов. Исходный код полностью открыт и доступен для проверки.

### IMAP-настройки популярных провайдеров

| Провайдер | host | port | Примечание |
|---|---|---|---|
| Яндекс.Почта | `imap.yandex.ru` | 993 | Создать пароль приложения в безопасности аккаунта |
| Mail.ru | `imap.mail.ru` | 993 | Работает для @bk.ru, @list.ru, @internet.ru |
| Gmail | `imap.gmail.com` | 993 | Нужен пароль приложения + включена 2FA |
| Outlook.com / Microsoft 365 | — | — | Не поддерживается: Microsoft больше не принимает пароли для IMAP (только OAuth с сентября 2024). Перенаправьте почту в поддерживаемый ящик. |

### Команды бота

| Команда | Описание |
|---|---|
| `/help` | Список всех команд |
| `/status` | Статус системы и метрики доставки |
| `/doctor` | Диагностика |
| `/digest on\|off` | Включить или выключить дайджест |
| `/stats` | Отчёт о качестве автоприоритета |
| `/week` | Сводка за 7 дней |
| `/lang en\|ru` | Переключить язык интерфейса |

### Режим разработчика (из исходников)

```bash
git clone https://github.com/SergioTheFirst/letterbot.git
cd letterbot
letterbot.bat          # создаёт .venv, устанавливает зависимости, запускает worker + web
```

Конфиги (`settings.ini`, `accounts.ini`) создаются в папке репозитория при первом запуске.

```bash
# Диагностика
python -m mailbot_v26 doctor --config-dir .

# Валидация конфига
python -m mailbot_v26 validate-config --config-dir .

# Тесты
python -m pytest -q --tb=short

# Golden corpus
python -m mailbot_v26.tools.eval_golden_corpus
```

### Приватность

LetterBot работает **полностью локально**:

- Письма не отправляются ни на какой сервер проекта (его не существует)
- Все данные хранятся в SQLite на вашей машине
- IMAP-соединение **только на чтение** — ящик не изменяется, письма не помечаются прочитанными
- Веб-панель не показывает темы писем и адреса отправителей, токен бота маскируется в логах
- Внешний AI (GigaChat, Cloudflare) используется **только если вы явно включили его**
- Никакой телеметрии

### Roadmap

| Версия | Фокус |
|---|---|
| v28 (текущая) | Поведенческие паттерны, EN/RU локаль, качество дайджеста |
| v29 | Attention economics — измерять и снижать когнитивную стоимость каждого письма |
| v30 | Предиктивный интеллект — предвидеть что потребует внимания до того как оно придёт |

### Участие в разработке

Инструкция для контрибьюторов: [CONTRIBUTING.md](CONTRIBUTING.md)

Нашли баг? [Создайте issue](https://github.com/SergioTheFirst/letterbot/issues).
Есть идея? Откройте [обсуждение](https://github.com/SergioTheFirst/letterbot/discussions).

Задачи для новичков помечены меткой [`good first issue`](https://github.com/SergioTheFirst/letterbot/issues?q=label%3A%22good+first+issue%22).

### Поддержать проект

LetterBot бесплатный и останется таким.

- [Boosty](https://boosty.to/personalbot/donate?qr=true)
- [CloudTips](https://pay.cloudtips.ru/p/00d77c6a)

### Ссылки

| | |
|---|---|
| 🌐 Сайт | [letterbot.ru](https://letterbot.ru) |
| 💬 Telegram-сообщество | [t.me/+1xHH6NwJONVlZTA6](https://t.me/+1xHH6NwJONVlZTA6) |
| 📧 Email | [master@letterbot.ru](mailto:master@letterbot.ru) |
| 📦 Релизы | [Последний релиз](https://github.com/SergioTheFirst/letterbot/releases/latest) |

### Лицензия

[AGPL-3.0](LICENSE) — свободное использование и модификация. Если вы запускаете изменённую версию как сетевой сервис — вы обязаны опубликовать исходный код.

---

*© 2026 LetterBot.ru — почту в Telegram. Локально, бесплатно, навсегда.*
