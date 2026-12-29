## Quickstart (Windows)

### 1) Source mode (run from repository)

1. Open the repository folder.
2. Run `letterbot.bat`.
3. On first launch, LetterBot.ru bootstraps config files in the repository root:
   - `settings.ini`
   - `accounts.ini`
4. The local Settings page opens automatically. Choose MAX or Telegram. To use MAX, paste a bot token, follow the bot link, find your user ID and check a test message before enabling delivery for all mailboxes. Wait for the dashboard to confirm the active channel. Restart Letterbot if it reports a mailbox change.
5. Add your IMAP mailbox. Saving a ready configuration starts the worker.
6. Web UI is available at `http://127.0.0.1:8787/` when enabled.

### 2) Desktop bundle (installer)

Current dist contract:

- public installer: `Letterbot-Setup.exe`
- source-repo dist helper: `run_dist.bat`
- installed launcher: `run.bat`
- executable: `Letterbot.exe`
- integrity manifest: `manifest.sha256.json`
- config directory: `mailbot_v26\config\`
- runtime config files:
  - `mailbot_v26\config\settings.ini`
  - `mailbot_v26\config\accounts.ini`
- first launch creates missing config files from `*.example` in the same folder.

Steps:

1. Close Letterbot if it is running, then run `Letterbot-Setup.exe`.
2. Wait until it installs the app into `%LOCALAPPDATA%\Letterbot`.
3. Let the installer launch `run.bat`.
4. In builds with MAX support, use the local Settings page to choose MAX or Telegram and add a mailbox. Older builds use `mailbot_v26\config\accounts.ini`.
5. Run `%LOCALAPPDATA%\Letterbot\run.bat` again if needed.

### 3) Windows SmartScreen

For a new unsigned build, Windows may show a SmartScreen warning.
Use `More info` -> `Run anyway` for a trusted internal build.

### 4) Diagnostics

From source mode repository root:

- `python -m mailbot_v26 doctor --config-dir .`
- `python -m mailbot_v26 doctor --print-lan-url --config-dir .`

From dist mode folder:

- `Letterbot.exe doctor --config-dir mailbot_v26\config`
- `Letterbot.exe doctor --print-lan-url --config-dir mailbot_v26\config`
