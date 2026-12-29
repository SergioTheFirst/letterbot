"""Exercise the real settings template, stylesheet and JS without any network."""
from __future__ import annotations

import html
import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from mailbot_v26.tests import test_settings_editor_api as editor

_clean_env = editor._clean_env
STATIC = Path(__file__).resolve().parents[1] / "web_observability" / "static"


def test_channel_controls_precede_mailboxes_and_diagnostics(tmp_path):
    app = editor._app(tmp_path, editor._config(tmp_path))
    with app.test_client() as client:
        page = client.get("/accounts").get_data(as_text=True)
    assert page.index("data-settings-editor") < page.index("data-account-list") < page.index("settings-summary")
    for name in ("max", "telegram"):
        assert f'aria-controls="{name}-form"' in page
        assert page.count(f'id="{name}-form"') == 1
    assert 'type="button" class="ghost" data-action="max-save"' in page
    assert "data-switch-fields" in page and "data-route-status" in page
    editor._assert_no_secrets(page)


# The probe runs in two same-origin frames. All requests resolve in memory.
_PROBE = r"""
(async function () {
  const q = selector => document.querySelector(selector);
  const button = action => q('[data-action="' + action + '"]');
  const check = (ok, note) => { if (!ok) throw Error(note); };
  const tick = () => new Promise(resolve => setTimeout(resolve, 0));
  const click = async action => { button(action).click(); await tick(); };
  function layout() {
    const card = q('[data-settings-editor]');
    check(card.scrollWidth <= card.clientWidth + 1, 'horizontal overflow');
    for (const node of card.querySelectorAll('button')) {
      if (node.getClientRects().length) {
        check(node.getBoundingClientRect().height >= 43, 'small target');
      }
    }
  }
  try {
    await tick();
    check(!q('[data-editor-toolbar]').hidden, 'editor unavailable');
    const left = button('max').getBoundingClientRect();
    const right = button('telegram').getBoundingClientRect();
    check(left.width > 0 && (innerWidth < 500 ? left.bottom <= right.top : left.right <= right.left),
          'channel layout');
    await click('max');
    layout();
    check(q('[data-max-destination]').textContent.includes(state.max.target_id), 'recipient missing');
    q('[data-max-form]').requestSubmit();
    await tick();
    check(!writes.length, 'implicit submission');
    await click('max-send');
    check(button('max-save').hidden && !writes.length, 'save offered after failure');
    await click('max-send');
    const confirmation = button('max-save');
    check(confirmation.getClientRects().length && !confirmation.disabled, 'confirmation hidden');
    check(document.activeElement === confirmation, 'confirmation not focused');
    layout();
    await click('max-save');
    check(writes.length === 1 && writes[0].max.target_id === state.max.target_id, 'wrong destination');
    const input = q('#sm-id');
    input.value = '123456';
    input.dispatchEvent(new Event('input', {bubbles: true}));
    await click('max-save');
    check(!q('[data-max-review]').hidden && writes.length === 1, 'confirmation reused');
    await click('max-back');
    await click('telegram');
    layout();
    check(q('[data-switch-fields] select').value === 'default', 'missing chat choice');
    await click('max-disable');
    const change = writes[1];
    check(change.max.enabled === false && change.changes.length === 1 &&
          change.changes[0].id === 'repair' && change.changes[0].fields.telegram_chat_id === '',
          'wrong chat repair');
    frameElement.setAttribute('data-verdict', innerWidth + '-ok');
  } catch (error) {
    frameElement.setAttribute('data-verdict', innerWidth + '-' + error.message);
  } finally {
    // The two documents must never compete for keyboard focus. Start the
    // desktop check only after the phone has finished all its interactions.
    if (frameElement.width === '360') {
      const wide = parent.document.createElement('iframe');
      wide.width = '1100';
      wide.height = '1600';
      wide.srcdoc = frameElement.srcdoc;
      frameElement.after(wide);
    }
  }
})();
"""


def test_settings_in_chromium(tmp_path):
    browser = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chrome")
    if not browser:
        pytest.skip("Chrome or Chromium is not on PATH")
    accounts = editor.ACCOUNTS + (
        "\n[repair]\nlogin=a@example.org\npassword=fake\nhost=imap.example.org\n"
        "telegram_chat_id=CHANGE_ME\n[delivery.max]\nenabled=true\nbot_token=fake\n"
        "target_type=user_id\ntarget_id=9007199254740993\n"
    )
    app = editor._app(tmp_path, editor._config(tmp_path, accounts=accounts))
    with app.test_client() as client:
        page = client.get("/accounts").get_data(as_text=True)
        state = editor._state(client)
    # Only render the editor. No shell scripts, fonts or remote assets.
    fragment = page[page.index('<meta name="csrf-token"'):page.index('<section class="card settings-summary"')]
    styles = "\n".join((STATIC / name).read_text(encoding="utf-8") for name in ("style.css", "settings.css"))
    js = (STATIC / "settings.js").read_text(encoding="utf-8")
    frame = (
        '<!doctype html><meta charset="utf-8"><style>' + styles + '</style>'
        '<div class="settings-page">' + fragment + '</div><script>const state='
        + json.dumps(state).replace("<", "\\u003c") + r""";
        const writes = [];
        let probes = 0;
        window.fetch = async (url, options) => {
          let data = state;
          if (url.endsWith('/applied')) {
            data = {ok: true, etag: state.etag, applied: true, channel: 'MAX', applied_at: '2026-01-01T00:00:00Z'};
          } else if (url.endsWith('/max/test')) {
            data = ++probes === 1 ? {ok: false, code: 'max_target'} : {ok: true};
          } else if (options.method === 'POST') {
            writes.push(JSON.parse(options.body));
            data = {ok: true, unchanged: true};
          }
          return {status: data.ok ? 200 : 422, json: async () => data};
        };
        </script><script>""" + js + "</script><script>" + _PROBE + "</script>"
    )
    path = tmp_path / "viewport.html"
    path.write_text(
        '<!doctype html><meta charset="utf-8">'
        f'<iframe width="360" height="1600" srcdoc="{html.escape(frame)}"></iframe>',
        encoding="utf-8",
    )
    result = subprocess.run(
        [browser, "--headless", "--disable-background-networking", "--no-first-run",
         f"--user-data-dir={tmp_path / 'profile'}", "--virtual-time-budget=2000",
         "--dump-dom", path.as_uri()],
        capture_output=True, timeout=40, encoding="utf-8", errors="replace",
    )
    assert result.returncode == 0, result.stderr[-500:]
    assert re.findall(r' data-verdict="([^"]+)"', result.stdout) == ["360-ok", "1100-ok"]
