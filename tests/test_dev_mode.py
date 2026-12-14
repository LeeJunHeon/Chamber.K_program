# -*- coding: utf-8 -*-
"""개발 모드 스위치(lib/paths.py).

DEV_MODE 없음/False → 운영 경로·ERP·구글챗 그대로(장비 노트북 동작 불변).
DEV_MODE True       → 기록은 전부 저장소 _dev_logs 아래, ERP·구글챗 비활성.
ERP 보고 주소는 config_user.json(lib.config.ERP_INGEST_URL), 토큰만 config_local(ERP_INGEST_TOKEN).

모듈 상수까지의 배선은 이 노트북의 실제 config_local 과 무관하게 보려고, 가짜 lib.config_local 을
심은 별도 파이썬 프로세스에서 확인한다(conftest 의 경로 격리를 건드리지 않는다).
"""
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from lib import paths as P

ROOT = Path(__file__).resolve().parent.parent

# 리팩토링 전(ops/2026-09-29) 코드에 박혀 있던 운영 경로 그대로
OPS_ROOT = r"\\VanaM_NAS\VanaM_toShare\JH_Lee\Logs\CHK"
OPS_CHK_CSV = r"\\VanaM_NAS\VanaM_Sputter\Sputter\Calib\Database\ChK_log.csv"

# config_local(가짜) — 비밀값만. ERP 보고 주소는 config_user.json(lib.config.ERP_INGEST_URL)에서 온다.
_FAKE_CFG = dict(ERP_INGEST_TOKEN="tok",
                 CHAT_WEBHOOK_URL="https://chat.example/a", CHAT_WEBHOOK_PLC_DISCONNECT_URL="https://chat.example/b")

# ERP 보고 주소 기본값 — NAS Caddy(8080) 경유(공정 앱 직접 포트 3006 은 2026-12-14 닫힘)
DEFAULT_ERP_URL = "http://192.168.0.210:8080/process/api/ops/ingest"
OLD_ERP_URL = "http://192.168.0.210:3006/process/api/ops/ingest"
SECRET = "SECRET-TOKEN-must-not-be-logged"


@pytest.mark.parametrize("cfg,expected", [
    (None, False),
    (SimpleNamespace(), False),
    (SimpleNamespace(DEV_MODE=False), False),
    (SimpleNamespace(DEV_MODE="True"), False),     # 정확히 True 일 때만
    (SimpleNamespace(DEV_MODE=True), True),
])
def test_read_dev_mode(cfg, expected):
    assert P.read_dev_mode(cfg) is expected


def test_ops_paths_unchanged():
    p = P.resolve_paths(False)
    assert str(p.nas_log_dir) == OPS_ROOT
    assert str(p.process_dir) == OPS_ROOT + r"\process"
    assert str(p.heater_dir) == OPS_ROOT + r"\heater"
    assert str(p.plc_dir) == OPS_ROOT + r"\plc"
    assert str(p.comm_dir) == OPS_ROOT + r"\comm"
    assert p.chk_csv_path == OPS_CHK_CSV


def test_dev_paths_all_under_dev_logs():
    dev = (ROOT / "_dev_logs").resolve()
    for v in P.resolve_paths(True):
        s = str(v)
        assert "VanaM_NAS" not in s
        assert Path(s).resolve().is_relative_to(dev), s


def test_erp_and_chat_ops_vs_dev():
    cfg = SimpleNamespace(**_FAKE_CFG)
    assert P.erp_settings(cfg, False, url=" http://erp.example/ingest ") == ("http://erp.example/ingest", "tok")
    assert P.chat_webhook(cfg, False) == "https://chat.example/a"
    assert P.chat_webhook(cfg, False, "CHAT_WEBHOOK_PLC_DISCONNECT_URL") == "https://chat.example/b"
    assert P.erp_settings(cfg, True) == ("", "")
    assert P.chat_webhook(cfg, True) == ""
    assert P.chat_webhook(cfg, True, "CHAT_WEBHOOK_PLC_DISCONNECT_URL") == ""
    assert P.erp_settings(None, False) == ("", "")


# ── ERP 보고 주소: config_user.json(저장소) — 토큰만 config_local ──
_CFG_PROBE = r"""
import json, sys
import lib.config_loader as CL
CL._USER = json.loads(sys.argv[1])          # config_user.json 대신 이 값으로(키가 없으면 lib.config 기본값)
import lib.config as CFG
print(json.dumps(CFG.ERP_INGEST_URL))
"""


def _config_url(user: dict) -> str:
    env = dict(os.environ, QT_QPA_PLATFORM="offscreen", PYTHONIOENCODING="utf-8")
    out = subprocess.run([sys.executable, "-c", _CFG_PROBE, json.dumps(user)], cwd=str(ROOT), env=env,
                         capture_output=True, text=True, encoding="utf-8", timeout=60)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout.strip().splitlines()[-1])


@pytest.fixture
def notes(monkeypatch):
    """안내 한 번만 플래그를 비우고, 안내 줄을 모은다(기본 경로 lib.logger.log_message_to_monitor 도 가로챈다)."""
    import lib.logger as LG
    got = []
    monkeypatch.setattr(P, "_legacy_erp_url_noted", False)
    monkeypatch.setattr(LG, "log_message_to_monitor", lambda level, msg: got.append((level, msg)))
    return got


def test_erp_url_default_is_caddy_8080():
    """(a) config_user.json 에 키가 없으면 기본 주소(NAS Caddy 8080)."""
    assert _config_url({}) == DEFAULT_ERP_URL


def test_erp_url_overridden_by_config_user_json():
    """(b) config_user.json 값으로 덮어씀 — 앞뒤 공백 제거, 글이 아니면 빈 값(보고 안 함)."""
    assert _config_url({"ERP_INGEST_URL": "  http://other.example:8080/x  "}) == "http://other.example:8080/x"
    assert _config_url({"ERP_INGEST_URL": 123}) == ""
    assert _config_url({"ERP_INGEST_URL": ""}) == ""


def test_repo_config_user_json_has_erp_url():
    """저장소 config_user.json(엄격한 JSON)에 새 주소 — 비밀값(토큰·웹훅)은 없다."""
    from lib.config_loader import _JSON_PATH
    with open(_JSON_PATH, encoding="utf-8") as f:
        data = json.load(f)
    assert data["ERP_INGEST_URL"] == DEFAULT_ERP_URL
    assert not any(k in data for k in ("ERP_INGEST_TOKEN", "CHAT_WEBHOOK_URL", "CHAT_WEBHOOK_PLC_DISCONNECT_URL"))


def test_erp_settings_reads_url_from_lib_config(monkeypatch, notes):
    """(b) erp_settings 의 주소는 부를 때의 lib.config.ERP_INGEST_URL, 토큰은 config_local."""
    import lib.config as CFG
    monkeypatch.setattr(CFG, "ERP_INGEST_URL", "http://override.example:8080/process/api/ops/ingest")
    cfg = SimpleNamespace(ERP_INGEST_TOKEN=f"  {SECRET}  ")
    assert P.erp_settings(cfg, False) == ("http://override.example:8080/process/api/ops/ingest", SECRET)
    assert notes == []                                         # config_local 에 주소가 없으면 안내 없음


def test_legacy_config_local_url_ignored_and_noted_once(monkeypatch, notes):
    """(c) config_local 의 옛 주소(3006)는 쓰지 않고, 시작 로그에 안내 한 번 — 토큰 값은 로그에 없다."""
    import lib.config as CFG
    monkeypatch.setattr(CFG, "ERP_INGEST_URL", DEFAULT_ERP_URL)
    cfg = SimpleNamespace(ERP_INGEST_URL=OLD_ERP_URL, ERP_INGEST_TOKEN=SECRET)
    for _ in range(3):
        assert P.erp_settings(cfg, False) == (DEFAULT_ERP_URL, SECRET)
    assert len(notes) == 1, notes
    level, msg = notes[0]
    assert level == "정보" and P.LEGACY_ERP_URL_NOTE in msg and DEFAULT_ERP_URL in msg
    assert SECRET not in msg and "TOKEN" not in msg


def test_legacy_url_note_only_when_different(monkeypatch, notes):
    """config_local 주소가 새 주소와 같거나 비었으면 안내하지 않는다. log 를 넘기면 그쪽으로."""
    same = SimpleNamespace(ERP_INGEST_URL=f" {DEFAULT_ERP_URL} ", ERP_INGEST_TOKEN="tok")
    blank = SimpleNamespace(ERP_INGEST_URL="  ", ERP_INGEST_TOKEN="tok")
    assert P.erp_settings(same, False, url=DEFAULT_ERP_URL) == (DEFAULT_ERP_URL, "tok")
    assert P.erp_settings(blank, False, url=DEFAULT_ERP_URL) == (DEFAULT_ERP_URL, "tok")
    assert notes == []
    mine = []
    old = SimpleNamespace(ERP_INGEST_URL=OLD_ERP_URL, ERP_INGEST_TOKEN=SECRET)
    assert P.erp_settings(old, False, url=DEFAULT_ERP_URL, log=mine.append) == (DEFAULT_ERP_URL, SECRET)
    assert len(mine) == 1 and SECRET not in mine[0] and notes == []


def test_erp_settings_dev_mode_empty(notes):
    """(d) 개발 모드면 config_local 에 무엇이 있든 빈 값 → 리포터 꺼짐, 안내도 없음."""
    from reporter import ErpReporter
    cfg = SimpleNamespace(ERP_INGEST_URL=OLD_ERP_URL, ERP_INGEST_TOKEN=SECRET, DEV_MODE=True)
    assert P.erp_settings(cfg, True) == ("", "")
    assert P.erp_settings(cfg, True, url=DEFAULT_ERP_URL) == ("", "")
    assert ErpReporter(*P.erp_settings(cfg, True)).enabled is False
    assert notes == []


@pytest.mark.parametrize("cfg", [
    SimpleNamespace(),                                  # config_local 에 토큰 없음
    SimpleNamespace(ERP_INGEST_TOKEN=""),
    SimpleNamespace(ERP_INGEST_TOKEN="   "),
    SimpleNamespace(ERP_INGEST_TOKEN=None),
    SimpleNamespace(ERP_INGEST_TOKEN=123),              # 글이 아님
])
def test_erp_reporter_disabled_without_token(cfg, notes):
    """(e) 토큰이 없으면 주소가 있어도 리포터 비활성(지금처럼)."""
    from reporter import ErpReporter
    url, token = P.erp_settings(cfg, False, url=DEFAULT_ERP_URL)
    assert (url, token) == (DEFAULT_ERP_URL, "")
    assert ErpReporter(url, token).enabled is False
    assert ErpReporter(*P.erp_settings(SimpleNamespace(ERP_INGEST_TOKEN="tok"), False, url="")).enabled is False


_PROBE = r"""
import json, sys, types, urllib.request
def _no_net(*a, **k):
    raise OSError("blocked")
urllib.request.urlopen = _no_net
fake = types.ModuleType("lib.config_local")
fake.__dict__.update(json.loads(sys.argv[1]))
import lib
sys.modules["lib.config_local"] = fake
lib.config_local = fake
import lib.paths as P, lib.logger as LG, lib.config as CFG, lib.heater_logger as HL
NOTES = []
LG.log_message_to_monitor = lambda level, msg: NOTES.append(msg)   # 시작 안내는 모으기만 — 운영 NAS log.txt 에 쓰지 않는다
from controller.chat_notifier import ChatNotifier
from reporter import ErpReporter
from lib import config_local as cfgl
cn = ChatNotifier(P.chat_webhook(cfgl, P.DEV_MODE))
erp = ErpReporter(*P.erp_settings(cfgl, P.DEV_MODE))
print(json.dumps(dict(
    dev=P.DEV_MODE,
    paths=[str(LG.NAS_LOG_DIR), str(LG.NAS_PROCESS_LOG_DIR), str(LG.NAS_HEATER_LOG_DIR),
           str(LG.NAS_PLC_LOG_DIR), str(LG.NAS_COMM_LOG_DIR), str(HL.NAS_HEATER_LOG_DIR),
           CFG.CHK_CSV_PATH, LG.CHK_CSV_PATH],
    chat=[cn.webhook_default, cn.webhook_plc_disconnect],
    erp=erp.enabled,
    erp_url=erp._url,
    cfg_url=CFG.ERP_INGEST_URL,
    notes=NOTES,
)))
"""


def _probe(cfg: dict) -> dict:
    env = dict(os.environ, QT_QPA_PLATFORM="offscreen", PYTHONIOENCODING="utf-8")
    out = subprocess.run([sys.executable, "-c", _PROBE, json.dumps(cfg)], cwd=str(ROOT), env=env,
                         capture_output=True, text=True, encoding="utf-8", timeout=60)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout.strip().splitlines()[-1])


@pytest.mark.parametrize("extra", [{}, {"DEV_MODE": False}])
def test_wiring_ops_when_dev_mode_off(extra):
    r = _probe(dict(_FAKE_CFG, **extra))
    assert r["dev"] is False
    assert r["paths"] == [OPS_ROOT, OPS_ROOT + r"\process", OPS_ROOT + r"\heater", OPS_ROOT + r"\plc",
                          OPS_ROOT + r"\comm", OPS_ROOT + r"\heater", OPS_CHK_CSV, OPS_CHK_CSV]
    assert r["chat"] == ["https://chat.example/a", "https://chat.example/b"]
    assert r["erp"] is True


def test_wiring_dev_when_dev_mode_on():
    r = _probe(dict(_FAKE_CFG, DEV_MODE=True))
    assert r["dev"] is True
    dev = (ROOT / "_dev_logs").resolve()
    for s in r["paths"]:
        assert "VanaM_NAS" not in s
        assert Path(s).resolve().is_relative_to(dev), s
    assert r["paths"][-1].endswith("ChK_log.csv")
    assert r["chat"] == ["", ""]
    assert r["erp"] is False


@pytest.mark.parametrize("extra,url,enabled", [
    ({}, DEFAULT_ERP_URL, True),
    ({"ERP_INGEST_URL": OLD_ERP_URL}, DEFAULT_ERP_URL, True),     # config_local 의 옛 주소는 쓰지 않는다
    ({"DEV_MODE": True}, "", False),
])
def test_wiring_erp_url_from_config_user_json(extra, url, enabled):
    """실제 배선(main 과 같은 ErpReporter(*erp_settings(config_local, DEV_MODE))): 주소는 저장소 config_user.json,
    토큰만 config_local. 경로 구분자와 무관하게 따로 본다."""
    r = _probe(dict(_FAKE_CFG, **extra))
    assert r["cfg_url"] == DEFAULT_ERP_URL
    assert (r["erp_url"], r["erp"]) == (url, enabled)
    legacy = "ERP_INGEST_URL" in extra and not extra.get("DEV_MODE")
    assert len(r["notes"]) == (1 if legacy else 0), r["notes"]
    assert all(P.LEGACY_ERP_URL_NOTE in n and "tok" not in n for n in r["notes"])


def test_chat_notifier_ignores_explicit_url_in_dev_mode(monkeypatch):
    import controller.chat_notifier as CN
    monkeypatch.setattr(CN, "DEV_MODE", True)
    monkeypatch.setattr(CN, "_cfg", SimpleNamespace(**_FAKE_CFG))
    cn = CN.ChatNotifier("https://chat.example/explicit")
    assert cn.webhook_default == "" and cn.webhook_plc_disconnect == ""
    assert cn._resolve_webhook() is None
