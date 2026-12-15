"""W-29 L~O — 가상 시계·시뮬레이터만(실제 포트·네트워크 없음).

L  기록(Recorder) 쓰기 실패·버림 → 경고 사건 한 번, 다시 쓰이면 복구 사건 한 번, state.recorder 에도 보인다
M  MFC 연결은 유효한 응답이 하나 이상 있어야 성공 — 하나도 없으면 연결 실패로 보고 재연결
N  삼키던 예외(dc.meas_listeners·core.command INTERNAL_ERROR·엔진 _emit) — traceback 을 로그에, error 사건(횟수 제한)
O  DC 점화 실패 — v1(device/DCpower.py:604-622 무출력·_min_current_abort 저전류)과 같은 사유·비슷한 시간(차이 없음 확인)
"""
import logging
import time

import pytest

from v2.chk import params as P
from v2.chk.sim.plc_sim import A
from v2.tests.test_process_engine import FAST, R, SHORT


def _app_events(r, kind=None):
    return [e for e in r.rig.events if type(e).__name__ == "SystemEvent" and (kind is None or e.kind == kind)]


def _hub_events(r):
    return [m["data"] for m in r.rig.hub.recent if m["type"] == "event"]


# ───────────────────────── L. 기록 실패·버림 ─────────────────────────
def test_l_recorder_write_failure_warns_once_and_recovers_once(tmp_path):
    r = R(tmp_path, dict(FAST, RECORDER_RECOVER_SEC=3.0))
    rec = r.rig.recorder
    real = rec._open_day
    box = {}

    def broken(day):
        raise OSError("disk full (시험)")

    def hook(t):
        time.sleep(0.01)                         # 기록 스레드(실제 시간)가 따라오게
        if t.seq == 5:
            rec._open_day = broken
        if t.seq == 15:
            rec._open_day = real
        if t.seq == 12:
            box["mid"] = r.rig.hub.state_data({}).get("recorder")
    r.rig.loop.tick_hooks.append(hook)
    r.run(40)
    failed = _app_events(r, "recorder_failed")
    rec_ok = _app_events(r, "recorder_recovered")
    assert len(failed) == 1 and failed[0].code == "RECORDER_FAILED" and failed[0].level == "warn", failed
    assert "disk full" in failed[0].detail
    assert len(rec_ok) == 1 and rec_ok[0].code == "RECORDER_RECOVERED" and rec_ok[0].level == "info"
    assert box["mid"]["ok"] is False and box["mid"]["writeErrors"] >= 1
    end = r.rig.hub.state_data({})["recorder"]
    assert end["ok"] is True
    codes = [d["code"] for d in _hub_events(r)]
    assert codes.count("RECORDER_FAILED") == 1 and codes.count("RECORDER_RECOVERED") == 1


def test_l_recorder_drop_warns(tmp_path):
    r = R(tmp_path, dict(FAST))
    rec = r.rig.recorder
    r.on(6, lambda: setattr(rec, "dropped", rec.dropped + 25))      # 큐가 가득 차 버린 것과 같은 셈
    r.run(12)
    failed = _app_events(r, "recorder_failed")
    assert len(failed) == 1 and "25" in failed[0].detail
    assert r.rig.hub.state_data({})["recorder"]["dropped"] == 25


def test_l_new_param():
    d = P.by_key()["RECORDER_RECOVER_SEC"]
    assert (d.default, d.min, d.max) == (10.0, 1.0, 600.0)


# ───────────────────────── M. MFC 연결 — 응답 없음 ─────────────────────────
def test_m_mfc_connect_without_any_valid_response_is_a_connect_failure(tmp_path):
    r = R(tmp_path, dict(FAST))
    r.rig.sims["mfc"].add_fault("no_response", 0.0, 25.0)          # 25 s 동안 아무 응답 없음, 그 뒤 정상
    mid = {}
    r.on(15, lambda: mid.update(connected=r.rig.mfc.worker.connected,
                                fs=[e for e in r.rig.events if type(e).__name__ == "MfcEvent" and e.kind == "fs"]))
    ready = r.rig.start(ready_timeout_s=5.0)
    try:
        r.rig.loop.run(60)
    finally:
        r.rig.stop()
    assert ready is False
    assert not mid["fs"], "응답이 하나도 없는데 연결 성공(FS 확인)으로 보고함"
    assert mid["connected"] is False
    wev = [e for e in r.rig.events if type(e).__name__ == "WorkerEvent" and getattr(e, "device", "") == "mfc"]
    assert any(e.kind == "disconnected" and "유효한 응답 없음" in e.detail for e in wev), [(e.kind, e.detail) for e in wev][:8]
    assert any(e.kind == "connect_retry" for e in wev)                # 무응답이면 Worker 가 1회 다시(바이트 0)
    assert r.rig.mfc.worker.connected is True                         # 응답이 돌아오면 다시 연결
    assert [e for e in r.rig.events if type(e).__name__ == "MfcEvent" and e.kind == "fs"]


def test_m_mfc_connect_with_responses_still_ok(tmp_path):
    r = R(tmp_path, dict(FAST))
    r.run(6)
    assert r.rig.mfc.worker.connected is True
    assert [e for e in r.rig.events if type(e).__name__ == "MfcEvent" and e.kind == "fs"]


# ───────────────────────── N. 삼키던 예외 ─────────────────────────
def test_n_dc_meas_listener_exception_logged_and_reported(tmp_path, caplog):
    r = R(tmp_path, dict(FAST))

    def bad(m, t0):
        raise RuntimeError("listener boom")
    r.rig.dc.meas_listeners.append(bad)
    with caplog.at_level(logging.ERROR, logger="chk"):
        r.run(80)
    ev = [e for e in _app_events(r, "internal_error") if e.data.get("where") == "dc.meas_listeners"]
    assert ev and "listener boom" in ev[0].detail
    assert len(ev) <= 2                                              # 횟수 제한(처음 + 60번째마다)
    assert any("listener boom" in (rec.exc_text or "") or (rec.exc_info and "listener boom" in str(rec.exc_info[1]))
               for rec in caplog.records)


def test_n_core_internal_error_logged_and_reported(tmp_path, caplog):
    r = R(tmp_path, dict(FAST))
    core = r.rig.core

    def boom(*a, **k):
        raise ValueError("core boom")
    out = {}
    r.on(3, lambda: (setattr(core, "_run", boom), out.setdefault("res", core.command("BUZZ_STOP", {}))))
    with caplog.at_level(logging.ERROR, logger="chk"):
        r.run(5)
    assert out["res"].reason == "INTERNAL_ERROR"
    ev = [e for e in _app_events(r, "internal_error") if str(e.data.get("where", "")).startswith("core.command")]
    assert ev and "core boom" in ev[0].detail
    assert any(rec.exc_info and "core boom" in str(rec.exc_info[1]) for rec in caplog.records)


def test_n_engine_emit_listener_exception_logged_and_reported(tmp_path, caplog):
    r = R(tmp_path, dict(FAST))
    p = r.rig.process
    orig = p.on_event
    n = {"k": 0}

    def flaky(e):
        n["k"] += 1
        if n["k"] == 1:
            raise RuntimeError("emit boom")
        return orig(e)
    r.on(3, lambda: setattr(p, "on_event", flaky))
    r.on(4, r.cmd("PROCESS_START", {"row": dict(SHORT, process_time=1.0)}))
    with caplog.at_level(logging.ERROR, logger="chk"):
        r.run(8)
    ev = [e for e in _app_events(r, "internal_error") if e.data.get("where") == "process._emit"]
    assert ev and "emit boom" in ev[0].detail
    assert any(rec.exc_info and "emit boom" in str(rec.exc_info[1]) for rec in caplog.records)


# ───────────────────────── O. DC 점화 실패 — v1 과 같은 사유·시간 ─────────────────────────
# v1 숫자: tests 밖 확인 스크립트로 v1 DCPowerController._tick_ramping_up·_tick_maintaining 을 그대로 불러 얻음(main ccfe56a).
#   무부하(점화 안 됨: V = 설정 600 V, I = 0) → 전압 상한(580 V)에 걸려 설정 전류 0.1 A 그대로 → 10 s 뒤 유지 →
#   저전류 10회 → 20번째 틱에 '최소 허용값 이하' 중단(= v2 S31B DC_LOW_CURRENT)
#   출력 없음(V = 0, I = 0) → V ≤ 1 이라 0.005 A/s 로 0.2 A 까지 → 무출력 15 s → 35번째 틱에 '램프업 실패'(= v2 S31A DC_NO_OUTPUT)
V1_DC = {"open": ("DC_LOW_CURRENT", 20.0), "dead": ("DC_NO_OUTPUT", 35.0)}


@pytest.mark.parametrize("mode", ["open", "dead"])
def test_o_dc_ignition_failure_matches_v1(tmp_path, mode):
    r = R(tmp_path, dict(FAST))
    box = {}

    def hook(t):
        p = r.rig.process
        if "on" not in box and p.state == "POWER_WAIT":
            box["on"] = True
            if mode == "open":
                r.rig.chamber.ignite_fail = True                     # 무부하 — 시뮬레이터는 V = 설정 전압, I = 0
            else:
                r.rig.sims["dc"].measure = lambda: (0.0, 0.0)        # 출력 자체가 없음(인터락·출력단 고장)
        if "on" in box and "out" not in box and r.rig.sims["dc"].out:
            box["out"] = r.c.monotonic()
        ab = [e for e in r.rig.events if type(e).__name__ == "SafetyEvent" and e.kind == "abort"]
        if "out" in box and "ab" not in box and ab:
            box["ab"] = (r.c.monotonic() - box["out"], ab[0].code, r.rig.dc.i_set)
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"row": dict(SHORT, process_time=3.0)}))
    r.run(140)
    code, v1_s = V1_DC[mode]
    t, got, iset = box["ab"]
    assert got == code
    assert abs(t - v1_s) <= 3.0, (t, v1_s)                          # v2 는 시간(≥ 한도), v1 은 틱 수 — 1~2 s 차이
    if mode == "open":
        assert iset == pytest.approx(0.1)                            # v1 도 전압 상한에서 전류를 쌓지 않는다(CV)


# ───────────────────────── P. 시험 공백(배경 13번) — 시뮬레이터가 실제로 만든 고장을 v2 가 스스로 감지 ─────────────────────────
# 지금까지 이 규칙들은 대부분 safety_engine 단위 시험(가짜 행)으로만 확인했다. 여기서는 시뮬레이터 장비·챔버가 고장을 내고
# 드라이버 → 1초 행 → 규칙 → 정지 순서 → run_end 까지 한 번에 본다.
RFP_ROW = dict(SHORT, process_time=3.0, use_dc=False, use_rf_pulse=True, rf_pulse_power=100.0, rf_pulse_freq=10.0,
               rf_pulse_duty=50, gun1=True)
RF_ROW = dict(SHORT, process_time=3.0, use_dc=False, use_rf=True, rf_power=100.0, gun1=True)


def _fired(r, rule):
    return [e for e in r.rig.safety.engine.events if e.kind == "fired" and e.rule == rule]


def _ends(r):
    return [(e.data["status"], e.data["reason"]) for e in r.ev("run_end")]


def _fault_run(tmp_path, row, when, fault, n, cfg=None):
    """when(r) 가 처음 참인 tick 에 fault(r). (R, 고장 시각) 을 돌려준다. 중단의 run_end status 는 "error"."""
    r = R(tmp_path, dict(FAST, **(cfg or {})))
    box = {}

    def hook(t):
        if "t" not in box and when(r):
            box["t"] = r.c.monotonic()
            fault(r)
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"row": row}))
    r.run(n)
    return r, box.get("t")


def _in(state):
    return lambda r: r.rig.process.state == state


RFP_FAULTS = {
    # 이름: (고장, 규칙, run_end 사유)
    "interlock": (lambda r: setattr(r.rig.sims["rfpulse"], "interlock_open", True), "S49", "RFP_FAULT"),
    "reflected": (lambda r: setattr(r.rig.sims["rfpulse"], "ref_inject_w", 60.0), "S34B", "RFP_REFLECTED_HIGH"),
    "forward": (lambda r: setattr(r.rig.sims["rfpulse"], "setpoint", 30), "S34A", "RFP_FORWARD_DEVIATION"),
    "comm": (lambda r: r.rig.sims["rfpulse"].add_fault("no_response", r.c.monotonic(), 1e9), "S34C", "RFP_COMM_LOST"),
}


@pytest.mark.parametrize("kind", sorted(RFP_FAULTS))
def test_p_rf_pulse_faults_detected_from_sim(tmp_path, kind):
    fault, rule, code = RFP_FAULTS[kind]
    r, t = _fault_run(tmp_path, dict(RFP_ROW, process_time=5.0), _in("MAIN"), fault, 260, cfg=dict(RFPULSE_ENABLED=True))
    assert t is not None, "MAIN 에 닿지 않음"
    assert _fired(r, rule), [e.rule for e in r.rig.safety.engine.events if e.kind == "fired"]
    assert _ends(r) == [("error", code)]
    assert r.rig.sims["rfpulse"].out is False or kind == "comm"         # 끊김이면 끄기 확인은 W-28 I 재시도가 맡는다
    assert r.rig.process.state in ("ABORTED", "IDLE")


def test_p_ig_base_wait_reaches_base_and_turns_filament_off(tmp_path):
    r = R(tmp_path, dict(FAST, IG_SETTLE_SEC=2.0, IG_BASE_STABLE_SEC=2.0))
    seen = []
    r.rig.loop.tick_hooks.append(lambda t: seen.append((r.rig.process.state, r.rig.sims["ig"].filament)))
    r.on(3, r.cmd("PROCESS_START", {"row": dict(SHORT, base_pressure=1e-5)}))
    r.run(220)
    assert _ends(r) == [("done", None)]
    assert any(s == "BASE_WAIT" and f for s, f in seen), "베이스 대기 중 Filament 가 켜지지 않음"
    assert not r.rig.sims["ig"].filament                                # 도달 뒤 끔
    assert not _fired(r, "S39A") and not _fired(r, "S39B")


def test_p_ig_base_wait_timeout_from_sim_pressure(tmp_path):
    r, t = _fault_run(tmp_path, dict(SHORT, base_pressure=1e-6), _in("BASE_WAIT"),
                      lambda r: setattr(r.rig.chamber, "pressure_override", 1e-3), 200,
                      cfg=dict(IG_BASE_WAIT_TIMEOUT_SEC=30.0, IG_SETTLE_SEC=2.0))
    assert t is not None
    assert _ends(r) == [("error", "BASE_WAIT_TIMEOUT")]                 # S39A(상태 시간 한도 — 공정 엔진이 판정)
    assert not r.rig.sims["ig"].filament


def test_p_ig_comm_loss_during_base_wait(tmp_path):
    # Filament·emission 이 켜지고(전환 뒤 유예가 끝난 뒤) 베이스에 못 닿은 채 기다리는 중에 IG 가 무응답
    ig_on = {}

    def when(r):
        ig = r.rig.sims["ig"]
        if r.rig.process.state == "BASE_WAIT" and ig.emission:
            ig_on.setdefault("t", r.c.monotonic())
        return "t" in ig_on and r.c.monotonic() - ig_on["t"] >= 8.0
    r, t = _fault_run(tmp_path, dict(SHORT, base_pressure=1e-8), when,
                      lambda r: r.rig.sims["ig"].add_fault("no_response", r.c.monotonic(), 1e9), 200,
                      cfg=dict(IG_BASE_WAIT_TIMEOUT_SEC=600.0, IG_COMM_LOSS_ABORT_SEC=15.0))
    assert t is not None
    assert _fired(r, "S39B") and _ends(r) == [("error", "IG_COMM_LOST")]


DC_FAULTS = {
    "comm": (lambda r: r.rig.sims["dc"].add_fault("no_response", r.c.monotonic(), 1e9), "S30", "DC_COMM_LOST", {}),
    # 저전류면 파워도 모자라 S31C(기본 판정이 더 빠름)가 먼저 걸린다 — S31B 만 보려고 S31C 시간을 늘린다
    "low_current": (lambda r: setattr(r.rig.chamber, "low_current", True), "S31B", "DC_LOW_CURRENT",
                    dict(DC_POWER_ERROR_SEC=600.0)),
    "power": (lambda r: setattr(r.rig.chamber, "low_current", True), "S31C", "DC_POWER_DEVIATION", {}),
}


@pytest.mark.parametrize("kind", sorted(DC_FAULTS))
def test_p_dc_faults_in_main_detected_from_sim(tmp_path, kind):
    fault, rule, code, cfg = DC_FAULTS[kind]
    r, t = _fault_run(tmp_path, dict(SHORT, process_time=3.0), _in("MAIN"), fault, 260, cfg=cfg)
    assert t is not None
    assert _fired(r, rule) and _ends(r) == [("error", code)]
    assert r.rig.sims["dc"].out is False or kind == "comm"


def test_p_heater_runs_to_row_end_then_stop_step_turns_it_off(tmp_path):
    row = dict(SHORT, process_time=0.5, use_heater=True, heater_temp=30.0, heater_ramp=30.0)   # 시험 기본 tc1 — 낮은 목표로 짧게
    r = R(tmp_path, dict(FAST))
    plc = r.rig.sims["plc"]
    seen = []
    r.rig.loop.tick_hooks.append(lambda t: seen.append((r.rig.process.state, plc.coils[A["heater_run"]])))
    r.on(3, r.cmd("RECIPE_LOAD", {"name": "heat", "rows": [row]}))       # 히터는 레시피 행에서만(수동 공정은 히터 열을 무시)
    r.on(3, r.cmd("RECIPE_START"))
    r.run(900)
    assert _ends(r) == [("done", None)]
    states = [s for s, _ in seen]
    i_main = states.index("MAIN")
    i_stop = states.index("STOPPING", i_main)
    assert all(run for _, run in seen[i_main:i_stop]), "행 끝(정지 순서) 전에 히터가 꺼짐"
    assert not plc.coils[A["heater_run"]]                               # 정지 순서 3단계가 끔


def test_p_plc_heartbeat_gap_at_most_2s_through_process_and_stop(tmp_path):
    r = R(tmp_path, dict(FAST))
    plc = r.rig.sims["plc"]
    orig = plc._step
    gap = {"max": 0.0}

    def step(dt):
        orig(dt)
        if r.rig.process.state not in ("IDLE",) or gap["max"]:
            gap["max"] = max(gap["max"], plc.t - plc.wd_last_change)
    plc._step = step
    r.on(3, r.cmd("PROCESS_START", {"row": dict(SHORT, process_time=1.0)}))
    r.on(110, r.cmd("PROCESS_STOP"))
    r.run(200)
    assert r.ev("run_end")
    assert 0.0 < gap["max"] <= 2.0, gap                                  # 래더 감시(약 3 s)보다 넉넉히 짧게


def test_p_pressure_and_flow_limits_from_sim(tmp_path):
    # S37: 작업 압력에 못 닿음 → 중단
    r, t = _fault_run(tmp_path, dict(SHORT), _in("PRESSURE_SP1"),
                      lambda r: setattr(r.rig.chamber, "pressure_override", 0.0015), 160, cfg=dict(SP1_TIMEOUT_SEC=20.0))
    assert t is not None and _ends(r) == [("error", "SP1_TIMEOUT")]      # 1.5 mTorr 에 머묾(SP1 5 mTorr) → S37(상태 한도)


def test_p_flow_and_pressure_deviation_warn_but_continue(tmp_path):
    def fault(r):
        mfc = r.rig.sims["mfc"]
        orig = mfc._advance

        def adv(now):
            orig(now)
            mfc.flow_pct[0] = mfc.set_pct[0] * 0.5                       # Ar 유량이 설정의 절반
        mfc._advance = adv
        r.rig.chamber.pressure_override = 0.020                          # 20 mTorr(SP1 5 mTorr)
    r, t = _fault_run(tmp_path, dict(SHORT, process_time=1.0), _in("MAIN"), fault, 200,
                      cfg=dict(FLOW_ERROR_SEC=5.0, MFC_PRESSURE_WARN_SEC=5.0))
    assert t is not None
    assert _fired(r, "S38A") and _fired(r, "S38B")
    codes = [d["code"] for d in _hub_events(r)]
    assert "FLOW_DEVIATION" in codes and "PRESSURE_DEVIATION" in codes
    assert _ends(r) == [("done", None)]                                  # 경고만 — 공정 계속


def test_p_stop_finishes_when_some_devices_do_not_answer(tmp_path):
    def fault(r):
        now = r.c.monotonic()
        for k in ("mfc", "ig"):
            r.rig.sims[k].add_fault("no_response", now, 1e9)
        r.rig.core.command("PROCESS_STOP", {})
    r, t = _fault_run(tmp_path, dict(SHORT, process_time=30.0), _in("MAIN"), fault, 260)
    assert t is not None
    assert _ends(r) == [("aborted", "USER_STOP")]
    plc = r.rig.sims["plc"]
    assert not plc.coils[A["ar_valve"]] and not plc.coils[A["ms"]]      # PLC 단계(가스 밸브·셔터)는 그대로 실행
    assert not r.rig.sims["dc"].out                                       # 응답하는 장비는 꺼짐
    assert r.rig.process.state in ("ABORTED", "IDLE") and not r.rig.safety.engine.stopping


@pytest.mark.parametrize("kind", ["S33A", "S33B"])
def test_p_rf_no_output_and_power_deviation_from_sim(tmp_path, kind, monkeypatch):
    from v2.chk.sim import plc_sim
    if kind == "S33A":
        when = _in("POWER_WAIT")
        fault = lambda r: monkeypatch.setattr(plc_sim, "RF_GEN_FULL_W", 0.0)     # DAC 를 올려도 순방향 0 W
        code = "RF_NO_OUTPUT"
    else:
        when = _in("MAIN")
        fault = lambda r: setattr(r.rig.sims["plc"], "rf_local_w", 200.0)       # 설정 100 W 인데 200 W
        code = "RF_POWER_DEVIATION"
    r, t = _fault_run(tmp_path, dict(RF_ROW, process_time=5.0), when, fault, 300)
    assert t is not None
    assert _fired(r, kind) and _ends(r) == [("error", code)]
    assert r.rig.sims["plc"].regs[A["rf_dac"]] == 0


def test_p_uplink_loss_during_process_keeps_running_and_sends_later(tmp_path):
    """공정 중 웹이 끊겨도 공정은 그대로 끝나고(웹 끊김으로 멈추지 않음), 다시 붙으면 run_start·run_end 가 올라간다(실제 시간)."""
    from v2.common.commands import Source
    from v2.tests.fake_web import FakeWeb
    from v2.tests.test_uplink import _start
    web = FakeWeb(keepalive_s=0.5).up()
    app = _start(tmp_path, web)
    app.system.cfg["UPLINK_DOWN_SEC"] = 2                               # live 키 — 끊김 사건을 빨리
    try:
        assert web.wait(lambda: web.messages("hello") and web.sse_connects, 8)
        res = app.system.core.command("PROCESS_START", {"blocks": [{"type": "wait", "params": {"sec": 6}}]},
                                      source=Source.HMI, by="op@test")
        assert res.ok, res
        web.down()
        t0 = time.monotonic()
        while time.monotonic() - t0 < 30 and not [e for e in app.system.process.events if e.kind == "run_end"]:
            time.sleep(0.2)
        ends = [e.data for e in app.system.process.events if e.kind == "run_end"]
        assert ends and ends[0]["status"] == "done", ends               # 웹 끊김은 공정을 멈추지 않는다
        assert not app.uplink.status()["connected"] and app.uplink.status()["queued"] > 0
        codes = [e["data"]["code"] for e in app.system.hub.recent if e["type"] == "event"]
        assert "UPLINK_DOWN" in codes
        web.up()
        assert web.wait(lambda: web.messages("run_end") and web.messages("run_start"), 40), "끊긴 동안의 공정 기록이 올라가지 않음"
        assert web.messages("run_end")[0]["data"]["result"] == "done"
        assert web.messages("run_start")[0]["data"]["runId"] == web.messages("run_end")[0]["data"]["runId"]
    finally:
        app.shutdown()
        web.down()
