"""W-27 안전 구조 — 1초 루프·정지 순서가 예외 하나로 멈추지 않게. 가상 시계·시뮬레이터만(실제 포트·네트워크 없음).

A 1초 루프의 각 호출(tick 훅·extra·sink, ChkSystem._on_row 의 각 호출)이 예외를 내도 루프는 계속 돌고, INTERNAL_ERROR(어디서) 사건을
  남긴다. 제어에 직결된 호출이 실패하면 공정 중이면 공정 중단(PROGRAM_INTERNAL_ERROR), 히터 레시피·히터 운전 중이면 히터를 끈다.
  같은 호출이 INTERNAL_ERROR_ALL_STOP_COUNT 번 이어서 실패하고 출력이 켜져 있으면 ALL STOP.
B 독립 감시 스레드 — tick 행이 TICK_STALL_ALL_STOP_SEC 동안 늘지 않으면(멈춤·스레드 죽음) ALL STOP 한 번.
C threading·sys excepthook — traceback 을 로그·사건에, 죽은 스레드가 tick·정지 순서(safety-*)이면 ALL STOP.
D 안전 엔진 — on_abort·on_stop·정지 순서 실행·규칙 조치의 예외에도 정지 순서는 시작되고 stopping 은 풀린다.
E STOP 응답 — 정지 순서를 시작하지 못하면 성공으로 답하지 않는다. 굳은 stopping 은 ALL STOP 으로 정리.
F 레시피 재검사 — 적재 뒤 설정이 바뀌어 행이 맞지 않으면 시작을 거부한다(시작했다가 tick 이 죽던 경로).

수정 전(805b98d)에는 A·B·D·E·F 시험이 모두 실패했다(예외가 루프를 끝냄·ALL STOP 없음·성공 응답·RF Pulse ValueError).

W-30(2026-12-16 사용자 결정): ALL STOP(펌프·밸브까지 코일 15개)은 사람이 누르는 비상 버튼 전용. 위 A·B·C·D·E 에서 프로그램이
스스로 부르던 ALL STOP 은 '공정 출력 끄기'(OUTPUT_OFF_SEQUENCE — 파워·가스·셔터·히터·Filament 만)로 바뀌었다. 그래서 이 파일의
'ALL STOP 한 번'·'MV 꺼짐' 기대를 '공정 출력 끄기 한 번'·'ALL STOP 없음'·'MV 그대로'로 고쳤다(각 시험의 주석).
"""
import logging
import sys
import threading

import pytest

from v2.chk import params as P
from v2.chk.sim.plc_sim import A
from v2.chk.system import param_schema_hash
from v2.common.commands import Source
from v2.common.paramdef import defaults
from v2.tests.test_process_engine import FAST, R, SHORT

MAIN_ROW = dict(SHORT, process_time=2.0)
RFP_ROW = dict(SHORT, use_dc=False, dc_power=None, use_rf_pulse=True, rf_pulse_power=500.0, rf_pulse_freq=10.0,
               rf_pulse_duty=50, process_time=1.0)


def _inject(obj, name, pred=lambda: True, times=1, box=None):
    """obj.name 을 감싸 pred() 가 참일 때 times 번(None 이면 계속) 예외 — 호출 지점은 그대로 둔다."""
    orig = getattr(obj, name)
    box = {} if box is None else box
    box.setdefault("n", 0)

    def f(*a, **k):
        if pred() and (times is None or box["n"] < times):
            box["n"] += 1
            raise RuntimeError(f"시험 주입 {name}")
        return orig(*a, **k)
    setattr(obj, name, f)
    return box


def _hub(r, code=None):
    return [m["data"] for m in r.rig.hub.recent if m["type"] == "event" and (code is None or m["data"]["code"] == code)]


def _sys_events(r, code=None):
    return [e for e in r.rig.events if type(e).__name__ == "SystemEvent" and (code is None or e.code == code)]


def _all_stops(r):
    return [e for e in r.rig.safety.engine.events if e.kind == "seq_start" and e.rule == "all_stop"]


def _output_offs(r):
    """공정 출력 끄기(W-30 A) 시작 — 프로그램이 스스로 끌 때(예전 ALL STOP 자리)."""
    return [e for e in r.rig.safety.engine.events if e.kind == "seq_start" and e.rule == "output_off"]


def _ends(r):
    return [(e.data["status"], e.data["reason"]) for e in r.ev("run_end")]


def _assert_power_gas_off(r):
    s = r.rig.sims
    assert s["dc"].out is False
    assert not any(s["mfc"].on)
    for k in ("ms", "s1", "s2", "ar_valve", "o2_valve"):
        assert r.plc.coils[A[k]] is False, k


def _main(r):
    return r.rig.process.state == "MAIN"


# ───────────── A ─────────────
def test_a_loop_survives_hook_exception_when_idle(tmp_path):
    r = R(tmp_path, FAST)
    _inject(r.rig.plc, "on_tick", pred=lambda: r.rig.loop.rows == 10)
    r.run(30)
    assert r.rig.loop.rows == 30                                      # 루프는 끝까지(예전: 예외가 run 을 끝냄)
    errs = _sys_events(r, "INTERNAL_ERROR")
    assert len(errs) == 1 and errs[0].data["where"] == "plc.on_tick" and "RuntimeError" in errs[0].detail
    assert errs[0].data["file"] and errs[0].data["line"]               # 어디서 났는지(파일:줄)
    assert any(d["level"] == "error" and d["context"]["source"] == "app" for d in _hub(r, "INTERNAL_ERROR"))
    assert _all_stops(r) == [] and r.rig.process.state == "IDLE"      # 공정·출력이 없으면 중단·ALL STOP 없음


@pytest.mark.parametrize("where,target,name", [
    ("process.on_row", "process", "on_row"),
    ("heater.on_tick", "heater", "on_tick"),
    ("safety.on_row", "safety", "recover_after_comm_loss"),           # safety.on_row 안에서 나는 예외
    ("plc.on_tick", "plc", "on_tick"),
    ("ig.on_tick", "ig", "on_tick"),
    ("process.on_tick_start", "process", "on_tick_start"),
    ("heater.on_poll", "heater", "on_poll"),                         # PLC 250 ms 폴링 뒤(PLC worker 스레드)
    ("safety.on_poll", "safety", "on_poll"),
])
def test_a_control_call_exception_aborts_process(tmp_path, where, target, name):
    r = R(tmp_path, FAST)
    _inject(getattr(r.rig, target), name, pred=lambda: _main(r))
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(150)
    assert _ends(r) == [("error", "PROGRAM_INTERNAL_ERROR")]
    seqs = r.rig.safety.engine.seq_results
    assert "abort" in seqs and r.rig.safety.engine.stopping is None
    _assert_power_gas_off(r)
    assert r.rig.process.state == "IDLE"
    errs = _sys_events(r, "INTERNAL_ERROR")
    assert errs and errs[0].data["where"] == where
    assert _all_stops(r) == []                                        # 한 번 실패는 ALL STOP 아님


def test_a_extra_fn_exception_still_closes_row(tmp_path):
    r = R(tmp_path, FAST)
    rows = []
    r.rig.loop.sinks.append(rows.append)
    _inject(r.rig.heater, "casc_fields", pred=lambda: r.rig.loop.rows == 5)
    r.run(12)
    assert len(rows) == 12 and r.rig.loop.rows == 12                  # 그 행도 닫혔다(공정 값 없이)
    assert _sys_events(r, "INTERNAL_ERROR")[0].data["where"].startswith("extra")


def test_a_heater_recipe_stopped_when_heater_tick_fails(tmp_path):
    r = R(tmp_path, FAST)
    seen = {}
    r.on(3, r.cmd("HEATER_RECIPE_RUN", {"name": "h", "steps": [{"target_c": 40, "ramp_c_per_min": 6, "soak_min": 30}]}))
    _inject(r.rig.heater, "on_tick", pred=lambda: r.rig.loop.rows >= 20 and r.rig.heater.recipe_running)
    r.when(lambda: r.rig.loop.rows == 40, lambda: seen.setdefault("x", True))
    r.run(45)
    assert not r.rig.heater.recipe_running
    assert r.plc.coils[A["heater_run"]] is False                       # 히터 RUN=0
    assert _sys_events(r, "INTERNAL_ERROR")[0].data["where"] == "heater.on_tick"


def test_a_repeated_failures_output_off_once(tmp_path):
    r = R(tmp_path, FAST)
    _inject(r.rig.plc, "on_tick", pred=lambda: _main(r) or r.rig.process.state == "STOPPING", times=None)
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(120)
    n = P.by_key()["INTERNAL_ERROR_ALL_STOP_COUNT"]
    assert (n.default, n.min, n.max) == (3, 1, 20)
    # W-30: 예전 기대 'ALL STOP 한 번' → 공정 출력 끄기 한 번, ALL STOP 없음, 펌프·MV 그대로(사람이 누르는 ALL STOP 전용)
    assert len(_output_offs(r)) == 1                                  # 연속 실패 동안 한 번
    assert _all_stops(r) == [] and r.plc.coils[A["mv"]] is True
    assert _sys_events(r, "INTERNAL_ERROR_REPEATED")
    _assert_power_gas_off(r)


def test_a_repeated_failures_without_outputs_no_all_stop(tmp_path):
    r = R(tmp_path, FAST)
    _inject(r.rig.plc, "on_tick", pred=lambda: r.rig.loop.rows >= 10, times=None)
    r.run(25)
    assert _all_stops(r) == [] and _output_offs(r) == []              # 켜진 출력이 없으면 끄지 않는다(W-30 — 공정 출력 끄기도)
    assert r.plc.coils[A["mv"]] is True
    assert len(_sys_events(r, "INTERNAL_ERROR")) <= 3                 # 같은 곳 반복은 횟수 제한


# ───────────── B ─────────────
def test_b_watchdog_output_off_when_tick_stalls(tmp_path):
    r = R(tmp_path, FAST)
    box = {}

    def stall(t):
        if _main(r) and "t" not in box:
            box["t"] = r.c.monotonic()
            r.c.wait_until(r.c.monotonic() + 30.0)                     # 1초 루프가 30 s 멈춘다(행 없음)
    r.rig.loop.tick_hooks.append(stall)
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(160)
    assert "t" in box, "MAIN 에 닿지 못함"
    stalls = _sys_events(r, "TICK_STALLED")
    assert len(stalls) == 1
    k = P.by_key()["TICK_STALL_ALL_STOP_SEC"]
    assert (k.default, k.min, k.max) == (5.0, 2.0, 30.0)
    t_off = _output_offs(r)[0].t
    lag = (t_off - r.c.wall() + r.c.monotonic()) - box["t"]
    assert 4.0 <= lag <= 7.0, lag                                     # 멈춘 뒤 약 5 s 에 공정 출력 끄기
    _assert_power_gas_off(r)
    # W-30: 예전 기대 'MV 꺼짐(ALL STOP 은 펌프·밸브까지)' → 프로그램이 스스로 끌 때는 공정 출력만, 펌프·MV 그대로
    assert _all_stops(r) == [] and r.plc.coils[A["mv"]] is True


def test_b_watchdog_output_off_when_tick_thread_dies(tmp_path):
    r = R(tmp_path, FAST)
    rig = r.rig
    assert rig.start()
    try:
        orig = rig.loop.scheduler.next_tick
        box = {}

        def nt():
            if rig.process.state == "MAIN" and "dead" not in box:
                box["dead"] = r.c.monotonic()
                raise RuntimeError("시험 주입 — tick 스레드가 죽는다")
            return orig()
        rig.loop.scheduler.next_tick = nt
        th = rig.start_tick()                                         # app 과 같은 길(스레드 'tick')
        r.c.wait_until(r.c.monotonic() + 3.5)
        rig.core.command("PROCESS_START", {"row": MAIN_ROW})
        r.c.wait_until(r.c.monotonic() + 200.0, lambda: "dead" in box)
        th.join(10.0)                                                 # 실제 시간으로 스레드가 끝날 때까지(그동안 가상 시각은 멈춤)
        r.c.wait_until(r.c.monotonic() + 20.0)
        assert not th.is_alive()
        stalls = _sys_events(r, "TICK_STALLED")
        assert stalls and "죽음" in stalls[0].detail
        assert _output_offs(r) and _all_stops(r) == []                # W-30: 예전 ALL STOP → 공정 출력 끄기
        assert r.plc.coils[A["mv"]] is True
        assert r.rig.sims["dc"].out is False and not any(r.rig.sims["mfc"].on)
    finally:
        rig.stop()


# ───────────── C ─────────────
@pytest.fixture
def hooks():
    before = (threading.excepthook, sys.excepthook)
    yield
    threading.excepthook, sys.excepthook = before


def _run_thread(name):
    def boom():
        raise RuntimeError(f"시험 주입 — {name}")
    th = threading.Thread(target=boom, name=name)
    th.start()
    th.join()


# W-30: 예전 기대 'tick·safety-* 가 죽으면 ALL STOP' → 공정 출력이 켜져 있을 때만 공정 출력 끄기. 이 시험은 공정 없는 대기라
# 셋 다 끄지 않고 사건만(켜진 출력이 있을 때는 test_w30 의 test_b3·test_idle_* 가 본다). ctrl = 끄기 대상 스레드인지
@pytest.mark.parametrize("name,ctrl", [("tick", True), ("safety-stop", True), ("log-consumer", False)])
def test_c_excepthook(tmp_path, hooks, caplog, name, ctrl):
    from v2.chk import watchdog as W
    r = R(tmp_path, FAST)
    rig = r.rig
    assert rig.start()
    try:
        W.install_excepthooks(rig, logging.getLogger("chk"))
        with caplog.at_level(logging.ERROR, logger="chk"):
            _run_thread(name)
        r.c.wait_until(r.c.monotonic() + 15.0)
        assert any("Traceback" in rec.getMessage() or rec.exc_info for rec in caplog.records)
        evs = _sys_events(r, "THREAD_DIED")
        assert evs and evs[0].data["thread"] == name
        assert _all_stops(r) == [] and _output_offs(r) == [] and evs[0].data["outputOff"] is False
        assert ("켜진 출력이 없어 끄지 않음" in evs[0].detail) is ctrl
    finally:
        rig.stop()


def test_c_sys_excepthook_logs(tmp_path, hooks, caplog):
    from v2.chk import watchdog as W
    r = R(tmp_path, FAST)
    W.install_excepthooks(r.rig, logging.getLogger("chk"))
    try:
        raise ValueError("시험 주입 — 주 스레드")
    except ValueError:
        with caplog.at_level(logging.ERROR, logger="chk"):
            sys.excepthook(*sys.exc_info())
    assert any("ValueError" in (rec.getMessage() + str(rec.exc_info)) for rec in caplog.records)
    assert _sys_events(r, "THREAD_DIED")


# ───────────── D ─────────────
def test_d_on_abort_exception_still_runs_stop_sequence(tmp_path):
    """S2(MV 닫힘) 중단 — 공정 쪽 on_abort 가 예외를 내도 정지 순서가 돌고 공정이 끝난다."""
    r = R(tmp_path, FAST)
    _inject(r.rig.process, "on_abort", pred=lambda: True)
    r.when(lambda: _main(r), lambda: r.plc.coils.__setitem__(A["mv"], False))
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(120)
    eng = r.rig.safety.engine
    assert any(e.kind == "error" and "on_abort" in e.detail for e in eng.events)
    assert "abort" in eng.seq_results and eng.stopping is None
    assert _ends(r) and _ends(r)[0][0] == "error"
    assert r.rig.sims["dc"].out is False and not any(r.rig.sims["mfc"].on)
    assert r.rig.process.state in ("IDLE", "ABORTED")


def test_d_on_stop_exception_still_runs_stop_sequence(tmp_path):
    r = R(tmp_path, FAST)
    _inject(r.rig.process, "on_stop", pred=lambda: True)
    r.when(lambda: _main(r), r.cmd("PROCESS_STOP"))
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(120)
    eng = r.rig.safety.engine
    assert "stop" in eng.seq_results and eng.stopping is None
    assert _ends(r) == [("aborted", "USER_STOP")]
    _assert_power_gas_off(r)


def test_d_runner_exception_releases_stopping_and_output_off(tmp_path):
    r = R(tmp_path, FAST)
    eng = r.rig.safety.engine
    _inject(eng.runner, "run", pred=lambda: True, times=1)
    r.when(lambda: _main(r), r.cmd("PROCESS_STOP"))
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(120)
    assert eng.stopping is None                                       # 예전: 'stop' 이 풀리지 않아 이후 STOP·중단이 모두 '이미 정지 중'
    assert any(e.kind == "error" and e.rule == "stop" for e in eng.events)
    assert _output_offs(r) and _all_stops(r) == []                    # 정지 순서 대신 공정 출력 끄기(W-30 — 예전 ALL STOP)
    assert _ends(r) and r.rig.process.state in ("IDLE", "ABORTED")
    assert r.rig.sims["dc"].out is False and not any(r.rig.sims["mfc"].on)


def test_d_one_rule_failure_does_not_drop_other_rules(tmp_path):
    """같은 평가에서 두 규칙 — 한 규칙의 조치 계산이 예외여도 다른 규칙 조치는 실행된다. abort 규칙이 실패하면 공정 출력 끄기
    (W-30 — 예전 ALL STOP)."""
    r = R(tmp_path, FAST)
    eng = r.rig.safety.engine
    s2 = next(x for x in eng.rules if x.id == "S2")
    box = {}

    def bad(v, ctx):
        box["s2"] = True
        raise RuntimeError("시험 주입 — S2 조치")
    s2.acts = bad

    def drop():
        r.plc.coils[A["mv"]] = False                                  # S2(중단) — 조치 계산이 예외
        r.plc.coils[A["heater_fault"]] = True                          # S16(히터 이상) — 같은 PLC 폴링 평가
    r.when(lambda: _main(r), drop)
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(120)
    assert box.get("s2")
    assert any(e.kind == "fired" and e.rule == "S16" for e in eng.events)   # S16 은 조치됨
    assert any(e.kind == "error" and e.rule == "S2" for e in eng.events)
    assert _output_offs(r) and _all_stops(r) == []                    # 중단 규칙 실패 → 공정 출력 끄기(W-30 — 예전 ALL STOP)
    assert r.rig.sims["dc"].out is False


# ───────────── E ─────────────
def test_e_stop_not_started_is_not_success(tmp_path):
    r = R(tmp_path, FAST)
    got = {}

    def go():
        r.rig.safety.stop = lambda: False                               # 정지 순서를 시작하지 못함
        got["r"] = r.rig.core.command("PROCESS_STOP", {})
        r.rig.safety.stop = r.rig.safety.engine.stop
        got["r2"] = r.rig.core.command("PROCESS_STOP", {})
    r.when(lambda: _main(r), go)
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(120)
    assert not got["r"].ok and got["r"].reason == "STOP_NOT_STARTED"
    assert got["r2"].ok and _ends(r) == [("aborted", "USER_STOP")]


def test_e_stuck_stopping_is_cleared_by_output_off(tmp_path):
    r = R(tmp_path, FAST)
    got = {}

    def go():
        r.rig.safety.engine.stopping = "abort"                          # 정지 순서 스레드 없이 굳은 표시
        got["r"] = r.rig.core.command("PROCESS_STOP", {})
    r.when(lambda: _main(r), go)
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(120)
    assert not got["r"].ok and got["r"].reason == "STOP_SEQUENCE_STUCK"
    assert _output_offs(r) and _all_stops(r) == [] and _hub(r, "STOP_SEQUENCE_STUCK")   # W-30 — 예전 ALL STOP
    assert r.rig.safety.engine.stopping is None
    _assert_power_gas_off(r)


# ───────────── F ─────────────
def _set(r, **ch):
    v = {k: x for k, x in defaults(P.PARAMS).items() if P.by_key()[k].scope.value != "secret"}
    v.update(dict(FAST, RFPULSE_ENABLED=True), **ch)
    ver = (r.rig.store.version or 0) + 1
    return r.rig.core.command("CONFIG_APPLY", {"version": ver, "values": v, "schemaHash": param_schema_hash()},
                              source=Source.WEB)


def test_f_start_rejected_after_max_power_lowered(tmp_path):
    r = R(tmp_path, dict(FAST, RFPULSE_ENABLED=True))
    r.on(3, r.cmd("RECIPE_LOAD", {"name": "rfp", "rows": [RFP_ROW]}))
    r.on(5, lambda: _set(r, RFPULSE_MAX_POWER=300.0))
    r.on(8, r.cmd("RECIPE_START"))
    r.run(30)
    load, cfg, start = r.results
    assert load.ok and cfg.ok
    assert not start.ok and start.reason == "RECIPE_INVALID"
    assert start.detail == "1행: rf_pulse_power: 500.0 > 300.0"                # 몇 행·무엇(적재 검사와 같은 문구)
    assert r.rig.loop.rows == 30 and r.rig.process.state == "LOADED"       # 적재는 그대로, 루프는 계속
    w = [e for e in r.ev("warn") if e.code == "RECIPE_RECHECK_FAILED"]
    assert w and "1행" in w[0].detail                                        # 설정 적용 때 경고 한 번


def test_f_start_ok_when_recipe_still_fits(tmp_path):
    r = R(tmp_path, dict(FAST, RFPULSE_ENABLED=True))
    r.on(3, r.cmd("RECIPE_LOAD", {"name": "rfp", "rows": [dict(RFP_ROW, rf_pulse_power=200.0)]}))
    r.on(5, lambda: _set(r, RFPULSE_MAX_POWER=300.0))
    r.on(8, r.cmd("RECIPE_START"))
    r.run(10)
    assert all(x.ok for x in r.results)
    assert not [e for e in r.ev("warn") if e.code == "RECIPE_RECHECK_FAILED"]
