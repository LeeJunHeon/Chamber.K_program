"""W-30 프로그램이 스스로 끌 때는 공정 출력만 — 펌프·밸브는 사람이 누르는 ALL STOP 에만. PLC 명령 없는 변화 감지.
가상 시계·시뮬레이터만(실제 포트·네트워크 없음).

배경(사용자 결정): PLC 버튼 코일 15개를 전부 끄는 ALL STOP(Rotary·Turbo·RV·FV·MV·Vent·Door 포함)은 비상 때 사람이 누르는 버튼
전용이다. W-27 에서 프로그램이 스스로 ALL STOP 을 부르는 곳이 7곳 생겼다(연속 오류·1초 처리 멈춤·스레드 죽음·굳은 정지 표시·
규칙 조치 실패·정지 순서 목록 실패·정지 순서 실행 실패). 대기 중 노트북이 5 s 멈칫하면 펌프·MV 가 꺼지는 구조였다.

A 공정 출력 끄기(OUTPUT_OFF_SEQUENCE, ChkSafety.output_off) — 히터·DC·RF Pulse·RF DAC·MFC 유량·Ar·O2 밸브·셔터·Filament 만 끈다.
B 7곳은 모두 A. 1초 처리 멈춤·스레드 죽음은 출력이 켜져 있을 때만 A, 아니면 error 사건만.
C A 를 실행하면 error 사건 AUTO_OUTPUT_OFF("공정 출력 끄기 — 이유").
D PLC 코일·센서가 프로그램 명령 없이 바뀌면 warn 사건 PLC_UNCOMMANDED_CHANGE 한 건(센서 변화가 앞), 명령에 의한 변화는
  info PLC_COMMANDED_CHANGE(누가). 연결·재연결 직후 첫 폴링은 기준만 잡는다.

수정 전(cf517b5)에는 7곳·대기 중 멈춤·Water·명령 변화·재연결 시험이 실패했다(ALL STOP 이 펌프·MV 를 끔, 변화 사건 없음).
사용자 ALL STOP·정상 공정 시험은 양성 대조(수정 전에도 통과).
"""
import logging
import sys
import threading

import pytest

from v2.chk import params as P
from v2.chk.sim.plc_sim import A
from v2.common.commands import Source
from v2.tests.test_process_engine import FAST, R, SHORT

MAIN_ROW = dict(SHORT, process_time=2.0)
PUMPS_ON = ("rotary", "turbo", "fv", "mv")                       # R 이 진공 운전 중으로 켜 둔 코일
PUMPS_OFF = ("rv", "vent", "door_up", "door_down", "ion_remote_on", "buzz_stop")
ALL15 = ("rotary", "rv", "fv", "mv", "vent", "turbo", "door_up", "door_down", "ar_valve", "o2_valve", "ms", "s1", "s2",
         "buzz_stop", "ion_remote_on")


def _inject(obj, name, pred=lambda: True, times=1, box=None):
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


def _seqs(r, name):
    return [e for e in r.rig.safety.engine.events if e.kind == "seq_start" and e.rule == name]


def _main(r):
    return r.rig.process.state == "MAIN"


def _coils(r, names):
    return {k: r.plc.coils[A[k]] for k in names}


def _pre_outputs(r):
    """MAIN 전에 켜 둘 출력 — 히터 RUN·RF DAC 허용(공정 행이 쓰지 않아도 A 가 끄는지)."""
    def f():
        r.plc.coils[A["heater_run"]] = True
        r.plc.coils[A["rf_dac_enable"]] = True
    return f


def _assert_auto_off(r, why_part=""):
    """A 가 돌았다 — 펌프·밸브는 그대로, 공정 출력은 꺼짐, AUTO_OUTPUT_OFF error 사건, 사용자 ALL STOP 순서는 없음."""
    assert _seqs(r, "all_stop") == [], "프로그램이 스스로 ALL STOP 을 부름"
    assert _seqs(r, "output_off"), "공정 출력 끄기가 돌지 않음"
    for k in PUMPS_ON:
        assert r.plc.coils[A[k]] is True, f"{k} 가 꺼짐 — 펌프·밸브는 사람이 누르는 ALL STOP 에만"
    for k in PUMPS_OFF:
        assert r.plc.coils[A[k]] is False, k
    s = r.rig.sims
    assert s["dc"].out is False
    assert not any(s["mfc"].on)
    for k in ("ms", "s1", "s2", "ar_valve", "o2_valve", "heater_run", "rf_dac_enable"):
        assert r.plc.coils[A[k]] is False, k
    assert r.plc.regs[A["rf_dac"]] == 0
    assert s["ig"].filament is False
    ev = _hub(r, "AUTO_OUTPUT_OFF")
    assert ev and ev[0]["level"] == "error" and ev[0]["message"].startswith("공정 출력 끄기"), ev
    if why_part:
        assert why_part in ev[0]["message"], ev[0]["message"]


def _start_main(r, seq=3):
    r.on(2, _pre_outputs(r))
    r.on(seq, r.cmd("PROCESS_START", {"row": MAIN_ROW}))


# ───────────── B: 7곳 각각 ─────────────
def test_b1_control_failed_repeated(tmp_path):
    """system._control_failed — 같은 제어 호출 연속 오류 + 출력 켜짐."""
    r = R(tmp_path, FAST)
    _inject(r.rig.plc, "on_tick", pred=lambda: _main(r) or r.rig.process.state == "STOPPING", times=None)
    _start_main(r)
    r.run(120)
    assert _sys_events(r, "INTERNAL_ERROR_REPEATED")
    _assert_auto_off(r, "plc.on_tick")


def test_b2_tick_stalled_with_outputs(tmp_path):
    """system.tick_stalled — 공정 중 1초 처리 30 s 멈춤."""
    r = R(tmp_path, FAST)
    box = {}

    def stall(t):
        if _main(r) and "t" not in box:
            box["t"] = r.c.monotonic()
            r.c.wait_until(r.c.monotonic() + 30.0)
    r.rig.loop.tick_hooks.append(stall)
    _start_main(r)
    r.run(160)
    assert "t" in box and len(_sys_events(r, "TICK_STALLED")) == 1
    t_off = [e.t for e in _seqs(r, "output_off")][0]
    lag = (t_off - r.c.wall() + r.c.monotonic()) - box["t"]
    assert 4.0 <= lag <= 7.0, lag                                     # 멈춘 뒤 약 TICK_STALL_ALL_STOP_SEC
    _assert_auto_off(r, "1초 처리")


def test_b3_thread_died_with_outputs(tmp_path):
    """system.thread_died — 공정 중 정지 순서 스레드(safety-*)가 처리하지 않은 예외로 끝남."""
    from v2.chk import watchdog as W
    r = R(tmp_path, FAST)
    before = (threading.excepthook, sys.excepthook)
    box = {}

    def die():
        W.install_excepthooks(r.rig, logging.getLogger("chk"))
        th = threading.Thread(target=lambda: (_ for _ in ()).throw(RuntimeError("시험 주입 — safety-stop")),
                              name="safety-stop")
        th.start()
        th.join()
        box["dead"] = True
    try:
        r.when(lambda: _main(r), die)
        _start_main(r)
        r.run(120)
    finally:
        threading.excepthook, sys.excepthook = before
    assert box.get("dead") and _sys_events(r, "THREAD_DIED")
    _assert_auto_off(r, "safety-stop")


def test_b4_clear_stuck(tmp_path):
    """safety.clear_stuck — 정지 표시만 굳고 정지 순서가 없음."""
    r = R(tmp_path, FAST)
    got = {}

    def go():
        r.rig.safety.engine.stopping = "abort"
        got["r"] = r.rig.core.command("PROCESS_STOP", {})
    r.when(lambda: _main(r), go)
    _start_main(r)
    r.run(120)
    assert not got["r"].ok and got["r"].reason == "STOP_SEQUENCE_STUCK"
    assert r.rig.safety.engine.stopping is None
    _assert_auto_off(r, "정지 순서")


def test_b5_fire_fallback(tmp_path):
    """safety_engine._fire — 중단 규칙(S3 MV 인터락 꺼짐)의 조치 계산이 예외."""
    r = R(tmp_path, FAST)
    eng = r.rig.safety.engine
    s3 = next(x for x in eng.rules if x.id == "S3")
    assert s3.cls == "abort"
    box = {}

    def bad(v, ctx):
        box["s3"] = True
        raise RuntimeError("시험 주입 — S3 조치")
    s3.acts = bad
    r.when(lambda: _main(r), lambda: setattr(r.plc, "itl_fault", True))
    _start_main(r)
    r.run(120)
    assert box.get("s3") and any(e.code == "RULE_ACTION_FAILED" for e in eng.events)
    _assert_auto_off(r, "S3")


def test_b6_start_named_failure(tmp_path):
    """safety_engine._start_named — 정지 순서 목록을 만들지 못함."""
    r = R(tmp_path, FAST)
    eng = r.rig.safety.engine

    def go():
        def boom(skip=()):
            raise RuntimeError("시험 주입 — 정지 순서 목록")
        eng.stop_steps = boom
        r.rig.core.command("PROCESS_STOP", {})
    r.when(lambda: _main(r), go)
    _start_main(r)
    r.run(120)
    assert any(e.kind == "error" and e.rule == "stop" for e in eng.events)
    _assert_auto_off(r, "stop")


def test_b7_runner_failure(tmp_path):
    """safety_engine._start_seq — 정지 순서 실행기 예외."""
    r = R(tmp_path, FAST)
    eng = r.rig.safety.engine
    _inject(eng.runner, "run", pred=lambda: True, times=1)
    r.when(lambda: _main(r), r.cmd("PROCESS_STOP"))
    _start_main(r)
    r.run(120)
    assert eng.stopping is None
    _assert_auto_off(r, "stop")


# ───────────── B: 출력 없는 대기 중 ─────────────
def test_idle_tick_stall_changes_no_coil(tmp_path):
    r = R(tmp_path, FAST)
    box = {}

    def stall(t):
        if r.rig.loop.rows >= 10 and "t" not in box:
            box["t"] = True
            box["before"] = list(r.plc.coils)
            r.c.wait_until(r.c.monotonic() + 30.0)
    r.rig.loop.tick_hooks.append(stall)
    r.run(60)
    assert box.get("t") and len(_sys_events(r, "TICK_STALLED")) == 1
    assert _seqs(r, "all_stop") == [] and _seqs(r, "output_off") == []
    assert _hub(r, "AUTO_OUTPUT_OFF") == []
    assert list(r.plc.coils) == box["before"]                           # 코일 하나도 바뀌지 않음
    assert all(r.plc.coils[A[k]] for k in PUMPS_ON)


def test_idle_tick_thread_died_changes_no_coil(tmp_path):
    from v2.chk import watchdog as W
    r = R(tmp_path, FAST)
    rig = r.rig
    before_hooks = (threading.excepthook, sys.excepthook)
    assert rig.start()
    try:
        W.install_excepthooks(rig, logging.getLogger("chk"))
        r.c.wait_until(r.c.monotonic() + 3.0)
        before = list(r.plc.coils)
        th = threading.Thread(target=lambda: (_ for _ in ()).throw(RuntimeError("시험 주입 — tick")), name="tick")
        th.start()
        th.join()
        r.c.wait_until(r.c.monotonic() + 15.0)
        evs = _sys_events(r, "THREAD_DIED")
        assert evs and evs[0].data["thread"] == "tick"
        assert _seqs(r, "all_stop") == [] and _seqs(r, "output_off") == []
        assert list(r.plc.coils) == before
    finally:
        threading.excepthook, sys.excepthook = before_hooks
        rig.stop()


# ───────────── A: 순서 성질 ─────────────
def test_a_output_off_continues_past_unresponsive_device(tmp_path):
    """MFC 가 무응답이어도 다음 단계(셔터·밸브·Filament)로 계속 간다. stopping 과 무관하게 돈다."""
    r = R(tmp_path, FAST)

    def go():
        r.rig.sims["mfc"].add_fault("no_response", r.c.monotonic(), 1e9)
        r.rig.safety.engine.stopping = "stop"                         # 다른 정지 표시가 서 있어도
        r.rig.safety.output_off("시험 — MFC 무응답")
    r.when(lambda: _main(r), go)
    _start_main(r)
    r.run(150)
    res = dict((n, st) for n, _, st in r.rig.safety.engine.seq_results.get("output_off", []))
    assert res, "공정 출력 끄기 결과 없음"
    assert any(st != "ok" and st != "sent" for st in res.values())   # MFC 단계 실패
    for k in ("ms", "s1", "s2", "ar_valve", "o2_valve"):
        assert r.plc.coils[A[k]] is False, k
    assert r.rig.sims["dc"].out is False and r.rig.sims["ig"].filament is False
    assert all(r.plc.coils[A[k]] for k in PUMPS_ON)


def test_a_duplicate_call_only_event(tmp_path):
    r = R(tmp_path, FAST)

    def go():
        r.rig.safety.output_off("첫 번째")
        r.rig.safety.output_off("두 번째")
    r.when(lambda: _main(r), go)
    _start_main(r)
    r.run(150)
    assert len(_seqs(r, "output_off")) == 1
    also = [e for e in r.rig.safety.engine.events if e.kind == "also" and e.rule == "OUTPUT_OFF"]
    assert also and "두 번째" in also[0].detail


def test_a_sequence_table_leaves_pumps():
    """표 자체 — 펌프·밸브·Vent·Door·Ionizer·부저를 끄는 단계가 없다."""
    from v2.chk import safety_rules as SR
    kinds = [s.act.kind for s in SR.OUTPUT_OFF_SEQUENCE]
    assert "PLC_OUTPUTS_OFF" not in kinds
    shut = [s.act.args.get("which") for s in SR.OUTPUT_OFF_SEQUENCE if s.act.kind == "SHUTTERS_CLOSE"]
    assert set(",".join(shut).split(",")) == {"ms", "s1", "s2"}
    for k in ("HEATER_RECIPE_ABORT", "PROCESS_ABORT", "HEATER_FORCE_OFF", "DC_SAFE_OFF", "RFP_SAFE_OFF", "RF_SAFE_OFF",
              "GAS_FLOW_OFF", "GAS_VALVES_CLOSE", "IG_FILAMENT_OFF"):
        assert k in kinds, k


# ───────────── 양성 대조: 사용자 ALL STOP ─────────────
@pytest.mark.parametrize("source", [Source.WEB, Source.HMI])
def test_user_all_stop_still_turns_off_all_15_coils(tmp_path, source):
    r = R(tmp_path, FAST)
    r.on(3, lambda: [r.plc.coils.__setitem__(A[k], True) for k in ("ms", "s1", "ar_valve", "vent", "door_up")])
    r.on(6, lambda: r.rig.core.command("ALL_STOP", {}, source=source))
    r.run(20)
    assert _seqs(r, "all_stop") and _seqs(r, "output_off") == []
    assert not any(_coils(r, ALL15).values()), _coils(r, ALL15)


# ───────────── D: 명령 없는 변화 ─────────────
def test_d_water_loss_ladder_trip_one_warn_event(tmp_path):
    r = R(tmp_path, FAST)

    def cut():
        r.plc.water_trips = ("turbo", "rotary", "mv")                   # 시험용 흉내 — 실제 래더 동작을 단정하지 않음
        r.plc.sensors["water"] = False
    r.on(10, cut)
    r.run(25)
    assert not any(_coils(r, ("turbo", "rotary", "mv")).values())
    ev = _hub(r, "PLC_UNCOMMANDED_CHANGE")
    assert len(ev) == 1, ev                                            # 한 사건으로 묶음
    e = ev[0]
    assert e["level"] == "warn" and e["context"]["source"] == "plc"
    m = e["message"]
    assert m.startswith("Water 꺼짐"), m                               # 센서 변화가 앞
    head, tail = m.split("→", 1)
    for lab in ("Turbo", "Rotary", "MV"):
        assert lab in tail, m
    assert "프로그램 명령 아님" in m
    names = [c["name"] for c in e["context"]["data"]["changes"]]
    assert names.index("water") < names.index("turbo")
    assert _hub(r, "AUTO_OUTPUT_OFF") == [] and _seqs(r, "all_stop") == []   # 감지만 — 끄기 동작 없음


def test_d_commanded_change_is_info_with_who(tmp_path):
    r = R(tmp_path, FAST)
    r.on(8, lambda: r.rig.core.command("PLC_BUTTON", {"target": "s1", "on": True}, source=Source.WEB))
    r.run(20)
    assert r.plc.coils[A["s1"]] is True
    assert _hub(r, "PLC_UNCOMMANDED_CHANGE") == []
    ev = _hub(r, "PLC_COMMANDED_CHANGE")
    assert ev and ev[0]["level"] == "info"
    assert "Gun1 셔터 켜짐" in ev[0]["message"] and "웹" in ev[0]["message"], ev[0]["message"]


def test_d_reconnect_first_poll_is_baseline_only(tmp_path):
    """끊긴 동안 바뀐 코일은 재연결 첫 폴링에서 기준만 잡는다. 그 뒤 변화는 다시 감지한다."""
    r = R(tmp_path, FAST)

    def cut():
        now = r.c.monotonic()
        r.plc.add_fault("disconnect", now, now + 8.0)
        r.plc.coils[A["vent"]] = True                                  # 끊긴 동안 바뀜
    r.on(8, cut)
    r.on(30, lambda: r.plc.coils.__setitem__(A["door_up"], True))      # 재연결 뒤 바뀜(양성 대조)
    r.run(40)
    assert any(getattr(e, "kind", "") == "link_down" for e in r.rig.events)
    ev = _hub(r, "PLC_UNCOMMANDED_CHANGE")
    assert len(ev) == 1, ev
    names = [c["name"] for c in ev[0]["context"]["data"]["changes"]]
    assert names == ["door_up"], names


def test_d_first_poll_after_start_is_baseline_only(tmp_path):
    r = R(tmp_path, FAST)
    r.plc.coils[A["vent"]] = True                                      # 연결 전부터 켜짐
    r.run(10)
    assert _hub(r, "PLC_UNCOMMANDED_CHANGE") == []


def test_d_normal_process_has_no_uncommanded_change(tmp_path):
    """정상 공정(셔터·가스·DC·Filament·히터 RUN 쓰기) — 모두 명령에 의한 변화."""
    r = R(tmp_path, FAST)
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(260)
    assert r.ev("run_end") and r.ev("run_end")[0].data["status"] == "done", [e.data for e in r.ev("run_end")]
    assert _hub(r, "PLC_UNCOMMANDED_CHANGE") == [], _hub(r, "PLC_UNCOMMANDED_CHANGE")
    assert _hub(r, "PLC_COMMANDED_CHANGE")


def test_d_new_params():
    k = P.by_key()
    a, g = k["PLC_CMD_ATTRIB_SEC"], k["PLC_CHANGE_GROUP_SEC"]
    assert (a.default, a.min, a.max) == (3.0, 0.5, 30.0)
    assert (g.default, g.min, g.max) == (2.0, 0.5, 30.0)
