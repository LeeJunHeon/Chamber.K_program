"""W-30 보완 — 전수 점검(시뮬레이터 638가지 중 158가지에서 출력이 남음)에서 나온 항목의 재현 시험.
가상 시계·시뮬레이터만(실제 포트·네트워크 없음).

원칙: "마지막 명령이 끄기면, 통신이 끊겼다 돌아와도 결국 꺼지고 다시 켜지지 않는다."
원인 셋 — (가) PLC 끊김 중의 끄기 쓰기가 버려지고 다시 보내지지 않음, (나) 끄기가 이미 예약된 켜기 절차를 취소하지 않음,
(다) Ion Gauge Filament 끄기를 한 번만 보냄.

시험 이름의 a1·b3·c10 … 은 요청 항목 번호(A 1~2, B 3~9, C 10~17, D 18~20, E 21~26, F 27~30, G 31~34).
"""
import contextlib
import threading

import pytest

from v2.chk.commands import PLC_BUTTONS
from v2.chk.sim.plc_sim import A
from v2.common.worker import Request
from v2.tests import test_fault_matrix as FM
from v2.tests.test_plc_driver import Rig
from v2.tests.test_process_engine import FAST, R, SHORT

MAIN_ROW = dict(SHORT, process_time=60.0)
PUMPS_ON = ("rotary", "turbo", "fv", "mv")                       # R 이 진공 운전 중으로 켜 둔 코일
PROC_COILS = ("ms", "s1", "s2", "ar_valve", "o2_valve")


def _main(r):
    return r.rig.process.state == "MAIN"


def _drop_plc(r, sec):
    now = r.c.monotonic()
    r.plc.add_fault("disconnect", now, now + sec)


def _hub(r, code=None):
    return [m["data"] for m in r.rig.hub.recent if m["type"] == "event" and (code is None or m["data"]["code"] == code)]


def _coils(r, names):
    return {k: r.plc.coils[A[k]] for k in names}


def _block(rig, sec):
    """worker 를 sec 동안 붙잡는 요청 — 그 사이에 넣은 요청이 우선순위대로 줄을 선다."""
    rig.w.submit(Request("write", lambda s: s.clock.wait_until(s.clock.monotonic() + sec), name="block",
                         exec_timeout_s=sec + 1.0))


# ───────────────────────── A1. PLC 끊김 중 끄기 — 돌아오면 다시 끈다 ─────────────────────────
def _stop_during_drop(tmp_path, how, drop_s, run=120):
    r = R(tmp_path, dict(FAST))
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    out = {}

    def go():
        out["coils_at_stop"] = _coils(r, PROC_COILS)
        _drop_plc(r, drop_s)
        if how == "stop":
            out["r"] = r.rig.core.command("PROCESS_STOP", {})
        elif how == "all_stop":
            out["r"] = r.rig.core.command("ALL_STOP", {})
        else:
            out["r"] = r.rig.safety.output_off("시험 — 끊김 중 공정 출력 끄기")
    n = {"main": 0}

    def in_main():
        n["main"] = n["main"] + 1 if _main(r) else 0
        return n["main"] >= 3
    r.when(in_main, go)
    r.run(run)
    return r, out


@pytest.mark.parametrize("how", ["stop", "output_off"])
def test_a1_stop_during_plc_drop_closes_after_return(tmp_path, how):
    r, out = _stop_during_drop(tmp_path, how, 3.0)
    assert out, "MAIN 에 닿지 못함"
    assert out["coils_at_stop"]["ms"] is True                       # 증착 중이었다
    assert not any(_coils(r, PROC_COILS).values()), _coils(r, PROC_COILS)
    assert r.plc.coils[A["heater_run"]] is False and r.plc.coils[A["rf_dac_enable"]] is False
    assert all(_coils(r, PUMPS_ON).values()), "STOP·공정 출력 끄기가 펌프·MV 를 건드림"


def test_a1_all_stop_within_resend_window_turns_pumps_off(tmp_path):
    r, out = _stop_during_drop(tmp_path, "all_stop", 5.0)
    assert out
    assert not any(_coils(r, PROC_COILS).values())
    assert not any(_coils(r, PUMPS_ON).values()), "30 s 안에 돌아왔는데 펌프·MV 가 남음"


def test_a1_all_stop_past_resend_window_keeps_pumps(tmp_path):
    r, out = _stop_during_drop(tmp_path, "all_stop", 40.0, run=230)      # 재연결 백오프 1·2·4·8·16·32 s — 63 s 쯤 돌아옴
    assert out
    assert not any(_coils(r, PROC_COILS).values()), "공정 출력은 시간 제한 없이 끈다"
    assert all(_coils(r, PUMPS_ON).values()), "30 s 를 넘겨 돌아왔으면 펌프·MV 는 그대로"
    exp = _hub(r, "OUTPUT_OFF_EXPIRED")
    assert exp and "Rotary" in exp[0]["message"]


def test_a1_pending_event_state_and_applied(tmp_path):
    r = R(tmp_path, dict(FAST))
    seen = {}

    def go():
        _drop_plc(r, 4.0)
        r.rig.safety.output_off("시험")

    def look():
        st = r.rig.hub.last_state
        seen["state"] = st["data"].get("offPending") if st else None
        seen["pending"] = list(r.rig.plc.off_pending())
    r.on(5, lambda: r.plc.coils.__setitem__(A["ms"], True))
    r.on(8, go)
    r.on(10, look)
    r.run(40)
    pend = _hub(r, "OUTPUT_OFF_PENDING")
    assert pend and pend[0]["level"] == "error" and "Main 셔터" in pend[0]["message"], pend
    assert "ms" in seen["pending"]
    ms = [x for x in seen["state"] or [] if x["name"] == "ms"]
    assert ms and ms[0]["label"] == "Main 셔터" and ms[0]["process"] is True, seen["state"]
    app = _hub(r, "OUTPUT_OFF_APPLIED")
    assert app and app[0]["level"] == "info"
    assert r.plc.coils[A["ms"]] is False
    assert r.rig.plc.off_pending() == []


def test_a1_start_rejected_while_process_output_unconfirmed(tmp_path):
    """링크는 살아 있는데 Main 셔터 꺼짐이 읽히지 않음(래더가 붙잡는 흉내) — 공정 시작 거부."""
    r = R(tmp_path, dict(FAST))
    got = {}
    orig = r.plc.handle

    def hold_ms(data, now):
        out = orig(data, now)
        if got.get("hold"):
            r.plc.coils[A["ms"]] = True
        return out
    r.plc.handle = hold_ms

    def go():
        got["hold"] = True
        r.rig.safety.output_off("시험")
    r.on(5, lambda: r.plc.coils.__setitem__(A["ms"], True))
    r.on(8, go)
    r.on(12, lambda: got.update(r=r.rig.core.command("PROCESS_START", {"row": MAIN_ROW})))
    r.on(13, lambda: got.update(hold=False))
    r.run(20)
    assert got["r"].ok is False and got["r"].reason == "OUTPUT_OFF_UNCONFIRMED", got["r"]
    assert r.plc.coils[A["ms"]] is False                            # 붙잡기가 풀리자 다시 써서 끔
    assert r.rig.plc.off_pending() == []


def test_a1_driver_later_on_clears_memory():
    r = Rig()
    r.sim.coils[A["ms"]] = True
    r.second(2)
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 3.0)
    r.d.set_button("ms", False, by="process")                       # 끊김 — 버려짐
    r.second(1)
    r.d.set_button("ms", True, by="web")                            # 나중의 켜기가 이긴다(이 켜기도 끊김에 버려짐 — 켜기는 보관하지 않음)
    assert "ms" not in r.d.off_pending()
    r.second(8)
    assert r.sim.coils[A["ms"]] is True, "나중에 켜기를 냈는데 돌아온 뒤 앞의 끄기를 다시 씀"
    r.done()


def test_a1_driver_off_resent_after_reconnect_and_not_after_confirm():
    r = Rig()
    r.sim.coils[A["s1"]] = True
    r.second(2)
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 3.0)
    r.d.coils_off(["s1"])
    r.second(8)
    assert r.sim.coils[A["s1"]] is False, "돌아온 뒤 다시 끄지 않음"
    assert r.d.off_pending() == []
    r.sim.coils[A["s1"]] = True                                    # 꺼짐 확인 뒤 사람이 켬 — 건드리지 않는다
    r.second(5)
    assert r.sim.coils[A["s1"]] is True
    r.done()


def test_a1_heater_off_merged_into_ledger():
    r = Rig()
    r.d.heater_run(True)
    r.second(2)
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 3.0)
    r.d.heater_run(False)
    assert "heater_run" in r.d.off_pending() and r.d._pending_heater_off
    r.second(8)
    assert r.sim.coils[A["heater_run"]] is False and "heater_run" not in r.d.off_pending()
    r.done()


def test_a1_rf_set_dac_zero_resent():
    r = Rig()
    r.d.rf_set_power(300.0)
    r.second(2)
    assert r.sim.regs[A["rf_dac"]] > 0
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 3.0)
    r.d.rf_set_dac(0)
    r.second(8)
    assert r.sim.regs[A["rf_dac"]] == 0
    r.done()


OFF_CALLS = {                                                       # 부르는 끄기 → 꺼져야 하는 대상
    "coils_off": (lambda d: d.coils_off(["ms", "ar_valve"]), ("ms", "ar_valve")),
    "set_button": (lambda d: d.set_button("s2", False, by="web"), ("s2",)),
    "rf_off": (lambda d: d.rf_off(), ("rf_dac", "rf_dac_enable")),
    "rf_set_dac": (lambda d: d.rf_set_dac(0), ("rf_dac",)),
    "outputs_off": (lambda d: d.outputs_off(), ("ms", "s2", "ar_valve", "rotary", "mv", "heater_run", "rf_dac", "rf_dac_enable")),
    "heater_run": (lambda d: d.heater_run(False), ("heater_run",)),
}


@pytest.mark.parametrize("fault", ["disconnect", "no_response"])
@pytest.mark.parametrize("call", list(OFF_CALLS))
def test_a1_every_off_call_is_remembered(call, fault):
    """항목 1 의 '전부' — 여섯 가지 끄기 모두 통신이 안 되는 3 s 안에 내도 돌아온 뒤 꺼진다. 부르지 않은 대상은 그대로 둔다."""
    r = Rig()
    on = ("ms", "s2", "ar_valve", "rotary", "mv")
    for n in on:
        r.sim.coils[A[n]] = True
    r.d.heater_run(True)
    r.d.rf_set_power(300.0)
    r.second(3)
    is_on = lambda n: r.sim.regs[A[n]] > 0 if n == "rf_dac" else bool(r.sim.coils[A[n]])
    every = on + ("heater_run", "rf_dac", "rf_dac_enable")
    assert all(is_on(n) for n in every)
    off, targets = OFF_CALLS[call]
    t = r.c.monotonic()
    r.sim.add_fault(fault, t, t + 3.0)
    off(r.d)
    r.second(12)
    assert [n for n in every if is_on(n)] == [n for n in every if n not in targets]
    r.done()


# ───────────────────────── A2. 대상별 세대 — 끄기 전에 만든 켜기는 버린다 ─────────────────────────
def test_a2_heater_run_on_queued_before_off_is_dropped():
    r = Rig()
    r.second(1)
    _block(r, 0.3)
    r.d.heater_run(True)                                            # write 순위로 줄 섬
    r.d.heater_run(False)                                           # safety 순위 — 먼저 실행
    r.second(3)
    assert r.sim.coils[A["heater_run"]] is False, "끄기 뒤에 묵은 RUN=1 이 실행됨"
    r.done()


@pytest.mark.parametrize("name", [b.addr for b in PLC_BUTTONS])
def test_a2_button_on_queued_before_off_is_dropped(name):
    """항목 2 의 '모든 버튼 코일'."""
    r = Rig()
    r.second(1)
    _block(r, 0.3)
    r.d.set_button(name, True, by="process")
    r.d.coils_off([name])
    r.second(3)
    assert r.sim.coils[A[name]] is False, "끄기 뒤에 묵은 켜기가 실행됨"
    r.done()


def test_a2_on_after_off_still_works():
    r = Rig()
    r.second(1)
    r.d.coils_off(["ms"])
    r.second(1)
    r.d.set_button("ms", True, by="web")
    r.second(2)
    assert r.sim.coils[A["ms"]] is True
    r.done()


# ───────────────────────── B3. DC — 끄기가 진행 중인 켜기를 이긴다 ─────────────────────────
def _dc_rig():
    from v2.tests.test_dc import Rig as DcRig
    return DcRig()


@pytest.mark.parametrize("delay", [0.0, 0.05, 0.13, 0.25, 0.37, 0.6, 0.9, 1.2])
def test_b3_dc_off_cancels_pending_start(delay):
    """켜기 순서는 다음 tick 의 측정 뒤(start_after)에 시작한다 — 그 전·도중에 낸 OFF 가 이겨야 한다."""
    import types
    r = _dc_rig()
    r.d.start_output(100.0, 0.01, tick=types.SimpleNamespace(t_mono=r.c.monotonic() + 0.8))
    r.c.wait_until(r.c.monotonic() + delay)
    r.d.output_off_confirmed()
    r.c.wait_until(r.c.monotonic() + 6.0)
    assert r.sim.out is False, f"OFF 뒤 켜기 순서가 OUTP ON 을 보냄(지연 {delay})"
    assert not [x for x in r.w._seqs if x.name == "dc:start"]
    r.done()


def test_b3_new_start_after_off_still_wins():
    """새 시작이 OFF 를 대신하는 규칙(taken)은 그대로."""
    r = _dc_rig()
    r.d.output_off_confirmed()
    r.d.start_output(100.0, 0.01)
    r.c.wait_until(r.c.monotonic() + 6.0)
    assert r.sim.out is True
    r.done()


def test_b3_worker_cancel_sequences_by_name():
    from v2.common.worker import Sequence
    r = _dc_rig()
    seen = []
    r.w.submit_sequence(Sequence("x:seq", [("a", lambda s: None), ("b", lambda s: seen.append("b"))], gap_s=1.0,
                                 on_done=lambda n, reason, res: seen.append(("done", reason))))
    r.c.wait_until(r.c.monotonic() + 0.3)
    assert r.w.cancel_sequences("x:seq") == 1
    r.c.wait_until(r.c.monotonic() + 2.0)
    assert "b" not in seen and ("done", "CANCELLED") in seen
    r.done()


# ───────────────────────── B8. DC 시작 실패 — 바로 끄고 중단 ─────────────────────────
DC_ROW = dict(SHORT, process_name="D", use_dc=True, dc_power=80.0, process_time=30.0)


def test_b8_dc_start_failure_aborts_promptly(tmp_path):
    """켜기 순서 도중 1.5 s 끊김 — 순서는 실패했는데 링크는 곧 돌아와 DC 끊김 중단(S30)도 안 걸린다. 가스를 흘린 채
    POWER_WAIT 한도(약 10 분)를 기다리지 말고 DC 를 끄고 바로 중단."""
    r = R(tmp_path, dict(FAST))
    r.on(3, r.cmd("PROCESS_START", {"row": DC_ROW}))
    t = {}

    def drop():
        t["pw"] = r.c.monotonic()
        now = r.c.monotonic()
        r.rig.sims["dc"].add_fault("disconnect", now + 0.2, now + 1.7)
    r.when(lambda: r.rig.process.state == "POWER_WAIT", drop)
    r.run(140)
    assert t, "POWER_WAIT 에 닿지 못함"
    ends = r.ev("run_end")
    assert ends and ends[0].data["status"] == "error", [e.data for e in ends]          # 안전 중단(사유 있음)은 error
    assert ends[0].data.get("reason") == "DC_START_FAILED" or ends[0].code == "DC_START_FAILED", ends[0]
    st = dict(r.states())
    assert st["STOPPING"] - t["pw"] < 15.0, "시작 실패 뒤 오래 기다림"
    assert r.rig.sims["dc"].out is False


# ───────────────────────── B4. RF Pulse — 끄기 뒤 START 나머지(펄싱 → RF ON)를 다시 넣지 않는다 ─────────────────────────
@pytest.mark.parametrize("delay", [x / 20 for x in range(0, 80, 3)])
def test_b4_rfp_off_during_start_wins(delay):
    from v2.tests.test_rfpulse import Rig as RfpRig
    r = RfpRig()
    r.d.start(100.0, freq_hz=20000, duty=50)
    r.c.wait_until(r.c.monotonic() + delay)
    r.d.rf_off_confirmed()
    r.c.wait_until(r.c.monotonic() + 15.0)
    assert r.sim.out is False, f"OFF 뒤 RF ON(지연 {delay})"
    r.w.stop()


# ───────────────────────── B5. Ion Gauge Filament — 미뤄 둔 A 는 최신일 때만, B 는 꺼짐이 읽힐 때까지 ─────────────────────────
def _ig_rig():
    from v2.tests.test_ig import Rig as IgRig
    return IgRig()


def test_b5_deferred_a_dropped_when_b_comes_later():
    r = _ig_rig()
    r.run(30, at={2: r.d.filament_on})                           # 켜 둔다
    assert r.sim.filament is True
    r.run(3, at={1: r.d.filament_off})                           # B → 재점등 금지 시간 시작
    r.d.filament_on()                                            # A — 금지 시간 끝까지 미뤄짐
    r.d.filament_off()                                           # 나중의 B
    r.run(60)
    assert r.sim.filament is False, "B 뒤에 미뤄 둔 A 가 나감"
    assert "A" not in r.sim.commands_seen()[-40:]
    r.done()


def test_b5_b_during_ignition_is_resent_until_off():
    """점화 중(A 뒤 무응답 구간)에 낸 B 는 시뮬레이터가 무시한다 — 꺼짐이 읽힐 때까지 다시 보낸다."""
    r = _ig_rig()
    r.run(70, at={2: r.d.filament_on, 4: r.d.filament_off})
    assert r.sim.filament is False, "B 를 한 번만 보내 점화 뒤 켜진 채 남음"
    r.done()


def test_b5_b_resent_after_reconnect():
    r = _ig_rig()
    r.run(30, at={2: r.d.filament_on})
    assert r.sim.filament is True
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 8.0)
    r.d.filament_off()                                           # 끊김 — 버려짐
    r.run(90)
    assert r.sim.filament is False, "재연결 뒤 B 를 다시 보내지 않음"
    r.done()


def test_b5_later_a_cancels_resend():
    r = _ig_rig()
    r.run(30, at={2: r.d.filament_on})
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 3.0)
    r.d.filament_off()
    r.d.filament_on()                                            # 나중의 켜기가 이긴다
    r.run(60)
    assert r.sim.filament is True
    r.done()


# ───────────────────────── B6·B7·B9. MFC ─────────────────────────
def _mfc_rig():
    from v2.tests.test_mfc import Rig as MfcRig
    return MfcRig()


def test_b6_flow_off_remembered_over_long_drop():
    """약 58 s 넘게 끊기면 유량 OFF 를 포기했다 — 마지막 요청이 끄기면 기억했다가 재연결 뒤 적용."""
    r = _mfc_rig()
    assert r.seq(r.d.set_channel, 1, True) is None
    assert r.sim.on[0] is True
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 75.0)
    r.d.all_flow_off()
    r.c.wait_until(t + 200.0)
    assert r.sim.on[0] is False, "긴 끊김 뒤 유량 OFF 를 적용하지 않음"
    r.done()


def test_b6_exhaust_remembered_over_long_drop():
    r = _mfc_rig()
    assert r.seq(r.d.valve, False) is None
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 75.0)
    r.d.valve(True)
    r.c.wait_until(t + 220.0)
    assert r.sim.valve_mode == "open", "긴 끊김 뒤 배기(밸브 열기)를 적용하지 않음"
    r.done()


def test_b6_later_command_replaces_remembered_off():
    r = _mfc_rig()
    assert r.seq(r.d.set_channel, 1, True) is None
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 75.0)
    r.d.all_flow_off()
    r.c.wait_until(t + 65.0)
    r.d.set_onoff("1000")                                        # 나중 명령(켜기)이 이긴다 — 앞의 끄기를 다시 하지 않는다
    r.c.wait_until(t + 220.0)
    assert r.sim.on[0] is True
    r.done()


@pytest.mark.parametrize("gap", [0.0, 0.3, 1.0, 2.5])
def test_b7_valve_resend_does_not_undo_later_open(gap):
    """밸브 닫기 절차의 재전송(2·4번째 확인 뒤 C)이 STOP 의 열기(O)를 되돌린다 — 같은 밸브에 새 명령이 오면 앞 절차를 취소."""
    r = _mfc_rig()
    r.sim.valve_mode = "open"
    r.d.valve(False)
    r.c.wait_until(r.c.monotonic() + gap)
    r.d.valve(True)
    r.c.wait_until(r.c.monotonic() + 40.0)
    assert r.sim.valve_mode == "open", f"앞 절차의 C 재전송이 열기를 되돌림(간격 {gap})"
    r.done()


@pytest.mark.parametrize("how,gap", [("channel", g) for g in (0.0, 0.1, 0.15, 0.2, 0.25, 0.3, 0.6)]
                         + [("onoff", g) for g in (0.0, 0.05, 0.1, 0.3)])
def test_b7_onoff_verify_resend_does_not_undo_flow_off(how, gap):
    """유량 켜기 절차의 L0 재전송이 뒤에 나온 유량 끄기를 되돌린다 — 끄기는 성공으로 끝났는데 유량이 켜져 남았다.
    고치기 전에 어긋난 간격: 채널 켜기 0.15~0.25 s, 전체 켜기 0~0.1 s."""
    r = _mfc_rig()
    r.d.set_channel(1, True) if how == "channel" else r.d.set_onoff("1000")
    r.c.wait_until(r.c.monotonic() + gap)
    r.d.all_flow_off()
    r.c.wait_until(r.c.monotonic() + 30.0)
    assert r.sim.on[0] is False, f"앞 절차의 L0 재전송이 유량 OFF 를 되돌림({how}, 간격 {gap})"
    r.done()


def test_b9_parse_r69_ignores_other_replies():
    from v2.chk.drivers.mfc import parse_r69
    assert parse_r69("L01000") == "1000"                         # 실측 형식
    assert parse_r69("L1100") == "1100"
    assert parse_r69("V+100.0") == ""                            # 늦은 밸브 응답 — R69 응답이 아니다
    assert parse_r69("Q5+014.00") == ""
    assert parse_r69("1010") == ""


# ───────────────────────── C. 히터 ─────────────────────────
GAS = {"use_ar": True, "ar_flow": 20.0, "wp_mtorr": 5.0}
HREG = {A["heater_sv"]: "D00012", A["heater_sv2"]: "D00035", A["heater_ramp_rate"]: "D00020",
        A["heater_mv_limit"]: "D00018"}
HCOIL = {A["heater_run"]: "RUN", A["heater_pv_sel"]: "M0004A"}


def _hwrites(plc, n0=0):
    """PLC 시뮬레이터가 받은 히터 쓰기(FC5·FC6) — (이름, 값)."""
    out = []
    for _, f in list(plc.frames)[n0:]:
        if len(f) < 6:
            continue
        fc, addr, val = f[1], (f[2] << 8) | f[3], (f[4] << 8) | f[5]
        if fc == 6 and addr in HREG:
            out.append((HREG[addr], val))
        elif fc == 5 and addr in HCOIL:
            out.append((HCOIL[addr], val == 0xFF00))
    return out


def _heater_steps(r, target=60.0):
    from v2.chk.heater_engine import parse_recipe_steps
    return parse_recipe_steps([{"target_c": target, "ramp_c_per_min": 30, "soak_min": 1}], r.rig.cfg)


@pytest.mark.parametrize("how", ["all_stop", "output_off"])
@pytest.mark.parametrize("what", ["manual", "recipe"])
@pytest.mark.parametrize("at", [2, 10, 30])
def test_c10_stop_during_heater_gas_prep_never_turns_heater_on(tmp_path, how, what, at):
    """히터 가스 준비 중 ALL STOP·공정 출력 끄기 — pending 이 남아 READY 판정 때 히터가 켜졌다."""
    r = R(tmp_path, dict(FAST))
    h = r.rig.heater
    if what == "manual":
        r.on(3, lambda: h.manual_on(60.0, dict(GAS)))
    else:
        r.on(3, lambda: h.recipe_run("R", _heater_steps(r), dict(GAS)))
    stop = (r.cmd("ALL_STOP") if how == "all_stop"
            else (lambda: r.rig.safety.output_off("시험 — 가스 준비 중 공정 출력 끄기")))
    r.on(3 + at, stop)
    on_after = []
    r.rig.loop.tick_hooks.append(
        lambda t: t.seq > 3 + at + 1 and r.plc.coils[A["heater_run"]] and on_after.append(t.seq))
    r.run(260)
    assert r.results[0] is None
    assert not on_after, f"정지 뒤 히터가 켜짐(tick {on_after[:3]})"
    assert h.pending is None
    assert h.atm.state == "IDLE", h.atm.state
    assert not h.recipe_running


def test_c11_manual_off_during_prep_still_writes_run_off(tmp_path):
    r = R(tmp_path, dict(FAST))
    h = r.rig.heater
    mark = {}
    r.on(3, lambda: h.manual_on(60.0, dict(GAS)))
    r.on(6, lambda: (mark.setdefault("n0", len(r.plc.frames)), h.manual_off()))
    r.run(20)
    assert ("RUN", False) in _hwrites(r.plc, mark["n0"]), "가스 준비 취소만 하고 RUN=0 을 쓰지 않음"
    assert h.pending is None


def test_c12_recipe_run_rejected_while_manual_prep(tmp_path):
    r = R(tmp_path, dict(FAST))
    h = r.rig.heater
    got = {}
    r.on(3, lambda: h.manual_on(60.0, dict(GAS)))
    r.on(5, lambda: got.setdefault("why", h.recipe_run("R", _heater_steps(r), None)))
    r.on(6, lambda: got.setdefault("why_gas", h.recipe_run("R", _heater_steps(r), dict(GAS))))
    r.run(8)
    assert got["why"] == "HEATER_ALREADY" and got["why_gas"] == "HEATER_ALREADY"
    assert h.pending == ("manual_on", 60.0) and h.owner == "manual" and not h.recipe_running


def test_c13_set_sv_updates_pending_and_gas_release_clears_it(tmp_path):
    r = R(tmp_path, dict(FAST))
    h = r.rig.heater
    seen = {}
    r.on(3, lambda: h.manual_on(60.0, dict(GAS)))
    r.on(5, lambda: h.set_sv(80.0))
    r.on(6, lambda: seen.setdefault("p", h.pending))
    r.on(7, lambda: h.gas_release())
    r.on(8, lambda: seen.setdefault("after", h.pending))
    r.run(10)
    assert seen["p"] == ("manual_on", 80.0)
    assert seen["after"] is None


def test_c13_set_sv_during_prep_used_when_ready(tmp_path):
    r = R(tmp_path, dict(FAST, HEATER_CTRL_MODE="tc1"))
    h = r.rig.heater
    r.on(3, lambda: h.manual_on(60.0, dict(GAS)))
    r.on(5, lambda: h.set_sv(45.0))
    r.run(200)
    assert h.st.get("run") is True
    assert h.ramp.target() == 45.0 or abs((h.st.get("sv") or 0) - 45.0) < 0.5, (h.ramp.target(), h.st.get("sv"))


@pytest.mark.ctrl_cfg
def test_c14_set_sv_right_after_on_keeps_cascade(tmp_path):
    """HEATER_ON 직후(다음 폴링 전) HEATER_SV — 운전 중이 아니라고 보고 캐스케이드를 멈췄다."""
    r = R(tmp_path, dict(FAST))
    h = r.rig.heater
    assert h.tc2_pid

    def go():
        h.manual_on(60.0)
        h.set_sv(55.0)
    r.on(3, go)
    r.run(30)
    assert h.casc.is_active(), "켜기를 낸 직후 목표 변경이 캐스케이드를 멈춤"
    assert h.casc.target() == 55.0
    assert r.plc.coils[A["heater_run"]] is True


@pytest.mark.parametrize("reg", ["heater_sv2", "heater_mv_limit", "heater_ramp_rate", "heater_sv"])
def test_c15_heater_register_rewritten_when_readback_differs(reg):
    rig = Rig()
    d, sim = rig.d, rig.sim
    vals = {"heater_sv2": 300, "heater_mv_limit": 900, "heater_ramp_rate": 3, "heater_sv": 450}
    if reg == "heater_sv":
        d.heater_set_sv(45.0)
    else:
        d.heater_set_reg(reg, vals[reg])
    rig.second(2)
    assert sim.regs[A[reg]] == vals[reg]
    sim.regs[A[reg]] = 0                                        # 래더·사람이 아닌 이유로 값이 사라짐(쓰기 유실 흉내)
    rig.second(6)
    assert sim.regs[A[reg]] == vals[reg], "되읽은 값이 달라도 다시 쓰지 않음"
    rig.done()


def test_c15_pv_sel_rewritten_and_warn_when_still_differs():
    rig = Rig()
    d, sim = rig.d, rig.sim
    sim.coils[A["heater_run"]] = True
    sim.coils[A["heater_itl"]] = True
    d.heater_set_pv_sel(True)
    rig.second(2)
    assert sim.coils[A["heater_pv_sel"]] is True
    sim.coils[A["heater_pv_sel"]] = False
    rig.second(6)
    assert sim.coils[A["heater_pv_sel"]] is True
    # 계속 다름(쓰기가 먹지 않음) → 경고
    orig = sim._step

    def stuck(dt):                                              # 쓰기가 먹지 않는 코일 흉내 — 래더가 늘 0 으로
        orig(dt)
        sim.coils[A["heater_pv_sel"]] = False
    sim._step = stuck
    rig.second(15)
    assert "heater_reg_mismatch" in rig.kinds()
    rig.done()


def test_c15_ladder_clamp_is_command_and_run_not_reasserted():
    rig = Rig()
    d, sim = rig.d, rig.sim
    from v2.chk import devices as D
    rig.cfg["HEATER_MV_LIMIT"] = D.HEATER_DAC_PHYS_MAX + 200              # 지령은 운전 상한도 넘지 않는다(F30) — 래더 클램프만 보게 올려 둔다
    d.heater_set_reg("heater_mv_limit", D.HEATER_DAC_PHYS_MAX + 200)      # 래더가 상한으로 자른다 — 그 값이 지령
    sim.coils[A["heater_run"]] = True
    d.heater_set_pv_sel(True)
    rig.second(2)
    sim.coils[A["heater_run"]] = False                          # RUN=0 이면 래더가 M0004A 를 0 으로 — 다시 켜지 않는다
    rig.second(8)
    n = len([k for k in rig.kinds() if k == "heater_reg_mismatch"])
    assert n == 0
    assert sim.regs[A["heater_mv_limit"]] == D.HEATER_DAC_PHYS_MAX
    assert sim.coils[A["heater_pv_sel"]] is False and sim.coils[A["heater_run"]] is False
    rig.done()


def _hreg_set(d, reg, raw):
    if reg == "heater_sv":
        d.heater_set_sv(raw / 10.0)
    elif reg == "heater_pv_sel":
        d.heater_set_pv_sel(raw)
    else:
        d.heater_set_reg(reg, raw)


@pytest.mark.parametrize("fault", ["disconnect", "no_response"])
@pytest.mark.parametrize("reg,first,then", [("heater_sv", 5000, 250), ("heater_sv2", 6000, 0), ("heater_mv_limit", 900, 500),
                                            ("heater_ramp_rate", 5, 2), ("heater_pv_sel", False, True)])
def test_c15_write_lost_in_outage_is_applied_after_reconnect(reg, first, then, fault):
    """쓰는 순간 3 s 끊김 — 그 쓰기가 사라지고 다시 보내지 않았다(냉각 25 °C 쓰기를 잃고 500 °C 를 유지)."""
    rig = Rig()
    d, sim = rig.d, rig.sim
    mem = sim.coils if reg == "heater_pv_sel" else sim.regs
    sim.coils[A["heater_run"]] = sim.coils[A["heater_itl"]] = True
    _hreg_set(d, reg, first)
    rig.second(2)
    assert mem[A[reg]] == first
    now = rig.c.monotonic()
    sim.add_fault(fault, now, now + 3.0)
    _hreg_set(d, reg, then)
    rig.second(20)
    assert mem[A[reg]] == then, f"끊김에 사라진 {reg} 쓰기를 다시 보내지 않음({mem[A[reg]]})"
    assert "heater_reg_mismatch" not in rig.kinds()
    rig.done()


def test_c15_cooling_step_lost_in_outage_does_not_keep_hot(tmp_path):
    """히터 레시피의 냉각 스텝(25 °C)을 쓰는 순간 3 s 끊김 — 앞 스텝의 목표로 계속 뜨거웠다."""
    r = R(tmp_path, dict(FAST))
    plc, orig, hit = r.rig.plc, r.rig.plc.heater_set_sv, []

    def sv(c, on_done=None):
        if c <= 25.0 and r.rig.heater.recipe_running and r.rig.heater.recipe.idx == 1 and not hit:
            hit.append(r.c.monotonic())
            _drop_plc(r, 3.0)
        return orig(c, on_done=on_done)
    plc.heater_set_sv = sv
    r.on(3, r.cmd("HEATER_RECIPE_RUN", {"name": "h", "steps": [{"target_c": 60.0, "ramp_c_per_min": 30, "soak_min": 0.1},
                                                                {"target_c": 25.0, "ramp_c_per_min": 30, "soak_min": 5}]}))
    r.run(260)
    assert r.results[0].reason is None and hit, r.results
    assert r.c.monotonic() - hit[0] > 15, "스텝이 바뀐 뒤 시간이 모자람(시험 설계)"
    assert r.plc.regs[A["heater_sv"]] == 250, f"냉각 목표가 PLC 에 없음 {r.plc.regs[A['heater_sv']] / 10.0}"


def test_c15_dac_clamp_survives_reconnect():
    """재연결 때 D00018 이 운전 상한으로 돌아가 DAC 고정·포화 클램프가 풀렸다 — 고정·클램프 값이 지령이다."""
    rig = Rig()
    d, sim = rig.d, rig.sim
    d.heater_set_reg("heater_mv_limit", 700)
    rig.second(2)
    seen = []
    orig = sim._step

    def step(dt):
        orig(dt)
        seen.append(sim.regs[A["heater_mv_limit"]])
    sim._step = step
    now = rig.c.monotonic()
    sim.add_fault("disconnect", now, now + 4.0)
    rig.second(15)
    assert d.link_up and seen and set(seen) == {700}, f"재연결 뒤 클램프가 풀림 {sorted(set(seen))}"
    assert "heater_config_mismatch" not in rig.kinds()
    rig.done()


def test_c15_new_limit_setting_is_not_undone_by_remembered_value():
    """운전 상한으로 되돌려 둔 D00018 은 '지금 설정'이 지령이다 — 낮춘 설정을 예전 기억이 되돌리면 안 된다."""
    rig = Rig()
    d, sim = rig.d, rig.sim
    d.heater_set_reg("heater_mv_limit", 700)                     # 클램프
    rig.second(2)
    d.heater_set_reg("heater_mv_limit", int(rig.cfg["HEATER_MV_LIMIT"]))      # 운전 상한으로 되돌림
    rig.second(2)
    rig.cfg["HEATER_MV_LIMIT"] = 1000
    now = rig.c.monotonic()
    sim.add_fault("disconnect", now, now + 2.0)
    rig.second(15)
    assert d.link_up and sim.regs[A["heater_mv_limit"]] == 1000
    rig.done()


def test_c16_process_heater_run_write_failure_retried_then_aborts(tmp_path):
    r = R(tmp_path, dict(FAST))
    h = r.rig.heater
    plc = r.rig.plc
    orig = plc.heater_run
    calls = []

    def failing(on, on_done=None, by="app"):
        if on:
            calls.append(on)
            def boom(s):                                        # 실제 worker·콜백 길을 그대로 — 쓰기만 실패
                raise RuntimeError("쓰기 거부(시험)")
            return plc.submit_write("RUN=1", boom, on_done=on_done)
        return orig(on, on_done=on_done, by=by)
    plc.heater_run = failing
    from v2.tests.test_process_engine import FULL_ROW
    r.on(3, r.cmd("RECIPE_LOAD", {"name": "h", "rows": [FULL_ROW]}))
    r.on(3, r.cmd("RECIPE_START"))
    r.run(150)
    assert len(calls) == 2, f"RUN=1 쓰기 실패 뒤 다시 쓰기 1회가 아님({len(calls)})"
    ends = r.ev("run_end")
    assert ends, "run_end 없음"
    assert (ends[-1].data or {}).get("reason") == "HEATER_RUN_WRITE_FAILED" or ends[-1].code == "HEATER_RUN_WRITE_FAILED", ends[-1]


def test_c17_heater_lock_not_held_while_taking_process_lock(tmp_path):
    """HEATER_RECIPE_ABORT(_bounded)가 히터 잠금을 쥔 채 recipe_abort → _flush → heater_recipe_failed → 공정 잠금을 잡았다."""
    r = R(tmp_path, dict(FAST))
    h, p = r.rig.heater, r.rig.process
    bad = []

    class Spy:
        def __init__(self, inner):
            self.inner = inner

        def acquire(self, *a, **k):
            if h._lock._is_owned():
                bad.append("acquire")
            return self.inner.acquire(*a, **k)

        def release(self):
            return self.inner.release()

        def __enter__(self):
            self.acquire()
            return self

        def __exit__(self, *a):
            self.release()

        def _is_owned(self):
            return self.inner._is_owned()

    def go():
        assert h.recipe_run("R", _heater_steps(r), None) is None
        p._lock = Spy(p._lock)
    r.on(3, go)
    r.on(4, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.on(30, lambda: r.rig.safety.engine.execute_action("HEATER_RECIPE_ABORT", {"reason": "HEATER_FAULT_ACTIVE"})
         if hasattr(r.rig.safety.engine, "execute_action") else
         r.rig.safety._handlers()["HEATER_RECIPE_ABORT"]({"reason": "HEATER_FAULT_ACTIVE"}, lambda *a: None))
    r.run(40)
    assert not h.recipe_running
    assert not bad, "히터 잠금을 쥔 채 공정 잠금을 잡음"


# ───────────────────────── D18~D20. 스레드·안전 엔진 ─────────────────────────
def _alive(w):
    return w._thread is not None and w._thread.is_alive()


def test_d18_callback_exception_keeps_worker_alive():
    """on_done 콜백 예외로 worker 스레드가 죽어 그 장비의 읽기·끄기가 모두 멈췄다."""
    rig = Rig()
    errs = []
    rig.w.on_error = lambda where, e: errs.append((where, type(e).__name__))

    def bad(res):
        raise ValueError("콜백 오류(시험)")
    rig.w.submit(Request("write", lambda s: None, name="x", on_done=bad))
    rig.second(3)
    assert _alive(rig.w) and rig.d.link_up
    assert [e for e in errs if e[1] == "ValueError"], errs
    rig.done()


def test_d18_event_listener_exception_keeps_worker_alive():
    rig = Rig()
    errs = []
    rig.w.on_error = lambda where, e: errs.append((where, type(e).__name__))
    rig.w.on_event = lambda e: (_ for _ in ()).throw(KeyError("듣는 쪽 오류(시험)"))
    t = rig.c.monotonic()
    rig.sim.add_fault("disconnect", t, t + 1.0)                 # disconnected·connected 사건을 내게
    rig.second(8)
    assert _alive(rig.w) and rig.d.link_up
    assert [e for e in errs if e[1] == "KeyError"], errs
    rig.done()


def test_d18_reset_input_failure_reconnects():
    """응답 없음 뒤 입력 비우기(reset_input)가 실패하면 그 예외가 worker 를 죽였다 — 연결 끊김으로 다룬다."""
    from v2.common.transport import TransportError
    rig = Rig()
    tr, orig, n = rig.w.transport, rig.w.transport.reset_input, []

    def once():
        if not n:
            n.append(1)
            raise TransportError("reset_input: 포트 사라짐(시험)")
        return orig()
    tr.reset_input = once

    def fail(s):
        raise RuntimeError("응답 형식 오류(시험)")
    rig.w.submit(Request("write", fail, name="x"))
    rig.second(6)
    assert n and _alive(rig.w) and rig.d.link_up
    rig.done()


def test_d18_dead_worker_restarts_and_reports(tmp_path):
    r = R(tmp_path, dict(FAST))
    w = r.rig.workers["mfc"]
    orig, n = w._execute, []

    def once(req):
        if not n:
            n.append(req)
            raise RuntimeError("worker 본체 오류(시험)")
        return orig(req)
    r.on(5, lambda: setattr(w, "_execute", once))
    got = {}
    r.on(25, lambda: got.update(alive=_alive(w), ready=w.ready))
    r.run(26)
    assert n and got == {"alive": True, "ready": True}, got
    assert _hub(r, "THREAD_DIED"), "THREAD_DIED 사건 없음"


def test_d19_backoff_grows_while_init_keeps_failing():
    """포트만 열리면 재연결 성공으로 봐 1 s 간격으로 열고 닫기를 되풀이했다 — 연결 초기화까지 성공해야 성공."""
    from v2.common.simdev import LineDevice
    from v2.common.transport import SimTransport
    from v2.common.worker import Worker
    from v2.common.clock import VirtualClock
    c = VirtualClock()
    c.register()
    tries = []

    def init(sess):
        tries.append(c.monotonic())
        if len(tries) < 5:
            raise RuntimeError("초기화 실패(시험)")
    ev = []
    w = Worker("dev", SimTransport(c, LineDevice("d", {"a": 1})), on_connect=init, on_event=lambda e: ev.append(e.kind))
    w.start()
    c.wait_until(60.0)
    gaps = [round(b - a) for a, b in zip(tries, tries[1:])]
    assert gaps == [1, 2, 4, 8], gaps
    assert w.ready and w.backoff.outage_s() == 0.0              # 초기화까지 성공 → 간격 초기화
    w.stop()
    c.unregister()


def test_d19_mute_device_reaches_long_outage():
    from v2.common.simdev import LineDevice
    from v2.common.transport import SimTransport
    from v2.common.worker import Worker
    from v2.common.clock import VirtualClock
    c = VirtualClock()
    c.register()
    ev = []

    def init(sess):
        raise RuntimeError("초기화 실패(시험)")
    w = Worker("dev", SimTransport(c, LineDevice("d", {"a": 1})), on_connect=init, long_outage_s=100.0,
               on_event=lambda e: ev.append(e.kind))
    w.start()
    c.wait_until(300.0)
    assert ev.count("long_outage") == 1, ev
    w.stop()
    c.unregister()


def test_d20_rule_fallback_forgotten_at_new_run(tmp_path):
    """규칙 조치 실패로 공정 출력 끄기를 대신한 표시가 다음 공정까지 남아, 다음 공정의 같은 실패를 대신 끄지 못했다."""
    r = R(tmp_path, dict(FAST))
    eng = r.rig.safety.engine
    eng._fallback_done.add("S4")
    r.on(3, r.cmd("PROCESS_START", {"row": MAIN_ROW}))
    r.run(8)
    assert r.results[0].ok
    assert not eng._fallback_done


# ───────────────────────── E21~E26. 공정 ─────────────────────────
def _blk(t, **p):
    return {"type": t, "params": p}


def _start_blocks(r, blocks, at=3):
    r.on(at, r.cmd("PROCESS_START", {"blocks": blocks}))


def _hold_ms(r, value):
    """Main 셔터 코일이 명령과 관계없이 value 에 머무는 상태 흉내(래더·솔레노이드). 돌려주는 함수를 부르면 푼다."""
    orig = r.plc._step

    def step(dt):
        orig(dt)
        r.plc.coils[A["ms"]] = value
    r.plc._step = step
    r.plc.coils[A["ms"]] = value
    return lambda: setattr(r.plc, "_step", orig)


def test_e21_resume_waits_until_shutter_reads_open(tmp_path):
    """재개 때 셔터가 열렸는지 보지 않아, 닫힌 채 증착 시간이 갔다. 5 s 안에 안 열리면 멈춘 상태로 경고."""
    r = R(tmp_path)
    p = r.rig.process
    _start_blocks(r, [_blk("main", sec=60, close=False)])
    got = {}
    r.on(20, r.cmd("PROCESS_PAUSE", {"no": "1", "revision": 1}))
    r.on(24, lambda: got.update(free=_hold_ms(r, False), remain=p.remain_s()))
    r.on(25, r.cmd("PROCESS_RESUME", {"revision": 1}))
    r.on(28, lambda: got.update(mid=(p.paused is not None, p.remain_s())))
    r.on(40, lambda: got.update(late=(p.paused is not None, p.remain_s())))
    r.on(41, lambda: got["free"]())
    r.on(50, lambda: got.update(ms=r.plc.coils[A["ms"]]))       # 포기한 열기가 나중에 셔터를 열지 않는다
    r.on(51, r.cmd("PROCESS_RESUME", {"revision": 1}))
    r.on(56, lambda: got.update(after=(p.paused is not None, r.plc.coils[A["ms"]], p.remain_s())))
    r.run(130)
    assert got["mid"] == (True, got["remain"]) and got["late"] == (True, got["remain"]), got
    assert _hub(r, "RESUME_SHUTTER_NOT_OPEN")
    assert got["ms"] is False
    assert got["after"][0] is False and got["after"][1] is True and got["remain"] - 5 <= got["after"][2] <= got["remain"], got
    assert [e.data["status"] for e in r.ev("run_end")] == ["done"]


def test_e21_pause_close_failure_warns_and_is_resent(tmp_path):
    """일시정지의 셔터 닫기가 PLC 끊김에 버려지면 멈춘 채 증착이 계속됐다 — 끄기 기억으로 닫고, 안 닫히면 경고."""
    r = R(tmp_path)
    _start_blocks(r, [_blk("main", sec=120, close=False)])
    got = {}

    def pause():
        got["free"] = _hold_ms(r, True)                         # 닫기 명령이 먹지 않음
        return r.rig.core.command("PROCESS_PAUSE", {"no": "1", "revision": 1})
    r.on(20, pause)
    r.on(32, lambda: got["free"]())
    r.on(36, lambda: got.update(ms=r.plc.coils[A["ms"]], paused=r.rig.process.paused is not None))
    r.run(40)
    assert got["ms"] is False and got["paused"] is True
    assert _hub(r, "PAUSE_SHUTTER_NOT_CLOSED")


def test_e22_main_remaining_while_paused(tmp_path):
    """일시정지 중 남은 시간을 바꾸면 멈춘 시간이 더해졌다."""
    r = R(tmp_path)
    p = r.rig.process
    _start_blocks(r, [_blk("main", sec=300, close=False)])
    got = {}
    r.on(20, r.cmd("PROCESS_PAUSE", {"no": "1", "revision": 1}))
    r.on(50, r.cmd("PROCESS_ADJUST", {"device": "process", "item": "main_remaining", "value": 40.0}))
    r.on(52, lambda: got.update(paused=p.remain_s()))
    r.on(80, r.cmd("PROCESS_RESUME", {"revision": 1}))
    r.on(83, lambda: got.update(resumed=p.remain_s()))
    r.run(140)
    assert got["paused"] == 40 and 36 <= got["resumed"] <= 40, got


def test_e22_main_remaining_rejected_when_block_changed(tmp_path):
    r = R(tmp_path)
    _start_blocks(r, [_blk("main", sec=10, close=False), _blk("wait", sec=5), _blk("main", sec=100, close=False)])
    a = {"device": "process", "item": "main_remaining", "value": 500.0}
    r.on(8, r.cmd("PROCESS_ADJUST", dict(a, value=12.0, no="1")))
    r.when(lambda: r.rig.process.block is not None and r.rig.process.block.no == "2",
           lambda: r.rig.core.command("PROCESS_ADJUST", dict(a, no="1")))
    r.run(40)
    assert r.results[1].reason is None and r.results[2].reason == "ADJUST_STALE", r.results
    assert "process.main_remaining" not in r.rig.process.overrides


def test_e23_resume_in_close_step_keeps_shutter_closed(tmp_path):
    """'Main Shutter Close' 단계에서 멈췄다 재개하면 셔터를 다시 열었다."""
    r = R(tmp_path)
    p = r.rig.process
    _start_blocks(r, [_blk("main", sec=10, close=True), _blk("wait", sec=60)])
    seen = []
    r.when(lambda: p.runner is not None and p.runner.step is not None and p.runner.step.message == "Main Shutter Close",
           lambda: r.rig.core.command("PROCESS_PAUSE", {"no": "1", "revision": 1}))
    r.when(lambda: p.paused is not None and r.c.monotonic() - p.paused["t0"] >= 5,
           lambda: r.rig.core.command("PROCESS_RESUME", {"revision": 1}))
    resumed = lambda: len(r.results) >= 3
    r.rig.loop.tick_hooks.append(lambda t: resumed() and seen.append(r.plc.coils[A["ms"]]))
    r.run(50)
    assert [x.reason for x in r.results] == [None, None, None]
    assert seen and not any(seen), "재개가 닫힌 셔터를 다시 엶"


def test_e24_rfp_second_power_block_adjusts_without_restart(tmp_path):
    """RF Pulse 가 켜진 채 두 번째 파워 켜기 블록 — START 를 처음부터 다시 해 출력이 끊겼다."""
    r = R(tmp_path, {"RFPULSE_ENABLED": True})
    p, rfp, sim = r.rig.process, r.rig.rfp, r.rig.sims["rfpulse"]
    starts, off_seen = [], []
    orig = rfp.start
    rfp.start = lambda *a, **k: (starts.append(a), orig(*a, **k))[1]
    _start_blocks(r, [_blk("gas_intro", ar=True, ar_flow=20.0, zero=False),
                      _blk("power_on", rfp_power=100.0, rfp_freq_khz=20.0, rfp_duty=50, wait=True), _blk("wait", sec=10),
                      _blk("power_on", rfp_power=150.0, rfp_freq_khz=20.0, rfp_duty=50, wait=True), _blk("wait", sec=10)])
    second = lambda: p.block is not None and p.block.no in ("4", "5")
    r.rig.loop.tick_hooks.append(lambda t: second() and off_seen.append(sim.out))
    got = {}
    r.when(lambda: p.block is not None and p.block.no == "5", lambda: got.update(set_w=rfp.set_w, target=p.rfp_target))
    r.run(120)
    assert len(starts) == 1, f"START 를 {len(starts)}번 함"
    assert off_seen and all(off_seen)
    assert got == {"set_w": 150.0, "target": 150.0}
    assert r.ev("run_end")[0].data["status"] == "done"


@pytest.mark.cascade
@pytest.mark.parametrize("when", ["before", "during"])
def test_e25_settle_uses_current_target(tmp_path, when):
    """정착 판정이 레시피 원래 목표를 봐서, 공정 중 목표를 바꾸면 한도까지 기다렸다."""
    r = R(tmp_path)
    p, h = r.rig.process, r.rig.heater
    now_target = lambda: float(h.proc.get("target") or 60.0)
    h.casc.snapshot = lambda: {"active": True, "state": "tracking", "final": now_target(), "bias": 0.0}
    _start_blocks(r, [_blk("heater_ramp", target_c=60.0, ramp_c_per_min=30.0), _blk("wait", sec=10),
                      _blk("heater_settle", tol_c=2.0, sec=20.0, max_sec=200.0, fail_action="abort"), _blk("wait", sec=5)])
    adj = r.cmd("PROCESS_ADJUST", {"device": "heater", "item": "target", "value": 80.0})
    want = "2" if when == "before" else "3"
    r.when(lambda: p.block is not None and p.block.no == want, adj)
    r.rig.loop.tick_hooks.append(lambda t: setattr(r.plc, "T", now_target()))    # TC1 은 늘 지금 목표에 있음
    r.run(150)
    assert [x.reason for x in r.results] == [None, None]
    ends = r.ev("run_end")
    assert ends and ends[0].data["status"] == "done", ends


def test_e26_shutter_closed_during_main_is_recorded(tmp_path):
    """증착 중 셔터가 닫혀 있어도 아무 기록이 없었다 — 2 s 넘으면 경고, 닫혀 있던 초를 공정 기록에. 공정은 계속."""
    r = R(tmp_path)
    _start_blocks(r, [_blk("main", sec=60, close=False), _blk("main", sec=20, close=False)])
    free = {}
    r.on(20, lambda: free.update(f=_hold_ms(r, False)))
    r.on(30, lambda: (free["f"](), r.plc.coils.__setitem__(A["ms"], True)))
    r.run(130)
    end = r.ev("run_end")[0].data
    assert end["status"] == "done"
    assert len(_hub(r, "SHUTTER_CLOSED_IN_MAIN")) == 1
    assert 8 <= end["summary"]["shutterClosedSec"] <= 12, end["summary"]


def test_e26_no_warning_for_normal_open_pause_resume(tmp_path):
    r = R(tmp_path)
    _start_blocks(r, [_blk("main", sec=40, close=True)])
    r.on(15, r.cmd("PROCESS_PAUSE", {"no": "1", "revision": 1}))
    r.on(30, r.cmd("PROCESS_RESUME", {"revision": 1}))
    r.run(100)
    assert not _hub(r, "SHUTTER_CLOSED_IN_MAIN") and not _hub(r, "PAUSE_SHUTTER_NOT_CLOSED")
    assert r.ev("run_end")[0].data["summary"]["shutterClosedSec"] == 0


def test_e26_paused_time_is_not_counted_as_closed(tmp_path):
    """셔터가 닫힌 채로 멈췄다 재개하면 멈춘 시간까지 '닫혀 있던 초'에 들어가면 안 된다."""
    r = R(tmp_path)
    _start_blocks(r, [_blk("main", sec=60, close=False)])
    free = {}
    r.on(20, lambda: free.update(f=_hold_ms(r, False)))
    r.on(26, r.cmd("PROCESS_PAUSE", {"no": "1", "revision": 1}))
    r.on(28, lambda: free["f"]())
    r.on(60, r.cmd("PROCESS_RESUME", {"revision": 1}))
    r.run(150)
    end = r.ev("run_end")[0].data
    assert end["status"] == "done" and [x.reason for x in r.results if x is not None] == [None, None, None]
    assert 4 <= end["summary"]["shutterClosedSec"] <= 8, end["summary"]


# ═════════════════════════ F. 명령 결과 · 기록 · 시계 · 설정 (27~30) ═════════════════════════

# ───────────────────────── F29. 벽시계가 바뀌어도 1초 처리는 그대로 ─────────────────────────
def _shift_wall(c, sec):
    """PC 시계가 sec 만큼 바뀜(NTP 맞춤·손으로 바꿈) — monotonic 은 그대로."""
    with c.cond:
        c._wall0 += sec


@pytest.mark.parametrize("jump", [-3.0, -20.0, 20.0, -20.4, 3600.0, -3600.0])
def test_f29_tick_interval_and_display_time(jump):
    """간격은 monotonic 으로 1 s 그대로, 표시 시각은 겹치지도 뒤로 가지도 않고, 바뀐 것은 한 번만 알린다."""
    from v2.common.clock import TickScheduler, VirtualClock
    c = VirtualClock(start_wall=1_760_000_000.37)
    c.register()
    s = TickScheduler(c)
    ts = [s.next_tick() for _ in range(5)]
    _shift_wall(c, jump)
    ts += [s.next_tick() for _ in range(40)]
    gaps = [b.t_mono - a.t_mono for a, b in zip(ts, ts[1:])]
    assert max(gaps) <= 1.05 and min(gaps) >= 0.95, f"1초 처리 간격 {min(gaps):.2f}~{max(gaps):.2f} s"
    shown = [round(t.t_wall) for t in ts]
    assert all(b > a for a, b in zip(shown, shown[1:])), "표시 시각이 겹치거나 뒤로 감"
    assert all(t.skipped == 0 for t in ts), "놓친 tick 으로 잘못 셈"
    steps = [t.wall_step for t in ts if t.wall_step]
    assert len(steps) == 1 and abs(steps[0] - jump) < 0.01, steps
    if jump > 0:
        assert abs(shown[-1] - c.wall()) <= 1.0, "앞으로 바뀐 만큼 표시 시각도 앞으로"


def test_f29_small_and_backward_change_converges_to_wall():
    """0.4 s 처럼 작은 바뀜은 알리지 않고 천천히 정각에 맞춘다. 뒤로 3 s 도 천천히 따라가 결국 벽시계와 같아진다."""
    from v2.common.clock import TickScheduler, VirtualClock
    for jump, n, notes in ((0.4, 120, 0), (-0.4, 120, 0), (-3.0, 500, 1)):
        c = VirtualClock(start_wall=1_760_000_000.0)
        c.register()
        s = TickScheduler(c)
        s.next_tick()
        _shift_wall(c, jump)
        ts = [s.next_tick() for _ in range(n)]
        assert len([t for t in ts if t.wall_step]) == notes
        assert abs(ts[-1].t_wall - c.wall()) < 0.05, f"{jump}: 표시와 벽시계 차 {ts[-1].t_wall - c.wall():.3f} s"


@pytest.mark.parametrize("jump", [-3.0, -20.0, 20.0])
def test_f29_wall_change_during_process_keeps_running(tmp_path, jump):
    import sqlite3
    r = R(tmp_path, dict(FAST))
    r.on(3, r.cmd("PROCESS_START", {"row": dict(SHORT, process_time=0.5)}))
    mono, hit = [], []
    r.rig.loop.sinks.append(lambda row: mono.append(r.c.monotonic()))
    n = {"main": 0}

    def in_main():
        n["main"] = n["main"] + 1 if _main(r) else 0
        return n["main"] >= 5
    r.when(in_main, lambda: (hit.append(r.c.monotonic()), _shift_wall(r.c, jump)))
    r.run(170)
    assert hit, "MAIN 에 닿지 못함"
    gaps = [b - a for a, b in zip(mono, mono[1:])]
    assert max(gaps) < 2.5, f"1초 처리가 {max(gaps):.1f} s 멈춤"
    ends = r.ev("run_end")
    assert [e.data["status"] for e in ends] == ["done"], [(e.data["status"], e.data.get("reason")) for e in ends]
    assert not [e for e in r.rig.safety.engine.events if e.kind in ("fired", "abort") and e.rule not in ("S44",)]
    ev = _hub(r, "CLOCK_CHANGED")
    assert len(ev) == 1 and ev[0]["level"] == "warn"
    rows = 0
    for p in r.rig.recorder.dir.glob("snap_*.sqlite"):
        db = sqlite3.connect(p)
        rows += db.execute("SELECT COUNT(*) FROM snapshot").fetchone()[0]
        db.close()
    assert rows == len(mono), f"행 {len(mono)}개 가운데 {rows}개만 남음(같은 ts 덮어씀)"


@pytest.mark.parametrize("jump", [-20.0, 20.0])
def test_f29_hold_times_of_safety_rules_use_monotonic(tmp_path, jump):
    """'몇 초 이어지면' 판정 — 앞으로 바뀌면 바로 걸리고, 뒤로 바뀌면 그만큼 멈춰 있었다."""
    r = R(tmp_path, dict(FAST, FLOW_ERROR_SEC=8.0, MFC_PRESSURE_WARN_SEC=600.0))
    r.on(3, r.cmd("PROCESS_START", {"row": dict(SHORT, process_time=2.0)}))
    t = {}
    n = {"main": 0}

    def in_main():
        n["main"] = n["main"] + 1 if _main(r) else 0
        return n["main"] >= 5

    def fault():
        mfc, orig = r.rig.sims["mfc"], r.rig.sims["mfc"]._advance

        def adv(now):
            orig(now)
            mfc.flow_pct[0] = mfc.set_pct[0] * 0.5
        mfc._advance = adv
        t["bad"] = r.c.monotonic()
    r.when(in_main, fault)
    r.when(lambda: "bad" in t and r.c.monotonic() - t["bad"] >= 3.0, lambda: _shift_wall(r.c, jump))

    def fired(row):
        if "fired" not in t and r.rig.safety.engine.fired("S38A"):
            t["fired"] = r.c.monotonic()
    r.rig.loop.sinks.append(fired)
    r.run(150)
    assert "bad" in t and "fired" in t, t
    took = t["fired"] - t["bad"]
    assert 8.0 <= took <= 12.0, f"8 s 이어져야 하는 경고가 {took:.1f} s 만에 걸림"


# ───────────────────────── F27. 조작의 쓰기가 실패하면 알린다 ─────────────────────────
def _fault(r, dev, kind, sec):
    now = r.c.monotonic()
    r.rig.sims[dev].add_fault(kind, now, now + sec)


F27_OPS = {
    "button": ("plc", "no_response", "PLC_BUTTON", {"target": "s1", "on": True}, "Gun1 셔터 열기"),
    "pump": ("plc", "no_response", "PLC_BUTTON", {"target": "ion", "on": True}, "Ionizer 켜기"),
    "buzz": ("plc", "no_response", "BUZZ_STOP", {}, "부저 정지"),
    "reset": ("plc", "no_response", "HEATER_RESET", {}, "히터 이상 리셋"),
    "sv": ("plc", "no_response", "HEATER_SV", {"value": 120.0}, "히터 목표 120 °C"),
    "on": ("plc", "no_response", "HEATER_ON", {"value": 120.0}, "히터 켜기"),
    "filament": ("ig", "disconnect", "IG_FILAMENT", {"on": True}, "Filament 켜기"),
}


def _f27_go(r, op, got, fault=True):
    dev, how, kind, args, _ = F27_OPS[op]

    def go():
        if fault:
            _fault(r, dev, how, 4.0)
        if op == "reset":
            r.rig.heater.st = dict(r.rig.heater.st, fault=True, run=False)
        t0 = r.c.monotonic()
        got["res"], got["took"] = r.rig.core.command(kind, dict(args), cid="c-1", by="op@test"), r.c.monotonic() - t0
    return go


@pytest.mark.parametrize("op", list(F27_OPS))
def test_f27_write_failure_is_reported(tmp_path, op):
    """장비가 답하지 않는 순간의 조작 — 명령은 기다리지 않고 끝나고, 쓰기가 실패하면 어떤 조작이었는지 경고 사건이 한 번."""
    r, got = R(tmp_path, dict(FAST)), {}
    r.on(8, _f27_go(r, op, got))
    r.run(30)
    assert got["res"].ok and got["took"] < 0.01, (got["res"], got["took"])        # 명령 스레드를 막지 않는다
    ev = _hub(r, "COMMAND_WRITE_FAILED")
    assert len(ev) == 1, [e["message"] for e in ev]
    assert ev[0]["level"] == "warn" and F27_OPS[op][4] in ev[0]["message"], ev[0]["message"]
    ctx, d = ev[0]["context"], ev[0]["context"]["data"]
    assert ctx["source"] == "app" and d["command"] == F27_OPS[op][2] and d["cmdId"] == "c-1" and d["by"] == "op@test"


@pytest.mark.parametrize("op", list(F27_OPS))
def test_f27_no_report_when_written(tmp_path, op):
    r, got = R(tmp_path, dict(FAST)), {}
    r.on(8, _f27_go(r, op, got, fault=False))
    r.run(20)
    assert got["res"].ok and _hub(r, "COMMAND_WRITE_FAILED") == []


def test_f27_failed_off_is_announced_once_by_off_ledger(tmp_path):
    """끄기는 끄기 기억이 알리고 스스로 다시 끈다 — 같은 실패를 두 번 알리지 않는다."""
    r = R(tmp_path, dict(FAST))
    r.on(5, lambda: r.plc.coils.__setitem__(A["s1"], True))
    r.on(8, lambda: (_fault(r, "plc", "no_response", 4.0),
                     r.rig.core.command("PLC_BUTTON", {"target": "s1", "on": False}))[1])
    r.run(40)
    assert _hub(r, "COMMAND_WRITE_FAILED") == []
    assert len(_hub(r, "OUTPUT_OFF_PENDING")) == 1 and r.plc.coils[A["s1"]] is False


def test_f27_button_cancelled_by_all_stop_says_so(tmp_path):
    """ALL STOP 이 앞질러 버린 켜기 — 켜지지 않고, 정지 때문에 보내지 않았다고 남는다."""
    r = R(tmp_path, dict(FAST))

    def go():
        r.rig.workers["plc"].submit(Request("write", lambda s: s.clock.wait_until(s.clock.monotonic() + 0.3), name="block",
                                            exec_timeout_s=1.0))
        a = r.rig.core.command("PLC_BUTTON", {"target": "s1", "on": True})
        b = r.rig.core.command("ALL_STOP", {})
        return a if not a.ok else b
    r.on(8, go)
    r.run(25)
    assert r.plc.coils[A["s1"]] is False
    ev = _hub(r, "COMMAND_WRITE_FAILED")
    assert len(ev) == 1 and "Gun1 셔터 열기" in ev[0]["message"] and "정지" in ev[0]["message"], [e["message"] for e in ev]


def test_f27_heater_target_is_applied_after_return(tmp_path):
    """HEATER_SV 는 지령으로 기억되어(C15) 통신이 되면 다시 쓴다 — 사건 문구도 그렇게 말한다."""
    r, got = R(tmp_path, dict(FAST)), {}
    r.on(8, _f27_go(r, "sv", got))
    r.run(30)
    assert r.plc.regs[A["heater_sv"]] == 1200
    assert "다시 씀" in _hub(r, "COMMAND_WRITE_FAILED")[0]["message"]


# ───────────────────────── F28. 기록 — 자정·보관·NAS ─────────────────────────
F28_COLS = ["ts", "a"]


def _rec(tmp_path, **kw):
    import datetime as dt
    from v2.common.recorder import Recorder
    return Recorder(tmp_path, F28_COLS, today_fn=lambda: dt.date(2026, 10, 17), **kw)


def _rows(path, table="snapshot", col="ts"):
    import sqlite3
    if not path.is_file():
        return []
    db = sqlite3.connect(path)
    try:
        return [x[0] for x in db.execute(f"SELECT {col} FROM {table} ORDER BY {col}")]
    finally:
        db.close()


def test_f28_midnight_open_failure_keeps_recording(tmp_path):
    """자정에 새 날 DB 를 열지 못함 — 지난 날 DB 에 이어 쓰고, 열리게 되면 다음 쓰기에서 새 날 DB 로 넘어간다."""
    r = _rec(tmp_path)
    r.start()
    try:
        r.put_row({"ts": "2026-10-16T23:59:59", "a": 1})
        assert r.flush()
        blocked = tmp_path / "snap_20261017.sqlite"
        blocked.mkdir()                                              # 그 이름으로는 DB 를 열 수 없다
        r.put_row({"ts": "2026-10-17T00:00:00", "a": 2})
        r.put_event("2026-10-17T00:00:00", "warn", "X", "t", "자정 사건")
        assert r.flush()
        assert r.write_errors >= 1 and "20261017" in r.last_error, (r.write_errors, r.last_error)
        blocked.rmdir()
        for k in range(1, 4):
            r.put_row({"ts": f"2026-10-17T00:00:0{k}", "a": 2 + k})
        r.put_event("2026-10-17T00:00:03", "info", "Y", "t", "뒤 사건")
        assert r.flush()
    finally:
        r.stop()
    old, new = tmp_path / "snap_20261016.sqlite", tmp_path / "snap_20261017.sqlite"
    assert _rows(old) == ["2026-10-16T23:59:59", "2026-10-17T00:00:00"]                # 못 여는 동안의 행도 남는다
    assert _rows(new) == ["2026-10-17T00:00:01", "2026-10-17T00:00:02", "2026-10-17T00:00:03"]
    assert _rows(old, "events", "code") == ["X"] and _rows(new, "events", "code") == ["Y"]
    assert (tmp_path / "snap_20261016.csv").is_file()                                  # 넘어간 뒤 지난 날 CSV


def test_f28_item_dated_earlier_stays_in_current_day(tmp_path, monkeypatch):
    """시계가 뒤로 바뀌어 전날 시각의 사건이 와도 지난 날 DB 로 되돌아가지 않는다(날마다 CSV 를 다시 만들지 않게)."""
    r = _rec(tmp_path)
    made = []
    orig = r.export_csv
    monkeypatch.setattr(r, "export_csv", lambda day: (made.append(day), orig(day))[1])
    r.start()
    try:
        r.put_row({"ts": "2026-10-16T23:59:59", "a": 1})
        for k in range(5):
            r.put_row({"ts": f"2026-10-17T00:00:0{k}", "a": k})
            r.put_event(f"2026-10-16T23:59:5{k}", "info", f"E{k}", "t", "시계가 뒤로 바뀐 뒤의 사건")
        assert r.flush()
    finally:
        r.stop()
    assert made == ["20261016"], made
    assert _rows(tmp_path / "snap_20261017.sqlite", "events", "code") == ["E0", "E1", "E2", "E3", "E4"]


def test_f28_staging_copies_are_pruned(tmp_path):
    st = tmp_path / "staging"
    st.mkdir()
    for d in ("20250101", "20261016"):
        (st / f"snap_{d}.sqlite").write_bytes(b"x")
        (tmp_path / f"snap_{d}.sqlite").write_bytes(b"x")
    r = _rec(tmp_path, retention_days=180)
    r.prune()
    assert sorted(p.name for p in st.iterdir()) == ["snap_20261016.sqlite"]
    assert sorted(p.name for p in tmp_path.glob("snap_*")) == ["snap_20261016.sqlite"]


def test_f28_nas_rounds_count_consecutive_failures(tmp_path):
    """복사를 해 본 회차가 이어서 실패한 수 — 할 일이 없던 회차는 세지도, 지우지도 않는다."""
    import shutil
    nas, bad = tmp_path / "nas", {"on": True}
    nas.mkdir()

    def cp(a, b):
        if bad["on"]:
            raise OSError("NAS 끊김")
        return shutil.copy2(a, b)
    r = _rec(tmp_path / "local", nas_dir=nas, copy_fn=cp)
    (tmp_path / "local" / "snap_20261016.csv").write_text("x", encoding="utf-8")
    for _ in range(3):
        r.nas_round(copy_today=False)
    assert r.nas_fail_rounds == 3 and "NAS 끊김" in r.nas_last_error
    bad["on"] = False
    r.nas_round(copy_today=False)
    assert r.nas_fail_rounds == 0
    bad["on"] = True
    r.nas_round(copy_today=False)                                     # 이미 복사됨 — 할 일 없음
    assert r.nas_fail_rounds == 0


def test_f28_nas_failure_and_recovery_events(tmp_path):
    r = R(tmp_path, dict(FAST))
    rec = r.rig.recorder

    def fail(n):
        rec.nas_fail_rounds, rec.nas_last_error = n, "PermissionError(13, '거부')"
    r.on(4, lambda: fail(2))
    r.on(8, lambda: fail(3))
    r.on(10, lambda: fail(5))
    r.on(14, lambda: fail(0))
    seen = {}
    r.on(7, lambda: seen.setdefault("at7", len(_hub(r, "NAS_COPY_FAILED"))))
    r.run(20)
    assert seen["at7"] == 0                                           # 한두 번은 다음 회차가 다시 한다 — 알리지 않음
    bad, ok = _hub(r, "NAS_COPY_FAILED"), _hub(r, "NAS_COPY_RECOVERED")
    assert len(bad) == 1 and bad[0]["level"] == "warn" and "거부" in bad[0]["message"], bad
    assert len(ok) == 1 and ok[0]["level"] == "info"


def test_f28_hung_nas_copy_is_reported(tmp_path):
    """복사 한 건이 끝나지 않음(SMB 멈춤) — 실패 수가 늘지 않아도 알린다."""
    r = R(tmp_path, dict(FAST))
    rec = r.rig.recorder
    r.on(4, lambda: setattr(rec, "nas_busy_since", rec.mono_fn() - 3600.0))
    r.on(8, lambda: setattr(rec, "nas_busy_since", None))
    r.run(14)
    assert len(_hub(r, "NAS_COPY_FAILED")) == 1 and len(_hub(r, "NAS_COPY_RECOVERED")) == 1


def test_f28_today_copy_period_setting_is_used(tmp_path):
    from v2.chk.sim.rig import ChkRig
    from v2.common.clock import VirtualClock
    rig = ChkRig(VirtualClock(), tmp_path, cfg={"NAS_TODAY_COPY_SEC": 120})
    assert rig.recorder.nas_today_period_s == 120.0


# ───────────────────────── F30. 설정을 적용하면 장비에도 쓴다 ─────────────────────────
def _apply_cfg(r, version, **ch):
    from v2.common.commands import Source
    from v2.chk import params as P
    from v2.chk.system import param_schema_hash
    vals = {k: v for k, v in dict(r.rig.store.stored(), **ch).items() if k not in {p.key for p in P.PARAMS if p.scope.value == "secret"}}
    return r.rig.core.command("CONFIG_APPLY", {"version": version, "values": vals, "requestedBy": "admin@test",
                                               "schemaHash": param_schema_hash()}, source=Source.WEB)


def test_f30_dc_protection_written_on_apply(tmp_path):
    r = R(tmp_path, dict(FAST))
    dc, seen = r.rig.sims["dc"], {}
    r.on(4, lambda: _apply_cfg(r, 1, DC_MAX_VOLTAGE=550.0))
    r.on(8, lambda: seen.setdefault("off", (dc.ovp, dc.ocp)))                      # 보호 쓰기 꺼짐 — 장비에 쓰지 않는다
    r.on(9, lambda: _apply_cfg(r, 2, DC_MAX_VOLTAGE=550.0, DC_SET_PROTECTION=True))
    r.on(13, lambda: seen.setdefault("on", (dc.ovp, dc.ocp)))
    r.on(14, lambda: _apply_cfg(r, 3, DC_MAX_VOLTAGE=500.0, DC_MAX_CURRENT=0.8, DC_SET_PROTECTION=True))
    r.run(20)
    assert all(x.ok for x in r.results if x is not None and hasattr(x, "ok")), r.results
    assert seen["off"] == (660.0, 2.2), seen
    assert seen["on"] == (550.0, 1.0), seen
    assert (dc.ovp, dc.ocp) == (500.0, 0.8)


def test_f30_dc_protection_survives_reset_at_start(tmp_path):
    """출력 켜기 순서의 *RST 가 OVP·OCP 를 기본값으로 되돌린다(매뉴얼 p.96) — 켜기 전에 설정값을 다시 써야 증착 중에도 걸려 있다."""
    r = R(tmp_path, dict(FAST, DC_SET_PROTECTION=True, DC_MAX_VOLTAGE=580.0))
    dc, seen = r.rig.sims["dc"], {}
    r.on(2, lambda: seen.setdefault("connect", (dc.ovp, dc.ocp)))
    _start_blocks(r, [_blk("gas_intro", ar=True, ar_flow=20.0, zero=False), _blk("power_on", dc_power=50.0, wait=True),
                      _blk("main", sec=20)])
    r.when(lambda: _main(r), lambda: seen.setdefault("main", (dc.ovp, dc.ocp, dc.out)))
    r.run(200)
    assert seen["connect"] == (580.0, 1.0) and seen["main"] == (580.0, 1.0, True), seen


def test_f30_rfpulse_auto_off_written_on_apply(tmp_path):
    r = R(tmp_path, dict(FAST, RFPULSE_ENABLED=True))
    rfp, seen = r.rig.sims["rfpulse"], {}
    r.on(4, lambda: seen.setdefault("before", rfp.auto_off_s))
    r.on(5, lambda: _apply_cfg(r, 1, RFPULSE_REFP_AUTO_OFF_SEC=35, RFPULSE_ENABLED=True))
    r.run(12)
    assert seen["before"] == 20 and rfp.auto_off_s == 35


def test_f30_failed_device_write_is_retried_until_written(tmp_path):
    """적용한 순간 장비가 답하지 않음 — 한 번 알리고, 답하면 쓴다."""
    r = R(tmp_path, dict(FAST))
    dc = r.rig.sims["dc"]

    def go():
        _fault(r, "dc", "no_response", 6.0)
        return _apply_cfg(r, 1, DC_MAX_VOLTAGE=500.0, DC_SET_PROTECTION=True)
    r.on(5, go)
    r.run(60)
    assert (dc.ovp, dc.ocp) == (500.0, 1.0)
    ev = _hub(r, "COMMAND_WRITE_FAILED")
    assert len(ev) == 1 and "DC" in ev[0]["message"], [e["message"] for e in ev]


def test_f30_heater_limits_written_on_apply(tmp_path):
    """PLC 히터 한계값(설정 설명은 '연결·재기동·설정 적용 때') — 적용할 때 쓰고 되읽는다."""
    r = R(tmp_path, dict(FAST))
    seen = {}
    r.on(4, lambda: seen.setdefault("before", (r.plc.regs[A["heater_ot_limit"]], r.plc.regs[A["heater_mv_limit"]])))
    r.on(5, lambda: _apply_cfg(r, 1, HEATER_OT_LIMIT_C=730.0, HEATER_MV_LIMIT=1000))
    r.run(12)
    assert seen["before"] == (7500, 1200)
    assert (r.plc.regs[A["heater_ot_limit"]], r.plc.regs[A["heater_mv_limit"]]) == (7300, 1000)


def test_f30_lowered_mv_limit_caps_held_dac():
    """DAC 를 고정해 둔 동안 운전 상한을 그 아래로 낮춤 — 고정값도 새 상한을 넘지 않는다."""
    rig = Rig()
    rig.d.heater_set_reg("heater_mv_limit", 900)
    rig.second(2)
    assert rig.sim.regs[A["heater_mv_limit"]] == 900
    rig.cfg["HEATER_MV_LIMIT"] = 1000                                 # 고정값보다 높은 상한 — 고정값 유지
    rig.d.apply_heater_limits()
    rig.second(2)
    assert rig.sim.regs[A["heater_mv_limit"]] == 900
    rig.cfg["HEATER_MV_LIMIT"] = 800
    rig.d.apply_heater_limits()
    rig.second(6)
    assert rig.sim.regs[A["heater_mv_limit"]] == 800
    rig.done()


def test_f30_spool_limit_applied(tmp_path):
    from types import SimpleNamespace
    from v2.chk.uplink import Spool
    r = R(tmp_path, dict(FAST))
    sp = Spool(tmp_path / "up", 5 * 1024 * 1024)

    def go():
        r.rig.uplink = SimpleNamespace(spool=sp, status=lambda: {"enabled": True})
        return _apply_cfg(r, 1, UPLINK_SPOOL_MAX_MB=1)
    r.on(4, go)
    r.run(8)
    assert sp.max_bytes == 1024 * 1024
    sp.close()


def test_f30_start_with_previous_config_is_reported(tmp_path):
    """config_active.json 이 깨져 이전 버전으로 시작 — 웹에도 경고 사건."""
    from v2.common.config_store import ACTIVE
    from v2.chk import params as P
    from v2.chk.app import EXIT_OK, App
    from v2.chk.system import new_store, param_schema_hash
    from v2.tests.test_app import _cfg_dir, _free_port
    d = _cfg_dir(tmp_path, _free_port())
    st = new_store(d)
    st.load()
    secret = {p.key for p in P.PARAMS if p.scope.value == "secret"}
    for v, sec in ((1, 7.0), (2, 9.0)):
        vals = {k: x for k, x in dict(st.stored(), HEATER_HOLD_REAPPLY_SEC=sec).items() if k not in secret}
        assert st.apply(v, vals, param_schema_hash(), False).status != "rejected"
    (d / ACTIVE).write_text("{ 깨짐", encoding="utf-8")
    app = App(str(d), print_fn=lambda s: None)
    assert app.start() == EXIT_OK
    try:
        ev = [m["data"] for m in app.system.hub.recent if m["type"] == "event" and m["data"]["code"] == "CONFIG_FALLBACK"]
        assert app.store.version == 1 and app.store.source == "prev"
        assert len(ev) == 1 and ev[0]["level"] == "warn" and "버전 1" in ev[0]["message"], ev
    finally:
        app.shutdown()


# ───────────────────────── G31. 정지 명령은 앞 명령을 기다리지 않고, 먼저 누른 시작을 이긴다 ─────────────────────────
class SlowTargets:
    """재고관리 읽기가 오래 걸림 — 공정 시작 명령이 그동안 기다린다(실제 시간)."""

    def __init__(self, sec):
        self.sec, self.calls, self.entered = sec, 0, threading.Event()

    def refresh_wait(self, timeout_s):
        import time
        self.calls += 1
        self.entered.set()
        time.sleep(self.sec)
        return True


@contextlib.contextmanager
def _web_app(tmp_path):
    """가짜 웹(127.0.0.1)에 붙은 실행 프로그램(sim, 실제 시간)."""
    from v2.tests.fake_web import FakeWeb
    from v2.tests.test_uplink import _start
    web = FakeWeb(keepalive_s=1.0).up()
    app = _start(tmp_path, web)
    try:
        assert web.wait(lambda: web.sse_connects and web.states >= 2 and app.system.plc.last is not None, 10)
        yield web, app
        assert web.wait(lambda: app.system.safety.engine.stopping is None, 15)     # 정지 순서 스레드가 끝난 뒤 내린다
    finally:
        app.shutdown()
        web.down()


def _wcmd(cid, kind, args=None, ago=0.0, exp=30.0):
    from v2.tests.test_uplink import _cmd, _iso
    return dict(_cmd(cid, kind, args, exp=exp), requestedAt=_iso(-ago))


def _res(web, cid):
    from v2.tests.test_uplink import _web_cmd_results
    return _web_cmd_results(web, cid)


WAIT_BLOCKS = {"blocks": [{"type": "wait", "params": {"sec": 60}}]}


@pytest.mark.parametrize("stop", ["ALL_STOP", "PROCESS_STOP"])
@pytest.mark.parametrize("via", ["sse", "post"])
def test_g31_stop_does_not_wait_for_start_reading_targets(tmp_path, stop, via):
    """시작이 타겟을 읽는 동안(최대 3 s) 온 정지 — 바로 실행되고, 기다리던 시작은 취소된다."""
    import time
    with _web_app(tmp_path) as (web, app):
        slow = app.system.core.targets = SlowTargets(2.5)
        web.push(_wcmd("g-start", "PROCESS_START", WAIT_BLOCKS))
        assert slow.entered.wait(3)
        t0 = time.monotonic()
        if via == "sse":
            web.push(_wcmd("g-stop", stop))
        else:
            web.post_commands = [_wcmd("g-stop", stop)]
        assert web.wait(lambda: _res(web, "g-stop"), 6)
        took = time.monotonic() - t0
        assert web.wait(lambda: _res(web, "g-start"), 6)
        assert took < 1.8, f"정지 결과까지 {took:.1f} s"
        assert _res(web, "g-stop")[0]["status"] == "accepted"
        r = _res(web, "g-start")[0]
        assert (r["status"], r["reasonCode"]) == ("rejected", "START_CANCELLED")
        time.sleep(1.2)
        assert app.system.process.state == "IDLE" and not web.messages("run_start")


def test_g31_same_id_runs_once_while_first_is_still_running(tmp_path):
    """처리 중인 명령과 같은 id 가 다시 옴 — 다시 실행하지 않고, 보내기 스레드도 막지 않는다."""
    import time
    with _web_app(tmp_path) as (web, app):
        slow = app.system.core.targets = SlowTargets(2.5)
        c = _wcmd("g-one", "PROCESS_START", WAIT_BLOCKS)
        web.push(c)
        assert slow.entered.wait(3)
        web.post_commands = [c]
        assert web.wait(lambda: not web.post_commands, 3)
        s0 = web.states
        time.sleep(1.3)
        assert web.states > s0, "명령을 기다리느라 state 를 보내지 못함"
        assert web.wait(lambda: _res(web, "g-one"), 6)
        time.sleep(0.5)
        assert slow.calls == 1 and len(_res(web, "g-one")) == 1 and app.uplink.dup_cmds == 1
        assert _res(web, "g-one")[0]["status"] == "accepted" and len(web.messages("run_start")) == 1
        web.push(c)                                              # 끝난 명령이 다시 오면 같은 결과를 다시 보낸다
        assert web.wait(lambda: len(_res(web, "g-one")) == 2, 5)
        assert slow.calls == 1 and _res(web, "g-one")[0] == _res(web, "g-one")[1]


@pytest.mark.parametrize("status,longest", [(None, 5.0), (502, 30.0)])
def test_g31_unreachable_web_is_retried_within_five_seconds(tmp_path, status, longest):
    """웹에 닿지 않는 동안은 5 s 안에 다시 붙어 본다 — 끊긴 사이 웹에서 누른 정지(30 s 유효)가 돌아온 뒤 만료 전에 닿게.
    웹이 오류로 답한 것(502 등)은 지금처럼 30 s 까지 늘린다. 보내기(POST)와 명령 받기(SSE) 둘 다."""
    from v2.chk.uplink import HttpError
    with _web_app(tmp_path) as (web, app):
        up = app.uplink
        waits = [up._failed(HttpError(status, "끊김")) for _ in range(12)]
        assert max(waits) <= longest and max(waits) > 0.75 * longest, waits
        got = []

        class Stop:                                              # 명령 받기 스레드의 기다림을 적기만 한다
            n = 0

            def is_set(self):
                self.n += 1
                return self.n > 40

            def wait(self, t):
                got.append(t)

        class Once(type(up)):
            def _sse_once(self):
                if status is None:
                    raise OSError("끊김")
                return status
        o = Once.__new__(Once)
        o.__dict__.update(up.__dict__)
        o._stop, o.sse_fails = Stop(), 0
        o._sse_loop()
        assert len(got) >= 10 and max(got) <= longest and max(got) > 0.75 * longest, got


def test_g31_stop_cancels_start_commands_waiting_in_line(tmp_path):
    """시작 명령 뒤에 줄 선 히터 켜기 — 그 뒤에 온 ALL STOP 이 먼저 실행되면 히터도 켜지 않는다."""
    import time
    with _web_app(tmp_path) as (web, app):
        plc = app.sims["plc"]
        slow = app.system.core.targets = SlowTargets(1.5)
        web.push(_wcmd("g-a", "PROCESS_START", WAIT_BLOCKS))
        assert slow.entered.wait(3)
        web.push(_wcmd("g-b", "HEATER_ON", {"value": 60.0}))
        web.push(_wcmd("g-c", "PLC_BUTTON", {"target": "ion", "on": False}))      # 시작이 아닌 명령은 차례대로 실행
        web.push(_wcmd("g-stop", "ALL_STOP"))
        assert web.wait(lambda: all(_res(web, x) for x in ("g-a", "g-b", "g-c", "g-stop")), 8)
        assert _res(web, "g-b")[0]["reasonCode"] == "START_CANCELLED"
        assert _res(web, "g-c")[0]["status"] == "accepted"
        time.sleep(1.5)
        assert plc.coils[A["heater_run"]] is False
        web.push(_wcmd("g-d", "PROCESS_START", WAIT_BLOCKS))                             # 정지 뒤에 누른 시작은 취소하지 않는다
        assert web.wait(lambda: _res(web, "g-d"), 6)
        assert _res(web, "g-d")[0]["reasonCode"] != "START_CANCELLED"


def test_g31_start_pressed_before_stop_but_delivered_late_is_dropped(tmp_path):
    """먼저 누른 시작이 통신에 밀려 정지보다 늦게 도착 — 웹에서 누른 시각으로 가려 실행하지 않는다."""
    import time
    with _web_app(tmp_path) as (web, app):
        web.push(_wcmd("g-stop", "PROCESS_STOP"))
        assert web.wait(lambda: _res(web, "g-stop"), 5)
        web.push(_wcmd("g-late", "PROCESS_START", WAIT_BLOCKS, ago=5.0))
        assert web.wait(lambda: _res(web, "g-late"), 5)
        assert _res(web, "g-late")[0]["reasonCode"] == "START_CANCELLED"
        time.sleep(0.3)
        web.push(_wcmd("g-new", "PROCESS_START", WAIT_BLOCKS))
        assert web.wait(lambda: _res(web, "g-new"), 5)
        assert _res(web, "g-new")[0]["status"] == "accepted"


class StopWhileWaiting:
    """시작이 타겟을 읽는 동안 다른 화면이 정지를 누름(가상 시계)."""

    def __init__(self, r, stop):
        self.r, self.stop, self.res = r, stop, None

    def refresh_wait(self, timeout_s):
        self.res = self.r.rig.core.command(self.stop, {})
        return True


HEAT_BLOCKS = [{"type": "heater_ramp", "params": {"target_c": 60.0}}, {"type": "wait", "params": {"sec": 5}}]


@pytest.mark.parametrize("stop,heater,cancelled", [("PROCESS_STOP", False, True), ("ALL_STOP", False, True),
                                                      ("HEATER_STOP", True, True), ("HEATER_STOP", False, False)])
@pytest.mark.parametrize("start", ["PROCESS_START", "RECIPE_START"])
def test_g31_stop_during_start_wait_cancels_start(tmp_path, start, stop, heater, cancelled):
    """시작이 타겟을 읽는 동안 다른 화면이 누른 정지 — 히터 정지는 히터를 쓰는 시작만 취소한다."""
    r = R(tmp_path, dict(FAST))
    got = {}
    args = {"blocks": HEAT_BLOCKS} if heater else {"row": MAIN_ROW}
    row = {"process_name": "H", "blocks": HEAT_BLOCKS} if heater else MAIN_ROW

    def go():
        got["t"] = r.rig.core.targets = StopWhileWaiting(r, stop)
        got["r"] = r.rig.core.command(start, args if start == "PROCESS_START" else {})
        r.rig.core.targets = None
    if start == "RECIPE_START":
        r.on(3, r.cmd("RECIPE_LOAD", {"name": "A", "rows": [row]}))
    r.on(5, go)
    r.run(28)
    assert all(x is None or x.ok for x in r.results), r.results
    assert got["t"].res.ok, got["t"].res
    assert got["r"].ok is not cancelled, got["r"]
    if cancelled:
        assert got["r"].reason == "START_CANCELLED" and got["r"].detail
    assert bool(r.ev("run_start")) is not cancelled


def test_g31_commands_received_before_stop_are_cancelled_by_kind(tmp_path):
    """받은 때(mark)와 실행하는 때 사이의 정지 — 시작 명령만 취소하고, 히터 레시피 정지는 히터 켜기만 취소한다."""
    r = R(tmp_path, dict(FAST))
    out = {}

    def go():
        c = r.rig.core
        m = c.stop_mark()
        out["stop"] = c.command("HEATER_RECIPE_STOP", {}).ok
        out["heater"] = c.command("HEATER_ON", {"value": 60.0}, mark=m).reason
        out["button"] = c.command("PLC_BUTTON", {"target": "ion", "on": True}, mark=m).ok
        out["start"] = c.command("PROCESS_START", {"row": MAIN_ROW}, mark=m).ok      # 히터 레시피 정지는 공정과 무관
    r.on(5, go)
    r.run(28)
    assert out == {"stop": True, "heater": "START_CANCELLED", "button": True, "start": True}


@pytest.mark.parametrize("how", ["ALL_STOP", "output_off"])
def test_g31_start_rejected_while_stop_sequence_runs(tmp_path, how):
    """정지 순서가 도는 중에 온 시작 — 끄는 중인 출력을 다시 켜지 않게 거부한다."""
    r = R(tmp_path, dict(FAST))
    got = {}

    def go():
        if how == "ALL_STOP":
            assert r.rig.core.command("ALL_STOP", {}).ok
        else:
            r.rig.safety.output_off("시험")
        got["r"] = r.rig.core.command("PROCESS_START", {"row": MAIN_ROW})
    r.on(5, go)
    r.run(28)
    assert (got["r"].ok, got["r"].reason) == (False, "STATE_NOT_ALLOWED"), got["r"]
    assert "정지 순서" in got["r"].detail
    assert not r.ev("run_start")


@pytest.mark.parametrize("kind", ["PROCESS_START", "MANUAL_BLOCK", "HEATER_ON"])
def test_g31_all_stop_while_start_is_being_carried_out(tmp_path, kind):
    """ALL STOP 은 명령 잠금을 기다리지 않는다 — 시작을 처리하는 바로 그 순간에 겹쳐도 켜진 채 남지 않는다."""
    import time
    r = R(tmp_path, dict(FAST))
    p, h, got = r.rig.process, r.rig.heater, {}
    obj, name = (h, "_manual_go") if kind == "HEATER_ON" else (p, "_start_row")
    real = getattr(obj, name)

    def meanwhile(*a, **k):
        setattr(obj, name, real)
        got["stop"] = r.rig.core.command("ALL_STOP", {})
        time.sleep(0.3)                                    # 정지 순서 스레드가 '공정 진행 중' 을 먼저 본다(아직 시작 전)
        return real(*a, **k)
    args = {"PROCESS_START": {"row": MAIN_ROW}, "HEATER_ON": {"value": 60.0},
            "MANUAL_BLOCK": {"block": {"type": "gas_intro", "params": {"ar": True, "ar_flow": 20.0}}}}[kind]

    def go():
        setattr(obj, name, meanwhile)
        got["r"] = r.rig.core.command(kind, args)
    r.on(5, go)
    r.run(60)
    assert got["stop"].ok
    assert (got["r"].ok, got["r"].reason) == (False, "START_CANCELLED"), got["r"]
    assert p.state in ("IDLE", "LOADED") and not p.manual
    assert not any(_coils(r, PROC_COILS).values()) and r.plc.coils[A["heater_run"]] is False
    assert not any(r.rig.sims["mfc"].on)


# ───────────────────────── G34. 확인창에서 본 레시피가 아니면 시작하지 않는다 ─────────────────────────
@pytest.mark.parametrize("loaded,args,ok", [
    ("T1", {}, True),
    ("T1", {"name": "A", "updatedAt": "T1"}, True),
    ("T1", {"name": "B", "updatedAt": "T1"}, False),
    ("T1", {"name": "A", "updatedAt": "T0"}, False),
    ("T1", {"name": "A", "updatedAt": ""}, False),
    (None, {"name": "A", "updatedAt": ""}, True),
    (None, {"name": "A", "updatedAt": "T1"}, False),
])
def test_g34_recipe_start_checks_the_recipe_seen_on_screen(tmp_path, loaded, args, ok):
    r = R(tmp_path, dict(FAST))
    load = {"name": "A", "rows": [MAIN_ROW]}
    if loaded:
        load.update(id="r-1", updatedAt=loaded)
    seen = {}
    r.on(3, r.cmd("RECIPE_LOAD", load))
    r.on(5, lambda: seen.update(st=dict(r.rig.hub.last_state["data"]["recipe"])))
    r.on(6, r.cmd("RECIPE_START", args))
    r.run(28)
    assert r.results[0].ok, r.results
    assert seen["st"]["name"] == "A" and seen["st"]["updatedAt"] == loaded
    res = r.results[-1]
    assert res.ok is ok, res
    if not ok:
        assert res.reason == "RECIPE_STALE" and res.detail
        assert not r.ev("run_start") and r.rig.process.state == "LOADED"


# ───────────────────────── ALL STOP 의 Filament 끄기(H 표를 만들다 찾은 것) ─────────────────────────
@pytest.mark.parametrize("how", ["process", "manual"])
@pytest.mark.parametrize("dev,kind", [("plc", "disconnect"), ("mfc", "disconnect")])
def test_all_stop_turns_filament_off_even_when_another_step_fails(tmp_path, how, dev, kind):
    """ALL STOP 의 Filament 끄기만 '앞 단계가 실패하면 건너뜀'이라, PLC·MFC 가 끊긴 때 누르면 켜진 채 남았다."""
    r = R(tmp_path, dict(FAST, IG_ENABLED=True))
    if how == "process":
        _start_blocks(r, [_blk("base_wait", target_torr=1e-9), _blk("wait", sec=5)])
    else:
        r.on(3, r.cmd("IG_FILAMENT", {"on": True}))
    lit = {}
    r.on(29, lambda: (lit.update(v=r.rig.sims["ig"].filament), _fault(r, dev, kind, 40)))
    r.on(31, r.cmd("ALL_STOP"))
    r.run(150)
    assert lit["v"] is True
    assert r.rig.sims["ig"].filament is False


# ───────────────────────── H 표(test_fault_matrix)에서 찾은 것 ─────────────────────────
H_CFG = dict(FAST, RFPULSE_ENABLED=True, IG_ENABLED=True, GAS_STABILIZE_SEC=5.0, DC_RAMP_STEP_A=0.05, RF_RAMP_STEP_W=20.0,
             RF_RAMP_DOWN_STEP_COUNTS=100, RF_REFP_ABORT_THRESHOLD=10.0, RF_CAL_GAIN=1.0, RF_CAL_OFFSET=0.0)


def _powered(r, supply):
    """MAIN 60 s 공정 — 파워는 DC·RF·RF Pulse 중 하나."""
    _start_blocks(r, FM.BLOCKS[{"rfpulse": "rfp"}.get(supply, supply)][:-1] + [_blk("main", sec=60)])


def _on(r, supply):
    return r.rig.sims[supply].out


def _watch_power(r, supply):
    """켜짐이 바뀐 (시각, 값) — 0.05 s 마다."""
    log, run = [], [True]

    def loop():
        while run[0]:
            v = bool(_on(r, supply))
            if not log or log[-1][1] != v:
                log.append((r.c.monotonic(), v))
            r.c.wait_until(r.c.monotonic() + 0.05)
    r.c.start_thread(loop, "watch-power")
    return log, run


@pytest.mark.parametrize("dev,kind", [(None, None), ("plc", "no_response"), ("mfc", "disconnect")])
@pytest.mark.parametrize("supply", ["dc", "rfpulse"])
def test_h_all_stop_turns_power_off_at_once(tmp_path, supply, dev, kind):
    """ALL STOP 의 DC·RF Pulse 끄기는 앞 단계(PLC·MFC)를 기다리지 않는다 — RF Pulse 는 5.5 s(MFC 끊김이면 14 s) 켜져 있었다."""
    r = R(tmp_path, H_CFG)
    _powered(r, supply)
    log, run = _watch_power(r, supply)
    out = {}

    def press():
        if dev:
            _fault(r, dev, kind, 20)
        out["t"] = r.c.monotonic()
        r.rig.core.command("ALL_STOP", {})
    r.when(lambda: _main(r) and _on(r, supply), press)
    r.on(140, lambda: run.__setitem__(0, False))
    r.run(145)
    off = [t for t, v in log if not v and t >= out["t"]]
    assert off and off[0] - out["t"] <= 0.5, (out, log)
    assert log[-1][1] is False


@pytest.mark.parametrize("after", [0.1, 0.4, 0.8, 1.2])
@pytest.mark.parametrize("how", ["ALL_STOP", "output_off", "PROCESS_STOP"])
def test_h_stop_during_rfpulse_start_never_turns_on(tmp_path, how, after):
    """RF Pulse 켜기 순서(약 1.5 s) 중에 정지 — ALL STOP 의 RF Pulse 끄기는 맨 끝이라 그 사이에 켜졌다."""
    r = R(tmp_path, H_CFG)
    _powered(r, "rfpulse")
    log, run = _watch_power(r, "rfpulse")

    def press():
        r.c.wait_until(r.c.monotonic() + after)
        if how == "output_off":
            r.rig.safety.output_off("시험")
        else:
            r.rig.core.command(how, {})
    orig = r.rig.process.on_event

    def on_event(e):
        if e.kind == "state" and r.rig.process.state == "POWER_WAIT":
            r.c.start_thread(press, "press")
        orig(e)
    r.rig.process.on_event = on_event
    r.on(90, lambda: run.__setitem__(0, False))
    r.run(95)
    assert [v for _, v in log] == [False], log


@pytest.mark.parametrize("how", ["ALL_STOP", "output_off"])
@pytest.mark.parametrize("after", [0.1, 0.45, 0.6, 1.1])
def test_h_rf_ramp_down_does_not_raise_power_after_all_stop(tmp_path, how, after):
    """STOP 의 RF 램프다운(0.5 s 마다 한 단계) 중에 ALL STOP — 남은 램프다운 단계가 0 뒤에 D00040 을 다시 올렸다."""
    r = R(tmp_path, H_CFG)
    _powered(r, "rf")
    seen, out = [], {}
    orig = r.plc.respond

    def respond(data, now):
        ans = orig(data, now)
        v = r.plc.regs[A["rf_dac"]]
        if not seen or seen[-1][1] != v:
            seen.append((r.c.monotonic(), v))
            if out.get("stop") and "ramp" not in out and v < out["stop"]:
                out["ramp"] = v
                r.c.start_thread(press, "press")
        return ans

    def press():
        r.c.wait_until(r.c.monotonic() + after)
        out["t"] = r.c.monotonic()
        r.rig.safety.output_off("시험") if how == "output_off" else r.rig.core.command("ALL_STOP", {})
    r.plc.respond = respond
    r.when(lambda: _main(r), lambda: (out.update(stop=r.plc.regs[A["rf_dac"]]), r.rig.core.command("PROCESS_STOP", {})))
    r.run(120)
    vals = [v for t, v in seen if t >= out["t"]]
    zero = vals.index(0)
    assert out["ramp"] > 0 and not any(vals[zero:]), (out, seen)


@pytest.mark.parametrize("after", [0.1, 0.6, 2.0, 5.0])
def test_h_all_stop_while_filament_is_lighting(tmp_path, after):
    """화면에서 Filament 를 켠 직후(켜짐이 읽히기 전)의 ALL STOP — 꺼진 것으로 보고 끄기를 건너뛰어 켜진 채 남았다."""
    r = R(tmp_path, H_CFG)

    def go():
        r.rig.core.command("IG_FILAMENT", {"on": True})
        r.c.wait_until(r.c.monotonic() + after)
        r.rig.core.command("ALL_STOP", {})
    r.on(5, lambda: r.c.start_thread(go, "press"))
    r.run(90)
    assert r.rig.sims["ig"].filament is False


def test_h_heater_off_keeps_process_flow_on(tmp_path):
    """히터가 자기 가스를 그만둘 때 멈추는 것은 자기 채널의 켜기뿐 — 다른 채널의 유량 켜기는 그대로 나간다."""
    r = R(tmp_path, H_CFG)
    m, sim = r.rig.mfc, r.rig.sims["mfc"]
    r.on(5, lambda: (m.set_channel(1, True), m.set_channel(2, True), m.cancel_start([1])))
    r.run(20)
    assert sim.on[:2] == [False, True]


@pytest.mark.parametrize("how", ["ALL_STOP", "output_off"])
def test_h_filament_on_waiting_for_relight_time_is_dropped(tmp_path, how):
    """껐다 바로 켠 Filament 는 재점등 금지 시간만큼 기다린다 — 그 사이 정지했으면 시간이 지나도 켜지 않는다(꺼짐이 읽힌 뒤면 ALL STOP 이
    끄기를 건너뛰어, 기다리던 켜기가 정지 뒤에 나갔다)."""
    r = R(tmp_path, dict(H_CFG, IG_RELIGHT_LOCKOUT_SEC=40.0))
    ig = r.rig.sims["ig"]
    lit, orig, out = [], ig.respond, {}

    def respond(data, now):
        if data == b"A":
            lit.append(r.c.monotonic())
        return orig(data, now)
    ig.respond = respond
    r.on(5, r.cmd("IG_FILAMENT", {"on": True}))
    r.on(20, r.cmd("IG_FILAMENT", {"on": False}))
    r.on(22, r.cmd("IG_FILAMENT", {"on": True}))
    r.on(40, lambda: (out.update(t=r.c.monotonic(), n=len(lit), read=r.rig.ig.last.filament),
                      r.rig.safety.output_off("시험") if how == "output_off" else r.rig.core.command("ALL_STOP", {})))
    r.run(120)
    assert out["read"] is False and out["n"] == 1              # 꺼짐이 읽힌 뒤이고, 두 번째 켜기는 아직 기다리는 중
    assert len(lit) == 1, (out, lit)
    assert ig.filament is False


@pytest.mark.parametrize("how", ["ALL_STOP", "output_off", "PROCESS_STOP"])
def test_h_rf_stop_between_enable_and_value(tmp_path, how):
    """RF 첫 켜기는 M00200(출력 허용)과 D00040(값)을 한 요청에서 차례로 쓴다 — 그 사이에 정지했으면 값은 쓰지 않는다."""
    r = R(tmp_path, H_CFG)
    vals, out, orig = [], {}, r.plc.respond

    def respond(data, now):
        ans = orig(data, now)
        if r.plc.coils[A["rf_dac_enable"]] and "t" not in out:
            out["t"], out["v"] = r.c.monotonic(), r.plc.regs[A["rf_dac"]]
            r.rig.safety.output_off("시험") if how == "output_off" else r.rig.core.command(how, {})
        vals.append(r.plc.regs[A["rf_dac"]])
        return ans
    r.plc.respond = respond
    _powered(r, "rf")
    r.run(70)
    assert out["v"] == 0 and max(vals) == 0, (out, max(vals))
    assert not r.plc.coils[A["rf_dac_enable"]]


@pytest.mark.parametrize("how", ["ALL_STOP", "output_off", "PROCESS_STOP", "HEATER_OFF"])
def test_h_flow_on_waiting_for_its_turn_is_not_sent_after_stop(tmp_path, how):
    """유량 켜기(L0)가 명령 간격을 기다리는 동안 정지 — 기다린 뒤 보내기 직전에 다시 보지 않아 정지 뒤에 유량이 켜졌다.
    HEATER_OFF 는 히터가 가스를 준비하던 중."""
    r = R(tmp_path, H_CFG)
    m = r.rig.mfc
    out, sent = {}, []
    orig_gap, orig_send = m._wait_gap, m._send

    def send(session, cmd, *a):
        out["cmd"] = cmd
        orig_send(session, cmd, *a)
        if cmd.startswith("L0") and "1" in cmd[2:]:
            sent.append((r.c.monotonic(), cmd))

    def gap():
        if out.get("cmd", "").startswith("L0") and "1" in out["cmd"][2:] and "t" not in out:
            out["t"] = r.c.monotonic()
            r.rig.safety.output_off("시험") if how == "output_off" else r.rig.core.command(how, {})
        orig_gap()
    m._send, m._wait_gap = send, gap
    if how == "HEATER_OFF":
        r.on(3, r.cmd("HEATER_ON", {"value": 60.0, "use_ar": True, "ar_flow": 20.0, "wp_mtorr": 5.0}))
    else:
        _powered(r, "dc")
    r.run(60)
    assert "t" in out and sent == [], (out, sent)
    assert not any(r.rig.sims["mfc"].on)


def test_h_valve_open_waiting_in_line_is_dropped_by_stop(tmp_path):
    """PLC 가 바빠 줄 서 있던 가스 밸브 열기 — STOP 뒤에 실행되지 않는다(밸브 닫기는 정지 순서의 맨 끝이라 그 사이에 열렸다)."""
    r = R(tmp_path, H_CFG)
    opened, out = [], {}
    orig, orig_event = r.plc.respond, r.rig.process.on_event

    def respond(data, now):
        ans = orig(data, now)
        if r.plc.coils[A["ar_valve"]]:
            opened.append(r.c.monotonic())
        return ans

    def on_event(e):
        if e.kind == "state" and r.rig.process.state == "GAS_INTRO":     # 밸브 열기를 내기 직전 — PLC worker 를 3 s 붙잡는다
            r.rig.workers["plc"].submit(Request("safety", lambda s: s.clock.wait_until(s.clock.monotonic() + 3.0), name="block",
                                                exec_timeout_s=4.0))
            out["t"] = r.c.monotonic()
        orig_event(e)
    r.plc.respond, r.rig.process.on_event = respond, on_event
    _powered(r, "dc")
    r.when(lambda: "t" in out and r.c.monotonic() >= out["t"] + 1.0, r.cmd("PROCESS_STOP"))
    r.run(60)
    assert "t" in out and opened == [], (out, opened[:3])
