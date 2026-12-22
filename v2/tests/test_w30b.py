"""W-30 보완 — 전수 점검(시뮬레이터 638가지 중 158가지에서 출력이 남음)에서 나온 항목의 재현 시험.
가상 시계·시뮬레이터만(실제 포트·네트워크 없음).

원칙: "마지막 명령이 끄기면, 통신이 끊겼다 돌아와도 결국 꺼지고 다시 켜지지 않는다."
원인 셋 — (가) PLC 끊김 중의 끄기 쓰기가 버려지고 다시 보내지지 않음, (나) 끄기가 이미 예약된 켜기 절차를 취소하지 않음,
(다) Ion Gauge Filament 끄기를 한 번만 보냄.

시험 이름의 a1·b3·c10 … 은 요청 항목 번호(A 1~2, B 3~9, C 10~17, D 18~20, E 21~26, F 27~30, G 31~34).
"""
import threading

import pytest

from v2.chk.sim.plc_sim import A
from v2.common.worker import Request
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


def test_a2_button_on_queued_before_off_is_dropped():
    r = Rig()
    r.second(1)
    _block(r, 0.3)
    r.d.set_button("ms", True, by="process")
    r.d.coils_off(["ms"])
    r.second(3)
    assert r.sim.coils[A["ms"]] is False, "끄기 뒤에 묵은 켜기가 실행됨"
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


@pytest.mark.parametrize("gap", [0.0, 0.1, 0.3, 0.6])
def test_b7_onoff_verify_resend_does_not_undo_flow_off(gap):
    r = _mfc_rig()
    r.d.set_channel(1, True)
    r.c.wait_until(r.c.monotonic() + gap)
    r.d.all_flow_off()
    r.c.wait_until(r.c.monotonic() + 30.0)
    assert r.sim.on[0] is False, f"앞 절차의 L0 재전송이 유량 OFF 를 되돌림(간격 {gap})"
    r.done()


def test_b9_parse_r69_ignores_other_replies():
    from v2.chk.drivers.mfc import parse_r69
    assert parse_r69("L01000") == "1000"                         # 실측 형식
    assert parse_r69("L1100") == "1100"
    assert parse_r69("V+100.0") == ""                            # 늦은 밸브 응답 — R69 응답이 아니다
    assert parse_r69("Q5+014.00") == ""
    assert parse_r69("1010") == ""
