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
