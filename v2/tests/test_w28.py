"""W-28 끄기 보장 — 가상 시계·시뮬레이터만(실제 포트·네트워크 없음).

G  PLC 끊김으로 중단한 뒤 정지 순서 도중 링크가 돌아와도 S10(RF DAC 0·허용 OFF·셔터·가스 밸브·히터)이 IDLE·ABORTED 가 되면 한 번 돈다
H  파워 끄기 블록(DC·RF Pulse)은 OFF 가 확인된 뒤에만 dc_on·rfp_on 을 내린다 — 확인 전에는 정지 순서 4·5 단계와 S30·S34C 가 그대로
I  RF Pulse 안전 OFF 가 확인되지 않으면 DC 처럼 간격을 두고 다시 끈다(확인되거나 새 공정이 RF Pulse 를 켤 때까지), 상태가 바뀔 때마다 사건
J  S39B(베이스 대기 중 IG 끊김)로 중단한 뒤 IG 가 돌아오면 공정이 없을 때 Filament OFF + IG_RECOVERED_SAFE.
   run_end 때 Filament OFF 가 확인되지 않았으면 소유를 버리지 않고 남긴 출력으로 옮긴다
K  HEATER_STOP·HEATER_RECIPE_STOP 은 PLC 가 끊겨도 받는다 — 레시피는 바로 멈추고 RUN=0 은 복구 때 보류 쓰기로
"""
import pytest

from v2.chk import commands as C
from v2.chk import params as P
from v2.chk.sim.plc_sim import A
from v2.tests.test_process_engine import FAST, R, SHORT

FASTER = dict(FAST, RF_RAMP_STEP_W=20.0, RF_RAMP_DOWN_STEP_COUNTS=400, RF_REFP_ABORT_THRESHOLD=10.0,
              RF_CAL_GAIN=1.0, RF_CAL_OFFSET=0.0)
RF_ROW = dict(SHORT, process_time=3.0, use_dc=False, use_rf=True, rf_power=100.0)
RFP_ROW = dict(SHORT, process_time=3.0, use_dc=False, use_rf_pulse=True, rf_pulse_power=100.0, rf_pulse_freq=10.0,
               rf_pulse_duty=50, gun1=True)
GAS = {"type": "gas_intro", "params": {"ar": True, "ar_flow": 20.0}}
B = lambda t, **p: {"type": t, "params": p}


def _sev(r, **kw):
    return [e for e in r.rig.events if type(e).__name__ == "SafetyEvent" and all(getattr(e, k) == v for k, v in kw.items())]


def _dev_ev(r, cls, kind=None):
    return [e for e in r.rig.events if type(e).__name__ == cls and (kind is None or e.kind == kind)]


def _ends(r):
    return [(e.data["status"], e.data["reason"]) for e in r.ev("run_end")]


def _hub_codes(r):
    return [m["data"]["code"] for m in r.rig.hub.recent if m["type"] == "event"]


# ───────────────────────── G. S10 — 정지 순서 중 PLC 복구 ─────────────────────────
def _plc_drop_during_stop(tmp_path, n=200):
    """MAIN 에서 PLC 끊김 10 s → S6(10 s) 중단. MFC 가 정지 순서 중 10 s 무응답이라 유량 끄기 확인이 길어져
    PLC 링크는 정지 순서 도중(STOPPING)에 돌아온다."""
    r = R(tmp_path, dict(FASTER))
    box = {"seen": []}

    def hook(t):
        p = r.rig.process
        if "t" not in box and p.state == "MAIN":
            box["t"] = r.c.monotonic()
            r.rig.sims["plc"].add_fault("disconnect", box["t"], box["t"] + 10.0)
            r.rig.sims["mfc"].add_fault("no_response", box["t"] + 9.5, box["t"] + 19.5)
        if "t" in box and r.rig.plc.link_up:
            box["seen"].append(p.state)
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"row": RF_ROW}))
    r.run(n)
    return r, box


def test_g_s10_runs_when_plc_returns_during_stop_sequence(tmp_path):
    r, box = _plc_drop_during_stop(tmp_path)
    assert _ends(r) == [("error", "PLC_COMM_LOST")]
    assert "STOPPING" in box["seen"], box["seen"][:5]               # 링크가 정지 순서 도중에 돌아왔다(시나리오 확인)
    plc = r.rig.sims["plc"]
    assert plc.regs[A["rf_dac"]] == 0 and not plc.coils[A["rf_dac_enable"]]
    assert not any(plc.coils[A[k]] for k in ("ms", "s1", "s2", "ar_valve", "o2_valve"))
    fired = _sev(r, kind="fired", rule="S10")
    assert len(fired) == 1, fired                                   # 한 번만
    assert r.rig.process.comm_aborted is False
    assert "PLC_RECOVERED_SAFE" in _hub_codes(r)


def test_g_s10_unchanged_when_plc_returns_after_stop(tmp_path):
    """기존 경로(W-25 A3) — 링크가 공정이 끝난 뒤 돌아오면 그 이벤트에서 S10 한 번(두 번 돌지 않음)."""
    r = R(tmp_path, dict(FASTER))
    box = {}

    def hook(t):
        if "t" not in box and r.rig.process.state == "MAIN":
            box["t"] = r.c.monotonic()
            r.rig.sims["plc"].add_fault("disconnect", box["t"], box["t"] + 40.0)
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"row": RF_ROW}))
    r.run(190)
    assert len(_sev(r, kind="fired", rule="S10")) == 1
    plc = r.rig.sims["plc"]
    assert plc.regs[A["rf_dac"]] == 0 and not plc.coils[A["rf_dac_enable"]] and not plc.coils[A["ms"]]


# ───────────────────────── H. 파워 끄기 블록 — 확인 뒤에만 플래그를 내린다 ─────────────────────────
DC_BLOCKS = [GAS, B("power_on", dc_power=100.0), B("wait", sec=5), B("power_off", dc=True), B("wait", sec=60)]


def _dc_block_run(tmp_path, down, stop_after=None, n=90):
    """DC 를 켠 뒤 첫 대기 3.5 s 째부터 DC 가 down 초 무응답 — 파워 끄기 블록의 OUTP OFF 가 닿지 않는다."""
    r = R(tmp_path, dict(FAST))
    box = {"flags": []}

    def hook(t):
        p = r.rig.process
        if "w" not in box and p.state == "WAIT":
            box["w"] = r.c.monotonic()
        if "w" in box and "t" not in box and r.c.monotonic() >= box["w"] + 3.5:
            box["t"] = r.c.monotonic()
            r.rig.sims["dc"].add_fault("no_response", box["t"], box["t"] + down)
        if "t" in box:
            box["flags"].append((p.state, p.dc_on, r.rig.sims["dc"].out))
        if stop_after and "t" in box and "s" not in box and r.c.monotonic() >= box["t"] + stop_after:
            box["s"] = r.rig.core.command("PROCESS_STOP", {})
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"blocks": DC_BLOCKS}))
    r.run(n)
    return r, box


def test_h_dc_power_off_block_keeps_flag_until_off_confirmed(tmp_path):
    r, box = _dc_block_run(tmp_path, down=8.0, stop_after=4.0)
    # 파워 끄기 블록 뒤 DC 출력이 아직 켜진 동안 dc_on 은 내려가지 않는다
    assert any(st == "WAIT" and sim_out and dc_on for st, dc_on, sim_out in box["flags"]), box["flags"][:8]
    assert not any(sim_out and not dc_on for st, dc_on, sim_out in box["flags"] if st in ("POWER_OFF", "WAIT"))
    steps = [e for e in _sev(r, kind="step", rule="stop") if e.code == "DC_SAFE_OFF"]
    assert steps and "조건 아님" not in steps[0].detail, [e.detail for e in steps]     # 정지 순서 4단계가 돈다
    warn = [e for e in r.ev("warn") if e.code == "DC_OFF_UNCONFIRMED"]
    assert warn and "dc_on" not in warn[0].detail                                       # 사람이 읽는 경고 한 번
    assert r.rig.sims["dc"].out is False and r.rig.process.dc_on is False               # 결국 꺼지고 플래그도 내려감


def test_h_dc_unresponsive_after_power_off_block_still_aborts_s30(tmp_path):
    r, box = _dc_block_run(tmp_path, down=30.0)
    assert _ends(r) == [("error", "DC_COMM_LOST")], _ends(r)       # S30 이 꺼짐 확인 전까지 살아 있다
    assert _sev(r, kind="fired", rule="S30")


def test_h_dc_power_off_block_confirmed_clears_flag(tmp_path):
    """정상 — OFF 가 확인되면 다음 1초 안에 dc_on 이 내려가고, 그 뒤 STOP 의 4단계는 maybe_on 도 없어 건너뛴다."""
    r = R(tmp_path, dict(FAST))
    box = {}

    def hook(t):
        p = r.rig.process
        if "off" not in box and p.state == "POWER_OFF":
            box["off"] = t.seq
        if "off" in box and t.seq == box["off"] + 3:
            box["flag"] = (p.dc_on, r.rig.dc.maybe_on)
            box["stop"] = r.rig.core.command("PROCESS_STOP", {})
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"blocks": DC_BLOCKS}))
    r.run(70)
    assert box["flag"] == (False, False)
    assert not [e for e in r.ev("warn") if e.code == "DC_OFF_UNCONFIRMED"]


def test_h_stop_steps_condition_uses_row_flag_or_driver(tmp_path):
    """4·5 단계 조건 = 행이 그 장비를 씀 OR 출력 명령 플래그 OR 드라이버 maybe_on."""
    r = R(tmp_path, dict(FAST, RFPULSE_ENABLED=True))
    s, p = r.rig.safety, r.rig.process
    cond = lambda no: next(x for x in s.stop_steps() if x.no == no).when()
    assert (cond(4), cond(5)) == (False, False)
    r.rig.dc.maybe_on = True
    assert cond(4) is True and cond(5) is False
    r.rig.dc.maybe_on = False
    r.rig.rfp.maybe_on = True
    assert cond(5) is True
    r.rig.rfp.maybe_on = False
    p.rfp_on = True
    assert cond(5) is True


def test_h_rfp_power_off_block_keeps_flag_until_off_confirmed(tmp_path):
    bl = [GAS, B("power_on", rfp_power=100.0, rfp_freq_khz=0.01, rfp_duty=50), B("wait", sec=5), B("power_off", rfpulse=True),
          B("wait", sec=40)]
    r = R(tmp_path, dict(FAST, RFPULSE_ENABLED=True))
    box = {"flags": []}

    def hook(t):
        p = r.rig.process
        if "w" not in box and p.state == "WAIT":
            box["w"] = r.c.monotonic()
        if "w" in box and "t" not in box and r.c.monotonic() >= box["w"] + 3.5:
            box["t"] = r.c.monotonic()
            r.rig.sims["rfpulse"].add_fault("no_response", box["t"], box["t"] + 6.0)
        if "t" in box:
            box["flags"].append((p.state, p.rfp_on, r.rig.sims["rfpulse"].out))
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"blocks": bl}))
    r.run(80)
    assert "t" in box, "RF Pulse 를 켜지 못함"
    assert not any(sim_out and not rfp_on for st, rfp_on, sim_out in box["flags"] if st in ("POWER_OFF", "WAIT"))
    assert r.rig.sims["rfpulse"].out is False and r.rig.process.rfp_on is False
    assert [e for e in r.ev("warn") if e.code == "RFP_OFF_UNCONFIRMED"]


# ───────────────────────── I. RF Pulse 안전 OFF 재시도 ─────────────────────────
def test_i_rfpulse_safe_off_retries_until_confirmed(tmp_path):
    """MAIN 에서 STOP — 그 순간 RF Pulse 가 9 s 무응답(끊김 중단 10 s 보다 짧게). 첫 OFF 는 확인되지 않고,
    통신이 돌아오면 재시도로 꺼진다(예전에는 3 s 한 번뿐이라 켜진 채 남았다)."""
    r = R(tmp_path, dict(FAST, RFPULSE_ENABLED=True))
    box = {}

    def hook(t):
        if "t" not in box and r.rig.process.state == "MAIN" and r.rig.sims["rfpulse"].out:
            box["t"] = r.c.monotonic()
            r.rig.sims["rfpulse"].add_fault("no_response", box["t"], box["t"] + 9.0)
            box["n"] = len(r.rig.events)                                # 앞의 PRE_CLEAN RF Pulse OFF 확인은 빼고 본다
            box["stop"] = r.rig.core.command("PROCESS_STOP", {})
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"row": RFP_ROW}))
    r.run(170)
    assert "t" in box and box["stop"].ok
    rfp = r.rig.sims["rfpulse"]
    assert rfp.out is False, "RF Pulse 가 켜진 채 남음"
    after = [e for e in list(r.rig.events)[box["n"]:] if type(e).__name__ == "RfpEvent"]
    kinds = [e.kind for e in after if e.kind in ("off_unconfirmed", "off_retry", "off_confirmed")]
    assert kinds[0] == "off_unconfirmed" and kinds[-1] == "off_confirmed", kinds
    assert kinds.count("off_unconfirmed") == 1                     # 상태가 바뀔 때만(재시도마다 같은 경고를 반복하지 않음)
    assert r.rig.rfp.maybe_on is False
    conf = [e for e in _dev_ev(r, "RfpEvent", "off_confirmed")][-1]
    assert "미확인" in conf.detail


def test_i_rfpulse_retry_stops_when_rfpulse_is_turned_on_again(tmp_path):
    """재시도를 기다리는 동안 새로 켜면(새 공정이 주인) 재시도는 끄지 않는다 + 사건."""
    r = R(tmp_path, dict(FAST, RFPULSE_ENABLED=True, RFPULSE_OFF_RETRY_SEC=15.0))
    d = r.rig.rfp
    r.on(3, lambda: d.start(100.0, 10, 50))
    r.on(10, lambda: (r.rig.sims["rfpulse"].add_fault("no_response", r.c.monotonic(), r.c.monotonic() + 6.0),
                      d.rf_off_confirmed()))
    r.on(20, lambda: d.start(100.0, 10, 50))
    r.run(60)
    assert r.rig.sims["rfpulse"].out is True                         # 다시 켠 출력을 재시도가 끄지 않았다
    kinds = [e.kind for e in _dev_ev(r, "RfpEvent") if e.kind.startswith("off_")]
    assert kinds[:1] == ["off_unconfirmed"] and "off_retry_stop" in kinds, kinds


def test_i_new_params_defaults():
    by = P.by_key()
    a, b = by["RFPULSE_OFF_RETRY_SEC"], by["RFPULSE_OFF_DEADLINE_SEC"]
    assert (a.default, a.min, a.max) == (5.0, 1.0, 600.0)
    assert (b.default, b.min, b.max) == (3.0, 1.0, 30.0)


# ───────────────────────── J. IG Filament — S39B 뒤 ─────────────────────────
def _ig_drop_run(tmp_path, down, n):
    r = R(tmp_path, {"IG_ENABLED": True})
    box = {}

    def hook(t):
        p, ig = r.rig.process, r.rig.sims["ig"]
        if "t" not in box and p.filament_by_process and ig.filament and ig.emission:
            box["t"] = r.c.monotonic()
            ig.add_fault("disconnect", box["t"], box["t"] + down)
        if "t" in box and "end" not in box and p.state in ("ABORTED", "IDLE") and r.ev("run_end"):
            box["end"] = (dict(p.left), p.filament_by_process)
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"blocks": [B("base_wait", target_torr=1e-9), B("wait", sec=2)]}))
    r.run(n)
    return r, box


def test_j_ig_filament_off_after_s39b_when_ig_returns(tmp_path):
    r, box = _ig_drop_run(tmp_path, down=75.0, n=170)
    assert _ends(r) == [("error", "IG_COMM_LOST")]
    assert r.rig.sims["ig"].filament is False, "IG 가 돌아온 뒤에도 Filament 가 켜진 채"
    assert "IG_RECOVERED_SAFE" in _hub_codes(r)
    rel = [e for e in r.rig.safety.engine.events if e.code == "IG_RECOVERED_SAFE"]
    assert rel and rel[0].rule == "S39B"
    assert r.rig.process.ig_comm_aborted is False
    assert "filament" in box["end"][0]                                # run_end 때 끄기 확인 전 — 남긴 출력으로 옮김
    assert not r.rig.process.left_on("filament")                      # 지금은 꺼짐(남긴 출력도 실제로 꺼진 것으로 본다)


def test_j_recovery_skipped_while_process_running(tmp_path):
    """IG 복구 때 새 공정이 진행 중이면 Filament 를 끄지 않는다(새 공정이 주인) — 다음 기회로 넘기지도 않는다."""
    r = R(tmp_path, {"IG_ENABLED": True})
    p = r.rig.process
    r.on(3, r.cmd("PROCESS_START", {"blocks": [B("wait", sec=30)]}))
    r.on(5, lambda: setattr(p, "ig_comm_aborted", True))
    r.run(12)
    assert p.ig_comm_aborted is False
    notes = [n for n in r.rig.safety.notifications if n["code"] == "IG_RECOVERED_SAFE"]
    assert notes and "생략" in notes[0]["detail"]


def test_j_stop_without_ig_confirmation_keeps_filament_as_left_output(tmp_path):
    """STOP 순간 IG 가 무응답(끄기 확인 불가) — run_end 뒤에도 소유를 버리지 않고 남긴 출력(filament)으로."""
    r = R(tmp_path, {"IG_ENABLED": True})
    box = {}

    def hook(t):
        p, ig = r.rig.process, r.rig.sims["ig"]
        if "t" not in box and p.filament_by_process and ig.filament and ig.emission:
            box["t"] = r.c.monotonic()
            ig.add_fault("no_response", box["t"], box["t"] + 40.0)
            r.rig.core.command("PROCESS_STOP", {})
        if "t" in box and "end" not in box and r.ev("run_end"):
            box["end"] = dict(p.left)
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"blocks": [B("base_wait", target_torr=1e-9), B("wait", sec=2)]}))
    r.run(40)
    assert _ends(r) == [("aborted", "USER_STOP")]
    assert box["end"].get("filament") is True


# ───────────────────────── K. 히터 정지 — PLC 끊김 중 ─────────────────────────
def _heater_recipe_plc_down(tmp_path):
    r = R(tmp_path, dict(FAST))
    out = {}
    r.on(3, r.cmd("HEATER_RECIPE_RUN", {"name": "h", "steps": [{"target_c": 60, "ramp_c_per_min": 6, "soak_min": 30}]}))

    def drop():
        now = r.c.monotonic()
        r.rig.sims["plc"].add_fault("disconnect", now, now + 6.0)
    r.on(12, drop)
    r.when(lambda: not r.rig.plc.link_up and "rs" not in out,
           lambda: out.update(rs=r.rig.core.command("HEATER_RECIPE_STOP", {}), hs=r.rig.core.command("HEATER_STOP", {}),
                              running=r.rig.heater.recipe_running, pend=r.rig.plc._pending_heater_off,
                              on=r.rig.core.command("HEATER_ON", {"value": 40.0})))
    r.run(40)
    return r, out


def test_k_heater_stop_accepted_while_plc_down(tmp_path):
    r, out = _heater_recipe_plc_down(tmp_path)
    assert out, "PLC 끊김을 보지 못함"
    for k in ("rs", "hs"):
        assert out[k].ok, out[k]
        assert out[k].detail == "PLC 끊김. 복구되면 히터를 끔"
    assert out["running"] is False                                   # 레시피는 바로 멈춘다
    assert out["pend"] is True                                       # RUN=0 은 보류(복구 때 쓰기)
    assert out["on"].reason == "LINK_DOWN"                           # 다른 히터 명령은 그대로 PLC 통신 필요
    plc = r.rig.sims["plc"]
    assert plc.coils[A["heater_run"]] is False                       # 복구 뒤 RUN=0
    assert r.rig.plc._pending_heater_off is False


def test_k_command_table_drops_plc_link_for_heater_stops():
    by = C.by_kind()
    assert "PLC_LINK_UP" not in by["HEATER_STOP"].requires and "PLC_LINK_UP" not in by["HEATER_RECIPE_STOP"].requires
    assert "PLC_LINK_UP" in by["HEATER_ON"].requires and "PLC_LINK_UP" in by["HEATER_OFF"].requires
