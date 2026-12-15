"""v1 tests/test_heater_settle.py (d)(e) → v2 이식. 셔터 전 히터 정착 확인(HEATER_SETTLE). 가상 시계·시뮬레이터만.

v1 → v2
- (d) test_d_timeout_abort_stops_process
    → test_d_timeout_abort_unit(처리기 단위, PV 594.8 그대로) + test_d_timeout_abort_stops_process(시험대, 설정값 경로)
    · 블록 파라미터 fail_action 경로: test_heater_cascade_engine.py::test_settle_block_over_max[abort]
- (e) test_e_fault_aborts
    → test_e_fault_aborts_unit(처리기 단위 — 문구) + test_e_fault_aborts_rig(시험대, PLC 시뮬 과온 래치)

v1 과 다른 점(의도·문서)
- v1 상한 0.6 s 는 실제 시간이라 짧게 둔 것(v1 모듈 docstring). v2 는 가상 시계라 20 s — 결과(다음 스텝 없음·중단 1번·
  action abort)는 같다. HEATER_SHUTTER_SETTLE_* 기본값은 v1 config_user.json 운전값(params.py 머리말).
- v1 heater_settle_failed 신호·_abort_with_error 글 → v2 ProcEvent warn HEATER_SETTLE_FAILED(data.action·reason)·run_end reason.
- (e) 시험대에서는 S16(heater.fault → HEATER_FAULT 중단, safety.py _heater_fault_acts)이 250 ms 폴링으로 먼저 잡을 수 있다 —
  어느 쪽이든 중단 사유는 HEATER_FAULT 이고 정착 실패 이벤트는 없다. 처리기 문구는 단위 시험에서 본다.
"""
from types import SimpleNamespace

import pytest

from v2.chk.process_steps import ProcessStep, _Cur
from v2.chk.safety import View
from v2.chk.sim.plc_sim import A
from v2.tests.test_heater_cascade_engine import _rig, _run
from v2.tests.test_v1_parity_flow import T0, _engine

pytestmark = pytest.mark.cascade
CASC = {"active": True, "state": "running", "engaged": True, "final": 600.0, "r1": 600.0, "sv2": 842.0,
        "bias": 3.0, "bias_ff": 5.0, "bias_int": -2.0}
BLOCKS = [{"type": "heater_ramp", "params": {"target_c": 200.0}}, {"type": "heater_settle", "params": {}},
          {"type": "shutter", "params": {"action": "open", "targets": ["ms"]}}]


def _settle_engine():
    pe = _engine()
    pe.heater = SimpleNamespace(cascade=True, casc=SimpleNamespace(snapshot=lambda: dict(CASC)))
    return pe


def _step(action, max_sec=20.0):
    return ProcessStep("HEATER_SETTLE", "셔터 전 히터 정착 확인", value=600.0,
                       spec={"tol": 2.0, "sec": 60.0, "max_sec": max_sec, "fail_action": action})


def _view(k, pv, fault=False):
    return View({"heater.pv": pv, "heater.fault": fault}, T0 + k, {"heater": "ok"}, {"heater": 0.0})


def _drive(pe, s, pv_of, fault_of, n):
    cur, res = _Cur(t0=0.0), None
    for k in range(n):
        pe.clock.wait_until(float(k))
        res = pe._h_heater_settle(None, s, cur, _view(k, pv_of(k), fault_of(k)), float(k))
        if res != "wait":
            return k, res
    return n, res


def _ends(rig):
    return [(e.data["status"], e.data["reason"]) for e in rig.process.events if e.kind == "run_end"]


def _warns(rig, *codes):
    return [e for e in rig.process.events if e.kind == "warn" and e.code in codes]


# ───────── (d) 상한 초과 abort → 중단 ─────────
def test_d_timeout_abort_unit():
    pe = _settle_engine()
    k, res = _drive(pe, _step("abort"), lambda k: 594.8, lambda k: False, 60)
    assert res == ("fail", "HEATER_SETTLE_FAILED") and k == 20          # 다음 스텝 없음 — 중단
    w = [e for e in pe.events if e.kind == "warn"]
    assert len(w) == 1 and w[0].code == "HEATER_SETTLE_FAILED"
    assert "셔터 전 정착 미달 — TC1 594.8 / 목표 600.0 ±2" in w[0].detail and w[0].data["action"] == "abort"
    assert pe.settle_track is None


def test_d_timeout_abort_stops_process(tmp_path):
    c, rig = _rig(tmp_path, HEATER_SHUTTER_SETTLE_FAIL_ACTION="abort", HEATER_SHUTTER_SETTLE_SEC=600.0,
                  HEATER_SHUTTER_SETTLE_MAX_SEC=20.0)
    _run(rig, 200, {3: lambda: rig.core.command("PROCESS_START", {"blocks": BLOCKS})})
    assert _ends(rig) == [("error", "HEATER_SETTLE_FAILED")]
    w = _warns(rig, "HEATER_SETTLE_FAILED", "HEATER_SETTLE_TIMEOUT")
    assert len(w) == 1 and w[0].code == "HEATER_SETTLE_FAILED"
    assert "셔터 전 정착 미달" in w[0].detail and w[0].data["action"] == "abort"
    steps = [e.detail for e in rig.process.events if e.kind == "step"]
    assert not any("Main Shutter Open" in d for d in steps)            # 셔터를 열지 않음(v1 next == 0)


# ───────── (e) fault → 중단 ─────────
def test_e_fault_aborts_unit():
    pe = _settle_engine()
    k, res = _drive(pe, _step("proceed", max_sec=900.0), lambda k: 595.0, lambda k: k >= 30, 120)
    assert res == ("fail", "HEATER_FAULT") and k == 30
    w = [e for e in pe.events if e.kind == "warn"]
    assert [(e.code, e.detail) for e in w] == [("HEATER_FAULT", "히터 이상 발생(셔터 전 정착 대기 중)")]
    assert not [e for e in pe.events if e.code in ("HEATER_SETTLE_FAILED", "HEATER_SETTLE_TIMEOUT")]   # v1 failed == []
    assert pe.settle_track is None


def test_e_fault_aborts_rig(tmp_path):
    c, rig = _rig(tmp_path)
    seen = {}

    def inject(t):
        run = rig.process.runner
        st = run.step if run is not None else None
        if "t0" not in seen and st is not None and st.action == "HEATER_SETTLE" and run.cur and run.cur.issued:
            seen["t0"] = c.monotonic()
        if "t0" in seen and "fault" not in seen and c.monotonic() - seen["t0"] >= 30.0:
            seen["fault"] = c.monotonic()
            rig.sims["plc"].coils[A["heater_ot"]] = True                 # 과온 → 래더 fault 래치·RUN OFF
    rig.loop.tick_hooks.append(inject)
    _run(rig, 120, {3: lambda: rig.core.command("PROCESS_START", {"blocks": BLOCKS})})
    assert "fault" in seen
    assert _ends(rig) == [("error", "HEATER_FAULT")]
    assert not _warns(rig, "HEATER_SETTLE_FAILED", "HEATER_SETTLE_TIMEOUT")
    steps = [e.detail for e in rig.process.events if e.kind == "step"]
    assert not any("Main Shutter Open" in d for d in steps)
