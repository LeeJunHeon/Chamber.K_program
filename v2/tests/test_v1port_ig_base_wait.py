"""v1 tests/test_ig_base_wait.py → v2 이식. 베이스 압력 대기(IG_FILAMENT_ON / IG_BASE_WAIT / IG_FILAMENT_OFF).

단위는 ProcessEngine 처리기(_h_ig_on·_h_ig_wait·_h_ig_off)에 View 를 직접 넣고(v1 의 가짜 스냅샷·수동 틱),
STOP·중단은 시험대 R(ChkRig, IgSim)로, 통신 끊김은 안전 규칙 S39B(H)로 본다. 가상 시계만.

v1 → v2
1 steps_without_heater_follow_gas_pre → test_01_steps_without_heater_follow_gas_pre
2 steps_with_heater_follow_heater_wait → test_02_steps_with_heater_follow_heater_wait
3 missing_base_pressure_means_no_wait → test_03_missing_base_pressure_means_no_wait
4 no_steps_when_ig_off_or_zero → test_04_ig_off_rejects_zero_means_no_wait
  (v1 경고 후 생략 → v2 행 검사 오류·IG_DISABLED 시작 거부: process_engine.py 머리말 "결정 5-2-4", recipe.py)
5 filament_already_on_is_not_sent → test_05_filament_already_on_is_not_sent
6 filament_on_success_and_failure → test_06_filament_on_success_and_failure
  (실패 상세 "오류 코드 7 …" 는 IG 이벤트: test_ig.py::test_filament_on_failure_reported)
7 filament_result_guard_when_no_result → test_07_filament_result_guard_when_no_result
8 filament_off_failure_only_warns → test_08_filament_off_failure_only_warns
9 measured_ranging_values_before_settle_are_not_used → test_09_ranging_values_before_settle_are_not_used
10 five_in_a_row_reset_by_high_or_unusable → test_10_high_resets_unusable_keeps
11 same_snapshot_is_not_counted_twice → test_11_same_sample_time_is_not_counted_twice
12 stale_or_ion_off_not_used → test_12_stale_or_ion_off_not_used
13 timeout_aborts_with_target_last_and_elapsed → test_13_timeout_aborts_after_limit
14 base_wait_timeout_default_1800s → test_14_base_wait_timeout_default_1800s
15 timeout_1800_follows_setting_in_stage_and_reason → test_15_timeout_1800_follows_setting
16 comm_lost_over_60s_aborts → test_16_comm_lost_60s_aborts
   + test_16b_loss_timer_restarts_after_filament_switching  ※ xfail(strict) — v2 버그 의심(아래)
17 filament_off_during_wait_relights_twice_then_aborts → test_17_filament_off_relights_twice_then_aborts
18 relight_result_failure_retries_then_aborts → test_18_relight_result_failure_retries_then_aborts
19 stage_every_tick_and_no_30s_line → test_19_25_29_no_periodic_base_wait_lines (stage 줄은 N/A, 아래)
20 stop_sends_b_once_if_we_turned_it_on → test_20_stop_sends_b_once_if_we_turned_it_on
21 stop_without_our_filament_sends_nothing → test_21_stop_without_our_filament_sends_nothing
22 abort_path_reaches_stop → test_22_abort_path_reaches_stop
23 filament_switching_is_not_comm_loss → test_23_filament_switching_is_not_comm_loss
24 settle_default_is_15s_and_14s_values_unused → test_24_settle_default_15s_and_14s_values_unused
25 log_every_5s_with_settling_and_pass_count → N/A → test_19_25_29_no_periodic_base_wait_lines
26 log_unusable_phrases → N/A → 같은 시험
27 log_interval_follows_config → N/A → 같은 시험
28 first_value_line_after_filament_on → N/A → 같은 시험(ig.ion_torr 는 1초 스냅샷에)
29 no_periodic_log_outside_base_wait → test_19_25_29_no_periodic_base_wait_lines

N/A 이유
- 19 stage 줄 "(00:01 / 30:00)": v1 Qt stage_monitor. v2 화면 남은 시간은 DELAY·조건 대기·압력 대기만(process_engine.py remain_s docstring).
- 25~27·29 베이스 대기 진행 기록: IG_BASE_LOG_INTERVAL_SEC note "v2 에서는 사용하지 않는다(v1 에서 베이스 대기 진행 기록을 남기던 간격)".
- 28 "필라멘트 켜짐 — 첫 값" 줄: IG 값은 1초 스냅샷 ig.* 에 남는다(params.py DROPPED IG_CSV_ENABLED "IG CSV 는 1초 스냅샷(ig.*)으로 대체").

v1 과 다른 점(의도·문서)
- 5회 연속 → 5 s 지속(IG_BASE_STABLE_SEC note "v1: 5회 × 1 s", safety_rules.py 머리말 4-3 결정, golden_v2.py INTENDED_DIFFS
  COUNT_TO_TIME): 1초 표본이면 v1 5번째 → v2 6번째에서 통과(9).
- 판정에 못 쓰는 값(stale·fail·suppressed)은 연속을 지우지 않는다(safety_rules.py 머리말 "판정을 바꾸지 않는다",
  _h_ig_wait "모름 — 판정 유지") — v1 은 0 으로(10). 값 나이 2 s 대신 스냅샷 품질(IG_VALUE_MAX_AGE_SEC note "v2 에서는 사용하지 않는다")(12).
- 끊김 경계: v1 "> 60 s" → v2 S39B "ig.age_s ≥ IG_COMM_LOSS_ABORT_SEC"(safety_rules.py S39B)(16).
- IG 꺼짐 + base_pressure: v1 경고 후 생략 → v2 거부(4). base_pressure 비움·0 은 둘 다 대기 없음(v2 는 정보 줄 없음)(3·4).
- 실패 글: v1 사유 "목표·마지막 값·경과·오류 코드" → v2 사유 코드(BASE_WAIT_TIMEOUT·IG_FILAMENT_FAILED·IG_COMM_LOST)와
  스텝 문구(목표 포함), 값·오류 코드는 1초 스냅샷(ig.ion_torr·ig.err_code)(6·13·17·18). 관찰 — 진단 글이 줄었음.
- "이미 켜짐 — 켜기 생략"·"공정 종료 — 필라멘트 OFF 1회 요청" 정보 줄 없음(5·20).

v2 버그 의심
- 16b: v1 은 시동/정지 중(starting·stopping)이면 끊김 시계를 새로 시작한다. v2 S39B 는 suppressed tick 만 건너뛰고 ig.age_s 는
  마지막 좋은 표본부터 계속 커서, 유예가 끝난 뒤 첫 fail tick 에 바로 중단(safety.py S39B _age_ge(..., skip_suppressed=True)).
  IG_COMM_LOSS_ABORT_SEC 설명 "Filament 전환 뒤 무응답 유예 구간은 끊김으로 세지 않습니다"(params.py)·S39B 글
  "(suppressed 구간 제외)" 와 다르다. 안전 쪽(일찍 중단)이라 영향은 작음.
"""
import pytest

from v2.common.clock import VirtualClock
from v2.common.paramdef import defaults
from v2.chk import params as P
from v2.chk import process_steps as PS
from v2.chk import recipe as RC
from v2.chk import snapshot_fields as SF
from v2.chk.process_engine import ProcessEngine, _row_error_code
from v2.chk.process_steps import ProcessStep, _Cur
from v2.chk.safety import View
from v2.tests.test_process_engine import R
from v2.tests.test_safety_engine import H
from v2.tests.test_v1_parity_flow import T0, _Dc, _Ig, _Plc
from v2.tests.test_w28 import B, _ends

CFG = defaults(P.PARAMS)
PD = {p.key: p for p in P.PARAMS}
ROW = {"process_name": "b", "ar": True, "ar_flow": 20.0, "working_pressure": 5.0, "process_time": 1.0,
       "use_dc": True, "dc_power": 100.0, "gun1": True}


# ───────── 단위 도구 ─────────
class _RecIg(_Ig):
    def __init__(self):
        self.calls, self.last_result, self.emission_since = [], None, None

    def filament_on(self, on_done=None):
        self.calls.append("on")

    def filament_off(self, on_done=None):
        self.calls.append("off")


def _pe(**cfg):
    c = VirtualClock(start_wall=T0)
    c.register()
    return ProcessEngine(c, dict(CFG, **cfg), _Plc(), None, _Dc(), None, _RecIg(), None, {})


def _v(k, ion=5e-6, fil=True, emi=True, q="ok", age=0.0):
    return View({"ig.ion_torr": ion, "ig.filament": fil, "ig.emission": emi}, T0 + k, {"ig": q}, {"ig": age})


def _wait_step(target):
    return ProcessStep("IG_BASE_WAIT", f"베이스 압력 대기 (목표 {target:.1E} Torr)", value=target)


def _drive(pe, s, cur, seq):
    """seq = [(k, view)] — "wait" 가 아닌 첫 결과와 그 k."""
    for k, v in seq:
        res = pe._h_ig_wait(None, s, cur, v, float(k))
        if res != "wait":
            return k, res
    return None, "wait"


def _warns(pe):
    return [e.detail for e in pe.events if e.kind == "warn"]


def _steps(cfg=None, **over):
    cfg = dict(CFG, **(cfg or {}))
    clean, errs, _ = RC.check_process_row(dict(ROW, **over), cfg)
    assert not errs, errs
    return [(s.action, s.message) for s in PS.build_process_steps(PS.row_to_params(clean, cfg), cfg,
                                                                  ig_enabled=cfg["IG_ENABLED"])]


# ───────── 1~4 스텝 위치 ─────────
def test_01_steps_without_heater_follow_gas_pre():
    st = _steps(base_pressure=1e-5)
    names = [m for _, m in st]
    i = names.index("이온 게이지 필라멘트 ON")
    assert names[i - 1] == "MFC Valve Open"
    assert [a for a, _ in st[i:i + 3]] == ["IG_FILAMENT_ON", "IG_BASE_WAIT", "IG_FILAMENT_OFF"]
    assert names[i + 1] == "베이스 압력 대기 (목표 1.0E-05 Torr)"
    assert names[i + 3] == "Ch1 ZEROING"


def test_02_steps_with_heater_follow_heater_wait():
    st = _steps(base_pressure=2e-6, use_heater=True, heater_temp=300.0, heater_ramp=12.0)
    acts = [a for a, _ in st]
    i = acts.index("IG_FILAMENT_ON")
    assert acts[i - 1] == "HEATER_WAIT"
    assert acts[i:i + 3] == ["IG_FILAMENT_ON", "IG_BASE_WAIT", "IG_FILAMENT_OFF"]
    assert st[i + 3][1] == "Ch1 ZEROING"


def test_03_missing_base_pressure_means_no_wait():
    assert not any(a.startswith("IG_") for a, _ in _steps())          # 열 없는 행 — 기본값으로 채우지 않는다


def test_04_ig_off_rejects_zero_means_no_wait():
    off = dict(CFG, IG_ENABLED=False)
    _, errs, _ = RC.check_process_row(dict(ROW, base_pressure=1e-5), off)
    assert errs == ["base_pressure: 이온 게이지가 꺼져 있음(IG_ENABLED=false)"]
    assert _row_error_code(errs) == "IG_DISABLED"                       # 결정 5-2-4 — 생략 대신 시작 거부
    for cfg in (off, CFG):                                              # 0 은 대기 없음(경고 없음)
        _, errs, warns = RC.check_process_row(dict(ROW, base_pressure=0), cfg)
        assert errs == [] and not any("베이스" in w or "base_pressure" in w for w in warns)
        assert not any(a.startswith("IG_") for a, _ in _steps(cfg, base_pressure=0))


# ───────── 5~8 필라멘트 ON / OFF ─────────
def test_05_filament_already_on_is_not_sent():
    pe = _pe()
    s = ProcessStep("IG_FILAMENT_ON", "이온 게이지 필라멘트 ON")
    assert pe._h_ig_on(None, s, _Cur(t0=0.0), _v(0), 0.0) == "next"
    assert pe.ig.calls == [] and not pe.filament_by_process            # 공정 소유 아님 — 정지 때 끄지 않음


def test_06_filament_on_success_and_failure():
    pe = _pe()
    s = ProcessStep("IG_FILAMENT_ON", "이온 게이지 필라멘트 ON")
    cur = _Cur(t0=0.0)
    off = _v(0, ion=None, fil=False, emi=False)
    assert pe._h_ig_on(None, s, cur, off, 0.0) == "wait"
    assert pe.ig.calls == ["on"] and pe.filament_by_process
    pe.ig.last_result = ("on", True, "필라멘트 켜짐·방출 정상", 0.5)
    assert pe._h_ig_on(None, s, cur, off, 1.0) == "next"
    cur = _Cur(t0=2.0)
    pe._h_ig_on(None, s, cur, off, 2.0)
    pe.ig.last_result = ("on", False, "20초 안에 필라멘트·방출 확인 안 됨 — 오류 코드 7: 필라멘트 전류 없음", 2.5)
    assert pe._h_ig_on(None, s, cur, off, 3.0) == ("fail", "IG_FILAMENT_FAILED")   # S39C → 공정 중단


def test_07_filament_result_guard_when_no_result():
    pe = _pe()
    s, cur = ProcessStep("IG_FILAMENT_ON", "이온 게이지 필라멘트 ON"), _Cur(t0=0.0)
    off = _v(0, ion=None, fil=False, emi=False)
    lim = CFG["IG_FILAMENT_ON_TIMEOUT_SEC"] + 10.0                      # 드라이버 20 s + v1 IG_RESULT_MARGIN_SEC 10 s
    assert pe._h_ig_on(None, s, cur, off, 0.0) == "wait"
    assert pe._h_ig_on(None, s, cur, off, lim) == "wait"
    assert pe._h_ig_on(None, s, cur, off, lim + 0.5) == ("fail", "IG_FILAMENT_FAILED")


def test_08_filament_off_failure_only_warns():
    pe = _pe()
    pe.filament_by_process = True
    s, cur = ProcessStep("IG_FILAMENT_OFF", "이온 게이지 필라멘트 OFF"), _Cur(t0=0.0)
    assert pe._h_ig_off(None, s, cur, _v(0), 0.0) == "wait"
    assert pe.ig.calls == ["off"] and not pe.filament_by_process
    pe.ig.last_result = ("off", False, "20초 안에 필라멘트 꺼짐 확인 안 됨", 0.5)
    assert pe._h_ig_off(None, s, cur, _v(1), 1.0) == "next"           # 공정 계속
    assert _warns(pe) == ["필라멘트 끄기 실패(공정 계속): 20초 안에 필라멘트 꺼짐 확인 안 됨"]


# ───────── 9~12 베이스 대기 판정 ─────────
def test_09_ranging_values_before_settle_are_not_used():
    """실측 순서(0 → 8E-4 → 9.9E-4 → 9.9E-5 → 9.9E-6 → 4.0E-6) — 목표 1E-3 이어도 안정화(15 s) 전 값으로는 통과하지 않는다."""
    pe = _pe()
    pe.ig.emission_since = T0                                           # 방출 시각(드라이버)
    s, cur = _wait_step(1e-3), _Cur(t0=0.0)
    seq = [0, 8e-4, 9.9e-4, 9.9e-5, 9.9e-6, 4.0e-6] + [4.0e-6] * 8
    assert _drive(pe, s, cur, [(k, _v(k, ion=v)) for k, v in enumerate(seq, start=1)]) == (None, "wait")
    assert cur.persist.since is None                                    # 방출 뒤 1~14 s 값은 판정에 안 씀
    k, res = _drive(pe, s, cur, [(k, _v(k, ion=4.0e-6)) for k in range(15, 30)])
    assert res == "next" and k == 20                                    # 15 s 부터 5 s 지속(v1: 5번째 표본 → v2: 6번째)
    reached = [e for e in pe.events if e.kind == "base_reached"]
    assert len(reached) == 1 and reached[0].detail == "4.0E-06 Torr" and reached[0].data["ion"] == pytest.approx(4.0e-6)


def test_10_high_resets_unusable_keeps():
    pe = _pe()
    pe.ig.emission_since = T0 - 30.0
    s, cur = _wait_step(1e-5), _Cur(t0=0.0)
    seq = [(k, _v(k)) for k in range(1, 5)] + [(5, _v(5, ion=2e-5))]   # 목표 초과 → 처음부터
    seq += [(k, _v(k)) for k in range(6, 10)] + [(10, _v(10, q="fail", age=1.0))]   # 못 쓰는 값 → 판정 유지(v2)
    seq += [(k, _v(k)) for k in range(11, 20)]
    k, res = _drive(pe, s, cur, seq)
    assert res == "next" and k == 11                                    # 6 s 부터 5 s(v1 은 0 으로 되돌려 15)


def test_11_same_sample_time_is_not_counted_twice():
    pe = _pe()
    pe.ig.emission_since = T0 - 30.0
    s, cur = _wait_step(1e-5), _Cur(t0=0.0)
    seq = [(k, _v(k, q="ok" if k == 0 else "late", age=float(k))) for k in range(8)]   # 같은 표본(측정 시각 T0) 반복
    assert _drive(pe, s, cur, seq) == (None, "wait")
    assert cur.persist.held_s == 0.0


def test_12_stale_or_ion_off_not_used():
    assert "사용하지 않는다" in PD["IG_VALUE_MAX_AGE_SEC"].note        # 값 나이 대신 스냅샷 품질
    pe = _pe()
    pe.ig.emission_since = T0 - 30.0
    s, cur = _wait_step(1e-5), _Cur(t0=0.0)
    assert _drive(pe, s, cur, [(1, _v(1, q="stale", age=3.0)), (2, _v(2, ion=0.0))]) == (None, "wait")
    assert cur.persist.since is None


# ───────── 13~15 시간 한도 ─────────
def test_13_timeout_aborts_after_limit():
    pe = _pe(IG_BASE_WAIT_TIMEOUT_SEC=600)
    s, cur = _wait_step(1e-5), _Cur(t0=0.0)
    assert _drive(pe, s, cur, [(1, _v(1, ion=3.2e-5)), (600, _v(600, ion=3.3e-5))]) == (None, "wait")
    assert pe._h_ig_wait(None, s, cur, _v(601, ion=3.3e-5), 601.0) == ("fail", "BASE_WAIT_TIMEOUT")   # S39A, 초과일 때만


def test_14_base_wait_timeout_default_1800s():
    p = PD["IG_BASE_WAIT_TIMEOUT_SEC"]
    assert CFG["IG_BASE_WAIT_TIMEOUT_SEC"] == p.default == 1800        # default = v1 config_user.json 운영값(paramdef.py ParamDef)
    assert p.min == 60


def test_15_timeout_1800_follows_setting():
    pe = _pe()
    s, cur = _wait_step(1e-5), _Cur(t0=0.0)
    seq = [(k, _v(k, ion=1.3e-5)) for k in (1, 599, 601, 1200, 1681, 1800)]   # 옛 한도(10:00)를 넘어도 계속
    assert _drive(pe, s, cur, seq) == (None, "wait")
    assert pe._h_ig_wait(None, s, cur, _v(1801, ion=1.3e-5), 1801.0) == ("fail", "BASE_WAIT_TIMEOUT")


# ───────── 16·23 통신 끊김(S39B) ─────────
def test_16_comm_lost_60s_aborts():
    lim = CFG["IG_COMM_LOSS_ABORT_SEC"]
    assert lim == 60
    h = H(state="BASE_WAIT")
    for k in (30, 59):
        assert "S39B" not in h.feed("tick", k, {}, q={"ig": "fail"}, ages={"ig": float(k)})
    assert "S39B" in h.feed("tick", 60, {}, q={"ig": "fail"}, ages={"ig": 60.0})   # v1 "> 60" → v2 "≥ 60"
    h.settle()
    assert h.e.run_reason == "IG_COMM_LOST"


# W-29 Q 에서 찾은 v2 버그(고치기 전 이 시험은 실패 — xfail strict 로 확인): S39B 가 suppressed tick 만 건너뛰고 ig.age_s 는
# 계속 커서 유예 뒤 첫 fail 에 바로 중단했다. 고침: safety.py _age_ge 가 마지막 억제 tick 뒤부터 끊김 시간을 다시 센다.
def test_16b_loss_timer_restarts_after_filament_switching():
    h = H(state="BASE_WAIT")
    assert "S39B" not in h.feed("tick", 30, {}, q={"ig": "fail"}, ages={"ig": 30.0})
    assert "S39B" not in h.feed("tick", 60, {}, q={"ig": "suppressed"}, ages={"ig": 60.0})   # 시동 중 — 끊김 아님
    assert "S39B" not in h.feed("tick", 119, {}, q={"ig": "fail"}, ages={"ig": 119.0})       # v1: 시동 뒤 59 s
    assert h.e.run_reason is None


def test_23_filament_switching_is_not_comm_loss():
    h = H(state="BASE_WAIT")
    for k in (50, 100):                                                  # stopping·starting = suppressed
        assert "S39B" not in h.feed("tick", k, {}, q={"ig": "suppressed"}, ages={"ig": float(k)})
    assert h.e.run_reason is None
    # OFF 결과 대기 = 드라이버 20 s + 여유 10 s(v1 IG_OFF_RESULT_WAIT_SEC 30)
    pe = _pe()
    s, cur = ProcessStep("IG_FILAMENT_OFF", "이온 게이지 필라멘트 OFF"), _Cur(t0=0.0)
    lim = CFG["IG_FILAMENT_OFF_TIMEOUT_SEC"] + 10.0
    assert lim == 30.0
    assert pe._h_ig_off(None, s, cur, _v(0), 0.0) == "wait" and pe._h_ig_off(None, s, cur, _v(30), lim) == "wait"
    assert pe._h_ig_off(None, s, cur, _v(31), lim + 0.5) == "next"
    assert _warns(pe) == ["필라멘트 끄기 결과 없음(공정 계속)"]


# ───────── 17·18 재점등 ─────────
def test_17_filament_off_relights_twice_then_aborts():
    pe = _pe()
    pe.ig.emission_since = T0 - 30.0
    s, cur = _wait_step(1e-5), _Cur(t0=0.0)
    off = lambda k: _v(k, ion=None, fil=False, emi=False)
    k = 0
    for n in (1, 2):
        k += 1
        assert pe._h_ig_wait(None, s, cur, off(k), float(k)) == "wait"
        assert pe.ig.calls == ["on"] * n and pe.filament_by_process
        assert _warns(pe)[-1] == f"베이스 대기 중 필라멘트 꺼짐 — 재점등 {n}/2"
        k += 1
        before = (cur.persist.since, cur.persist.last_true)
        assert pe._h_ig_wait(None, s, cur, _v(k), float(k)) == "wait"   # 결과 대기 중엔 판정하지 않음
        assert (cur.persist.since, cur.persist.last_true) == before
        pe.ig.last_result = ("on", True, "필라멘트 켜짐·방출 정상", k + 0.5)
        k += 1
        assert pe._h_ig_wait(None, s, cur, _v(k), float(k)) == "wait"
        assert pe.base["relight_t0"] is None
    k += 1
    assert pe._h_ig_wait(None, s, cur, off(k), float(k)) == ("fail", "IG_FILAMENT_FAILED")
    assert pe.ig.calls == ["on", "on"]


def test_18_relight_result_failure_retries_then_aborts():
    pe = _pe()
    s, cur = _wait_step(1e-5), _Cur(t0=0.0)
    assert pe._h_ig_wait(None, s, cur, _v(1, ion=None, fil=False, emi=False), 1.0) == "wait"
    pe.ig.last_result = ("on", False, "오류 코드 7: 필라멘트 전류 없음", 1.5)
    assert pe._h_ig_wait(None, s, cur, _v(2), 2.0) == "wait"
    assert pe.ig.calls == ["on", "on"]                                   # 실패 → 한 번 더
    pe.ig.last_result = ("on", False, "오류 코드 7: 필라멘트 전류 없음", 2.5)
    assert pe._h_ig_wait(None, s, cur, _v(3), 3.0) == ("fail", "IG_FILAMENT_FAILED")
    assert pe.ig.calls == ["on", "on"]


# ───────── 19·25~29 진행 기록 ─────────
def test_19_25_29_no_periodic_base_wait_lines():
    assert "사용하지 않는다" in PD["IG_BASE_LOG_INTERVAL_SEC"].note
    assert "IG_CSV_ENABLED" in {d.key for d in P.DROPPED} and "ion_torr" in [f.name for f in SF.IG_BLOCK.fields]
    pe = _pe()
    pe.ig.emission_since = T0
    s, cur = _wait_step(1e-6), _Cur(t0=0.0)
    seq = [(k, _v(k, ion=v)) for k, v in ((1, 0.0), (2, 8e-4), (3, 9.9e-5), (4, 9.9e-6), (5, 9.9e-7))]   # 안정화 중
    seq += [(k, _v(k, ion=3.2e-6)) for k in range(6, 40)]                                                # 목표 초과 30 s 넘게
    seq += [(k, _v(k, ion=5e-6, q="fail", age=1.0)) for k in range(40, 45)]                              # 통신 끊김
    assert _drive(pe, s, cur, seq) == (None, "wait")
    assert list(pe.events) == []                                        # 5 s·30 s 진행 줄 없음
    k, res = _drive(pe, s, cur, [(k, _v(k, ion=9.0e-7)) for k in range(45, 60)])
    assert res == "next" and [e.kind for e in pe.events] == ["base_reached"]   # 도달 뒤 스텝 끝 — 더 남기지 않음


# ───────── 20~22 STOP·중단(시험대) ─────────
def _ig_rig(tmp_path, cfg=None):
    r = R(tmp_path, dict({"IG_ENABLED": True}, **(cfg or {})))
    return r, r.rig.sims["ig"]


def _cmds_after(ig, t, cmd):
    return [tt for tt, d in list(ig.received) if tt >= t and d == cmd]


def test_20_stop_sends_b_once_if_we_turned_it_on(tmp_path):
    r, ig = _ig_rig(tmp_path)
    box = {}

    def hook(t):
        p = r.rig.process
        if "t" not in box and p.filament_by_process and ig.filament and ig.emission:
            box["t"] = r.c.monotonic()
            box["res"] = [r.rig.core.command("PROCESS_STOP", {}), r.rig.core.command("PROCESS_STOP", {})]
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("PROCESS_START", {"blocks": [B("base_wait", target_torr=1e-9), B("wait", sec=2)]}))
    r.run(60)
    assert "t" in box and _ends(r) == [("aborted", "USER_STOP")]
    assert len(_cmds_after(ig, box["t"], b"B")) == 1                    # 정지를 두 번 눌러도 B 1회
    assert not ig.filament and not r.rig.process.filament_by_process


def test_21_stop_without_our_filament_sends_nothing(tmp_path):
    r, ig = _ig_rig(tmp_path)
    box = {}

    def hook(t):
        p = r.rig.process
        st = p.runner.step if p.runner is not None else None
        if "t" not in box and st is not None and st.action == "IG_BASE_WAIT":
            box["t"], box["owned"] = r.c.monotonic(), p.filament_by_process
            r.rig.core.command("PROCESS_STOP", {})
    r.rig.loop.tick_hooks.append(hook)
    r.on(3, r.cmd("IG_FILAMENT", {"on": True}))                        # 공정 전에 수동으로 켬
    r.on(25, r.cmd("PROCESS_START", {"blocks": [B("base_wait", target_torr=1e-9), B("wait", sec=2)]}))
    r.run(60)
    assert "t" in box and box["owned"] is False                         # 이미 켜져 있어 보내지 않음 — 공정 소유 아님
    assert _ends(r) == [("aborted", "USER_STOP")]
    assert len(_cmds_after(ig, 0.0, b"A")) == 1                         # A 는 수동 1번뿐
    assert _cmds_after(ig, box["t"], b"B") == [] and ig.filament


def test_22_abort_path_reaches_stop(tmp_path):
    r, ig = _ig_rig(tmp_path, {"IG_BASE_WAIT_TIMEOUT_SEC": 60})
    r.on(3, r.cmd("PROCESS_START", {"blocks": [B("base_wait", target_torr=1e-9), B("wait", sec=2)]}))
    r.run(110)
    assert _ends(r) == [("error", "BASE_WAIT_TIMEOUT")]
    steps = [e.detail for e in r.ev("step")]
    assert any("베이스 압력 대기 (목표 1.0E-09 Torr)" in d for d in steps)
    ex = r.ev("run_end")[0].data["summary"]["executed"]
    assert ex[0]["type"] == "base_wait" and ex[0]["result"] in ("failed", "aborted")
    assert len(_cmds_after(ig, 0.0, b"B")) == 1 and not ig.filament    # 정지 순서가 공정이 켠 필라멘트를 끔
    assert not r.rig.process.filament_by_process


# ───────── 24 안정화 15 s ─────────
def test_24_settle_default_15s_and_14s_values_unused():
    assert CFG["IG_SETTLE_SEC"] == 15
    pe = _pe()
    pe.ig.emission_since = T0
    s, cur = _wait_step(1e-5), _Cur(t0=0.0)
    seq = [(ago, _v(ago, ion=v)) for ago, v in ((1, 0.0), (2, 8e-4), (3, 9.9e-5), (4, 9.9e-6), (7.3, 1.5e-6),
                                                 (10, 1.5e-6), (12, 1.5e-6), (13, 1.5e-6), (14.5, 1.5e-6))]
    assert _drive(pe, s, cur, seq) == (None, "wait")
    assert cur.persist.since is None
    assert pe._h_ig_wait(None, s, cur, _v(15.2, ion=1.5e-6), 15.2) == "wait"
    assert cur.persist.since == pytest.approx(T0 + 15.2)               # 15 s 지난 첫 값부터 센다
