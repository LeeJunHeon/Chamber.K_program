"""골든 하니스 — v1 골든 기록(tests/golden/*.json)을 읽어(v1 모듈 import 없음) 같은 입력을 v2 시험대에서 돌리고 비교한다.

합격 세트(결정 5-2-5): 01~05, 08, 17, 18, 23, 24, 26. 비교 단위(같은 이름으로 v1·v2 둘 다 만든다):
  ("run_start", 이름, 주요 params)      v1 erp.run_start
  ("steps", [스텝 단위])                 v1 컨트롤러가 그 params 로 만든 스텝 목록(동작·인자·값·시간 — 문구 제외)
  ("run_end", 상태, 사유 코드)           v1 erp.run_end(문구 → 사유 코드)
  ("cmd", id, 성공, 사유 코드)           v1 erp.cmd_result
  ("stop_request",)                      v1 sig.request_process_stop(같은 것이 이어지면 하나로)
  ("all_stop",)                          v1 비상정지 묶음(PLC 비상정지·DC 직결 OFF·[공정 정지]·RF Pulse 정지)
  ("heater_recipe_stop",)                v1 heater.recipe_stop
  ("plc_button", 대상, 켬)               v1 sig.request_plc_port_update(원격 버튼)
  ("start_reject", 사유 코드)            v2 만(노트북 Start 거부) — v1 은 경고창
  ("exit", 받아들임)                     v1 closeEvent 수락 여부 ↔ v2 Ctrl+C(App.on_ctrl_c)가 종료로 갔는지(15a·15b)
  ("heater_run_off",)                    v1 sig.request_heater_run(False) ↔ v2 S41(종료 때 히터 RUN=0)
  ("check", 이름표, 공정 진행, 리스트 모드, 리스트 행, 딜레이 중)   v1 check(상태 전이)
비교하지 않는 것: 로그·챗·ERP 상태 문구·경고창 문구·입력칸(fields)·버튼 화면(buttons)·파일 목록(files) — v1 로그 문구는 비교하지 않는다.
INTENDED_DIFFS(의도된 차이)는 근거와 함께 기대값(v1)을 v2 결정대로 바꾼다. 그 밖의 차이는 실패.

확장(작업 R): SET 밖 골든은 파일마다 EXTRA(하니스에 넣은 것, 같은 단위로 비교) 또는 EXCLUDED(v2 에 해당 없음, 이유와 함께)
중 정확히 하나에 든다(test_golden_v2 가 확인). in_harness(이름) = SET 번호이거나 EXTRA id.
시뮬레이터 변형(SIM_FAULTS, sNNx_sim_…): 결함 골든 04a·04b·23a~23e 를 하니스가 중단을 직접 넣는 대신(INJECTED_FAULTS)
시뮬레이터가 실제 고장(장비 무응답·챔버 방전 이상·PLC 입력)을 내고 v2 안전 규칙이 스스로 잡게 해서 같은 골든과 비교한다.
기대값은 그 골든의 v1 단위에 SIM_* 의도된 차이(사유 코드 대응·정지 요청 단위)를 적용한 것. 잡은 규칙(abort·fired)도 확인한다.
"""
from __future__ import annotations

import json
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from v2.common.clock import VirtualClock
from v2.common.commands import Source
from v2.chk.process_engine import ACT
from v2.chk.process_steps import ProcessStep
from v2.chk.sim.plc_sim import A
from v2.chk.sim.rig import ChkRig

GOLDEN_DIR = Path(__file__).resolve().parents[2] / "tests" / "golden"     # v1 기록(읽기만)
SET = ("01", "02", "03", "04", "05", "08", "17", "18", "23", "24", "26")
# 작업 R — SET 밖에서 하니스에 넣은 골든(파일 id). 이 밖의 골든은 EXCLUDED(아래)에 이유와 함께
EXTRA = ("06", "07", "09", "10a", "10b", "11a", "11b", "12a", "12b", "13a", "13b", "14", "15a", "15b", "16a", "16b",
         "19a", "19b", "19c", "19d", "19e", "19f", "19g", "19h", "19i", "22a", "22b", "22c", "22d", "22e",
         "27a", "27b", "27c")
# v2 에 해당 없는 골든(파일 id → 이유). 근거는 v2 문서(params note·docstring·safety_rules·commands)
EXCLUDED: Dict[str, str] = {
    "20": "타임라인 없는 함수 골든(cases: 노트북 수동 입력칸 → params·경고창): v2 는 노트북 입력칸이 없고 웹이 형식 있는 행을 보낸다(v2 방향 1). 행 검사·params 는 09·11b·27b·26b 의 RECIPE_INVALID·run_start 단위로 비교",
    "21": "타임라인 없는 함수 골든(cases: CSV 문자열·노트북 offset 칸 → params·ValueError): v2 는 CSV 문자열 해석 없이 웹이 형식 있는 행을 보내고 RF 보정은 설정(RF_CAL_FROM_CONFIG). 행 검사는 09·11b·27b 로 비교",
    "25a": "ERP 스냅샷의 타겟 그룹 필드(Qt 체크박스 입력): v2 상태 묶음 형식이 다르고(snapshot_fields·uplink) 비교 단위가 아님",
    "25b": "ERP 스냅샷의 PLC 표시등·밸브 필드(Qt 위젯 갱신 입력): v2 상태 묶음(snapshot_fields)은 형식이 달라 비교 단위가 아님",
    "25c": "ERP 스냅샷의 히터 필드(Qt 화면 갱신 입력): v2 히터 상태는 snapshot_fields·uplink 형식이라 비교 단위가 아님",
    "25d": "ERP 스냅샷 수집 예외(Qt 창 메서드 가짜 예외) 1회 보고: v2 에 같은 입력 경로가 없고 비교 단위가 아님",
    "27d": "ERP 스냅샷 실패·복구 알림 주기(Qt 창 메서드 가짜 예외): v2 에 같은 입력 경로가 없고 비교 단위가 아님",
    "28a": "캐스케이드 수동 ON 의 Qt 화면·ERP 필드: v2 형식 골든 golden/cascade_28a.json 으로 test_heater_cascade_engine 이 따로 비교",
}


def golden_id(name: str) -> str:
    """파일·시나리오 이름 → 골든 id("06"·"10a"·"27c")."""
    return name.split("_", 1)[0]


def in_harness(name: str) -> bool:
    return name[:2] in SET or golden_id(name) in EXTRA

RUN_KEYS = ("use_ar_gas", "use_o2_gas", "ar_flow", "o2_flow", "sp1_set", "dc_power", "rf_power", "shutter_delay",
            "process_time", "use_rf_pulse", "use_g1", "use_g2", "use_dc_delay", "use_heater", "g1_target_name")
V1_BUTTON = {"MV_button": "mv", "Doorup_button": "door_up", "Doordn_button": "door_down", "ION_button": "ion",
             "Rotary_button": "rotary"}

# v1 사유 문구 → v2 사유 코드(문구 자체는 비교하지 않는다)
V1_REASON = (
    ("사용자 정지", "USER_STOP"),
    ("ALL STOP(비상 정지)", "ALL_STOP"),
    ("Ar 유량 이탈", "FLOW_DEVIATION"),
    ("PLC 재기동 감지", "PLC_RESTARTED"),
    ("히터 TC1 급락", "HEATER_FAULT"),
    ("DC Power 장치에 연결할 수 없습니다", "CONNECTION_FAILED"),
    ("허용되지 않은 명령", "UNKNOWN_COMMAND"),
    ("장비에 확인 대화상자가 열려 있습니다", "MODAL_OPEN"),
    ("적재된 레시피가 없습니다", "RECIPE_NOT_LOADED"),
    ("레시피 행이 없습니다", "RECIPE_INVALID"),
    ("시작 불가: 장비에 레시피가 적재돼", "RECIPE_LOADED"),
    ("입력 오류", "RECIPE_INVALID"),
    ("해제 불가: 공정 진행 중", "PROCESS_RUNNING"),
    ("PLC 통신이 끊겨", "LINK_DOWN"),
    # 작업 R(확장 세트) — 같은 뜻의 v2 사유 코드
    ("메인밸브가 열려 있지 않아", "MV_NOT_OPEN"),                 # S1(safety.check_mv)
    ("CSV 레시피 오류", "RECIPE_INVALID"),                        # 적재 행 검사(process_engine._check_rows)
    ("O2 유량 이탈", "FLOW_DEVIATION"),
    ("MFC 장치에 연결할 수 없습니다", "CONNECTION_FAILED"),
    # 공정 중 시작·적재 — v2 는 명령 표의 허용 상태(commands.py PROCESS_START·RECIPE_LOAD = IDLE_STATES, S42)에서 거부
    ("이미 공정이 진행 중", "STATE_NOT_ALLOWED"),
    ("변경 불가: 공정 진행 중", "STATE_NOT_ALLOWED"),
)


def v1_code(text: Optional[str]) -> Optional[str]:
    if text is None:
        return None
    for k, c in V1_REASON:
        if text.startswith(k) or k in text:
            return c
    return "V1:" + text


def _num_eq(a, b) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        return abs(float(a) - float(b)) < 1e-9
    return a == b


def run_params(p: Dict[str, Any]) -> tuple:
    return tuple((k, p.get(k)) for k in RUN_KEYS)


def step_unit(s: dict) -> dict:
    return {"action": s["action"], "params": s["params"], "value": s["value"], "duration_sec": s["duration_sec"],
            "timer_purpose": s["timer_purpose"]}


# ───────────── v1 → 단위 ─────────────
def load_v1(name: str) -> dict:
    with open(GOLDEN_DIR / f"{name}.json", encoding="utf-8") as f:
        return json.load(f)


def v1_units(name: str) -> List[tuple]:
    tl = load_v1(name)["timeline"]
    out: List[tuple] = []
    in_all_stop = False
    for e in tl:
        n, a = e[0], e[1]
        if n == "erp.run_start":
            out.append(("run_start", a[0], run_params(a[1])))
        elif n == "steps":
            out.append(("steps", [step_unit(s) for s in a[0]]))
        elif n == "erp.run_end":
            out.append(("run_end", a[0], v1_code(a[1]) if len(a) > 1 else None))
        elif n == "erp.cmd_result":
            out.append(("cmd", a[0], bool(a[1]), v1_code(a[2]) if len(a) > 2 else None))
        elif n == "sig.request_plc_emergency_stop":
            in_all_stop = True
            out.append(("all_stop",))
        elif n == "invoke":
            if a == ["RFPulseController", "stop_process"]:
                in_all_stop = False
        elif n == "sig.request_process_stop":
            if not in_all_stop:
                out.append(("stop_request",))
        elif n == "heater.recipe_stop":
            out.append(("heater_recipe_stop",))
        elif n == "sig.request_plc_port_update":
            out.append(("plc_button", V1_BUTTON.get(a[0], a[0]), bool(a[1])))
        elif n == "sig.request_heater_run":
            if not a[0]:
                out.append(("heater_run_off",))
        elif n == "close_event_accepted":
            out.append(("exit", bool(a[0])))
        elif n == "check":
            c = a[1]
            out.append(("check", a[0], c["process_running"], c["csv_mode"], c["csv_index"], c["csv_delay_active"]))
    return dedupe(out)


def dedupe(units: List[tuple]) -> List[tuple]:
    out = []
    for u in units:
        if u == ("stop_request",) and out and out[-1] == u:
            continue
        out.append(u)
    return out


# ───────────── 의도된 차이 ─────────────
@dataclass
class IntendedDiff:
    id: str
    decision: str
    why: str
    applies: Callable[[str], bool]
    fix: Callable[[str, List[tuple]], List[tuple]] = lambda name, units: units     # 기대값(v1)을 v2 결정대로
    golden: bool = True             # False: 골든 시나리오가 다루지 않는 v1 과의 차이(근거 기록용 — 비교 단위를 바꾸지 않음)


def _fix_count_to_time(name, units):
    out = []
    for u in units:
        if u[0] == "steps":
            steps = []
            for s in u[1]:
                s = dict(s)
                if s["action"] == "MFC_CMD" and s["params"][0] == "WAIT_PRESSURE":
                    a = dict(s["params"][1])
                    a.pop("stable_count", None)
                    a["stable_sec"] = 6.0          # v1 3회 × (폴 1 s + 명령 간격 ≈1 s) — PRESSURE_WAIT_STABLE_SEC
                    s["params"] = [s["params"][0], a]
                steps.append(s)
            u = ("steps", steps)
        out.append(u)
    return out


def _fix_connect_reject(name, units):
    out, skip = [], False
    for u in units:
        if u[0] == "run_start":
            out.append(("start_reject", "LINK_DOWN"))
            skip = True
            continue
        if skip and u[0] in ("steps", "run_end"):
            if u[0] == "run_end":
                skip = False
            continue
        out.append(u)
    return out


def _fix_no_modal(name, units):
    """확인창이 없으면 v1 도 두 명령을 처리했다: MV 켬(성공) · 인자 없는 PROCESS_START(입력 오류 → RECIPE_INVALID)."""
    out = []
    for u in units:
        if u[0] == "cmd" and u[3] == "MODAL_OPEN":
            if u[1] == 11:
                out += [("plc_button", "mv", True), ("cmd", 11, True, None)]
            else:
                out.append(("cmd", u[1], False, "RECIPE_INVALID"))
            continue
        out.append(u)
    return out


# 노트북 Start 거부 — v1 경고창(비교 안 함) 대신 v2 start_reject 를 그 뒤 check 앞에(골든 이름 → (check 이름표, v2 사유 코드))
START_REJECTS = {
    "19a_heater_recipe_running_recipe_has_heater": ("Start 뒤", "HEATER_RECIPE_CONFLICT"),   # v1 경고창 '시작 불가'
    "19d_start_blocked_by_heater_gas": ("Start 뒤", "HEATER_GAS_ACTIVE"),                    # v1 '공정 시작 불가'(S5)
    "19g_load_table_raises": ("Start 뒤", "RECIPE_INVALID"),                                  # v1 '입력 오류'(빈 입력칸 수동 시작)
    "19h_recipe_without_valid_rows": ("Start 뒤", "RECIPE_INVALID"),
}


def _fix_start_reject(name, units):
    label, code = START_REJECTS[golden_of(name)]
    out = []
    for u in units:
        if u[0] == "check" and u[1] == label:
            out.append(("start_reject", code))
        out.append(u)
    return out


# ───────────── 시뮬레이터 변형(작업 R-3) ─────────────
@dataclass(frozen=True)
class SimFault:
    golden: str           # 비교할 v1 골든(파일 이름)
    fault: str            # 시뮬레이터가 내는 실제 고장(사람이 읽는 설명)
    rule: str             # 그 고장을 잡아야 하는 v2 안전 규칙(safety_rules.RULES id)
    code: Optional[str]   # 그 규칙의 중단 사유 코드(공정 중단이 없으면 None)


SIM_FAULTS: Dict[str, SimFault] = {
    "04a_sim_dc_low_current": SimFault(
        "04a_critical_error_local", "챔버 방전 전류 10 %(chamber.low_current), MAIN 중", "S31C", "DC_POWER_DEVIATION"),
    "04b_sim_mfc_no_response": SimFault(
        "04b_critical_error_erp", "MFC 무응답(sims['mfc'] no_response), MAIN 중", "S52", "MFC_COMM_LOST"),
    "23a_sim_heater_tc_fail": SimFault(
        "23a_manual_fault_abort", "TC1 단선(plc_sim.tc_fail → 히터 TC_ERR·FAULT), 히터 레시피 배경", "S16", "HEATER_FAULT"),
    "23b_sim_heater_tc_fail_then_mv_closed": SimFault(
        "23b_manual_fault_twice", "TC1 단선 뒤 MV 닫힘(PLC 코일 M00003 OFF), 두 번째는 정지 중이라 판정 안 함", "S16",
        "HEATER_FAULT"),
    "23c_sim_mv_closed": SimFault(
        "23c_csv_step_fault", "MV 닫힘(PLC 코일 M00003 OFF), CSV 1행 MAIN 중", "S2", "MV_CLOSED"),
    "23d_sim_mv_interlock_lost": SimFault(
        "23d_csv_delay_fault", "MV 인터락 해제 지속(plc_sim.itl_fault), CSV 딜레이 행 중", "S3", "MV_INTERLOCK_LOST"),
    "23e_sim_heater_tc_fail_idle": SimFault(
        "23e_idle_fault", "TC1 단선(plc_sim.tc_fail), 대기 중", "S16", None),
}


def is_sim(name: str) -> bool:
    return "_sim_" in name


def golden_of(name: str) -> str:
    """시나리오 이름 → 비교할 v1 골든 파일 이름(시뮬레이터 변형은 SIM_FAULTS 의 골든)."""
    return SIM_FAULTS[name].golden if is_sim(name) else name


def _fix_sim_rule_abort(name, units):
    """v1 컨트롤러 critical_error(정지 요청 없음, 사유 FLOW_DEVIATION) → v2 안전 규칙 중단(정지 요청 + 규칙 사유 코드)."""
    code = SIM_FAULTS[name].code
    out = []
    for u in units:
        if u[0] == "check" and u[1] == "critical_error 직후":
            out.append(("stop_request",))
        if u[0] == "run_end" and u[2] == "FLOW_DEVIATION":
            u = ("run_end", u[1], code)
        out.append(u)
    return out


def _fix_sim_code(name, units):
    """v1 창 설비 이상 중단 문구(히터 TC1 급락 → HEATER_FAULT) → 시뮬레이터 고장을 잡은 v2 규칙의 사유 코드."""
    code = SIM_FAULTS[name].code
    return [("run_end", u[1], code) if u[0] == "run_end" and u[2] == "HEATER_FAULT" else u for u in units]


_LOCAL_LOAD = ("08a_csv_stop_during_delay", "08b_csv_stop_during_step", "17a_csv_step_all_stop",
               "17b_csv_delay_all_stop", "18b_csv_delay_plc_restarted", "23c_csv_step_fault",
               "23d_csv_delay_fault", "23k_csv_step_plc_restarted", "26a_loaded_recipe_remote_manual_fields_untouched",
               "26e_failed_load_releases_recipe", "26f_start_uses_rows_read_at_load", "26g_recipe_names",
               "26j_input_fields_reset_on_fail_and_clear",
               # 작업 R 확장 세트
               "06_csv_two_steps", "07_csv_with_delay", "09_csv_row2_value_error", "13a_loaded_recipe_local_start",
               "13b_loaded_recipe_remote_process_start", "16a_csv_step1_critical_error",
               "16b_csv_step1_connection_failed", "19a_heater_recipe_running_recipe_has_heater",
               "19e_recipe_first_row_delay", "19f_load_missing_file", "19g_load_table_raises",
               "19h_recipe_without_valid_rows", "19i_load_while_running", "22a_zero_delay_skipped",
               "22b_heater_recipe_running_csv_without_heater", "22c_long_delay_ticks_then_stop",
               "22d_last_row_is_delay", "22e_blank_process_names", "27a_web_recipe_temp_files",
               "27b_validate_all_rows_at_load", "27c_run_end_only_after_run_start")


INTENDED_DIFFS: tuple = (
    IntendedDiff("COUNT_TO_TIME", "4-3 결정: 횟수 판정을 시간 판정으로",
                 "WAIT_PRESSURE 'stable_count 3회 연속' → 'stable_sec 6 s 동안'(v1 실제 소요 시간, PRESSURE_WAIT_STABLE_SEC)",
                 lambda n: True, _fix_count_to_time),
    # SP4_FROM_CONFIG(5-4 ④ — 기본 템플릿이 S4 를 썼다)는 5-19 ③ 에서 뺐다: 값 출처 SP4_SOURCE 기본 = 장비 값(v1 과 같게 D4 만)
    IntendedDiff("CONNECT_FAIL_REJECT", "5-2 결정 4: 연결 안 된 장비를 쓰면 시작 거부",
                 "v1 은 시작한 뒤 연결 실패로 끝냈다(run_start·run_end error) → v2 는 시작하지 않고 LINK_DOWN",
                 lambda n: n in ("05_connection_failed", "16b_csv_step1_connection_failed"), _fix_connect_reject),
    IntendedDiff("NO_MODAL", "v2 방향 1·2: 웹만으로 제어, 노트북 화면은 비상용(확인창 없음)",
                 "v1 은 노트북에 확인창이 떠 있으면 원격 명령을 모두 거부 → v2 에는 확인창이 없어 그대로 처리(MV 켬 성공, "
                 "인자 없는 PROCESS_START 는 RECIPE_INVALID — v1 도 확인창이 없으면 입력 오류로 거부)",
                 lambda n: n == "24c_modal_open_rejects_all", _fix_no_modal),
    IntendedDiff("RF_CAL_FROM_CONFIG", "v2 설정: RF 보정값은 RF_CAL_OFFSET·RF_CAL_GAIN(설정)",
                 "v1 은 노트북 offset·param 입력칸이나 원격 인자로 덮어썼다 → v2 는 설정에서만(run_start 비교에서 rf_offset·rf_param 제외)",
                 lambda n: n == "26c_rf_calibration_keep_or_override"),
    IntendedDiff("NO_LOCAL_FILE_LOAD", "v2 방향 1: 레시피는 웹(RECIPE_LOAD 행 목록)으로만",
                 "v1 노트북 파일 적재·없는 파일·읽기 오류는 v2 에 없다 — 하니스는 같은 입력을 RECIPE_LOAD(행)·적재 실패로 넣는다",
                 lambda n: golden_of(n) in _LOCAL_LOAD),
    IntendedDiff("NO_CHK_LOG", "사용자 결정: ChK_log.csv 는 읽는 곳이 없어 쓰지 않는다",
                 "v1 23h·23i(ChK_log 저장 실패·예외)는 v2 에서 해당 없음 — 비교 단위는 같다",
                 lambda n: n in ("23h_chk_csv_save_failed", "23i_chk_csv_exception")),
    IntendedDiff("INJECTED_FAULTS", "하니스 입력 대응",
                 "v1 컨트롤러 안의 critical_error(유량 이탈)는 v2 공정 엔진 안의 실패와 같은 경로(정지 요청 단위 없음)로, "
                 "창의 설비 이상 중단(히터 TC1 급락)은 안전 중단(정지 요청)으로 같은 사유 코드를 넣는다 — "
                 "v2 S38A 유량 이탈 자체는 경고만(공정 계속)",
                 lambda n: n[:3] in ("04a", "04b", "16a", "23a", "23b", "23c", "23d", "23e") and not is_sim(n)),
    # ── 작업 R 확장 세트 ──
    IntendedDiff("START_REJECT_UNIT", "v2 방향 1·2: 노트북 경고창 없음, 시작 거부는 명령 결과 사유 코드(core.CmdResult)",
                 "v1 은 노트북 Start 거부를 경고창(시작 불가·공정 시작 불가·입력 오류, 비교하지 않는 단위)으로만 알렸다 → "
                 "v2 는 같은 거부를 start_reject(사유 코드)로 남긴다: 히터 레시피와 겹침 HEATER_RECIPE_CONFLICT"
                 "(process_engine.start_recipe), 히터 가스 S5 HEATER_GAS_ACTIVE(safety.check_start), 빈 입력 RECIPE_INVALID",
                 lambda n: n in START_REJECTS, _fix_start_reject),
    IntendedDiff("REAL_HEATER_STATE", "하니스 입력 대응: 가짜 상태 대신 실제 명령",
                 "v1 19a·19b·19d·22b 는 히터 레시피·히터 가스 상태를 가짜로(is_running·is_active = True) 세웠다 → v2 하니스는 "
                 "실제 명령으로 같은 상태를 만든다(HEATER_RECIPE_RUN 가스 없음 · HEATER_ON 가스 → Atmosphere PREPARING). 비교 단위는 같다",
                 lambda n: n in ("19a_heater_recipe_running_recipe_has_heater", "19b_heater_recipe_running_manual_start",
                                 "19d_start_blocked_by_heater_gas", "22b_heater_recipe_running_csv_without_heater")),
    IntendedDiff("ROW_ERROR_BY_CONFIG", "v2 설정: RF 보정은 설정(RF_CAL_FROM_CONFIG), 리스트 중 다음 행은 지금 설정으로 다시 검사(W-27 F)",
                 "v1 27c 는 STEP1 중 노트북 offset 칸을 비워 STEP2 행 오류를 냈다. v2 에는 그 칸이 없다. 같은 '리스트 중 다음 행 "
                 "검사 실패'를 v2 방식으로 낸다: STEP1 중 CONFIG_APPLY RF_OPERATING_MAX_W 100(params apply LIVE) → "
                 "process_engine._next_row 다시 검사가 STEP2 rf_power 150 거부 → run_start 없이 리스트 취소. 비교 단위는 같다",
                 lambda n: n == "27c_run_end_only_after_run_start"),
    IntendedDiff("EXIT_BY_CTRL_C", "v2 프로그램 종료: Ctrl+C 가 v1 창 닫기(closeEvent)와 같은 조건(app.py 종료 절, App.exit_check)",
                 "v1 15a·15b 는 노트북 창 닫기였다. v2 노트북 화면은 브라우저 페이지(결정 7)라 같은 입력은 콘솔 Ctrl+C"
                 "(App.on_ctrl_c)다: 공정 중 거부(15a), 대기 중 정상 종료 App.shutdown → 히터 레시피 정지·S41 히터 RUN=0(15b). "
                 "v2 콘솔 창 닫기는 거부할 수 없는 강제 종료(App.force_exit, 결정 4)라 여기서 비교하지 않는다. v1 은 대기 중에도 "
                 "확인창(Yes)을 띄우고 히터 레시피 stop 을 늘 불렀다(돌지 않으면 아무 일 없음) → v2 는 히터 운전·레시피 중에만 "
                 "확인(5초 안에 Ctrl+C 한 번 더)하고 레시피가 돌 때만 정지하므로, 하니스는 15b 에 히터 레시피(가스 없음)를 "
                 "배경으로 돌려 같은 입력(확인 Yes)·같은 단위를 만든다. 비교 단위는 같다",
                 lambda n: n in ("15a_close_during_process", "15b_close_idle_yes")),
    # ── 작업 R-3 시뮬레이터 변형(실제 고장 → v2 안전 규칙) ──
    IntendedDiff("SIM_RULE_ABORT", "v2 S38A 유량 이탈은 경고만(safety_rules S38A release '경고만, 공정 계속')",
                 "v1 04a·04b 는 컨트롤러 안 critical_error(Ar 유량 이탈, 정지 요청 없음)로 끝났다. v2 에서 유량 이탈은 공정을 "
                 "멈추지 않으므로 시뮬레이터는 MAIN 중 v2 가 중단하는 장비 고장을 낸다: 방전 전류 10 % → 파워도 10 % 라 S31C DC_POWER_DEVIATION(5 s)이 S31B 저전류(10 s)보다 먼저, "
                 "MFC 무응답 → S52 MFC_COMM_LOST(W-23). 안전 규칙 중단은 공정 밖에서 정지를 요청하므로(SafetyEngine.abort → "
                 "정지 순서 abort) 'critical_error 직후' 앞에 정지 요청 단위가 생기고 run_end 사유는 그 규칙의 코드",
                 lambda n: n in ("04a_sim_dc_low_current", "04b_sim_mfc_no_response"), _fix_sim_rule_abort),
    IntendedDiff("SIM_HEATER_FAULT_OWNER", "v2 S16: 히터 이상은 공정·히터 레시피가 히터를 쓸 때만 공정 중단(safety._heater_fault_acts, "
                 "v1 main.py:3620-3622 와 같음)",
                 "v1 23a·23b 는 히터 이상 문구를 창 중단에 직접 넣었다(히터 안 쓰는 수동 공정). 실제 TC1 단선(plc_sim.tc_fail)을 "
                 "S16 이 공정 중단으로 잡으려면 히터를 쓰는 쪽이 있어야 해서 히터 레시피(가스 없음)를 배경으로 돌린다. "
                 "S16 이 같은 tick 에 히터를 끄고 레시피를 HEATER_FAULT 로 끝내면 safety.heater_recipe_failed 가 먼저 공정을 "
                 "중단하고(abort 규칙 heater_recipe) S16 자신의 중단은 also 로 남는다. 첫 사유는 둘 다 HEATER_FAULT. "
                 "레시피가 사용자 정지로 끝나지 않으니 heater_recipe_stop 단위도 없다. 비교 단위는 같다",
                 lambda n: n in ("23a_sim_heater_tc_fail", "23b_sim_heater_tc_fail_then_mv_closed")),
    IntendedDiff("SIM_MV_FAULT_CODE", "v2 S2·S3: MV 닫힘·MV 인터락 해제 지속은 공정 중(딜레이 행 포함, safety.py states=ACT) 중단",
                 "v1 23c·23d 의 창 설비 이상 중단(_abort_process_by_fault)은 v1 에서도 MV 닫힘(main.py:4275)·인터락 해제(main.py:4296)가 "
                 "부르는 같은 경로다. 시뮬레이터 PLC 로 그 고장을 실제로 내면 run_end 사유는 v2 규칙 코드(S2 MV_CLOSED). "
                 "딜레이 행(23d)은 장비가 없어 정지 순서·run_end 없이 리스트만 취소(SafetyEngine.abort needs_stop_sequence)",
                 lambda n: n in ("23c_sim_mv_closed", "23d_sim_mv_interlock_lost"), _fix_sim_code),
    IntendedDiff("SIM_IDLE_HEATER_FAULT", "v2 S16 release: 공정·히터 레시피가 히터를 쓰지 않으면 RUN OFF·알림만",
                 "v1 23e(대기 중 설비 이상, 아무 동작 없음)를 실제 TC1 단선으로: S16 이 잡아도 공정 단위는 생기지 않는다. 비교 단위는 같다",
                 lambda n: n == "23e_sim_heater_tc_fail_idle"),
    # ── 골든 시나리오 밖 — v1 과 다르지만 v2 방식 유지(사용자 결정 2026-10-20, 근거 기록) ──
    IntendedDiff("RF_ENABLE_OFF_WITH_RF", "사용자 결정 2026-10-20 ⑥: RF 를 끌 때 enable(M00200)도 같이 OFF",
                 "v1 은 RF 를 끌 때 D00040 만 0 으로 쓰고 M00200 은 비상 정지에서만 껐다(device/PLC.py send_rfpower_command·"
                 "on_emergency_stop) → v2 RF_SAFE_OFF 는 D00040=0 뒤 M00200=0(devices.RF diffs)",
                 lambda n: False, golden=False),
    IntendedDiff("RFP_INTERLOCK_ABORT", "사용자 결정 2026-10-20 ⑥: RF Pulse 인터록 열림 즉시 중단(S49)",
                 "v1 에는 CESAR 162 인터록 비트 판정이 없다 → v2 는 RF Pulse 사용 공정에서 rfp.itl_open 이면 즉시 중단(devices.RFPULSE diffs)",
                 lambda n: False, golden=False),
    IntendedDiff("HEATER_RECIPE_RAMP_MAX", "사용자 결정 2026-10-20 ⑥: 히터 레시피 램프 상한 60 °C/min",
                 "v1 히터 레시피(controller/heater_recipe.py)에는 램프 상한이 없다(공정 레시피만 core/params.py:364 60 °C/min) → "
                 "v2 는 히터 레시피에도 HEATER_RECIPE_RAMP_MAX_C_PER_MIN(60)",
                 lambda n: False, golden=False),
    IntendedDiff("PLC_HEARTBEAT_EVERY_TICK", "사용자 결정 2026-10-20 ⑥: PLC 하트비트(D00014) 매 tick",
                 "v1 은 HEATER_WD_PERIOD_MS(3 s)마다(device/PLC.py:1110-1163) → v2 는 1초 tick 마다(devices.PLC diffs)",
                 lambda n: False, golden=False),
    # ── W-27~W-29(2026-12) — 골든 시나리오가 다루지 않는 v1 과의 차이(근거 기록용, golden=False) ──
    IntendedDiff("INTERNAL_ERROR_ACTS", "W-27 A(독립 검토 1·3): 제어 처리 예외는 공정을 멈추고 히터를 끈다",
                 "v1 은 예외를 로그·챗으로 알리고 그대로 계속(main.py _excepthook) → v2 는 1초 처리·안전 평가의 제어 호출이 예외면 "
                 "PROGRAM_INTERNAL_ERROR 로 공정 중단·히터 끔, 같은 곳이 INTERNAL_ERROR_ALL_STOP_COUNT 번 이어지고 출력이 켜져 있으면 "
                 "공정 출력 끄기(W-30 — 처음 W-27 은 ALL STOP)",
                 lambda n: False, golden=False),
    IntendedDiff("TICK_STALL_ALL_STOP", "W-27 B: 1초 처리가 멈추면 끈다(W-30 부터 공정 출력 끄기)",
                 "v1 에는 1초 처리 감시가 없다 → v2 는 TICK_STALL_ALL_STOP_SEC 넘게 1초 처리가 돌지 않거나(TICK_STALLED) 1초 처리·정지 순서 "
                 "스레드가 예외로 끝나면(THREAD_DIED) 출력이 켜져 있을 때만 공정 출력 끄기, 켜진 출력이 없으면 error 사건만"
                 "(W-30 — 처음 W-27 은 ALL STOP; 키 이름은 그대로)",
                 lambda n: False, golden=False),
    IntendedDiff("STOP_RESULT_REASON", "W-27 C: STOP 이 정지 순서를 시작하지 못하면 거부 사유로 알린다",
                 "v1 STOP 은 늘 받았다 → v2 는 정지 순서를 시작하지 못하면 STOP_NOT_STARTED, 정지 중 표시만 남고 순서가 돌지 않으면 "
                 "STOP_SEQUENCE_STUCK(공정 출력 끄기 — W-30, 처음 W-27 은 ALL STOP)",
                 lambda n: False, golden=False),
    IntendedDiff("RECIPE_RECHECK_ON_CONFIG", "W-27 D(독립 검토 2): 설정이 바뀌면 적재한 레시피를 다시 검사",
                 "v1 은 적재 때 한 번만 검사 → v2 는 설정 적용 뒤 적재 레시피를 다시 검사해 맞지 않으면 시작을 RECIPE_RECHECK_FAILED 로 거부"
                 "(RFPULSE_MAX_POWER 를 낮춰도 1초 처리가 죽지 않음)",
                 lambda n: False, golden=False),
    IntendedDiff("POWER_OFF_UNTIL_CONFIRMED", "W-28 H·I(독립 검토 5·6): DC·RF Pulse 는 OFF 가 확인될 때까지 켜졌을 수 있음으로 둔다",
                 "v1 RF Pulse 는 확인형 OFF 를 한 번 다시 보내고 실패면 경고만(device/RFpulse.py:1111 _enqueue_rf_off_confirmed) → v2 는 "
                 "RFPULSE_OFF_RETRY_SEC 부터 두 배씩(최대 COMM_OUTAGE_LOG_SEC) 꺼질 때까지 다시 끄고, 공정 플래그·정지 순서 4·5단계 조건·"
                 "끊김 감시(S30·S34C)를 OFF 확인 전까지 유지(DC_OFF_UNCONFIRMED·RFP_OFF_UNCONFIRMED)",
                 lambda n: False, golden=False),
    IntendedDiff("IG_FILAMENT_AFTER_COMM_LOSS", "W-28 J(독립 검토 7): IG 끊김 중단 뒤 IG 가 돌아오면 공정이 켠 Filament 를 끈다",
                 "v2 S39B 중단은 끊긴 IG 에 끄기를 보낼 수 없어 Filament 가 켜진 채 남았다 → 복구 때 끄고(IG_RECOVERED_SAFE), "
                 "확인 못 한 채 공정이 끝나면 남긴 출력(filament)으로 옮긴다",
                 lambda n: False, golden=False),
    IntendedDiff("HEATER_STOP_WHILE_PLC_DOWN", "W-28 K(독립 검토 8): PLC 가 끊겨도 히터 정지 명령은 받는다",
                 "v1 은 PLC 연결을 보지 않고 히터 레시피를 멈췄다(main.py RECIPE_HEATER_STOP — 끊긴 동안 PLC 쓰기는 실패). 이전 v2 는 "
                 "LINK_DOWN 으로 거부 → 지금 v2 는 받아 두고 PLC 가 돌아오면 히터를 끈다(HEATER_STOP·HEATER_RECIPE_STOP 조건에서 PLC_LINK_UP 을 뺌)",
                 lambda n: False, golden=False),
    IntendedDiff("RECORDER_HEALTH", "W-29 L(독립 검토 9): 기록 저장 실패·버림을 알린다",
                 "v1 은 기록 쓰기 실패를 로그에만 남긴다 → v2 는 첫 실패·버림에 경고 RECORDER_FAILED 한 번, RECORDER_RECOVER_SEC 동안 "
                 "새 문제 없이 다시 저장되면 RECORDER_RECOVERED 한 번, state.recorder 에 지금 상태",
                 lambda n: False, golden=False),
    IntendedDiff("MFC_CONNECT_NEEDS_REPLY", "W-29 M(독립 검토 10): MFC 연결은 유효한 응답이 하나 이상 있어야 성공",
                 "v1 은 포트가 열리면 연결 성공 표시(device/MFC.py:183 _open_port, 재연결 정책 성공만 장비 응답) → v2 는 R70·R71(없으면 R69) 중 형식이 맞는 응답이 없으면 연결 실패로 "
                 "끊고 재연결(설정값 FS 로 '연결됨'이 되지 않음)",
                 lambda n: False, golden=False),
    IntendedDiff("SWALLOWED_ERRORS_REPORTED", "W-29 N(독립 검토 11): 삼키던 예외를 알린다",
                 "DC 측정 듣는 쪽·명령 처리 INTERNAL_ERROR·엔진 사건 전달의 예외를 버리지 않고 traceback 로그 + error 사건 internal_error"
                 "(같은 곳은 처음과 REPORT_EVERY 번마다). v1 은 Qt 슬롯 예외를 excepthook 으로 알림",
                 lambda n: False, golden=False),
    # ── W-30(2026-12-16) ──
    IntendedDiff("AUTO_OUTPUT_OFF_NOT_ALL_STOP", "W-30 A·B(사용자 결정 2026-12-16): ALL STOP 은 사람이 누르는 비상 버튼 전용",
                 "W-27 이 만든 자동 ALL STOP 7곳(같은 처리 연속 오류·1초 처리 멈춤·스레드 죽음·굳은 정지 표시·규칙 조치 실패·정지 순서 "
                 "목록·실행 실패)은 OUTPUT_OFF_SEQUENCE 로 — 히터 레시피·히터 RUN·공정 중단·DC·RF Pulse·RF DAC·셔터·Ar·O2 밸브·MFC 유량·"
                 "Ion Gauge Filament 만 끄고 Rotary·Turbo·RV·FV·MV·Vent·Door·Ionizer·부저는 그대로(error AUTO_OUTPUT_OFF). v1 에는 자동 "
                 "정지 경로가 없다. 사람이 누르는 ALL STOP(ALL_STOP_SEQUENCE, 코일 15개)은 v1 비상 정지 그대로",
                 lambda n: False, golden=False),
    IntendedDiff("PLC_CHANGE_ATTRIBUTION", "W-30 D: PLC 코일·센서의 명령 없는 변화를 알린다",
                 "v1 은 비트가 바뀌면 'name ON→OFF' 로그만(main.py plc_bit_changed, 누가 바꿨는지 없음) → v2 는 폴링마다 출력 코일·센서를 "
                 "비교해 PLC_CMD_ATTRIB_SEC 안의 프로그램 쓰기면 info PLC_COMMANDED_CHANGE(누가), 아니면 PLC_CHANGE_GROUP_SEC 동안 모아 "
                 "warn PLC_UNCOMMANDED_CHANGE(센서 → 코일, 구글챗 아님). 연결·재연결 첫 폴링은 기준만",
                 lambda n: False, golden=False),
)


def intended_for(name: str) -> List[IntendedDiff]:
    return [d for d in INTENDED_DIFFS if d.applies(name)]


def expected_units(name: str) -> List[tuple]:
    u = v1_units(golden_of(name))
    for d in intended_for(name):
        u = d.fix(name, u)
    return u


# ───────────── v1 입력 → v2 입력 ─────────────
_TRUE = {"1", "true", "yes", "y", "o", "on", "t"}


def _b(v) -> bool:
    return str(v).strip().lower() in _TRUE


def _n(v):
    if v is None:
        return None
    s = str(v).strip()
    if s == "":
        return None
    try:
        return float(s)
    except ValueError:
        return s                                    # 숫자가 아니면 그대로 — 레시피 검사가 거부한다


def csv_row(name="S1", **over) -> dict:
    """v1 tests/test_golden_process.csv_row 의 기본값(문자열 CSV 행)."""
    r = {"Process_name": name, "Ar": "1", "Ar_flow": "20", "O2": "0", "O2_flow": "0", "working_pressure": "5",
         "process_time": "1", "shutter_delay": "1", "use_rf_power": "0", "rf_power": "0", "use_dc_power": "1",
         "dc_power": "100", "use_rf_pulse": "0", "rf_pulse_power": "0", "rf_pulse_freq": "", "rf_pulse_duty": "",
         "use_dc_delay": "0", "use_heater": "0", "heater_temp": "0", "heater_ramp": "0", "gun1": "1", "gun2": "0",
         "G1 Target": "CeO2", "G2 Target": ""}
    r.update(over)
    return r


def delay_row(text) -> dict:
    return {"Process_name": text}


def v1_csv_to_row(r: dict) -> dict:
    """v1 CSV 행(문자열) → v2 레시피 행(값 타입 그대로) — 웹 가져오기가 할 일."""
    if set(r) == {"Process_name"} or (r.get("Process_name", "").lower().startswith("delay")):
        return {"process_name": r.get("Process_name")}
    out = {"process_name": r.get("Process_name") or None, "ar": _b(r.get("Ar")), "o2": _b(r.get("O2")),
           "working_pressure": _n(r.get("working_pressure")), "process_time": _n(r.get("process_time")),
           "shutter_delay": _n(r.get("shutter_delay")), "use_dc": _b(r.get("use_dc_power")),
           "use_rf": _b(r.get("use_rf_power")), "use_rf_pulse": _b(r.get("use_rf_pulse")),
           "use_dc_delay": _b(r.get("use_dc_delay")), "use_heater": _b(r.get("use_heater")),
           "gun1": _b(r.get("gun1")), "gun2": _b(r.get("gun2")),
           "g1_target": r.get("G1 Target") or "", "g2_target": r.get("G2 Target") or ""}
    if out["ar"]:
        out["ar_flow"] = _n(r.get("Ar_flow"))
    if out["o2"]:
        out["o2_flow"] = _n(r.get("O2_flow"))
    if out["use_dc"]:
        out["dc_power"] = _n(r.get("dc_power"))
    if out["use_rf"]:
        out["rf_power"] = _n(r.get("rf_power"))
    if out["use_heater"]:
        out["heater_temp"], out["heater_ramp"] = _n(r.get("heater_temp")), _n(r.get("heater_ramp"))
    return {k: v for k, v in out.items() if v is not None}


REMOTE_ARGS = {"useG1": True, "g1": "CeO2", "useG2": False, "useAr": True, "arFlow": 20, "useO2": False,
               "workingPressure": 5, "useRf": False, "useDc": True, "dcPower": 100, "shutterDelay": 1, "processTime": 1}


def remote_args_to_row(a: dict) -> dict:
    """v1 원격 PROCESS_START 인자(camelCase) → v2 행. 없는 키는 끔(v1 B1 26b). offset·param 은 받지 않는다(RF_CAL_FROM_CONFIG)."""
    b = lambda k: a.get(k) is True
    out = {"process_name": None, "ar": b("useAr"), "o2": b("useO2"), "working_pressure": _n(a.get("workingPressure")),
           "process_time": _n(a.get("processTime")), "shutter_delay": _n(a.get("shutterDelay")),
           "use_dc": b("useDc"), "use_rf": b("useRf"), "use_rf_pulse": b("useRfPulse"), "use_dc_delay": b("dcDelay"),
           "gun1": b("useG1"), "gun2": b("useG2"), "g1_target": a.get("g1") or "", "g2_target": a.get("g2") or ""}
    for flag, key, src in (("ar", "ar_flow", "arFlow"), ("o2", "o2_flow", "o2Flow"), ("use_dc", "dc_power", "dcPower"),
                           ("use_rf", "rf_power", "rfPower")):
        if out[flag]:
            out[key] = _n(a.get(src))
    return {k: v for k, v in out.items() if v is not None}


MANUAL = {"ar": True, "ar_flow": 20.0, "working_pressure": 5.0, "use_dc": True, "dc_power": 100.0, "shutter_delay": 1.0,
          "process_time": 1.0, "gun1": True, "g1_target": "CeO2"}


# ───────────── v2 하니스 ─────────────
class V2H:
    """시나리오 스크립트(생성기)를 tick 마다 진행하며 v2 단위를 모은다. 스크립트는 '기다릴 조건'을 yield 한다."""

    def __init__(self, tmp: Path, script: Callable[["V2H"], Any]) -> None:
        self.c = VirtualClock(start_wall=1_760_000_000.0)
        self.c.register()
        self.rig = ChkRig(self.c, tmp, cfg={"RFPULSE_ENABLED": True})   # v1 기록은 RF Pulse 컨트롤러가 있던 상태
        rig = self.rig
        self.plc = rig.sims["plc"]
        for k in ("mv", "turbo", "rotary", "fv"):
            self.plc.coils[A[k]] = True
        self.units: List[tuple] = []
        self._lk = threading.Lock()
        self.seq = -1
        self._abort_rule = ""
        self.aborts: List[tuple] = []           # (규칙, 사유 코드) — 안전 엔진 abort 사건(시뮬레이터 변형이 확인)
        self.fired: List[tuple] = []            # (규칙, 코드) — 안전 엔진 fired 사건
        self._frozen = None
        self._freeze_next = False
        self._app = None                        # 프로그램 종료(15a·15b) — App(Ctrl+C·정상 종료)을 이 시험대 위에
        self.app_out: List[str] = []            # App 콘솔 줄(비교하지 않음)
        self._exit = None                       # 정상 종료 진행: {"thread", "label", "done"}
        self.manual_row = dict(MANUAL)
        self._chain(rig.process, "on_event", self._on_proc)
        self._chain(rig.safety.engine, "on_event", self._on_safety)
        self._chain(rig.heater, "on_event", self._on_heater)
        self.gen = script(self)
        self.wait: Optional[Callable[[], bool]] = None
        self.done = False
        self.error: Optional[BaseException] = None
        rig.loop.tick_hooks.append(self._tick)

    @staticmethod
    def _chain(obj, attr, fn):
        old = getattr(obj, attr)

        def both(e):
            if old:
                old(e)
            fn(e)
        setattr(obj, attr, both)

    def _add(self, u: tuple) -> None:
        with self._lk:
            self.units.append(u)

    def _on_proc(self, e) -> None:
        if e.kind == "run_start":
            self._add(("run_start", e.data["name"], run_params(e.data["params"])))
        elif e.kind == "steps":
            self._add(("steps", [step_unit(s) for s in e.data["steps"]]))
        elif e.kind == "run_end":
            self._add(("run_end", e.data["status"], e.data["reason"]))

    def _on_safety(self, e) -> None:
        if e.kind == "fired":
            with self._lk:
                self.fired.append((e.rule, e.code))
            if e.rule == "S41":                         # 종료 때 히터 RUN=0(v1 sig.request_heater_run(False))
                self._add(("heater_run_off",))
        if e.kind == "abort":
            self._abort_rule = e.rule
            with self._lk:
                self.aborts.append((e.rule, e.code))
        elif e.kind == "seq_start" and (e.rule == "stop" or (e.rule == "abort" and self._abort_rule != "process")):
            # 공정 정지 요청 = 공정 밖(사용자·안전 규칙)이 정지를 요청한 것. 공정 엔진 안의 실패(v1: 컨트롤러가 스스로
            # critical_error → request_stop)는 v1 기록에도 정지 요청이 없다
            self._add(("stop_request",))
        elif e.kind == "step" and e.rule == "all_stop" and e.code == "PLC_OUTPUTS_OFF":
            self._add(("all_stop",))
            # v2 ALL STOP 은 시뮬레이터에서 1초 안에 끝난다 — v1 'ALL STOP 직후' check 는 출력 OFF 단계 바로 뒤의 상태로 찍는다
            if self._freeze_next:
                with self._lk:
                    self._frozen, self._freeze_next = (len(self.units), self.p.ui_check()), False

    def _on_heater(self, e) -> None:
        if e.kind == "recipe_finished" and e.code == "USER_STOP":
            self._add(("heater_recipe_stop",))

    # ── 진행 ──
    def _tick(self, t) -> None:
        self.seq = t.seq
        if self.done:
            return
        try:
            while True:
                if self.wait is not None and not self.wait():
                    return
                self.wait = next(self.gen)
        except StopIteration:
            self.done = True
            self.rig.loop.stop()
        except BaseException as ex:          # 스크립트 오류도 결과로
            self.error, self.done = ex, True
            self.rig.loop.stop()

    def run(self, max_ticks: int = 8000) -> List[tuple]:
        assert self.rig.start()
        try:
            self.rig.loop.run(max_ticks)
            if self._exit is not None:
                self._exit_end()
        finally:
            self.rig.stop()
        if self.error:
            raise self.error
        if not self.done:
            raise AssertionError(f"시나리오가 {max_ticks} tick 안에 끝나지 않음 — 상태 {self.rig.process.state}")
        return dedupe(self.units)

    def ticks(self, n: int = 1):
        target = self.seq + n
        yield lambda: self.seq >= target

    @property
    def p(self):
        return self.rig.process

    def _n(self, kind):
        return sum(1 for u in self.units if u[0] == kind)

    # ── v1 하니스 동작에 대응하는 것 ──
    def check(self, label: str) -> None:
        with self._lk:
            frozen, self._frozen = self._frozen, None
        if frozen is not None:                          # ALL STOP 직후 — 출력 OFF 단계에서 찍어 둔 상태를 그 자리에
            i, c = frozen
            with self._lk:
                self.units.insert(i, ("check", label, c["process_running"], c["csv_mode"], c["csv_index"],
                                      c["csv_delay_active"]))
            return
        c = self.p.ui_check()
        self._add(("check", label, c["process_running"], c["csv_mode"], c["csv_index"], c["csv_delay_active"]))

    def start(self):
        """노트북 Start(v1) — 적재돼 있으면 RECIPE_START, 아니면 수동 PROCESS_START. 노트북 동작이라 cmd 단위 없음."""
        if self.p.rows:
            r = self.rig.core.command("RECIPE_START", {})
        else:
            r = self.rig.core.command("PROCESS_START", {"row": dict(self.manual_row)})
        if not r.ok:
            self._add(("start_reject", r.reason))
        yield from self.ticks(1)

    def local(self, kind: str, args: Optional[dict] = None):
        n_all = sum(1 for u in self.units if u == ("all_stop",))
        self._freeze_next = kind == "ALL_STOP"          # 바로 뒤 check 를 출력 OFF 단계의 상태로
        self.rig.core.command(kind, args or {}, source=Source.HMI if kind in ("PROCESS_STOP", "ALL_STOP") else Source.WEB)
        if kind == "ALL_STOP":
            yield lambda: sum(1 for u in self.units if u == ("all_stop",)) > n_all     # 출력 OFF 단계까지 — 바로 check
            return
        yield from self.ticks(2)

    def remote(self, v1_cmd: str, args: Optional[dict] = None, cid: Any = 1, freeze: bool = False):
        """v1 원격 명령 → v2 명령(들). cmd 단위는 v1 처럼 명령 하나에 결과 하나.
        freeze(원격 ALL STOP 직후 check — 12b): 바로 뒤 check 를 출력 OFF 단계의 상태로, cmd 단위 다음 자리에."""
        args = dict(args or {})
        res = None
        n_all = sum(1 for u in self.units if u == ("all_stop",))
        for kind, a in self._map(v1_cmd, args):
            if freeze and kind == "ALL_STOP":
                self._freeze_next = True
            r = self.rig.core.command(kind, a)
            if r.ok and kind == "PLC_BUTTON":
                self._add(("plc_button", a["target"], a["on"]))
            if kind == "ALL_STOP" and r.ok:
                yield lambda: sum(1 for u in self.units if u == ("all_stop",)) > n_all
            res = r if res is None or res.ok else res
        unit = ("cmd", cid, res.ok, res.reason)
        with self._lk:
            if freeze and self._frozen is not None:     # all_stop · cmd · check(출력 OFF 단계 상태) 순서 — 뒤의 run_end 앞
                i, c = self._frozen
                self.units.insert(i, unit)
                self._frozen = (i + 1, c)
            else:
                self.units.append(unit)
        yield from self.ticks(1)

    @staticmethod
    def _map(cmd: str, a: dict) -> List[tuple]:
        if cmd in ("MV_button", "ION_button", "Rotary_button"):
            return [("PLC_BUTTON", {"target": V1_BUTTON[cmd], "on": a.get("on") is True})]
        if cmd == "Door_Button":
            on = a.get("on") is True
            return ([("PLC_BUTTON", {"target": "door_down", "on": False}), ("PLC_BUTTON", {"target": "door_up", "on": True})]
                    if on else [("PLC_BUTTON", {"target": "door_up", "on": False}),
                                ("PLC_BUTTON", {"target": "door_down", "on": True})])
        if cmd == "PROCESS_START":
            return [("PROCESS_START", {"row": remote_args_to_row(a)})]
        if cmd == "RECIPE_PROCESS_RUN":
            return [("RECIPE_LOAD", {"name": a.get("name") or "", "rows": [v1_csv_to_row(r) for r in a.get("rows") or []]})]
        if cmd == "RECIPE_PROCESS_START":
            return [("RECIPE_START", {})]
        if cmd in ("PROCESS_STOP", "ALL_STOP", "RECIPE_CLEAR"):
            return [(cmd, {})]
        return [(cmd, a)]                       # 모르는 명령 → UNKNOWN_COMMAND

    def drain(self, cmds: List[dict]):
        for c in cmds:
            yield from self.remote(c["command"], c.get("args"), c["id"])

    def load_local(self, rows: List[dict], label: Optional[str] = "적재 후"):
        """v1 노트북 파일 적재 → v2 RECIPE_LOAD(행). 노트북 동작이라 cmd 단위 없음(NO_LOCAL_FILE_LOAD)."""
        self.rig.core.command("RECIPE_LOAD", {"name": "recipe.csv", "rows": [v1_csv_to_row(r) for r in rows]})
        yield from self.ticks(1)
        if label:
            self.check(label)

    def load_local_fail(self):
        """없는 파일·읽기 오류 → v2 적재 실패(행 없음). 적재 실패는 이전 적재도 해제(v1 B2)."""
        self.rig.core.command("RECIPE_LOAD", {"name": "missing.csv", "rows": []})
        yield from self.ticks(1)

    def ctrl_run(self):
        """v1 ctrl_run(컨트롤러가 메인 공정까지) — v2 는 실제로 MAIN 에 들어갈 때까지 진행하고 '공정 중' check."""
        yield lambda: self.p.state == "MAIN"
        self.check("공정 중")

    def ctrl_finish(self):
        """v1 ctrl_finish(컨트롤러 finished) — v2 는 이번 행이 끝나(run_end) 다음 상태로 갈 때까지."""
        n_start = self._n("run_start")
        yield lambda: (self._n("run_end") >= n_start and
                       (self.p.state in ("IDLE", "LOADED", "CSV_DELAY") or
                        (self.p.state in ACT and self._n("run_start") > n_start)))
        yield from self.ticks(1)

    def advance(self, sec: int):
        yield from self.ticks(sec)

    def abort(self, code: str, internal: bool = False):
        """v1 _abort_process_by_fault(창이 정지 요청) → 안전 중단. v1 critical_error(컨트롤러 안의 장비 오류) → internal —
        공정 엔진 안의 실패와 같은 경로(rule "process", 정지 요청 단위 없음). INJECTED_FAULTS."""
        self.rig.safety.engine.abort(code, rule="process" if internal else "harness")
        yield from self.ticks(2)

    def plc_restarted(self):
        self.rig.safety.event("plc_restarted")
        yield from self.ticks(2)

    def plc_link(self, up: bool):
        w = self.rig.workers["plc"]
        if up:
            self.plc.faults = [f for f in self.plc.faults if f.kind != "disconnect"]
            yield lambda: w.ready
        else:
            self.plc.add_fault("disconnect", self.c.monotonic(), 1e9)
            yield lambda: not w.ready
        yield from self.ticks(1)

    # ── 작업 R 확장 세트 ──
    def heater_recipe(self):
        """v1 heater_recipe.is_running = True(가짜) → v2 실제 히터 레시피(가스 없음, 길게 유지). REAL_HEATER_STATE."""
        r = self.rig.core.command("HEATER_RECIPE_RUN", {"name": "bg", "steps": [{"target_c": 40, "ramp_c_per_min": 6,
                                                                                 "soak_min": 600}]})
        assert r.ok, r
        yield lambda: self.rig.heater.recipe_running
        yield from self.ticks(2)

    def heater_gas(self):
        """v1 heater_atmosphere.is_active = True(가짜) → v2 히터 켜기(가스) — 가스 준비(Atmosphere PREPARING)부터 S5 대상."""
        r = self.rig.core.command("HEATER_ON", {"value": 40.0, "use_ar": True, "ar_flow": 20.0, "wp_mtorr": 5.0})
        assert r.ok, r
        yield lambda: self.rig.heater.atm.is_active()
        yield from self.ticks(1)

    def _plc_value(self, col: str):
        last = self.rig.plc.last
        return None if last is None else last.values.get(col)

    def mv_close(self):
        """v1 read_main_valve_state = (False, …) → 시뮬레이터 PLC 의 MV 코일(M00003) OFF. 폴링에 보일 때까지."""
        self.plc.coils[A["mv"]] = False
        yield lambda: self._plc_value("plc.mv") is False
        yield from self.ticks(1)

    def config_apply(self, **ch):
        """웹 설정 적용(CONFIG_APPLY) — 지금 저장 값에서 ch 만 바꾼다(비밀값은 웹에서 받지 않으므로 뺀다)."""
        from v2.chk import params as P
        from v2.chk.system import param_schema_hash
        st = self.rig.store
        secret = {p.key for p in P.PARAMS if p.scope.value == "secret"}
        vals = {k: v for k, v in st.values.items() if k not in secret}
        vals.update(ch)
        r = self.rig.core.command("CONFIG_APPLY", {"version": st.version + 1, "values": vals,
                                                   "schemaHash": param_schema_hash(), "requestedBy": "golden"})
        assert r.ok and all(self.rig.cfg[k] == v for k, v in ch.items()), r
        yield from self.ticks(1)

    # ── 시뮬레이터 실제 고장(작업 R-3) ──
    def wait_abort(self, n_before: int):
        """안전 엔진이 공정 중단(abort 사건)을 낼 때까지."""
        yield lambda: len(self.aborts) > n_before

    def wait_fired(self, rule: str):
        yield lambda: any(r == rule for r, _ in self.fired)

    # ── 프로그램 종료(작업 R — 15a·15b, EXIT_BY_CTRL_C) ──
    @property
    def app(self):
        if self._app is None:
            from v2.chk.app import App
            self._app = App(system=self.rig, clock=self.c, print_fn=self.app_out.append)
        return self._app

    def exit_request(self, label: str, confirm: bool = False):
        """v1 창 닫기(closeEvent) → v2 Ctrl+C(App.on_ctrl_c, v1 closeEvent 와 같은 조건). confirm = v1 확인창 Yes →
        v2 는 5초 안에 Ctrl+C 한 번 더. 거부면 ("exit", False) 뒤 check. 받아들이면 정상 종료(App.shutdown)가 시스템을
        멈추므로(1초 루프 포함) 다른 참가자 스레드에서 부르고, 끝 처리(("exit", True)·check)는 run() 이 한다."""
        r = self.app.on_ctrl_c()
        if confirm and r == "confirm":
            r = self.app.on_ctrl_c()
        if r != "exit":
            self._add(("exit", False))
            yield from self.ticks(1)
            self.check(label)
            return
        ex = self._exit = {"label": label, "done": False}
        real_stop = self.rig.stop

        def stop():
            # 실제 앱은 tick 밖 스레드에서 멈춘다 — 가상 시계 참가자에서 빠져야 worker 가 기다림 없이 끝난다(join 정체 방지)
            self.c.unregister()
            real_stop()
        self.rig.stop = stop

        def go():
            try:
                self.app.shutdown()
            except BaseException as e:             # 종료 오류도 결과로
                ex["error"] = e
            finally:
                ex["done"] = True
        ex["thread"] = self.c.start_thread(go, "golden-shutdown")
        yield lambda: False                             # 정상 종료가 1초 루프를 멈춘다

    def _exit_end(self) -> None:
        ex = self._exit
        while not ex["done"]:                           # 기한 있는 기다림 — 종료 스레드·worker 가 가상 시각을 쓴다
            self.c.wait_until(self.c.monotonic() + 1.0, lambda: ex["done"])
        ex["thread"].join(5.0)
        del self.rig.stop                               # 원래 stop(run 의 finally 가 한 번 더 — 이미 멈춘 시스템)
        if ex.get("error") is not None:
            self.error = ex["error"]
        self._add(("exit", True))
        self.check(ex["label"])
        self.done = True


# ───────────── 시나리오(v1 스크립트와 같은 입력) ─────────────
def _manual(h):
    yield from h.start()
    yield from h.ctrl_run()


def s01_manual_complete(h):
    h.check("시작 전")
    yield from h.start()
    h.check("시작 직후")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("종료 후")


def s02_manual_user_stop(h):
    yield from _manual(h)
    yield from h.local("PROCESS_STOP")
    h.check("STOP 직후")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s03_manual_all_stop(h):
    yield from _manual(h)
    yield from h.local("ALL_STOP")
    h.check("ALL STOP 직후")
    yield from h.ctrl_finish()
    h.check("종료 후")


def _critical(h):
    yield from h.abort("FLOW_DEVIATION", internal=True)
    h.check("critical_error 직후")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s04a_critical_error_local(h):
    yield from _manual(h)
    yield from _critical(h)


def s04b_critical_error_erp(h):
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS))
    yield from h.ctrl_run()
    yield from _critical(h)


def s05_connection_failed(h):
    h.rig.sims["dc"].add_fault("disconnect", h.c.monotonic(), 1e9)
    yield lambda: not h.rig.workers["dc"].ready
    yield from h.start()
    h.check("연결 실패 후")


def s08a_csv_stop_during_delay(h):
    yield from h.load_local([csv_row("S1"), delay_row("delay 10s"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    yield from h.advance(2)
    yield from h.local("PROCESS_STOP")
    h.check("딜레이 중 STOP 뒤")
    yield from h.ticks(1)                              # 늦은 finished — v2 에는 없음
    h.check("늦은 finished 뒤")


def s08b_csv_stop_during_step(h):
    yield from h.load_local([csv_row("S1"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.local("PROCESS_STOP")
    h.check("STEP 1 중 STOP 뒤")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s17a_csv_step_all_stop(h):
    yield from h.load_local([csv_row("S1"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.local("ALL_STOP")
    h.check("ALL STOP 직후")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s17b_csv_delay_all_stop(h):
    yield from h.load_local([csv_row("S1"), delay_row("delay 10s"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    yield from h.advance(2)
    yield from h.local("ALL_STOP")
    h.check("딜레이 중 ALL STOP 뒤")
    yield from h.ticks(1)
    h.check("늦은 finished 뒤")


def s18a_manual_plc_restarted(h):
    yield from _manual(h)
    yield from h.plc_restarted()
    h.check("PLC 재기동 감지 뒤")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s18b_csv_delay_plc_restarted(h):
    yield from h.load_local([csv_row("S1"), delay_row("delay 10s"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    yield from h.advance(2)
    yield from h.plc_restarted()
    h.check("딜레이 중 PLC 재기동 감지 뒤")


def s18c_idle_plc_restarted(h):
    h.check("대기")
    yield from h.plc_restarted()
    h.check("PLC 재기동 감지 뒤")


def s23a_manual_fault_abort(h):
    yield from _manual(h)
    yield from h.abort("HEATER_FAULT")
    h.check("설비 이상 중단 직후")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s23b_manual_fault_twice(h):
    yield from _manual(h)
    yield from h.abort("HEATER_FAULT")
    yield from h.abort("MV_CLOSED")
    h.check("설비 이상 두 번 뒤")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s23c_csv_step_fault(h):
    yield from h.load_local([csv_row("S1"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.abort("HEATER_FAULT")
    h.check("설비 이상 직후")
    yield from h.ctrl_finish()
    h.check("스텝 종료 뒤")


def s23d_csv_delay_fault(h):
    yield from h.load_local([csv_row("S1"), delay_row("delay 10s"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    yield from h.advance(2)
    yield from h.abort("HEATER_FAULT")
    h.check("딜레이 중 설비 이상 뒤")


def s23e_idle_fault(h):
    h.check("대기")
    yield from h.abort("HEATER_FAULT")
    h.check("설비 이상 뒤")


def s23f_idle_all_stop(h):
    h.check("대기")
    yield from h.local("ALL_STOP")
    h.check("ALL STOP 뒤")


def s23g_manual_all_stop_with_heater_recipe(h):
    r = h.rig.core.command("HEATER_RECIPE_RUN", {"name": "bg", "steps": [{"target_c": 40, "ramp_c_per_min": 6, "soak_min": 600}]})
    assert r.ok, r
    yield from h.ticks(2)
    yield from _manual(h)
    yield from h.local("ALL_STOP")
    h.check("ALL STOP 직후")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s23h_chk_csv_save_failed(h):
    yield from _manual(h)
    yield from h.ctrl_finish()
    h.check("종료 후")


def s23i_chk_csv_exception(h):
    yield from _manual(h)
    yield from h.ctrl_finish()
    h.check("종료 후")


def s23j_idle_stop(h):
    h.check("대기")
    yield from h.local("PROCESS_STOP")
    h.check("STOP 뒤")


def s23k_csv_step_plc_restarted(h):
    yield from h.load_local([csv_row("S1"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.plc_restarted()
    h.check("PLC 재기동 감지 뒤")
    yield from h.ctrl_finish()
    h.check("스텝 종료 뒤")


def s24a_remote_plc_buttons(h):
    yield from h.remote("MV_button", {"on": True}, 1)
    yield from h.remote("Door_Button", {"on": True}, 2)
    yield from h.remote("ION_button", {"on": True}, 3)
    yield from h.remote("MV_button", {"on": False}, 4)
    yield from h.remote("Door_Button", {}, 5)
    h.check("버튼 명령 뒤")


def s24b_unknown_command(h):
    yield from h.remote("FORMAT_C_DRIVE", {"x": 1})
    h.check("거부 뒤")


def s24c_modal_open_rejects_all(h):
    # v2 에는 노트북 확인창이 없다(NO_MODAL) — 같은 명령을 그대로 처리한다
    yield from h.drain([{"id": 11, "command": "MV_button", "args": {"on": True}},
                        {"id": 12, "command": "PROCESS_START", "args": {}}])
    h.check("거부 뒤")


def s24d_erp_rejected_then_resumed(h):
    yield from h.ticks(4)                               # ERP 거부·재개는 로그만 — 비교 단위 없음


def s24e_several_commands_in_order(h):
    yield from h.drain([{"id": 21, "command": "MV_button", "args": {"on": True}},
                        {"id": 22, "command": "PROCESS_STOP", "args": {}},
                        {"id": 23, "command": "NOPE", "args": {}},
                        {"id": 24, "command": "ALL_STOP", "args": {}},
                        {"id": 25, "command": "RECIPE_PROCESS_START", "args": {}}])
    h.check("여러 건 뒤")


def s24f_recipe_run_without_rows(h):
    yield from h.remote("RECIPE_PROCESS_RUN", {"rows": []}, 31)
    yield from h.remote("RECIPE_PROCESS_RUN", {}, 32)
    h.check("뒤")


def s24g_recipe_start_without_loaded(h):
    yield from h.remote("RECIPE_PROCESS_START", {}, 41)
    h.check("뒤")


def s26a_loaded_recipe_remote_manual_fields_untouched(h):
    yield from h.load_local([csv_row("R1", dc_power="100")])
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS, dcPower=150, workingPressure=3, offset=9, param=9))


def s26b_missing_keys_turn_off(h):
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS))
    h.check("시작 뒤")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()


def s26c_rf_calibration_keep_or_override(h):
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS, useRf=True, rfPower=150), 1)
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS, useRf=True, rfPower=150, offset="6.5", param=" 1.2 "), 2)
    yield from h.ctrl_run()
    yield from h.ctrl_finish()


def s26d_input_error_fields_untouched(h):
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS, arFlow="", dcPower="abc"))
    h.check("거부 뒤")


def s26e_failed_load_releases_recipe(h):
    def good():
        yield from h.load_local([csv_row("G1"), csv_row("G2")], label=None)
        h.check("정상 적재")
    yield from good()
    yield from h.load_local_fail()
    h.check("없는 파일 뒤")
    yield from good()
    yield from h.load_local_fail()
    h.check("읽기 오류 뒤")
    yield from good()
    yield from h.load_local([{c: "" for c in csv_row("X")}], label=None)
    h.check("빈 레시피 뒤")
    yield from good()
    yield from h.load_local([csv_row("B1", working_pressure="abc")], label=None)
    h.check("첫 행 오류 뒤")


def s26f_start_uses_rows_read_at_load(h):
    yield from h.load_local([csv_row("L1", dc_power="100")], label="적재")
    yield from h.start()                                # 적재 뒤 파일을 고쳐도 적재한 행으로(v2 는 행을 받는다)
    h.check("Start 뒤")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("리스트 완료")


def s26g_recipe_names(h):
    yield from h.remote("RECIPE_PROCESS_RUN", {"name": "웹 레시피 A", "rows": [csv_row("W1")]}, 1)
    h.check("이름 있음")
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS), 2)
    yield from h.remote("RECIPE_PROCESS_RUN", {"rows": [csv_row("W2")]}, 3)
    h.check("이름 없음 → 파일 이름")
    yield from h.load_local([csv_row("L1")], label="노트북 적재 → 파일 이름")
    yield from h.remote("RECIPE_PROCESS_RUN", {"name": "웹 레시피 B", "rows": [csv_row("W4")]}, 4)


def s26h_recipe_clear(h):
    yield from h.remote("RECIPE_PROCESS_RUN", {"name": "웹 레시피 C", "rows": [csv_row("W1"), csv_row("W2")]}, 1)
    h.check("적재")
    yield from h.remote("RECIPE_CLEAR", {}, 2)
    h.check("해제 뒤")
    yield from h.remote("RECIPE_CLEAR", {}, 3)
    h.check("다시 해제 뒤")
    yield from h.remote("RECIPE_PROCESS_RUN", {"name": "웹 레시피 D", "rows": [csv_row("W3")]}, 4)
    yield from h.remote("RECIPE_PROCESS_START", {}, 5)
    yield from h.remote("RECIPE_CLEAR", {}, 6)
    h.check("공정 중 해제 요청 뒤")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()


def s26i_plc_buttons_need_link(h):
    yield from h.plc_link(False)
    yield from h.remote("MV_button", {"on": True}, 1)
    yield from h.plc_link(True)
    yield from h.remote("MV_button", {"on": True}, 2)
    yield from h.start()
    yield from h.remote("Rotary_button", {"on": True}, 3)
    yield from h.ctrl_run()
    yield from h.ctrl_finish()


def s26j_input_fields_reset_on_fail_and_clear(h):
    yield from h.load_local([csv_row("G1", dc_power="120")], label=None)
    yield from h.remote("RECIPE_CLEAR", {}, 1)
    yield from h.remote("RECIPE_CLEAR", {}, 2)
    yield from h.load_local_fail()
    yield from h.load_local([csv_row("G1", dc_power="120")], label=None)
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.remote("RECIPE_CLEAR", {}, 3)
    yield from h.ctrl_finish()
    h.check("④ 리스트 완료")


# ───────────── 작업 R — SET 밖 골든(v1 tests/test_golden_process·_more·_start·_csv_flow·_report_rules 와 같은 입력) ─────────────
def s06_csv_two_steps(h):
    yield from h.load_local([csv_row("S1"), csv_row("S2", dc_power="150", working_pressure="3")])
    yield from h.start()
    h.check("STEP 1 시작")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("STEP 1 종료 → STEP 2")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("리스트 완료")


def s07_csv_with_delay(h):
    yield from h.load_local([csv_row("S1"), delay_row("delay 3s"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("딜레이 시작")
    yield from h.advance(1)
    h.check("딜레이 1초 뒤")
    yield from h.advance(2)
    h.check("딜레이 끝 → STEP 3")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("리스트 완료")


def s09_csv_row2_value_error(h):
    yield from h.load_local([csv_row("S1"), csv_row("S2", working_pressure="abc")])     # 적재 때 2번째 행 검사로 실패
    h.check("2번째 행 오류 뒤")


def s10a_remote_process_start_ok(h):
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS))
    h.check("원격 시작 뒤")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("종료 후")


def s10b_remote_process_start_mv_closed(h):
    yield from h.mv_close()                             # v1 MV=OFF(·MV_INTERLOCK=ON) — v2 래더는 MV 가 꺼지면 인터락도 꺼짐
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS))
    h.check("거부 뒤")


def s11a_remote_recipe_run_start_ok(h):
    yield from h.remote("RECIPE_PROCESS_RUN", {"rows": [csv_row("W1"), csv_row("W2", dc_power="120")]}, 1)
    h.check("원격 적재 뒤")
    yield from h.remote("RECIPE_PROCESS_START", {}, 2)
    h.check("원격 시작 뒤")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("리스트 완료")


def s11b_remote_recipe_bad_file(h):
    yield from h.remote("RECIPE_PROCESS_RUN", {"rows": [csv_row("W1", working_pressure="abc")]}, 1)
    h.check("원격 적재 뒤")
    yield from h.remote("RECIPE_PROCESS_START", {}, 2)
    h.check("원격 시작 뒤")


def s12a_remote_process_stop(h):
    yield from _manual(h)
    yield from h.remote("PROCESS_STOP")
    h.check("원격 STOP 뒤")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s12b_remote_all_stop(h):
    yield from _manual(h)
    yield from h.remote("ALL_STOP", freeze=True)
    h.check("원격 ALL STOP 뒤")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s13a_loaded_recipe_local_start(h):
    yield from h.load_local([csv_row("R1", dc_power="100")])
    h.manual_row = dict(MANUAL, dc_power=150.0, working_pressure=3.0)    # 화면에 다른 수동값을 넣어도 적재 레시피가 돈다
    yield from h.start()
    h.check("시작 뒤")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("리스트 완료")


def s13b_loaded_recipe_remote_process_start(h):
    yield from h.load_local([csv_row("R1", dc_power="100")])
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS, dcPower=150, workingPressure=3))   # 적재돼 있으면 거부(B1)
    h.check("거부 뒤")


def s14_plc_link_down_up(h):
    h.check("링크 업(출발)")
    yield from h.plc_link(False)
    h.check("링크 다운")
    yield from h.plc_link(True)
    h.check("링크 업(복구)")


def s15a_close_during_process(h):
    yield from h.start()
    yield from h.exit_request("종료 요청 뒤")              # 공정 중 → 거부(EXIT_BY_CTRL_C)


def s15b_close_idle_yes(h):
    yield from h.heater_recipe()                         # v2 확인은 히터 운전·레시피 중에만 — v1 확인창 Yes 에 대응
    yield from h.exit_request("종료 확인 Yes 뒤", confirm=True)


def s16a_csv_step1_critical_error(h):
    yield from h.load_local([csv_row("S1"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.abort("FLOW_DEVIATION", internal=True)     # v1 'O2 유량 이탈' critical_error(INJECTED_FAULTS)
    h.check("critical_error 직후")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s16b_csv_step1_connection_failed(h):
    yield from h.load_local([csv_row("S1"), csv_row("S2")])
    h.rig.sims["mfc"].add_fault("disconnect", h.c.monotonic(), 1e9)
    yield lambda: not h.rig.workers["mfc"].ready
    yield from h.start()
    h.check("연결 실패 후")


def s19a_heater_recipe_running_recipe_has_heater(h):
    yield from h.heater_recipe()
    yield from h.load_local([csv_row("S1"), csv_row("S2", use_heater="1", heater_temp="300")])
    yield from h.start()
    h.check("Start 뒤")


def s19b_heater_recipe_running_manual_start(h):
    yield from h.heater_recipe()
    yield from h.start()
    h.check("Start 뒤")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("종료 후")


def s19c_remote_start_while_running(h):
    yield from _manual(h)
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS, dcPower=150))
    h.check("원격 재시작 요청 뒤")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s19d_start_blocked_by_heater_gas(h):
    yield from h.heater_gas()
    yield from h.start()
    h.check("Start 뒤")


def s19e_recipe_first_row_delay(h):
    yield from h.load_local([delay_row("delay 3s"), csv_row("S1")])
    yield from h.start()
    h.check("Start 뒤(딜레이)")
    yield from h.advance(3)
    h.check("딜레이 끝 → STEP 2")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("리스트 완료")


def s19f_load_missing_file(h):
    yield from h.load_local_fail()
    h.check("적재 뒤")


def _start_after_failed_load(h):
    """v1: 적재 실패는 입력칸도 비운다(B2·26j) → Start = 빈 입력칸 수동 시작 → '입력 오류'. v2: 빈 행 PROCESS_START."""
    h.manual_row = {}
    yield from h.start()
    h.check("Start 뒤")


def s19g_load_table_raises(h):
    yield from h.load_local_fail()                      # 읽는 중 예외 → v2 적재 실패
    h.check("적재 뒤")
    yield from _start_after_failed_load(h)


def s19h_recipe_without_valid_rows(h):
    blank = {c: "" for c in csv_row("S1")}
    yield from h.load_local([blank, dict(blank, **{"G2 Target": "  "})], label="적재 뒤")
    yield from _start_after_failed_load(h)


def s19i_load_while_running(h):
    yield from _manual(h)
    yield from h.load_local([csv_row("S1")], label="로컬 적재 시도 뒤")
    yield from h.remote("RECIPE_PROCESS_RUN", {"rows": [csv_row("W1")]})
    h.check("원격 적재 시도 뒤")
    yield from h.ctrl_finish()
    h.check("종료 후")


def _run_to_end(h, n):
    for _ in range(n):
        yield from h.ctrl_run()
        yield from h.ctrl_finish()


def s22a_zero_delay_skipped(h):
    yield from h.load_local([csv_row("S1"), delay_row("delay 0s"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("STEP 1 종료 → 0초 딜레이 스킵 → STEP 3")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("리스트 완료")


def s22b_heater_recipe_running_csv_without_heater(h):
    yield from h.heater_recipe()
    yield from h.load_local([csv_row("S1"), csv_row("S2")])
    yield from h.start()
    h.check("STEP 1 시작")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("STEP 2 시작")
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("리스트 완료")


def s22c_long_delay_ticks_then_stop(h):
    yield from h.load_local([csv_row("S1"), delay_row("delay 2h"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("딜레이 시작")
    yield from h.advance(3)
    h.check("딜레이 3초 뒤")
    yield from h.advance(3600 + 1)                      # v1: 시계를 한 시간 건너뛴 뒤 한 틱 — v2 는 가상 시각으로 실제로 지나간다
    h.check("딜레이 1시간+4초 뒤")
    yield from h.local("PROCESS_STOP")
    h.check("STOP 뒤")


def s22d_last_row_is_delay(h):
    yield from h.load_local([csv_row("S1"), delay_row("delay 3s")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("딜레이 시작")
    yield from h.advance(3)
    h.check("딜레이 끝 → 리스트 완료")


def s22e_blank_process_names(h):
    yield from h.load_local([csv_row(""), csv_row("S2"), csv_row("")])
    yield from h.start()
    h.check("STEP 1 시작")
    yield from _run_to_end(h, 3)
    h.check("리스트 완료")


def s27a_web_recipe_temp_files(h):
    # v1 웹 레시피 임시 파일(정리 여부)은 비교 단위가 아니다 — v2 는 행을 바로 받아 임시 파일이 없다
    yield from h.remote("RECIPE_PROCESS_RUN", {"name": "웹 A", "rows": [csv_row("W1")]}, 1)
    h.check("정상 적재 뒤")
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    h.check("공정 끝")
    yield from h.remote("RECIPE_PROCESS_RUN", {"rows": [csv_row("B1", working_pressure="abc")]}, 2)
    h.check("첫 행 오류 뒤")
    yield from h.remote("RECIPE_PROCESS_RUN", {"name": "웹 C", "rows": [csv_row("W3")]}, 3)
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.remote("RECIPE_PROCESS_RUN", {"name": "웹 D", "rows": [csv_row("W4")]}, 4)
    yield from h.ctrl_finish()
    h.check("공정 끝(2)")
    yield from h.load_local([csv_row("L1")], label=None)
    yield from h.remote("RECIPE_PROCESS_RUN", {"name": "웹 E", "rows": [csv_row("W5")]}, 5)


def s27b_validate_all_rows_at_load(h):
    yield from h.load_local([csv_row("S1"), delay_row("delay 1m"), csv_row("S3", working_pressure="abc")],
                            label="3번째 행 오류")
    yield from h.load_local([delay_row("delay 1m"), csv_row("S2", working_pressure="abc")],
                            label="첫 행 딜레이 + 2번째 행 오류")
    yield from h.load_local([csv_row("S1"), delay_row("delay 1m"), csv_row("S3")], label="정상")


def s27c_run_end_only_after_run_start(h):
    yield from h.load_local([csv_row("S1"), csv_row("S2", use_rf_power="1", rf_power="150")], label=None)
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.config_apply(RF_OPERATING_MAX_W=100.0)   # v1: 노트북 offset 칸을 비움 → v2: 설정 적용(ROW_ERROR_BY_CONFIG)
    yield from h.ctrl_finish()                          # STEP1 done → STEP2 다시 검사 실패 → run_start 없이 리스트 취소
    h.check("STEP2 행 오류 뒤")


# ───────────── 작업 R-3 — 시뮬레이터 실제 고장 변형(SIM_FAULTS) ─────────────
def _sim_abort(h, inject):
    """inject() 로 시뮬레이터에 실제 고장을 넣고, v2 안전 규칙이 공정 중단을 낼 때까지 기다린다(하니스는 abort 를 부르지 않는다)."""
    n = len(h.aborts)
    inject()
    yield from h.wait_abort(n)


def s04a_sim_dc_low_current(h):
    yield from _manual(h)

    def low_current():
        h.rig.chamber.low_current = True               # 방전 전류 10 %(chamber.dc_operating_point) — 장비는 정상 응답
    yield from _sim_abort(h, low_current)
    h.rig.chamber.low_current = False
    h.check("critical_error 직후")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s04b_sim_mfc_no_response(h):
    yield from h.remote("PROCESS_START", dict(REMOTE_ARGS))
    yield from h.ctrl_run()
    t0 = h.c.monotonic()
    # 끊김 판정(MFC_COMM_LOSS_ABORT_SEC 30 s) 뒤 조금 더 무응답 — 정지 순서의 MFC 단계가 끝나게 그 뒤 돌아온다
    yield from _sim_abort(h, lambda: h.rig.sims["mfc"].add_fault(
        "no_response", t0, t0 + float(h.rig.cfg["MFC_COMM_LOSS_ABORT_SEC"]) + 5.0))
    h.check("critical_error 직후")
    yield from h.ctrl_finish()
    h.check("종료 후")


def _tc_fail(h):
    h.plc.tc_fail = True                                # TC1 단선 → 래더 TC_ERR·FAULT 래치·RUN OFF(plc_sim)


def s23a_sim_heater_tc_fail(h):
    yield from h.heater_recipe()                         # S16 이 공정을 멈추려면 히터를 쓰는 쪽이 있어야(SIM_HEATER_FAULT_OWNER)
    yield from _manual(h)
    yield from _sim_abort(h, lambda: _tc_fail(h))
    h.check("설비 이상 중단 직후")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s23b_sim_heater_tc_fail_then_mv_closed(h):
    yield from h.heater_recipe()
    yield from _manual(h)
    yield from _sim_abort(h, lambda: _tc_fail(h))
    yield from h.mv_close()                             # 두 번째 고장 — 정지 중이라 S2 를 평가하지 않음(S4), 첫 사유 유지
    h.check("설비 이상 두 번 뒤")
    yield from h.ctrl_finish()
    h.check("종료 후")


def s23c_sim_mv_closed(h):
    yield from h.load_local([csv_row("S1"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()

    def close():
        h.plc.coils[A["mv"]] = False
    yield from _sim_abort(h, close)
    h.check("설비 이상 직후")
    yield from h.ctrl_finish()
    h.check("스텝 종료 뒤")


def s23d_sim_mv_interlock_lost(h):
    yield from h.load_local([csv_row("S1"), delay_row("delay 10s"), csv_row("S2")])
    yield from h.start()
    yield from h.ctrl_run()
    yield from h.ctrl_finish()
    yield from h.advance(2)

    def itl():
        h.plc.itl_fault = True                          # MV 인터락(M00032) 해제 — MV_INTERLOCK_ABORT_MS 지속 뒤 S3
    yield from _sim_abort(h, itl)
    yield lambda: h.p.state != "CSV_DELAY"
    h.check("딜레이 중 설비 이상 뒤")


def s23e_sim_heater_tc_fail_idle(h):
    h.check("대기")
    _tc_fail(h)
    yield from h.wait_fired("S16")
    yield from h.ticks(2)
    h.check("설비 이상 뒤")


SCENARIOS: Dict[str, Callable] = {name[1:]: fn for name, fn in sorted(globals().items())
                                  if name[:1] == "s" and name[1:3].isdigit() and callable(fn) and not is_sim(name)}
SIM_SCENARIOS: Dict[str, Callable] = {name[1:]: fn for name, fn in sorted(globals().items())
                                      if name[:1] == "s" and name[1:3].isdigit() and callable(fn) and is_sim(name)}


@dataclass
class Result:
    name: str
    status: str                      # pass / intended / fail
    intended: List[str] = field(default_factory=list)
    diff: List[str] = field(default_factory=list)


def compare(name: str, actual: List[tuple]) -> Result:
    exp = expected_units(name)
    used = [d.id for d in intended_for(name) if d.id not in ("COUNT_TO_TIME",)
            or any(u[0] == "steps" for u in exp)]
    diff = []
    for i in range(max(len(exp), len(actual))):
        e = exp[i] if i < len(exp) else None
        a = actual[i] if i < len(actual) else None
        if not _unit_eq(e, a):
            diff.append(f"[{i}] v1(기대) {_short(e)}  ≠  v2 {_short(a)}")
            if len(diff) >= 8:
                break
    if diff:
        return Result(name, "fail", used, diff)
    return Result(name, "intended" if used else "pass", used, [])


def _unit_eq(e, a) -> bool:
    if e is None or a is None or e[0] != a[0] or len(e) != len(a):
        return False
    if e[0] == "run_start":
        return e[1] == a[1] and all(_num_eq(x[1], y[1]) for x, y in zip(e[2], a[2]))
    if e[0] == "steps":
        return len(e[1]) == len(a[1]) and all(_step_eq(x, y) for x, y in zip(e[1], a[1]))
    return all(_num_eq(x, y) for x, y in zip(e, a))


def _step_eq(x: dict, y: dict) -> bool:
    return (x["action"] == y["action"] and _num_eq(x["value"], y["value"]) and x["duration_sec"] == y["duration_sec"]
            and x["timer_purpose"] == y["timer_purpose"] and _deep_eq(x["params"], y["params"]))


def _deep_eq(a, b) -> bool:
    if isinstance(a, dict) and isinstance(b, dict):
        return set(a) == set(b) and all(_deep_eq(a[k], b[k]) for k in a)
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return len(a) == len(b) and all(_deep_eq(x, y) for x, y in zip(a, b))
    return _num_eq(a, b)


def _short(u) -> str:
    if u is None:
        return "(없음)"
    if u[0] == "steps":
        return f"steps({len(u[1])})"
    if u[0] == "run_start":
        return f"run_start({u[1]})"
    return str(u)


def run_scenario(name: str, tmp: Path) -> Result:
    h = V2H(tmp, SCENARIOS[name])
    actual = h.run()
    return compare(name, actual)


def run_sim_scenario(name: str, tmp: Path):
    """시뮬레이터 변형: (비교 결과, 하니스). 하니스의 aborts·fired 로 잡은 규칙을 확인한다."""
    h = V2H(tmp, SIM_SCENARIOS[name])
    actual = h.run()
    return compare(name, actual), h
