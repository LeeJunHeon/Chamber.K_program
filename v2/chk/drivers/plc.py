"""챔버K PLC 드라이버 — LS XGB 내장 Modbus RTU. RF power(DAC·ADC)와 히터(래더 PID) 포함.

읽기(한 번 = 블록 3개, devices.TICK_PLAN): FC1 0..95, FC1 160..320, FC3 D0..D60.
  - 1초 tick 읽기는 스냅샷 묶기(SnapshotBus)의 소스 read 로, 그 사이 250 ms 내부 폴링은 PlcFastPoller 가 한다.
  - 값 이름·주소는 snapshot_fields 의 plc·heater·rf 블록 source("plc:<devices.PLC_ADDRS 이름>")를 그대로 따른다.
  - 온도 레지스터는 부호 있는 0.1 °C(-1 = 센서 이상 → None). RF: 순방향 ADC 4000 = RF_FWD_FULL_SCALE_W(594.5 W),
    반사 ADC 4000 = RF_REF_FULL_SCALE_W(기본 600 W — W-22, 2026-11-25 실제 장비 두 점이 200 기준의 3배).
쓰기는 모두 worker 의 write·safety 요청으로만 — bench 에서는 worker 가 BENCH_READ_ONLY 로 거부하고,
  그와 별도로 이 드라이버의 Modbus 클라이언트도 읽기 전용이 된다(연결 초기화의 쓰기까지 막는 이중 보호).
연결할 때(prod·sim): 보류된 히터 OFF 적용 → 히터 한계값 쓰기 + 되읽기 확인(S13) → 재기동 감지 마커 쓰기.
워치독 하트비트: tick 마다 D00014 를 1 증가해 쓴다. 링크가 끊겼거나 bench 면 쓰지 않는다(PLC 래더가 10 s 뒤 히터를 끄게).
재기동 감지: 폴링마다 마커 D(PLC_SESSION_MARK_REG)를 비교, 2회 연속 다르면 이벤트 + 한계값·마커 다시 쓰기 + 블랙박스.
블랙박스: 폴링(250 ms) 원시 값 BLACKBOX_SECONDS 링버퍼. 링크가 PLC_COMM_LOSS_ABORT_SEC 끊기거나 재기동이면 1회 파일로.
명령 없는 변화(W-30 D): 폴링마다 출력 코일·센서를 직전 값과 비교한다. 프로그램이 그 코일에 같은 값을 쓴 지
  PLC_CMD_ATTRIB_SEC 안이면 명령에 의한 변화(info, 누가 썼는지), 아니면 명령 없이 바뀐 것 — PLC_CHANGE_GROUP_SEC 동안
  모아 warn 하나로(센서 변화를 앞에). 연결·재연결 뒤 첫 폴링은 기준만 잡는다.
안전 판정은 하지 않는다 — 값·이벤트만 낸다(SafetyEngine 이 판정).
"""
from __future__ import annotations

import collections
import random
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional

from v2.common.modbus_rtu import ModbusClient, to_signed
from v2.common.transport import Cancelled, ReadTimeout, TransportError
from v2.common.worker import SETTING_SUBMIT_S, Request, Result, Worker
from v2.chk import devices as D
from v2.chk import snapshot_fields as SF

COILS_A = (0, 96)        # FC1 0..95
COILS_B = (160, 161)     # FC1 160..320
REGS = (0, 61)           # FC3 D0..D60

_ADDR = {a.name: a for a in D.PLC_ADDRS}
_TEMP_REGS = {"heater_pv", "heater_pv2", "heater_sv", "heater_cur_sv", "heater_sv_ramp", "heater_sv2",
              "heater_sv_limit", "heater_ot2_limit", "heater_sv2_max"}
# 드라이버가 아니라 core(유지 모드·캐스케이드 — HeaterEngine)가 채운다
CORE_FIELDS = {"heater.hold", "heater.ctrl_mode", "heater.casc_state", "heater.r1", "heater.bias", "heater.bias_ff",
               "heater.bias_int", "heater.r1_lag", "heater.tc1_ema", "heater.sv2_map"}

# 히터 한계값(S13) — (ParamDef 키, D 주소 이름, 변환)
_RATE = lambda c_per_min: max(1, int(round(float(c_per_min) / 6.0)))     # 1 카운트/초 = 6 °C/min
_X10 = lambda c: int(round(float(c) * 10))
HEATER_LIMITS = (
    ("HEATER_SV_LIMIT_C", "heater_sv_limit", _X10),
    ("HEATER_MV_LIMIT", "heater_mv_limit", int),
    ("HEATER_RAMP_RATE_C_PER_MIN", "heater_ramp_rate", _RATE),
    ("HEATER_HOLDBACK_C", "heater_holdback", _X10),
    ("HEATER_OT_LIMIT_C", "heater_ot_limit", _X10),
    ("HEATER_OT2_LIMIT_C", "heater_ot2_limit", _X10),
    ("HEATER_SLOW_ZONE_C", "heater_slow_zone", _X10),
    ("HEATER_SLOW_RATE_C_PER_MIN", "heater_slow_rate", _RATE),
)

# ── 명령 없는 변화 감지(W-30 D) ──
# 프로그램이 쓰는 출력 코일(버튼 14개 + 히터 RUN + RF DAC enable) — 이름은 devices.PLC_ADDRS. buzz_stop 은 아래 제외 목록.
CHG_COILS = ("rotary", "rv", "fv", "mv", "vent", "turbo", "door_up", "door_down", "ar_valve", "o2_valve", "ms", "s1", "s2",
             "ion_remote_on", "heater_run", "rf_dac_enable")
# 센서(P 입력) — 프로그램이 쓰지 않으니 늘 '명령 없음'. 혼자 바뀌면 info(PLC_INPUT_CHANGE), 명령 없는 코일 변화와 함께면
# 그 warn 의 앞에(원인 쪽)
CHG_SENSORS = ("water", "air", "atm", "g1", "g2", "ion_run", "ion_lamp", "ion_ot")
# 래더 판정 비트(M) — 센서를 보고 래더가 계산하는 인터락. 원인이 아니라 결과라 warn 에서는 코일과 함께 '→' 뒤에
CHG_LADDER = ("mv_interlock", "heater_itl")
# 혼자 꺼져도 warn 인 설비 입력 — 냉각수·압축공기가 끊기면 래더가 펌프·히터를 끄거나 밸브가 움직이지 않는다
CHG_WARN_ON_LOSS = ("water", "air")
# 코일 명령 뒤 따라 바뀌는 센서 — 그 코일 명령이 PLC_CMD_ATTRIB_SEC 안에 있었으면 명령 변화 쪽에 붙인다
CHG_FOLLOWS = {"mv_interlock": "mv", "ion_run": "ion_remote_on", "ion_lamp": "ion_remote_on"}
# 비교하지 않는 비트와 근거(소음 — 명령 없이 바뀌는 것이 정상)
CHG_EXCLUDE = {
    "buzz_stop": "누를 때 켜기만 쓰고(v1 과 같게) 래더가 언제 되돌리는지는 래더에 달림 — 꺼짐이 늘 명령 없는 변화로 보임",
    "heater_rst": "쓰기 전용 펄스 — 래더가 다음 스캔에 스스로 0 으로 되돌린다",
    "heater_pv_sel": "RUN=0 이면 래더가 스스로 0 으로 되돌린다(2단 제어 해제)",
    "heater_pv_sel_eff": "래더가 pv_sel·RUN·TC2 상태로 계산하는 되읽기 비트",
    "heater_pid_run": "래더 PID 가 RUN·인터락에 따라 바꾸는 상태 비트",
    "heater_fault": "S16 이 판정하고 원인(과열·TC·워치독)을 따로 알린다",
    "heater_ot": "S16 이 판정해 알린다", "heater_tc_err": "S16 이 판정해 알린다", "heater_wd_err": "S16 이 판정해 알린다",
}
CHG_LABEL = {"heater_run": "히터 RUN", "rf_dac_enable": "RF DAC 출력 허용", "water": "Water", "air": "Air", "atm": "ATM",
             "g1": "G1", "g2": "G2", "mv_interlock": "MV 인터락", "heater_itl": "히터 인터락", "ion_run": "Ionizer 구동",
             "ion_lamp": "Ionizer 점등", "ion_ot": "Ionizer 수명 초과"}
# 쓰기를 부른 쪽(by) → 기록 글
BY_LABEL = {"web": "웹", "hmi": "노트북", "process": "공정", "safety": "안전 순서", "heater": "히터 엔진",
            "all_stop": "ALL STOP", "shutdown": "프로그램 종료", "pending": "보류된 히터 끄기", "app": "프로그램"}

# ── 끄기 보장(W-30 보완 A1) ──
# "마지막 명령이 끄기면, 통신이 끊겼다 돌아와도 결국 꺼지고 다시 켜지지 않는다." 끄기를 낸 대상(코일 이름·RF DAC·RF 허용·
# 히터 RUN)을 기억했다가, 끄기 뒤에 시작한 폴링에서 꺼짐으로 읽히면 지운다. 아직 켜져 있거나 쓰기가 실패했으면 링크가 살아 있는
# 동안 OFF_RESEND_PERIOD_S 마다 safety 순위로 다시 쓴다. 같은 대상에 나중에 켜기가 오면 지운다(꺼짐 확인 뒤 래더·사람이 켠 것은
# 건드리지 않는다). 공정 출력은 시간 제한 없이, 나머지 버튼 코일(펌프·MV·Vent·Door …)은 끄기를 낸 지 ALL_STOP_RESEND_SEC 안에
# 다시 쓸 수 있었을 때만 — 넘으면 끄지 않고 알린다(사용자 결정).
PROCESS_OFF = ("ms", "s1", "s2", "ar_valve", "o2_valve", "rf_dac", "rf_dac_enable", "heater_run")
PROCESS_OPEN = ("ms", "s1", "s2", "ar_valve", "o2_valve")             # 그중 여는 것(cancel_start)
OFF_RESEND_PERIOD_S = 1.0
OFF_ANNOUNCE_AFTER_S = 1.5         # 쓰기가 성공했는데 이만큼 지나도 꺼짐이 읽히지 않으면 남은 것으로 알린다
# 히터 설정 레지스터 되읽기 확인(W-30 보완 C15) — 지령과 되읽은 값이 HREG_MISMATCH_S 넘게 다르면 다시 쓰고(HREG_REWRITES 회),
# 그래도 다르면 경고. RUN 은 넣지 않는다(되읽기가 0 이라고 다시 켜지 않는다).
HREG_MISMATCH_S = 3.0
HREG_REWRITES = 2
HREG_SLOW_S = 30.0         # 경고 뒤 다시 쓰는 간격
HREG_NAME = {"heater_sv": "D00012", "heater_sv2": "D00035", "heater_mv_limit": "D00018", "heater_ramp_rate": "D00020",
             "heater_pv_sel": "M0004A"}

OFF_LABEL = {"rf_dac": "RF 설정값", "rf_dac_enable": "RF DAC 출력 허용"}


def off_label(name: str) -> str:
    return OFF_LABEL.get(name) or chg_label(name)


def chg_label(name: str) -> str:
    if name in CHG_LABEL:
        return CHG_LABEL[name]
    from v2.chk.commands import PLC_BUTTONS
    return next((b.label for b in PLC_BUTTONS if b.addr == name), name)


def chg_text(items: List[Dict[str, Any]]) -> str:
    """[{name, on}, …] → 'Turbo·Rotary·MV 꺼짐, Vent 켜짐' (나온 순서대로, 같은 방향끼리 묶음)."""
    order: List[bool] = []
    by_on: Dict[bool, List[str]] = {}
    for it in items:
        on = bool(it["on"])
        if on not in by_on:
            order.append(on)
            by_on[on] = []
        lb = chg_label(it["name"])
        if lb not in by_on[on]:
            by_on[on].append(lb)
    return ", ".join("·".join(by_on[on]) + (" 켜짐" if on else " 꺼짐") for on in order)


@dataclass(frozen=True)
class PlcEvent:
    kind: str          # link_up / link_down / heater_config_ok / heater_config_mismatch / plc_restarted /
                       # heater_residual_run / heater_off_pending / heater_off_applied / blackbox / marker_written
    detail: str
    reason: Optional[str] = None          # 사유 코드(commands)
    data: Dict[str, Any] = field(default_factory=dict)
    level: Optional[str] = None           # 없으면 reason 이 있을 때 warn, 없으면 info(W-30 D — 사유 코드가 있는 info 기록용)


@dataclass
class PlcPoll:
    t_wall: float
    coils: Dict[int, bool]
    regs: List[int]
    values: Dict[str, Any]
    t_mono: Optional[float] = None     # 읽기를 시작한 monotonic(끄기 확인 — 끄기 뒤에 시작한 폴링만 본다)


def heater_est_current(mv: Optional[int], cfg: Dict[str, Any]) -> float:
    """위상제어 실효값 추정(표시용) — v1 lib/config.heater_est_current."""
    import math
    if mv is None or mv < cfg["HEATER_MV_MIN"]:
        return 0.0
    span = cfg["HEATER_CURRENT_MV_FULL"] - cfg["HEATER_CURRENT_MV_ZERO"]
    x = (cfg["HEATER_CURRENT_MV_FULL"] - mv) / span
    a = min(max(x, 0.0), 1.0) * math.pi
    return float(cfg["HEATER_CURRENT_SCALE"]) * math.sqrt(max(0.0, (math.pi - a + math.sin(2 * a) / 2) / math.pi))


def rf_power_to_dac(w: float, cfg: Dict[str, Any]) -> int:
    """v1 RFpower._power_to_dac: (W/RF_MAX_POWER)×4000×gain + offset, 0~4000."""
    base = (float(w) / cfg["RF_MAX_POWER"]) * D.RF_DAC_FULL_SCALE
    return max(0, min(D.RF_DAC_FULL_SCALE, int(round(cfg["RF_CAL_OFFSET"] + base * cfg["RF_CAL_GAIN"]))))


class PlcDriver:
    def __init__(self, clock, worker: Worker, cfg: Dict[str, Any], writes_allowed: bool,
                 on_event: Optional[Callable[[PlcEvent], None]] = None,
                 blackbox_sink: Optional[Callable[[str, List[Dict[str, Any]]], None]] = None,
                 rng: Optional[random.Random] = None) -> None:
        self.clock = clock
        self.worker = worker
        self.cfg = cfg                     # 같은 설정 사전(웹 설정 적용이 그 자리에서 바꾼다)
        self.writes_allowed = writes_allowed
        self.on_event = on_event
        self.blackbox_sink = blackbox_sink
        self.rng = rng or random.Random()
        self.slave = cfg["PLC_SLAVE_ID"]
        self.last: Optional[PlcPoll] = None
        self.fast_listeners: List[Callable[[PlcPoll], None]] = []
        self.frame_listeners: List[Callable[[str, bytes], None]] = []
        n = max(1, int(cfg["BLACKBOX_SECONDS"] * 1000 / cfg["PLC_FAST_POLL_MS"]))
        self.blackbox: "collections.deque[PlcPoll]" = collections.deque(maxlen=n)
        self._marker: Optional[int] = None
        self._marker_mismatch = 0
        self._first_poll = True                    # 연결 뒤 첫 폴링(M00200 실제 값으로 맞춤)
        self._residual_checked = False             # S15 남은 RUN 정리는 프로그램 실행당 한 번(v1 PLC.py:220·1019·1079)
        # 끄기 보장(W-30 보완 A1) — 이름 → {t0, by, sent, inflight, failed, ok_at}
        self._off: Dict[str, Dict[str, Any]] = {}
        self._off_lock = threading.Lock()
        self._hreg: Dict[str, dict] = {}                 # 히터 설정 레지스터 지령(W-30 보완 C15)
        self._hreg_seq = 0
        self._off_announced: Dict[str, float] = {}      # OUTPUT_OFF_PENDING 로 알린 이름 → 알린 시각
        self._off_t_first: Optional[float] = None       # 이번 남은 끄기의 첫 알림 시각(OUTPUT_OFF_APPLIED 걸린 시간)
        self._heater_off_announced = False              # 예전 heater_off_pending·applied 사건(호환)
        self._heater_retry_said = False
        # 대상별 세대(W-30 보완 A2) — 끄기를 내면 +1, 그 전에 만든 켜기 쓰기는 실행 직전에 버린다(RF 는 _rf_gen)
        self._gen: Dict[str, int] = collections.defaultdict(int)
        self._wd_last_ok: Optional[float] = None   # 마지막 하트비트 성공(monotonic)
        self._wd_delay_warned = False
        self._wd_delay_max = 0.0
        self._wd = 0
        self._rf_set_w: Optional[float] = None
        self._rf_enabled = False
        self.rf_dac_now: Optional[int] = None   # D00040 의 마지막 값(쓴 것·읽은 것 중 뒤) — 램프다운 쓰기가 올리지 않게(W-30 보완 H)
        self._rf_gen = 0               # RF 끄기 세대(W-23 H4) — 끄기·ALL STOP·램프다운 때 +1, 그 전에 만든 DAC 쓰기는 늦게 실행돼도 버린다
        self._outage_since: Optional[float] = None
        self._outage_dumped = False
        worker.on_connect = self._on_connect
        self._prev_link = False
        # 명령 없는 변화(W-30 D)
        self._wrote: Dict[int, tuple] = {}         # 코일 주소 → (monotonic, 쓴 값, by) — 쓰기를 실행한 순간
        self._chg_prev: Optional[Dict[str, bool]] = None
        self._chg_base = True                      # 연결 뒤 첫 폴링은 기준만
        self._chg_grp: Optional[Dict[str, Any]] = None
        self._chg_lock = threading.Lock()

    # ───────── 공통 ─────────
    def _emit(self, kind: str, detail: str = "", reason: Optional[str] = None, **data) -> None:
        if self.on_event:
            self.on_event(PlcEvent(kind, detail, reason, data))

    def _emit_lv(self, level: str, kind: str, detail: str, reason: str, **data) -> None:
        if self.on_event:
            self.on_event(PlcEvent(kind, detail, reason, data, level))

    def _wc(self, c: ModbusClient, addr: int, on: bool, by: str) -> None:
        """코일 하나 쓰기 + 누가 썼는지 기록(W-30 D — 쓰기 직전에 남겨 실패해도 '명령이 있었음'으로 본다)."""
        self._wrote[addr] = (self.clock.monotonic(), bool(on), by or "app")
        c.write_coil(addr, on)

    def _wcs(self, c: ModbusClient, lo: int, values: List[bool], by: str) -> None:
        now = self.clock.monotonic()
        for i, v in enumerate(values):
            self._wrote[lo + i] = (now, bool(v), by or "app")
        c.write_coils(lo, values)

    def _client(self, session) -> ModbusClient:
        return ModbusClient(session, self.slave, self.cfg["PLC_TXN_TIMEOUT_MS"] / 1000.0,
                            retries=self.cfg["PLC_RETRY_COUNT"],
                            retry_delay_s=self.cfg["PLC_RETRY_DELAY_MS"] / 1000.0,
                            read_only=not self.writes_allowed,
                            on_frame=(self._frame if self.frame_listeners else None))

    def _frame(self, direction: str, data: bytes) -> None:
        for f in self.frame_listeners:
            f(direction, data)

    @property
    def link_up(self) -> bool:
        lo = self.worker.last_ok
        return bool(self.worker.connected and lo is not None and self.clock.monotonic() - lo <= 2.0)

    # ───────── 읽기 ─────────
    def _poll(self, session) -> PlcPoll:
        t0 = self.clock.wall()                    # 표본 시각 = 읽기를 시작한 시각
        m0 = self.clock.monotonic()
        c = self._client(session)
        a = c.read_coils(*COILS_A)
        b = c.read_coils(*COILS_B)
        regs = c.read_regs(*REGS)
        coils = {i + COILS_A[0]: v for i, v in enumerate(a)}
        coils.update({i + COILS_B[0]: v for i, v in enumerate(b)})
        poll = PlcPoll(t0, coils, regs, self._decode(coils, regs, self.clock.monotonic()), m0)
        self._after_poll(poll)
        return poll

    def _raw(self, name: str, coils: Dict[int, bool], regs: List[int]):
        a = _ADDR[name]
        return coils[a.addr] if a.kind == "coil" else regs[a.addr]

    def _decode(self, coils: Dict[int, bool], regs: List[int], now: Optional[float] = None) -> Dict[str, Any]:
        out: Dict[str, Any] = {}
        cfg = self.cfg
        for b in (SF.PLC_BLOCK, SF.HEATER_BLOCK, SF.RF_BLOCK):
            for f in b.fields:
                col = f"{b.name}.{f.name}"
                if not f.source.startswith("plc:"):
                    continue
                name = f.source[4:].split()[0]
                raw = self._raw(name, coils, regs)
                if name in _TEMP_REGS:
                    s = to_signed(raw)
                    out[col] = None if s == -1 else round(s * D.HEATER_TEMP_SCALE_C_PER_COUNT, 1)
                elif name == "rf_fwd_adc":
                    out[col] = round(raw * cfg["RF_FWD_FULL_SCALE_W"] / D.RF_ADC_FULL_SCALE, 2)
                elif name == "rf_ref_adc":
                    out[col] = round(raw * cfg["RF_REF_FULL_SCALE_W"] / D.RF_ADC_FULL_SCALE, 2)
                else:
                    out[col] = bool(raw) if _ADDR[name].kind == "coil" else int(raw)
        out["heater.current_est"] = round(heater_est_current(out["heater.mv"], cfg), 1)
        out["plc.marker_ok"] = None if self._marker is None else (regs[cfg["PLC_SESSION_MARK_REG"]] == self._marker)
        out["rf.set_w"] = self._rf_set_w
        out["rf.out_on"] = D.rf_output_on(out.get("rf.dac"), out.get("rf.fwd_w"))   # 호환용(5-21 ② — 화면은 cmd_on·uncommanded)
        # W-22 — 명령으로 켠 출력 = DAC 출력 허용(M00200) 켜짐 그리고 DAC 설정값(D00040) > 0, 명령 없이 출력 = 그 밖인데 Forward ≥ 기준
        en, dac, fwd = out.get("rf.dac_enable"), out.get("rf.dac"), out.get("rf.fwd_w")
        cmd_on = None if en is None or dac is None else (en is True and dac > 0)
        out["rf.cmd_on"] = cmd_on
        # W-25 A1 — 명령으로 끈 직후 Forward 읽은 값이 1~2 s 늦게 내려와도 '명령 없는 출력'으로 보지 않는다: cmd_on 이 참이었던
        # 마지막 읽기에서 RF_UNCOMMANDED_GRACE_SEC 안은 꺼지는 중(uncommanded 거짓 — 사건·표시 같은 판정). 0 이면 유예 없음.
        if now is not None and cmd_on:
            self._rf_cmd_on_t = now
        last_on = getattr(self, "_rf_cmd_on_t", None)
        grace = float(cfg.get("RF_UNCOMMANDED_GRACE_SEC", 0) or 0)
        settling = now is not None and last_on is not None and now - last_on < grace
        out["rf.uncommanded"] = None if cmd_on is None or fwd is None else (
            not cmd_on and not settling and fwd >= float(cfg["RF_UNCOMMANDED_FWD_W"]))
        return out

    def rf_uncommanded_track(self, row: Dict[str, Any]) -> None:
        """명령 없는 RF 출력(W-22) — 시작·끝 때 사건 한 번씩(표시 값과 같은 판정)."""
        u = row.get("rf.uncommanded")
        if u is None or u == getattr(self, "_rf_unc", False):
            return
        self._rf_unc = u
        if u:
            self._emit("rf_uncommanded", f"RF 가 명령 없이 출력 중 — RF 전원 앞면(LOCAL)에서 켰는지 확인 · Forward {row.get('rf.fwd_w')} W",
                       "RF_UNCOMMANDED", fwd_w=row.get("rf.fwd_w"))
        else:
            self._emit("rf_uncommanded_end", "명령 없는 RF 출력 끝", "RF_UNCOMMANDED_END", fwd_w=row.get("rf.fwd_w"))

    # ───────── 명령 없는 변화(W-30 D) ─────────
    def _track_changes(self, poll: PlcPoll) -> None:
        """폴링 하나 — 직전 폴링과 다른 코일·센서를 명령 변화(바로 info)와 명령 없는 변화(묶음)로 나눈다(worker 스레드)."""
        names = CHG_COILS + CHG_SENSORS + CHG_LADDER
        cur = {n: bool(poll.coils[_ADDR[n].addr]) for n in names}
        prev, self._chg_prev = self._chg_prev, cur
        now = self.clock.monotonic()
        if self._chg_base or prev is None:
            self._chg_base = False
            self._chg_flush(now)
            return
        attrib = float(self.cfg.get("PLC_CMD_ATTRIB_SEC", 3.0))
        cmd: List[Dict[str, Any]] = []
        unc: List[Dict[str, Any]] = []
        for n in names:
            if cur[n] == prev[n]:
                continue
            kind = "coil" if n in CHG_COILS else "sensor" if n in CHG_SENSORS else "ladder"
            item = {"name": n, "label": chg_label(n), "on": cur[n], "kind": kind}
            w = self._wrote.get(_ADDR[n].addr) if n in CHG_COILS else None
            lead = self._wrote.get(_ADDR[CHG_FOLLOWS[n]].addr) if n in CHG_FOLLOWS else None
            if w is not None and now - w[0] <= attrib and w[1] == cur[n]:
                cmd.append(dict(item, by=w[2]))
            elif lead is not None and now - lead[0] <= attrib:
                cmd.append(dict(item, by=lead[2]))
            else:
                unc.append(item)
        if cmd:
            parts, bys = [], []
            for it in cmd:
                if it["by"] not in bys:
                    bys.append(it["by"])
            for b in bys:
                parts.append(f"{chg_text([i for i in cmd if i['by'] == b])} ({BY_LABEL.get(b, b)})")
            self._emit_lv("info", "commanded_change", ", ".join(parts), "PLC_COMMANDED_CHANGE", changes=cmd)
        with self._chg_lock:
            if unc:
                if self._chg_grp is None:
                    self._chg_grp = {"t0": now, "items": []}
                self._chg_grp["items"].extend(unc)
        self._chg_flush(now)

    def _chg_flush(self, now: float) -> None:
        """모아 둔 명령 없는 변화 — 첫 변화부터 PLC_CHANGE_GROUP_SEC 가 지나면 사건 하나로. 코일이 하나라도 있거나 설비 입력
        (Water·Air)이 꺼졌으면 warn PLC_UNCOMMANDED_CHANGE('센서 → 코일·인터락'), 아니면 info PLC_INPUT_CHANGE."""
        win = float(self.cfg.get("PLC_CHANGE_GROUP_SEC", 2.0))
        with self._chg_lock:
            g = self._chg_grp
            if g is None or now - g["t0"] < win:
                return
            self._chg_grp = None
        items = g["items"]
        sens = [i for i in items if i["kind"] == "sensor"]
        coils = [i for i in items if i["kind"] == "coil"]
        lad = [i for i in items if i["kind"] == "ladder"]
        loss = any(i["name"] in CHG_WARN_ON_LOSS and not i["on"] for i in sens)
        head = f"{chg_text(sens)} → " if sens and (coils or lad) else chg_text(sens)
        text = head + chg_text(coils + lad)
        if coils:
            self._emit_lv("warn", "uncommanded_change", f"{text} (프로그램 명령 아님)", "PLC_UNCOMMANDED_CHANGE",
                          changes=sens + coils + lad, window_s=win)
        elif loss:
            self._emit_lv("warn", "uncommanded_change", f"{text} (설비 입력 확인)", "PLC_UNCOMMANDED_CHANGE",
                          changes=sens + lad, window_s=win)
        else:
            self._emit_lv("info", "input_change", text, "PLC_INPUT_CHANGE", changes=sens + lad, window_s=win)

    def _after_poll(self, poll: PlcPoll) -> None:
        self.last = poll
        self.blackbox.append(poll)
        try:
            self._track_changes(poll)
        except Exception as e:                     # 기록용 — 폴링·안전 판정을 막지 않는다
            self._emit("change_track_error", f"PLC 변화 비교 예외 {type(e).__name__}: {e}")
        mark = self.cfg["PLC_SESSION_MARK_REG"]
        if self._marker is not None and mark:
            if poll.regs[mark] == self._marker:
                self._marker_mismatch = 0
            else:
                self._marker_mismatch += 1
                if self._marker_mismatch >= 2:
                    got, exp = poll.regs[mark], self._marker
                    self._marker, self._marker_mismatch = None, 0
                    self._emit("plc_restarted", f"마커 D{mark:05d} 기대 0x{exp:04X}, 읽음 0x{got:04X} (2회 연속)",
                               "PLC_RESTARTED")
                    self.dump_blackbox("plc_restarted")
                    self.submit_write("재기동 뒤 히터 한계값·마커", self._init_writes, kind="write")
        self.rf_dac_now = int(poll.regs[_ADDR["rf_dac"].addr])
        if self._first_poll:
            self._first_poll = False
            self._rf_enabled = bool(poll.values.get("rf.dac_enable"))     # 내부 상태를 실제 M00200 으로(v1 종료 흔적 포함)
        if not self._residual_checked:              # 재연결 때는 다시 하지 않는다 — 가열 중 1~2 s 끊김에 히터가 꺼지지 않게
            self._residual_checked = True
            if poll.values["heater.run"]:
                self._emit("heater_residual_run", "첫 폴링에서 히터 RUN 이 켜져 있음(이전 세션)", "HEATER_RESIDUAL_RUN",
                           pv=poll.values["heater.pv"])
        if self._off or self._off_announced:          # 끄기 보장(W-30 보완 A1 — 예전 보류된 히터 OFF 를 합침)
            self._off_check_poll(poll)
            self._off_service(True)
        if self._hreg:
            self._hreg_check(poll)
        for f in self.fast_listeners:
            f(poll)

    def source_read(self, session, seq: int) -> Dict[str, Any]:
        """스냅샷 묶기의 소스 read — 정각 회차 폴링."""
        vals = dict(self._poll(session).values)
        self.rf_uncommanded_track(vals)
        return vals

    def fast_poll_request(self) -> Request:
        return Request("read", self._poll, deadline=self.clock.monotonic() + self.cfg["PLC_READ_DEADLINE_MS"] / 1000.0,
                       name="plc:fast")

    # ───────── 연결 초기화(worker 스레드) ─────────
    def _on_connect(self, session) -> None:
        c = self._client(session)
        c.read_regs(self.cfg["PLC_SESSION_MARK_REG"] or 10, 1)       # 프로브 — 응답이 있어야 링크 업
        self._first_poll = True
        self._chg_base = True                      # 끊긴 동안의 변화는 누가 바꿨는지 알 수 없다 — 첫 폴링은 기준만(W-30 D)
        self._marker, self._marker_mismatch = None, 0
        if self.writes_allowed:
            self._init_writes(session)

    def _init_writes(self, session) -> None:
        c = self._client(session)
        due = self._off_due(self.clock.monotonic(), connect=True)
        if due:                                    # 끊긴 동안 버려진 끄기 — 연결하자마자 다시(확인은 다음 폴링)
            self._off_write(c, due)
        self.push_heater_limits(c)
        mark = self.cfg["PLC_SESSION_MARK_REG"]
        if mark:
            m = self.rng.randint(0x1000, 0xFFFE)
            c.write_reg(mark, m)
            self._marker, self._marker_mismatch = m, 0
            self._emit("marker_written", f"D{mark:05d}=0x{m:04X}")

    def heater_limit_values(self) -> List[tuple]:
        return [(_ADDR[reg].addr, max(0, min(32767, conv(self.cfg[key]))), key)
                for key, reg, conv in HEATER_LIMITS]

    def push_heater_limits(self, c: ModbusClient) -> List[str]:
        """한계값 쓰기 + 되읽기(S13). 불일치 목록(빈 목록 = 일치). D00018·D00020 에 히터가 낸 지령(DAC 고정·포화 클램프·공정 승온
        속도)이 있으면 그 값을 쓴다 — 재연결 때 운전 상한으로 되돌려 클램프가 풀리지 않게(W-30 보완 C15)."""
        if not self.cfg["HEATER_ENABLED"]:
            return []
        items = []
        for (addr, raw, key), (_, reg, _c) in zip(self.heater_limit_values(), HEATER_LIMITS):
            with self._off_lock:
                cmd = self._hreg_command(reg)
            items.append((addr, raw if cmd is None else min(int(cmd), D.HEATER_DAC_PHYS_MAX) if reg == "heater_mv_limit"
                          else int(cmd), key))
        for addr, raw, _k in items:
            c.write_reg(addr, raw)
        lo, hi = min(a for a, _, _ in items), max(a for a, _, _ in items)
        back = c.read_regs(lo, hi - lo + 1)
        mism = [f"{k}: 요청 {raw} → 실제 {back[a - lo]}" for a, raw, k in items if back[a - lo] != raw]
        if mism:
            self._emit("heater_config_mismatch", "히터 한계값 되읽기 불일치: " + ", ".join(mism), "VERIFY_MISMATCH",
                       mismatch=mism)
        else:
            self._emit("heater_config_ok", "히터 한계값 쓰기·되읽기 일치")
        return mism

    def apply_heater_limits(self, on_done: Optional[Callable[[Result], None]] = None) -> None:
        """설정을 적용한 뒤 한계값을 장비에도 쓴다(W-30 보완 F30 — 예전에는 다음 연결 때까지 옛 값이 남았다)."""
        self.worker.submit(Request("write", lambda s: self.push_heater_limits(self._client(s)),
                                   deadline=self.clock.monotonic() + SETTING_SUBMIT_S,
                                   exec_timeout_s=float(self.cfg["CONNECT_INIT_TIMEOUT_SEC"]), on_done=on_done,
                                   name="plc:히터 한계값"))

    # ───────── tick ─────────
    def on_tick(self, tick) -> None:
        """TickLoop 의 tick 훅 — 하트비트, 링크 감시, 끊김 블랙박스."""
        up = self.link_up
        now = self.clock.monotonic()
        if up != self._prev_link:
            self._emit("link_up" if up else "link_down", "")
            self._prev_link = up
        self._chg_flush(now)                        # 링크가 끊겨 폴링이 없어도 모아 둔 변화는 묶음 시간 뒤 낸다
        if self._off or self._off_announced:
            self._off_service(up)                   # 끄기 보장 — 끊긴 동안에도 알림·시간 넘김은 본다
        if up:
            self._outage_since, self._outage_dumped = None, False
            if self.writes_allowed:
                self.submit_write("하트비트", self._heartbeat, on_done=self._wd_done)
        else:
            if self._outage_since is None:
                self._outage_since = now
            if (not self._outage_dumped and self.blackbox
                    and now - self._outage_since >= self.cfg["PLC_COMM_LOSS_ABORT_SEC"]):
                self._outage_dumped = True
                self.dump_blackbox("comm_loss")
        self.check_wd_delay()

    def _wd_done(self, res: Result) -> None:
        if res.status == "ok":
            self._wd_last_ok = self.clock.monotonic()

    def check_wd_delay(self) -> None:
        """하트비트 지연 — 마지막 성공 뒤 HEATER_WD_DELAY_WARN_SEC 를 넘으면 지연 한 번에 경고 1회, 회복 때 정보 1회
        (v1 _check_heater_wd_delay, device/PLC.py:1130-1159). 주기는 v2 방식(매 tick)."""
        if not (self.cfg["HEATER_ENABLED"] and self.writes_allowed and self._wd_last_ok is not None):
            return
        age = self.clock.monotonic() - self._wd_last_ok
        if age > float(self.cfg["HEATER_WD_DELAY_WARN_SEC"]):
            self._wd_delay_max = max(self._wd_delay_max, age)
            if not self._wd_delay_warned:
                self._wd_delay_warned = True
                self._emit("heater_wd_delay", f"히터 워치독 하트비트 지연 {age:.1f} s (래더 10 s 에 트립)", "HEATER_WD_DELAY")
        elif self._wd_delay_warned:
            self._wd_delay_warned = False
            self._emit("heater_wd_recovered", f"히터 워치독 하트비트 회복(지연 최대 {self._wd_delay_max:.1f} s)")
            self._wd_delay_max = 0.0

    def _heartbeat(self, session) -> None:
        self._wd = (self._wd + 1) & 0x7FFF
        self._client(session).write_reg(_ADDR["heater_wd"].addr, self._wd)

    # ───────── 블랙박스 ─────────
    def dump_blackbox(self, reason: str) -> List[Dict[str, Any]]:
        polls = list(self.blackbox)
        if not polls:
            return []
        at = [p.t_wall if p.t_mono is None else p.t_mono for p in polls]      # 경과는 monotonic — 벽시계가 바뀌어도 그대로
        rows = []
        for p, t in zip(polls, at):
            r = {"t_wall": round(p.t_wall, 3), "elapsed_ms": int(round((t - at[0]) * 1000))}
            r.update(p.values)
            rows.append(r)
        self._emit("blackbox", f"{reason}: {len(rows)}행", data_rows=len(rows))
        if self.blackbox_sink:
            self.blackbox_sink(f"plc_{reason}", rows)
        return rows

    # ───────── 끄기 보장(W-30 보완 A1) · 대상별 세대(A2) ─────────
    @property
    def _pending_heater_off(self) -> bool:
        """예전 '보류된 히터 OFF'(v1 set_heater_run) — 끄기 기억에 합쳤다: 히터 RUN 끄기를 확인하기 전이면 참."""
        return "heater_run" in self._off

    def off_pending(self) -> List[str]:
        """끄기를 냈는데 아직 꺼짐을 확인하지 못한 대상(시험·진단)."""
        with self._off_lock:
            return list(self._off)

    def off_pending_view(self) -> List[Dict[str, Any]]:
        """화면용 — 알린(쓰기 실패 또는 OFF_ANNOUNCE_AFTER_S 넘게 꺼짐 확인 안 됨) 대상."""
        now = self.clock.monotonic()
        with self._off_lock:
            return [{"name": n, "label": off_label(n), "process": n in PROCESS_OFF, "sinceS": round(now - e["t0"], 1)}
                    for n, e in self._off.items() if n in self._off_announced]

    def process_off_unconfirmed(self) -> List[str]:
        """꺼짐을 확인하지 못한 공정 출력(공정 시작 거부) — 방금 낸 끄기의 확인 대기(폴링 한 번)는 빼고."""
        now = self.clock.monotonic()
        with self._off_lock:
            return [n for n, e in self._off.items() if n in PROCESS_OFF
                    and (n in self._off_announced or e["failed"] or now - e["t0"] >= OFF_RESEND_PERIOD_S)]

    def _off_mark(self, names, by: str) -> None:
        """끄기를 냄 — 대상별 세대 +1(그 전에 만든 켜기 쓰기는 버려진다), 기억(이미 있으면 새로)."""
        if not self.writes_allowed:
            return
        now = self.clock.monotonic()
        with self._off_lock:
            for n in names:
                self._gen[n] += 1
                self._off[n] = {"t0": now, "by": by or "app", "sent": now, "inflight": True, "failed": False, "ok_at": None}

    def _off_clear_on(self, names) -> None:
        """같은 대상에 나중에 켜기 — 기억을 지운다(나중의 명령이 이긴다)."""
        with self._off_lock:
            for n in names:
                self._off.pop(n, None)

    def _stale_on(self, name: str, gen: int) -> bool:
        """켜기 쓰기를 실행하기 직전 — 만든 뒤에 그 대상 끄기가 나왔으면 버린다(W-30 보완 A2)."""
        if self._gen[name] == gen:
            return False
        self._emit("write_dropped", f"끄기 뒤 늦게 실행된 켜기를 버림({off_label(name)})", name=name)
        return True

    def _off_done(self, names) -> Callable[[Result], None]:
        def done(res: Result) -> None:
            with self._off_lock:
                for n in names:
                    e = self._off.get(n)
                    if e is None:
                        continue
                    e["inflight"] = False
                    if res.status == "rejected":           # bench 등 — 쓸 수 없는 것은 기억하지 않는다
                        self._off.pop(n, None)
                    elif e["ok_at"] is None or e["ok_at"] < e["sent"]:
                        e["failed"] = res.status != "ok" or e["failed"]
        return done

    def _off_write(self, c: ModbusClient, names, by: Optional[str] = None) -> None:
        """대상별 끄기 쓰기(worker 스레드). 성공한 대상은 ok_at. 통신 오류면 나머지를 그만두고 올린다."""
        errs = []
        for n in names:
            e = self._off.get(n)
            b = by or (e["by"] if e else "app")
            try:
                if n == "rf_dac":
                    c.write_reg(_ADDR["rf_dac"].addr, 0)
                    self.rf_dac_now, self._rf_set_w = 0, 0.0
                else:
                    self._wc(c, _ADDR[n].addr, False, b)
                    if n == "rf_dac_enable":
                        self._rf_enabled = False
                with self._off_lock:
                    e = self._off.get(n)
                    if e is not None:
                        e["ok_at"], e["failed"] = self.clock.monotonic(), False
            except (Cancelled, ReadTimeout, TransportError):
                raise
            except Exception as ex:
                errs.append(f"{off_label(n)}: {ex!r}")
        if errs:
            raise RuntimeError("끄기 쓰기 일부 실패: " + "; ".join(errs))

    def _off_is_off(self, name: str, poll: PlcPoll) -> bool:
        if name == "rf_dac":
            return poll.regs[_ADDR["rf_dac"].addr] == 0
        return not poll.coils[_ADDR[name].addr]

    def _off_check_poll(self, poll: PlcPoll) -> None:
        """끄기 뒤에 시작한 폴링에서 꺼짐 → 지운다. 쓰기가 성공한 뒤에도 켜짐 → 다시 쓸 것으로."""
        t = poll.t_mono
        confirmed = []
        with self._off_lock:
            for n, e in list(self._off.items()):
                if t is None or t < e["t0"]:
                    continue
                if self._off_is_off(n, poll):
                    del self._off[n]
                    confirmed.append(n)
                elif e["ok_at"] is not None and t >= e["ok_at"]:
                    e["failed"] = True
            done = [n for n in confirmed if n in self._off_announced]
            self._off_confirmed = getattr(self, "_off_confirmed", []) + done
        if "heater_run" in confirmed and self._heater_off_announced:
            self._heater_off_announced, self._heater_retry_said = False, False
            self._emit("heater_off_applied", "보류된 히터 OFF 적용")

    def _off_due(self, now: float, connect: bool = False) -> List[str]:
        """지금 다시 쓸 대상 — 공정 출력은 늘, 나머지는 끄기를 낸 지 ALL_STOP_RESEND_SEC 안. 연결 직후(connect)는 진행 중 요청과
        관계없이 모두, 평소는 실패·켜짐이 읽힌 것만 OFF_RESEND_PERIOD_S 마다."""
        limit = float(self.cfg.get("ALL_STOP_RESEND_SEC", 30.0))
        out = []
        with self._off_lock:
            for n, e in self._off.items():
                if n not in PROCESS_OFF and now - e["t0"] > limit:
                    continue
                if connect or (e["failed"] and not e["inflight"] and now - e["sent"] >= OFF_RESEND_PERIOD_S):
                    e["sent"], e["failed"] = now, False
                    e["inflight"] = e["inflight"] or not connect
                    out.append(n)
        return sorted(out, key=lambda n: (n not in PROCESS_OFF, n))

    def _off_service(self, link_ok: bool) -> None:
        """알림(OUTPUT_OFF_PENDING·APPLIED·EXPIRED)과 다시 쓰기. worker 스레드(폴링 뒤)와 tick 스레드에서."""
        now = self.clock.monotonic()
        limit = float(self.cfg.get("ALL_STOP_RESEND_SEC", 30.0))
        expired, announce, applied = [], [], None
        with self._off_lock:
            for n, e in list(self._off.items()):
                if n not in PROCESS_OFF and now - e["t0"] > limit and not e["inflight"]:
                    del self._off[n]
                    expired.append(n)
                    self._off_announced.pop(n, None)
                    continue
                if n not in self._off_announced and (e["failed"] or now - e["t0"] >= OFF_ANNOUNCE_AFTER_S):
                    self._off_announced[n] = now
                    announce.append(n)
            if announce and self._off_t_first is None:
                self._off_t_first = now
            pend = [n for n in self._off_announced if n in self._off]
            for n in [n for n in self._off_announced if n not in self._off]:
                del self._off_announced[n]
            if not self._off_announced and self._off_t_first is not None and not announce:
                applied = (list(getattr(self, "_off_confirmed", [])), now - self._off_t_first)
                self._off_t_first, self._off_confirmed = None, []
        if expired:
            self._emit_lv("warn", "output_off_expired",
                          f"{'·'.join(off_label(n) for n in expired)} 끄기를 낸 지 {limit:g} s 안에 PLC 통신이 돌아오지 않아 "
                          f"끄지 않음 · 상태 확인", "OUTPUT_OFF_EXPIRED", names=expired, limit_s=limit)
        if announce:
            self._emit_lv("error", "output_off_pending",
                          f"끄기 확인 안 됨: {'·'.join(off_label(n) for n in pend)} · PLC 통신이 돌아오면 자동으로 끔",
                          "OUTPUT_OFF_PENDING", names=pend, labels=[off_label(n) for n in pend])
        if applied is not None and applied[0]:
            self._emit_lv("info", "output_off_applied",
                          f"기다리던 끄기 확인: {'·'.join(off_label(n) for n in applied[0])} ({applied[1]:.1f} s 걸림)",
                          "OUTPUT_OFF_APPLIED", names=applied[0], took_s=round(applied[1], 1))
        if link_ok and self.writes_allowed:
            due = self._off_due(now)
            if due:
                self._off_resend(due)

    def _off_resend(self, names: List[str]) -> None:
        if "heater_run" in names and not self._heater_retry_said:
            self._heater_retry_said = True
            self._emit("heater_off_retry", "보류된 히터 OFF 다시 쓰기")
        self.submit_write("끄기 다시 " + ",".join(names), lambda s: self._off_write(self._client(s), names),
                          kind="safety", on_done=self._off_done(names))

    def _off_submit(self, what: str, names, by: str, kind: str, on_done, extra=None, purge: bool = False) -> None:
        """끄기 명령 — 기억하고 쓰기. extra(c) 는 같은 요청 안에서 대상 쓰기 뒤에."""
        names = list(names)
        self._off_mark(names, by)
        mark = self._off_done(names)

        def fn(s):
            c = self._client(s)
            self._off_write(c, names, by)
            if extra is not None:
                extra(c)

        def done(res: Result) -> None:
            mark(res)
            if on_done:
                on_done(res)
        self.submit_write(what, fn, kind=kind, on_done=done, purge=purge)

    # ───────── 쓰기(타입 있음) ─────────
    def submit_write(self, name: str, fn: Callable, kind: str = "write", purge: bool = False,
                     on_done: Optional[Callable[[Result], None]] = None) -> None:
        self.worker.submit(Request(kind, fn, deadline=self.clock.monotonic() + self.cfg["PLC_WRITE_DEADLINE_MS"] / 1000.0,
                                   on_done=on_done,
                                   name=f"plc:{name}", purge=purge))

    def set_button(self, name: str, on: bool, on_done=None, by: str = "app") -> None:
        """by = 쓰기를 부른 쪽(BY_LABEL 키 — 명령 변화 기록에 남는다, W-30 D)."""
        a = _ADDR[name]
        if a.kind != "coil" or "W" not in a.access:
            raise ValueError(f"{name}: 쓸 수 없는 주소")
        if not on:                                  # 끄기 — 기억했다가 확인될 때까지(W-30 보완 A1)
            self._off_submit(f"{name}=0", [name], by, "write", on_done)
            return
        self._off_clear_on([name])
        gen = self._gen[name]

        def fn(s):
            if self._stale_on(name, gen):           # 만든 뒤 끄기가 나왔음 — 버린다(A2)
                return
            self._wc(self._client(s), a.addr, True, by)
        self.submit_write(f"{name}=1", fn, on_done=on_done)

    def heater_set_sv(self, temp_c: float, on_done=None) -> None:
        raw = max(0, min(32767, _X10(temp_c)))
        self._hreg_submit("heater_sv", raw, f"SV={temp_c}",
                          lambda s: self._client(s).write_reg(_ADDR["heater_sv"].addr, raw), "write", on_done)

    # ── 히터 설정 레지스터 되읽기 확인(W-30 보완 C15) ──
    def _hreg_submit(self, name: str, raw, what: str, fn: Callable, kind: str, on_done) -> None:
        """설정 레지스터 쓰기 — 낸 때 지령으로 기억한다. 쓰기가 끊김·무응답으로 사라져도 지령은 남아 통신이 돌아온 뒤 비교에서
        다시 쓴다(냉각 25 °C 쓰기를 잃고 500 °C 를 유지하던 것). 비교는 쓰기가 끝난(성공이든 실패든) 뒤에 시작한 폴링부터."""
        with self._off_lock:
            self._hreg_seq += 1
            seq, old = self._hreg_seq, self._hreg.get(name) or {}
            self._hreg[name] = {"raw": raw, "seq": seq, "t": None, "cfg": raw == self._limit_raw(name),
                                "bad_since": old.get("bad_since"), "tries": old.get("tries", 0),
                                "warned": old.get("warned", False)}      # 매초 바뀌는 지령도 '계속 다름'을 이어서 센다

        def done(res: Result) -> None:
            with self._off_lock:
                e = self._hreg.get(name)
                if e is not None and e["seq"] == seq:
                    if res.status == "rejected":               # bench 등 — 쓸 수 없는 것은 기억하지 않는다
                        del self._hreg[name]
                    else:
                        e["t"] = self.clock.monotonic()
            if on_done:
                on_done(res)
        self.submit_write(what, fn, kind=kind, on_done=done)

    def _limit_raw(self, name: str) -> Optional[int]:
        """한계값 레지스터의 지금 설정값 — 한계값 레지스터가 아니면 None."""
        for key, reg, conv in HEATER_LIMITS:
            if reg == name:
                return max(0, min(32767, conv(self.cfg[key])))
        return None

    def _hreg_command(self, name: str) -> Optional[int]:
        """지금 지령 — 설정값으로 되돌려 둔 것(cfg)은 지금 설정을 따른다(낮춘 설정을 예전 기억이 되돌리지 않게). DAC 고정·클램프도
        지금 운전 상한을 넘지 않는다(F30). 없으면 None."""
        e = self._hreg.get(name)
        if e is None:
            return None
        if e["cfg"]:
            return self._limit_raw(name)
        return min(int(e["raw"]), self._limit_raw(name)) if name == "heater_mv_limit" else e["raw"]

    def _hreg_expect(self, name: str, raw, poll):
        """래더가 고정·클램프하는 값이면 그 값이 지령이다 — D00018 ≤ DAC 물리 상한, D00012 ≤ SV 한계(D 읽은 값),
        RUN=0 이면 M0004A=0(래더 리셋)."""
        if name == "heater_mv_limit":
            return min(int(raw), D.HEATER_DAC_PHYS_MAX)
        if name == "heater_sv":
            lim = self._raw("heater_sv_limit", poll.coils, poll.regs)
            return min(int(raw), int(lim)) if lim else int(raw)
        if name == "heater_pv_sel":
            return bool(raw) and bool(self._raw("heater_run", poll.coils, poll.regs))
        return int(raw)

    def _hreg_check(self, poll) -> None:
        now = self.clock.monotonic()
        t_poll = poll.t_mono if poll.t_mono is not None else now
        redo, warn, slow, ok_again = [], [], [], []
        with self._off_lock:
            for name, e in list(self._hreg.items()):
                if e["t"] is None or t_poll < e["t"]:
                    continue                                  # 쓰기가 끝나기 전에 시작한 폴링 — 판정하지 않는다
                exp = self._hreg_expect(name, self._hreg_command(name), poll)
                if name == "heater_pv_sel" and not exp and e["raw"]:
                    e["raw"] = False                           # 래더가 RUN=0 으로 리셋 — 그 값이 지령(다시 켜지 않는다)
                got = self._raw(name, poll.coils, poll.regs)
                same = (bool(got) == bool(exp)) if name == "heater_pv_sel" else int(got) == int(exp)
                if same:
                    if e["warned"]:
                        ok_again.append(name)
                    e["bad_since"], e["tries"], e["warned"] = None, 0, False
                    continue
                if e["bad_since"] is None:
                    e["bad_since"] = now
                elif now - e["bad_since"] > HREG_MISMATCH_S:
                    if e["tries"] < HREG_REWRITES:
                        e["tries"] += 1
                        e["bad_since"] = now
                        redo.append((name, exp, got, e["tries"], e["seq"]))
                    elif not e["warned"]:
                        e["warned"], e["bad_since"] = True, now
                        warn.append((name, exp, got))
                    elif now - e["bad_since"] > HREG_SLOW_S:       # 경고한 뒤에도 천천히 계속 다시 쓴다(알림은 한 번)
                        e["bad_since"] = now
                        slow.append((name, exp, e["seq"]))
        for name, exp, got, n, seq in redo:
            self._emit("heater_reg_rewrite", f"{HREG_NAME[name]} 지령 {exp} · 읽음 {got} — 다시 씀({n}회째)")
            self._hreg_rewrite(name, exp, seq)
        for name, exp, seq in slow:
            self._hreg_rewrite(name, exp, seq)
        for name, exp, got in warn:
            self._emit("heater_reg_mismatch", f"{HREG_NAME[name]} 지령 {exp} · 읽음 {got} — {HREG_REWRITES}회 다시 써도 다름. "
                       "PLC 를 확인하세요", "HEATER_REG_MISMATCH")
        for name in ok_again:
            self._emit("heater_reg_ok", f"{HREG_NAME[name]} 지령과 읽은 값이 다시 같음")

    def _hreg_rewrite(self, name: str, exp, seq: int) -> None:
        addr = _ADDR[name].addr

        def fn(s):
            if (self._hreg.get(name) or {}).get("seq") != seq:
                return                                         # 그사이 새 지령이 나왔다 — 옛 값을 쓰지 않는다
            if name == "heater_pv_sel":
                self._wc(self._client(s), addr, bool(exp), "heater")
            else:
                self._client(s).write_reg(addr, int(exp))
        self.submit_write(f"{HREG_NAME[name]}={int(exp)} 다시", fn)

    def heater_run(self, on: bool, on_done=None, by: str = "app") -> None:
        """RUN 쓰기. ON 은 write 순위, OFF 는 safety 순위 — OFF 는 끄기 기억(W-30 보완 A1)에 넣어 링크가 없거나 쓰기가
        실패하면 통신이 되는 대로 다시 쓰고, 꺼짐이 읽히면 지운다(v1 set_heater_run, device/PLC.py:1275-1295 를 합침).
        OFF 를 내면 그 전에 만든 ON 쓰기는 실행 직전에 버린다(A2)."""
        addr = _ADDR["heater_run"].addr
        if on:
            self._off_clear_on(["heater_run"])
            gen = self._gen["heater_run"]

            def fn(s):
                if self._stale_on("heater_run", gen):
                    return
                self._wc(self._client(s), addr, True, by)
            self.submit_write("RUN=1", fn, on_done=on_done)
            return
        if not self.link_up and self.writes_allowed and not self._heater_off_announced:
            self._heater_off_announced = True
            self._emit("heater_off_pending", "링크가 없어 히터 OFF 를 미룸(복구 때 적용)")

        def done(res: Result) -> None:
            if res.status not in ("ok", "rejected") and not self._heater_off_announced:
                self._heater_off_announced = True
                self._emit("heater_off_pending", f"히터 OFF 쓰기 실패({res.reason or res.status})로 미룸(통신이 되면 다시)")
            if on_done:
                on_done(res)
        self._off_submit("RUN=0", ["heater_run"], by, "safety", done)

    def heater_reset(self, on_done=None) -> None:
        self.submit_write("RST", lambda s: self._client(s).write_coil(_ADDR["heater_rst"].addr, True), on_done=on_done)

    def heater_set_reg(self, name: str, raw: int, on_done=None, urgent: bool = False) -> None:
        """urgent = 히터 끄기와 같은 줄(safety 우선순위)로 — 2단 제어 해제(D00035=0)가 RUN OFF 보다 늦게 나가지 않게."""
        if name not in ("heater_mv_limit", "heater_ramp_rate", "heater_sv2"):
            raise ValueError(name)
        self._hreg_submit(name, int(raw), f"{name}={raw}",
                          lambda s: self._client(s).write_reg(_ADDR[name].addr, int(raw)), "safety" if urgent else "write", on_done)

    def heater_set_pv_sel(self, on: bool, on_done=None, urgent: bool = False, by: str = "heater") -> None:
        self._hreg_submit("heater_pv_sel", bool(on), f"PV_SEL={int(on)}",
                          lambda s: self._wc(self._client(s), _ADDR["heater_pv_sel"].addr, on, by),
                          "safety" if urgent else "write", on_done)

    def _rf_kill(self) -> None:
        """RF 끄기 세대 +1 — 이 뒤에 실행되는, 그 전에 만든 DAC 쓰기(값 > 0 이면 M00200 을 다시 켬)는 버린다(W-23 H4)."""
        self._rf_gen += 1

    def cancel_start(self) -> None:
        """아직 쓰지 않은 셔터·가스 밸브 열기와 RF 쓰기를 버린다(끄기는 쓰지 않는다) — 정지가 시작된 순간에 부른다. 정지 순서는 셔터·밸브를
        차례로 닫으므로, 끊겼다 돌아온 PLC 에서 줄 서 있던 켜기가 그보다 먼저 실행될 수 있다(W-30 보완 H). 히터 RUN 은 여기서
        건드리지 않는다 — 공정 STOP 은 사람이 켠 히터를 그대로 두고, ALL STOP·공정 출력 끄기는 히터 쪽에서 취소한다."""
        with self._off_lock:
            for n in PROCESS_OPEN:
                self._gen[n] += 1
        self._rf_kill()

    def _rf_stale(self, gen: int, what: str) -> bool:
        if gen == self._rf_gen:
            return False
        self._emit("rf_write_dropped", f"RF 를 끈 뒤 늦게 실행된 쓰기를 버림({what})")
        return True

    def rf_set_power(self, watts: float, on_done=None, by: str = "process") -> None:
        dac = rf_power_to_dac(watts, self.cfg)
        if dac > 0:
            self._off_clear_on(["rf_dac", "rf_dac_enable"])     # 나중의 켜기가 이긴다(W-30 보완 A1)
        gen = self._rf_gen

        def fn(s):
            if self._rf_stale(gen, f"RF {watts} W"):
                return
            c = self._client(s)
            if dac > 0 and not self._rf_enabled:
                self._wc(c, _ADDR["rf_dac_enable"].addr, True, by)
                self._rf_enabled = True
                if self._rf_stale(gen, f"RF {watts} W"):          # 두 쓰기 사이에 정지가 나왔으면 값은 쓰지 않는다(W-30 보완 H)
                    return
            c.write_reg(_ADDR["rf_dac"].addr, dac)
            self.rf_dac_now, self._rf_set_w = dac, float(watts)
        self.submit_write(f"RF={watts}W(DAC {dac})", fn, on_done=on_done)

    def rf_off(self, on_done=None, by: str = "app") -> None:
        self._rf_kill()
        self._off_submit("RF OFF", ["rf_dac", "rf_dac_enable"], by, "safety", on_done)

    def rf_write_dac(self, counts: int, on_done=None, by: str = "process") -> None:
        """RF 제어 루프의 DAC 쓰기(write 우선순위) — 0 보다 크면 enable 을 먼저 켠다(v1 send_rfpower_command)."""
        counts = max(0, min(D.RF_DAC_FULL_SCALE, int(counts)))
        if counts > 0:
            self._off_clear_on(["rf_dac", "rf_dac_enable"])
        gen = self._rf_gen

        def fn(s):
            if self._rf_stale(gen, f"DAC {counts}"):
                return
            c = self._client(s)
            if counts > 0 and not self._rf_enabled:
                self._wc(c, _ADDR["rf_dac_enable"].addr, True, by)
                self._rf_enabled = True
                if self._rf_stale(gen, f"DAC {counts}"):          # 두 쓰기 사이에 정지가 나왔으면 값은 쓰지 않는다(W-30 보완 H)
                    return
            c.write_reg(_ADDR["rf_dac"].addr, counts)
            self.rf_dac_now = counts
        self.submit_write(f"RF DAC={counts}", fn, on_done=on_done)

    def rf_set_dac(self, counts: int, on_done=None) -> None:
        """RF DAC 원시값(램프다운 단계용, safety 우선순위). enable 은 건드리지 않는다. 램프다운이 시작되면 그 전에 만든
        제어 루프 DAC 쓰기는 버린다(세대 +1 — W-23 H4). 내리기 전용 — 지금 값보다 크게 쓰지 않는다(정지 중 램프다운 단계가
        ALL STOP·공정 출력 끄기의 0 뒤에 실행돼 다시 올리던 것, W-30 보완 H)."""
        counts = max(0, int(counts))
        self._rf_kill()
        if counts == 0:                              # 0 은 끄기 — 기억(W-30 보완 A1)
            self._off_submit("RF DAC=0", ["rf_dac"], "safety", "safety", on_done)
            return

        def fn(s):
            v = counts if self.rf_dac_now is None else min(counts, self.rf_dac_now)
            self._client(s).write_reg(_ADDR["rf_dac"].addr, v)
            self.rf_dac_now = v
        self.submit_write(f"RF DAC={counts}", fn, kind="safety", on_done=on_done)

    def coils_off(self, names, on_done=None, by: str = "safety") -> None:
        """여러 버튼 코일을 OFF — safety 우선순위 한 요청(셔터·차단밸브 닫기 등 정지 순서용)."""
        addrs = [_ADDR[n].addr for n in names]
        for n in names:
            if _ADDR[n].kind != "coil" or "W" not in _ADDR[n].access:
                raise ValueError(f"{n}: 쓸 수 없는 주소")

        del addrs
        self._off_submit("OFF " + ",".join(names), names, by, "safety", on_done)

    def outputs_off(self, on_done=None, by: str = "all_stop") -> None:
        """ALL STOP 의 PLC_OUTPUTS_OFF — v1 비상 정지(device/PLC.py:1390-1447)와 같게: 버튼 코일 15개(v1 PLC_COIL_MAP,
        펌프·밸브 포함) 전부 OFF → 히터 RUN=0(HEATER_ENABLED) → D00040=0(v2 추가) → M00200(DAC enable)=0.
        매핑된 코일의 연속 구간만 FC15, 하나면 FC5(매핑 안 된 래더 비트는 건드리지 않는다). v1 처럼 한 쓰기가 실패해도
        나머지를 계속 쓰고, 하나라도 실패하면 결과는 실패 — 못 쓴 것은 끄기 기억이 다시 쓴다(W-30 보완 A1)."""
        from v2.chk.commands import PLC_BUTTONS
        addrs = sorted(_ADDR[b.addr].addr for b in PLC_BUTTONS)
        runs, start, prev = [], addrs[0], addrs[0]
        for a in addrs[1:]:
            if a == prev + 1:
                prev = a
            else:
                runs.append((start, prev))
                start = prev = a
        runs.append((start, prev))
        names = [b.addr for b in PLC_BUTTONS] + (["heater_run"] if self.cfg["HEATER_ENABLED"] else []) + ["rf_dac", "rf_dac_enable"]
        by_addr = {_ADDR[n].addr: n for n in names if n != "rf_dac"}
        self._rf_kill()                                   # ALL STOP — 그 전에 만든 RF DAC 쓰기는 버린다(W-23 H4)
        self._off_mark(names, by)                         # 끄기 기억(W-30 보완 A1) — 펌프·밸브는 ALL_STOP_RESEND_SEC 안에만 다시
        mark = self._off_done(names)

        def ok(*ns):
            with self._off_lock:
                t = self.clock.monotonic()
                for n in ns:
                    e = self._off.get(n)
                    if e is not None:
                        e["ok_at"], e["failed"] = t, False

        def fn(s):
            c = self._client(s)
            errs = []

            def w(what, f, *a):
                try:
                    f(*a)
                    return True
                except Exception as e:          # v1: 구간마다 따로 감싸고 계속
                    errs.append(f"{what}: {e!r}")
                    return False
            for lo, hi in runs:
                if lo == hi:
                    if w(f"코일 {lo}", self._wc, c, lo, False, by):
                        ok(by_addr[lo])
                elif w(f"코일 {lo}..{hi}", self._wcs, c, lo, [False] * (hi - lo + 1), by):
                    ok(*(by_addr[a] for a in range(lo, hi + 1) if a in by_addr))
            if self.cfg["HEATER_ENABLED"]:
                if w("히터 RUN=0", self._wc, c, _ADDR["heater_run"].addr, False, by):
                    ok("heater_run")
            if w("D00040=0", c.write_reg, _ADDR["rf_dac"].addr, 0):
                self.rf_dac_now = 0
                ok("rf_dac")
            if w("M00200=0", self._wc, c, _ADDR["rf_dac_enable"].addr, False, by):
                self._rf_enabled = False
                ok("rf_dac_enable")
            self._rf_set_w = 0.0
            if errs:
                raise RuntimeError("ALL STOP 출력 OFF 일부 실패: " + "; ".join(errs))

        def done(res: Result) -> None:
            mark(res)                                     # 못 쓴 것(링크 없음 포함)은 통신이 되는 대로 다시
            if on_done:
                on_done(res)
        self.submit_write("ALL STOP 출력 OFF", fn, kind="safety", purge=True, on_done=done)


class PlcFastPoller:
    """250 ms 내부 폴링 — 정각 회차는 스냅샷 묶기가 읽으므로 건너뛴다. 앞 요청이 진행 중이면 보내지 않는다.
    시각은 period 의 정수배(벽시계)에 맞춘 절대 시각, 밀리면 놓친 회차는 건너뛴다."""

    def __init__(self, clock, driver: PlcDriver, period_ms: int) -> None:
        self.clock, self.driver = clock, driver
        self.period = period_ms / 1000.0
        self._stop = False
        self._busy = False
        self._thread = None
        self.sent = 0
        self.skipped_busy = 0

    def start(self) -> None:
        self._thread = self.clock.start_thread(self._run, "plc-fast")

    def stop(self) -> None:
        with self.clock.cond:
            self._stop = True
            self.clock.cond.notify_all()

    def _done(self, _r) -> None:
        with self.clock.cond:
            self._busy = False

    def _run(self) -> None:
        import math
        p = self.period
        n = math.floor(self.clock.wall() / p + 1e-9) + 1
        while True:
            target = n * p - (self.clock.wall() - self.clock.monotonic())
            if self.clock.wait_until(target, lambda: self._stop):
                return
            n_now = math.floor(self.clock.wall() / p + 1e-9)
            slot, n = max(n, n_now), max(n, n_now) + 1
            if abs(slot * p - round(slot * p)) < 1e-9:          # 정각 — 묶기가 읽음
                continue
            if self._busy or not self.driver.worker.connected:
                self.skipped_busy += 1
                continue
            with self.clock.cond:
                self._busy = True
            req = self.driver.fast_poll_request()
            req.on_done = self._done
            self.driver.worker.submit(req)
            self.sent += 1
