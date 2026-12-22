"""챔버K 조립(사용자 지시 5-6 ②) — 드라이버 5개(PLC·MFC·DC·RF Pulse·IG) + 묶기 + 기록 + 안전 + 히터 + 공정 + 명령 + 장비 메시지.

모드에 따라 전송만 다르다: sim = 시뮬레이터(SimTransport — sim.rig.make_sims), bench·prod = SerialTransport(serial_transports).
어느 모드든 포트 바로 위에 통신층 가드(cmd_guard.GuardedTransport — 그 모드 목록). 쓰기 허용은 모드 정책(mode.policy).
시험 하니스(sim.rig.ChkRig)와 실행 프로그램(app)이 이 조립 하나를 쓴다(배선이 두 벌이 되지 않게).

연결
- 안전 규칙(ChkSafety): plc250 = PLC 폴링 직후(fast_listeners), tick = 행이 닫힌 뒤(sink), 드라이버 이벤트 → 이벤트 규칙.
- 1초 행이 닫히면: 기록 → 안전 규칙(tick) → 히터(on_tick) → 공정(on_row) → 설정 대기 적용(idle) → 장비 메시지(state).
- 내부 이벤트(ProcEvent·SafetyEvent·HeaterEvent·드라이버)는 events(링 버퍼)·기록·MessageHub 로.
- 기록은 data_dir, NAS 사본은 모드 정책(nas_copy)이 켜고 NAS_COPY_DIR 이 있을 때만.
- 설정(ConfigApply): ConfigStore + 모든 구성 요소가 같이 보는 cfg 사전. live 키는 공정 잠금 아래 그 자리에서,
  idle 키는 idle 이 되면(tick 마다 확인), restart 키는 재시작 때. 결과는 config_ack 메시지. 적용 뒤 적재된 레시피를
  다시 검사한다(W-27 F — 맞지 않으면 경고, 시작은 거부).
- 1초 처리 보호(W-27 A): 1초 루프의 각 호출(읽기 보내기·tick 훅·extra·행 닫기·sink)과 행 처리의 각 호출을 따로 보호 —
  예외는 traceback 을 로그 파일(로거 chk)·기록(INTERNAL_ERROR, 어디서·파일:줄)에 남기고 웹에 error 사건(source app)을 보낸 뒤
  다음 호출을 계속한다. 제어에 직결된 호출(CONTROL_CALLS)이 실패하면 공정 중이면 공정 중단(PROGRAM_INTERNAL_ERROR),
  히터 레시피·히터 운전 중이면 히터를 끈다. 같은 호출이 INTERNAL_ERROR_ALL_STOP_COUNT 번 이어서 실패하고 출력이 켜져 있으면 공정 출력 끄기(W-30 — 예전 ALL STOP).
  같은 곳의 반복 오류는 처음·끄기 판정·REPORT_EVERY 번마다만 알린다(성공하면 회복 사건 한 번).
- 감시(W-27 B·C): watchdog.TickWatchdog — 1초 기록이 TICK_STALL_ALL_STOP_SEC 동안 닫히지 않거나 tick 스레드가 죽으면 출력이 켜져 있을 때만 공정 출력 끄기.
  처리하지 않은 스레드 예외(watchdog.install_excepthooks — app)는 thread_died — tick·safety-* 이고 출력이 켜져 있으면 공정 출력 끄기.
  프로그램이 스스로 끌 때는 공정 출력만(W-30, 사용자 결정 2026-12-16) — 버튼 코일 15개를 전부 끄는 ALL STOP 은 사람이 누르는 버튼 전용.
"""
from __future__ import annotations

import collections
import logging
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Optional

from v2.common.clock import TickScheduler
from v2.common.commands import Source
from v2.common.config_store import ApplyResult, ConfigStore
from v2.common.mode import RunMode, policy
from v2.common.paramdef import schema_hash
from v2.common.recorder import Recorder
from v2.common.safety_engine import Act, exc_where
from v2.common.snapshot_bus import SnapshotBus, Source as BusSource, TickLoop, iso_local
from v2.common.transport import SerialSettings, SerialTransport, Transport
from v2.common.worker import Worker
from v2.chk import params as P
from v2.chk import snapshot_fields as SF
from v2.chk.cmd_guard import GuardedTransport
from v2.chk.core import WRITE_FAIL_WHY, ChkCore
from v2.chk.drivers.dc import DcDriver
from v2.chk.drivers.ig import IgDriver
from v2.chk.drivers.mfc import MfcDriver
from v2.chk.drivers.plc import HEATER_LIMITS, PlcDriver, PlcFastPoller
from v2.chk.drivers.rfpulse import RfPulseDriver
from v2.chk.heater_cascade import LEARNED_FILE
from v2.chk.heater_engine import HeaterEngine
from v2.chk.hub import MessageHub
from v2.chk.process_engine import ProcessEngine
from v2.chk.recipe_copy import RecipeCopy
from v2.chk.safety import ChkSafety, SimpleProcess, View
from v2.chk.watchdog import TickWatchdog

DEVICES = ("plc", "mfc", "dc", "rfpulse", "ig")
ENABLE_KEY = {"rfpulse": "RFPULSE_ENABLED", "ig": "IG_ENABLED"}
STREAK = {"plc": "PLC_FAIL_STREAK", "mfc": "MFC_FAIL_STREAK", "dc": "DC_FAIL_STREAK",
          "rfpulse": "RFPULSE_FAIL_STREAK", "ig": "IG_FAIL_STREAK"}
PARITY_CHAR = {"none": "N", "odd": "O", "even": "E"}      # 설정 글자 → pyserial
EVENTS_KEEP = 20000                # 최근 내부 이벤트(링 버퍼) — 시험 하니스 기본

# 제어에 직결된 호출(W-27 A) — 실패하면 공정 중단·히터 끄기, 이어서 실패하면 공정 출력 끄기(W-30)
CONTROL_CALLS = frozenset({"plc.on_tick", "ig.on_tick", "process.on_tick_start", "process.on_row", "heater.on_tick",
                           "safety.on_row", "row.view", "bus.begin", "bus.close", "safety.on_poll", "heater.on_poll"})
REPORT_EVERY = 60                  # 같은 곳이 이어서 실패하면 이 횟수마다 한 번 더 알린다(처음·끄기 판정은 늘)
# 적용하면 장비에도 써야 하는 설정(W-30 보완 F30) — 장비 → (화면에 쓰는 이름, 키). 연결할 때도 각 드라이버가 쓴다
DEVICE_SETTINGS = {
    "dc": ("DC 전압·전류 상한(OVP·OCP)", ("DC_SET_PROTECTION", "DC_MAX_VOLTAGE", "DC_MAX_CURRENT")),
    "rfpulse": ("RF Pulse Reflected 자동 차단 시간", ("RFPULSE_REFP_AUTO_OFF_SEC",)),
    "plc": ("PLC 히터 한계값", tuple(k for k, _, _ in HEATER_LIMITS)),
}
SETTING_RETRY_S = 10.0             # 장비에 쓰지 못한 설정을 다시 쓰는 간격
NAS_FAIL_ROUNDS = 3                # NAS 복사가 이만큼 이어서 실패하면 알린다(한두 번은 다음 회차가 다시 한다)
NAS_HANG_S = 600.0                 # 복사 한 건이 이 시간 넘게 끝나지 않아도 알린다(SMB 멈춤)
PROGRAM_INTERNAL_ERROR = "PROGRAM_INTERNAL_ERROR"
STOP_THREADS = ("tick",)           # 죽으면 (출력이 켜져 있을 때) 공정 출력 끄기 하는 스레드(이 이름 또는 safety- 로 시작)
log = logging.getLogger("chk")


@dataclass
class SystemEvent:
    """프로그램 자체의 사건(W-27) — 웹 source "app"."""
    kind: str                  # internal_error · internal_recovered · internal_error_repeated · tick_stalled · thread_died
    code: str
    detail: str
    level: str = "error"
    data: Dict[str, Any] = field(default_factory=dict)
    device: str = "app"


@dataclass(frozen=True)
class Retention:
    """메모리에 두는 고정 크기 기록의 크기 — 한 곳(사용자 지시 5-7). 운전 기록은 기록 파일(Recorder)·MessageHub 가 남기므로
    이 기록들은 화면·시험용이다. 시험 하니스(기본)는 결과를 보려고 크게, 실행 프로그램(APP_RETENTION)은 작게 —
    크게 두면 공정을 계속 돌릴 때 다 차기까지(하루~이틀) 메모리가 늘어 보여 진짜 누수와 구분되지 않는다.
    크기가 설정·상수로 정해지는 다른 기록(실행 프로그램에서도 그대로):
      PLC 블랙박스 BLACKBOX_SECONDS × 4(250 ms 폴링) · 허브 소비자 큐 hub.SUB_QUEUE 1000 · plc250 평가 시각 2400 ·
      정지 순서 스레드 64 · 기록 오류 목록 recorder.ERRORS_KEEP 200 · 블랙박스 파일 이름 100 ·
      웹 명령 id uplink.CMD_KEEP 2000 · 웹 보관함 UPLINK_SPOOL_MAX_MB(디스크)."""
    events: int = EVENTS_KEEP          # ChkSystem.events·ProcessEngine.events·SafetyEngine.events·HeaterEngine.events
    notifications: int = 5000          # ChkSafety.notifications
    hub_recent: int = 500              # MessageHub.recent(브라우저·웹 연결이 다시 붙을 때 이어 받는 링 버퍼)
    tick_stats: int = 21600            # TickLoop.jitters·close_lags(6 시간분)
    sim_log: Optional[int] = None      # 시뮬레이터가 받은 요청 기록(None = simdev.SIM_LOG_KEEP 50000)


TEST_RETENTION = Retention()
APP_RETENTION = Retention(events=1000, notifications=1000, hub_recent=500, tick_stats=21600, sim_log=1000)


def serial_settings(cfg: Dict[str, Any], ports: Optional[Dict[str, str]] = None) -> Dict[str, SerialSettings]:
    """장비별 포트 설정 — 포트 이름은 ports(있으면) 아니면 설정의 *_PORT."""
    pt = dict({"plc": cfg["PLC_PORT"], "mfc": cfg["MFC_PORT"], "dc": cfg["DC_PORT"], "rfpulse": cfg["RFPULSE_PORT"],
               "ig": cfg["IG_PORT"]}, **(ports or {}))
    # 장비가 고정인 항목(DC·MFC·IG 8N1, RF Pulse 8 데이터·1 정지, PLC 8 데이터)은 설정이 아니라 여기 기본값(8·N·1) 그대로.
    wt = float(cfg["PORT_WRITE_TIMEOUT_SEC"])
    return {"plc": SerialSettings(pt["plc"], cfg["PLC_BAUD"], parity=PARITY_CHAR[cfg["PLC_PARITY"]],
                                  stopbits=cfg["PLC_STOPBITS"], write_timeout=wt),
            "mfc": SerialSettings(pt["mfc"], cfg["MFC_BAUD"], write_timeout=wt),
            "dc": SerialSettings(pt["dc"], cfg["DC_BAUD"], write_timeout=wt),
            "rfpulse": SerialSettings(pt["rfpulse"], cfg["RFPULSE_BAUD"], parity=PARITY_CHAR[cfg["RFPULSE_PARITY"]],
                                      write_timeout=wt),
            "ig": SerialSettings(pt["ig"], cfg["IG_BAUD"], write_timeout=wt)}


def serial_transports(clock, cfg: Dict[str, Any], ports: Optional[Dict[str, str]] = None,
                      serial_factory: Optional[Callable] = None) -> Dict[str, Transport]:
    """bench·prod 의 포트 전송(가드는 ChkSystem 이 그 위에). 포트가 없거나 사용 중이면 worker 가 재연결로 계속 시도한다."""
    st = serial_settings(cfg, ports)
    return {k: SerialTransport(clock, st[k], open_timeout_s=cfg["PORT_OPEN_TIMEOUT_SEC"], serial_factory=serial_factory)
            for k in DEVICES}


class ConfigApply:
    """웹 설정 적용(CONFIG_APPLY·CONFIG_ROLLBACK) — ConfigStore 와 실행 cfg 사전을 잇는다(5-6 ④).

    busy = 공정 진행·정지 순서·CSV 리스트·공정 밖 정리·히터 레시피·히터 가스 중(S48 H 등급 거부·idle 키 대기).
    설치·비밀 키: 비밀값은 웹에서 받지 않고(CONFIG_SECRET_FROM_WEB), RUN_MODE·EQUIPMENT_ID 는 지금 값과 다르면 거부
    (CONFIG_LOCKED_KEY — 덮어쓰기에 없어도, 저장 값과 비교), local_override 가 정한 키는 웹 값보다 덮어쓰기가 이긴다(overriddenKeys).
    CONFIG_ROLLBACK version = 웹이 정한 새 버전 번호(없으면 지금 + 1).
    install 키는 restart 대기.
    """

    def __init__(self, store: ConfigStore, cfg: Dict[str, Any], busy: Callable[[], bool], lock,
                 on_ack: Callable[[dict], None], on_applied: Optional[Callable[[list], None]] = None) -> None:
        self.store, self.cfg, self.busy, self.lock, self.on_ack = store, cfg, busy, lock, on_ack
        self.on_applied = on_applied                  # 적용한 키 → (W-27 F 적재 레시피 다시 검사)

    def _push(self, keys) -> None:
        with self.lock:                                   # 공정 잠금 아래 그 자리에서(모든 구성 요소가 같은 사전을 본다)
            for k in keys:
                self.cfg[k] = self.store.values[k]
        if keys and self.on_applied is not None:
            try:
                self.on_applied(list(keys))
            except Exception as e:
                log.exception("설정 적용 뒤 처리 실패: %r", e)

    def _ack(self, res: ApplyResult, by: str) -> dict:
        d = {"version": res.version, "status": res.status, "reasonCode": res.reason, "errors": list(res.errors),
             "appliedKeys": list(res.applied_keys), "pendingKeys": list(res.pending_keys),
             "overriddenKeys": list(res.overridden_keys), "kind": res.kind, "by": by, "changes": list(res.changes),
             "values": res.values}
        self.on_ack(d)
        return d

    def apply(self, a: dict, by: str) -> Optional[str]:
        v, vals, sh = a.get("version"), a.get("values"), a.get("schemaHash")
        if not isinstance(v, int) or isinstance(v, bool) or not isinstance(vals, dict) or not isinstance(sh, str):
            return "BAD_ARGS"
        res = self.store.apply(v, vals, sh, self.busy(), by=by)
        if res.status != "rejected":
            self._push(res.applied_keys)
        self._ack(res, by)
        return res.reason

    def rollback(self, a: dict, by: str) -> Optional[str]:
        v = a.get("version")
        if v is not None and (not isinstance(v, int) or isinstance(v, bool)):
            return "BAD_ARGS"
        res = self.store.rollback(self.busy(), by=by, version=v)
        if res.status != "rejected":
            self._push(res.applied_keys)
        self._ack(res, by)
        return res.reason

    def tick(self) -> None:
        """idle 이 되면 대기 중 idle 키 적용(ConfigStore.on_idle) → config_ack(kind idle)."""
        if not self.store.pending_idle or self.busy():
            return
        keys = self.store.on_idle()
        if keys:
            self._push(keys)
            self.on_ack({"version": self.store.version, "status": "applied", "reasonCode": None, "errors": [],
                         "appliedKeys": keys, "pendingKeys": sorted(self.store.pending_restart), "overriddenKeys": [],
                         "kind": "idle", "by": "system", "changes": [], "values": None})


class ChkSystem:
    def __init__(self, clock, cfg: Dict[str, Any], data_dir: Path, transports: Dict[str, Transport], mode: str = "sim",
                 simple_process: bool = False, store: Optional[ConfigStore] = None, nas_dir: Optional[str] = None,
                 events_keep: int = EVENTS_KEEP, scenario_hook: Optional[Callable[[Any], None]] = None,
                 program: str = "chk-v2", version: str = "unknown", retention: Retention = TEST_RETENTION) -> None:
        self.clock = clock
        self.cfg = cfg                           # 모든 구성 요소가 이 사전을 같이 본다(복사하지 않음)
        self.mode = mode
        self.policy = policy(RunMode(mode))
        self.program, self.version = program, version
        c = self.cfg
        wr = self.policy.device_writes
        self.enabled = {k: bool(c[ENABLE_KEY[k]]) if k in ENABLE_KEY else True for k in DEVICES}
        self.retention = rt = retention
        if events_keep != EVENTS_KEEP:
            rt = Retention(events_keep, rt.notifications, rt.hub_recent, rt.tick_stats, rt.sim_log)
        self.events: "collections.deque[Any]" = collections.deque(maxlen=rt.events)
        self.hub = MessageHub(self, recent_keep=rt.hub_recent)
        # 가드는 포트(전송) 바로 위
        self.guards = {k: GuardedTransport(transports[k], k, mode, c, on_event=self._ev) for k in DEVICES}
        self.workers = {k: Worker(k, self.guards[k], writes_allowed=wr, fail_streak=c[STREAK[k]],
                                  connect_init_timeout_s=c["CONNECT_INIT_TIMEOUT_SEC"],
                                  connect_retry_pause_s=c["CONNECT_RETRY_PAUSE_MS"] / 1000.0,
                                  # 재연결·끊김 설정(COMM_*)을 worker 로 — 예전에는 worker 기본값(설정 기본값과 같은 수)만 썼다
                                  reconnect_start_s=c["COMM_RECONNECT_START_MS"] / 1000.0,
                                  reconnect_max_s=c["COMM_RECONNECT_MAX_MS"] / 1000.0,
                                  long_outage_s=float(c["COMM_LONG_OUTAGE_SEC"]), probe_s=c["COMM_PROBE_MS"] / 1000.0,
                                  log_every_s=float(c["COMM_OUTAGE_LOG_SEC"]), on_event=self._ev)
                        for k in DEVICES}
        self.recorder: Optional[Recorder] = None
        w = self.workers
        self.plc = PlcDriver(clock, w["plc"], c, wr, on_event=self._ev,
                             blackbox_sink=lambda name, rows: self.recorder.put_blackbox(name, rows))
        self.mfc = MfcDriver(clock, w["mfc"], c, wr, on_event=self._ev)
        self.mfc.idle = lambda: not getattr(self, "process", None) or not self.process.active   # 장비 설정점 주기 갱신(5-19 ③ ㉣)·컨트롤러 값(W-22 E)
        self.dc = DcDriver(clock, w["dc"], c, wr, on_event=self._ev)
        self.rfp = RfPulseDriver(clock, w["rfpulse"], c, wr, on_event=self._ev)
        self.ig = IgDriver(clock, w["ig"], c, wr, on_event=self._ev)
        self.bus = SnapshotBus(clock, SF.BLOCKS, [
            BusSource("plc", w["plc"], self.plc.source_read, ("plc", "heater", "rf"), c["PLC_READ_DEADLINE_MS"]),
            BusSource("mfc", w["mfc"], self.mfc.source_read, ("mfc",), c["MFC_READ_DEADLINE_MS"]),
            BusSource("dc", w["dc"], self.dc.source_read, ("dc",), c["DC_READ_DEADLINE_MS"]),
            BusSource("rfpulse", w["rfpulse"], self.rfp.source_read, ("rfp",), c["RFPULSE_READ_DEADLINE_MS"],
                      enabled=self.enabled["rfpulse"]),
            BusSource("ig", w["ig"], self.ig.source_read, ("ig",), c["IG_RESPONSE_LIMIT_MS"], enabled=self.enabled["ig"]),
        ], c["TICK_DEADLINE_MS"], SF.PROCESS_FIELDS)
        nas = nas_dir if (self.policy.nas_copy and nas_dir) else None
        self.recorder = Recorder(Path(data_dir), self.bus.columns, retention_days=c["SNAPSHOT_RETENTION_DAYS"],
                                 nas_dir=Path(nas) if nas else None, nas_period_s=float(c["NAS_SYNC_PERIOD_SEC"]),
                                 nas_today_period_s=float(c["NAS_TODAY_COPY_SEC"]))
        self.fast = PlcFastPoller(clock, self.plc, c["PLC_FAST_POLL_MS"])
        self.heater = HeaterEngine(clock, c, self.plc, self.mfc, on_event=self._hev,
                                   process_active=lambda: self.process.active,
                                   on_gas_failed=lambda why: self.safety.event("heater_gas_failed"),
                                   on_recipe_failed=lambda code: self.safety.heater_recipe_failed(code),
                                   on_casc_abort=lambda code: self.safety.heater_casc_abort(code),
                                   learned_path=Path(data_dir) / LEARNED_FILE)
        self.heater.on_process_abort = lambda code: self.safety.heater_process_abort(code)   # W-30 보완 C16
        self.links = {k: (lambda x=x: x.ready) for k, x in self.workers.items()}
        if simple_process:
            self.process = SimpleProcess()
        else:
            self.process = ProcessEngine(clock, c, self.plc, self.mfc, self.dc, self.rfp, self.ig, self.heater, self.links,
                                         on_event=self._pev)
        self.safety = ChkSafety(clock, c, self.process, self.plc, self.mfc, self.dc, self.rfp, self.ig, on_event=self._sev,
                                heater=self.heater, bench=self.policy.mode is RunMode.BENCH)
        if not simple_process:
            self.process.safety = self.safety
            self.heater.atm.zero_ok = self.process.zero_ok        # 히터 가스 영점도 같은 보호(W-22)
        self.store = store
        if store is not None and not store.values:
            store.load()
        self.config = (ConfigApply(store, c, self.busy, getattr(self.process, "_lock", None) or _NullLock(),
                                   self.hub.config_ack, on_applied=self._config_applied) if store is not None else None)
        self.recipe_copy = RecipeCopy(Path(data_dir))   # 웹 레시피 사본(W-22 F) — 웹 연결이 채우고 노트북이 고른다
        self.core = ChkCore(c, self.process, self.heater, self.safety, self.plc, self.ig, self.links,
                            on_result=self.hub.cmd_result, config=self.config, writes_allowed=wr, mfc=self.mfc,
                            recipe_copy=self.recipe_copy)
        self.core.on_write_failed = lambda text, **d: self._sysev("command_write_failed", "COMMAND_WRITE_FAILED", text, "warn", **d)
        self.uplink = None                       # app 이 웹 연결을 붙이면(uplink.Uplink) — state.uplink 로 보인다
        self.targets = None                      # app 이 재고관리 읽기를 붙이면(targets.TargetReader) — state.targets(W-22 G)
        if hasattr(self.process, "targets"):
            self.process.targets = lambda: self.targets.mounted if self.targets is not None else None
        # PLC 250 ms 폴링 직후(PLC worker 스레드) — 각각 보호(W-27 A): 안전 규칙 plc250·히터 폴링 값
        self.plc.fast_listeners.append(lambda poll: self._guarded("safety.on_poll", self.safety.on_poll, poll))
        self.plc.fast_listeners.append(lambda poll: self._guarded("heater.on_poll", self.heater.on_poll, poll))
        self._scenario_hook = scenario_hook
        # 1초 처리 보호(W-27 A) — 오류 횟수(같은 곳 연속)·알림 표시
        self._err_lock = threading.Lock()
        self._err_streak: Dict[str, int] = {}
        self._err_total: Dict[str, int] = {}
        self._err_acted: Dict[str, set] = {}          # 이번 연속 실패에서 한 조치(heater·output_off)
        self._rec = {"bad": False, "w": 0, "d": 0, "w0": 0, "d0": 0, "last_bad": 0.0, "written": 0}   # 기록 상태(W-29 L)
        self._nas_bad = False                         # NAS 복사 실패를 알렸음(W-30 보완 F28)
        self._dev_due: Dict[str, Dict[str, Any]] = {}  # 장비에 아직 쓰지 못한 설정(F30) — 장비 → {gen, at, busy, said}
        self._dev_lock = threading.Lock()
        self.safety.engine.on_internal_error = lambda where, e: self._internal_error(where, e)
        # 삼키던 예외(W-29 N) — 듣는 쪽·사건 전달·명령 처리: traceback 로그 + error 사건(같은 곳은 처음·REPORT_EVERY 번마다)
        for obj in (self.dc, self.core, self.heater, self.safety.engine, self.process):
            obj.on_error = self._soft_error
        for w in self.workers.values():                   # W-30 보완 D18 — 콜백 예외는 알리고 계속, 본체 예외면 다시 시작
            w.on_error = self._soft_error
            w.on_died = lambda name, e: self.thread_died(name, e, restarted=True)
        g = self._guarded
        self.loop = TickLoop(clock, self.bus, [_named("recorder.put_row", lambda row: g("recorder.put_row", self.recorder.put_row, row)),
                                               _named("safety.on_row", lambda row: g("safety.on_row", self.safety.on_row, row)),
                                               _named("system.on_row", self._on_row)],
                             tick_hooks=[_named("system.tick", self._tick)], extra_fn=self._extra,
                             on_error=self._internal_error, on_ok=self._call_ok)
        self.watchdog = TickWatchdog(self)
        self.tick_thread: Optional[threading.Thread] = None
        self._apply_retention(rt)
        self.started = False

    def _apply_retention(self, rt: Retention) -> None:
        """구성 요소가 만든 기록의 크기를 rt 로(기록은 화면·시험용 — 제어는 읽지 않는다)."""
        def resize(obj, name, n):
            q = getattr(obj, name, None)
            if q is not None and q.maxlen != n:
                setattr(obj, name, collections.deque(q, maxlen=n))
        for obj in (self.process, self.safety.engine, self.heater):
            resize(obj, "events", rt.events)
        resize(self.safety, "notifications", rt.notifications)
        resize(self.loop, "jitters", rt.tick_stats)
        resize(self.loop, "close_lags", rt.tick_stats)

    def retention_report(self) -> Dict[str, int]:
        """실제로 쓰는 기록 크기(보고·시험용)."""
        p, s, h, lp = self.process, self.safety, self.heater, self.loop
        return {"system.events": self.events.maxlen, "process.events": getattr(getattr(p, "events", None), "maxlen", 0) or 0,
                "safety.events": s.engine.events.maxlen, "heater.events": h.events.maxlen,
                "safety.notifications": s.notifications.maxlen, "safety.poll_eval_s": s.poll_eval_s.maxlen,
                "hub.recent": self.hub.recent.maxlen, "tick.jitters": lp.jitters.maxlen, "tick.close_lags": lp.close_lags.maxlen,
                "plc.blackbox": self.plc.blackbox.maxlen, "recorder.errors": self.recorder.errors.maxlen}

    # ── 상태 ──
    def busy(self) -> bool:
        """설정 적용의 busy(S48·idle 대기) — 공정 진행·정지 순서·CSV 리스트·공정 밖 정리·히터 레시피·히터 가스."""
        p, h = self.process, self.heater
        return bool(p.active or p.state == "STOPPING" or getattr(p, "list_active", False) or getattr(p, "cleaning", False)
                    or h.recipe_running or h.atm.is_active() or self.safety.engine.stopping)

    @property
    def config_version(self) -> int:
        return self.store.version if self.store is not None else 0

    # ── 1초 행 ──
    def _on_row(self, row) -> None:
        ok, v = self._guarded("row.view", View.from_row, row)
        if ok:
            self._guarded("heater.on_tick", lambda: self.heater.on_tick(v))
            if hasattr(self.process, "on_row"):
                self._guarded("process.on_row", lambda: self.process.on_row(v))
        if self.config is not None:
            self._guarded("config.tick", lambda: self.config.tick())
        self._guarded("recorder.check", self._recorder_check)
        self._guarded("recorder.nas", self._nas_check)
        self._guarded("config.devices", self._write_device_settings)
        self._guarded("hub.on_row", lambda: self.hub.on_row(row))

    # ── 기록 상태(W-29 L) ──
    def _recorder_check(self) -> None:
        """새 쓰기 실패·버림 → 경고 사건 한 번. RECORDER_RECOVER_SEC 동안 새 문제 없이 다시 쓰이면 복구 사건 한 번."""
        rec, now = self.recorder, self.clock.monotonic()
        w, d = rec.write_errors, rec.dropped
        h = self._rec
        if w > h["w"] or d > h["d"]:
            new_w, new_d = w - h["w"], d - h["d"]
            h.update(w=w, d=d, last_bad=now, written=rec.written)
            if not h["bad"]:
                h.update(bad=True, w0=w - new_w, d0=d - new_d)
                parts = ([f"쓰기 실패 {new_w}건({rec.last_error})"] if new_w else []) + \
                        ([f"대기열이 가득 차 {new_d}건 버림"] if new_d else [])
                self._sysev("recorder_failed", "RECORDER_FAILED",
                            f"기록 저장 실패. {', '.join(parts)}. 제어는 그대로, 다시 저장되면 알림", "warn",
                            where="recorder", write_errors=w, dropped=d, error=rec.last_error)
            return
        hold = float(self.cfg.get("RECORDER_RECOVER_SEC", 10.0) or 10.0)
        if h["bad"] and now - h["last_bad"] >= hold and rec.written > h["written"]:
            h["bad"] = False
            self._sysev("recorder_recovered", "RECORDER_RECOVERED",
                        f"기록 다시 저장됨. 그동안 쓰기 실패 {w - h['w0']}건, 버림 {d - h['d0']}건", "info",
                        where="recorder", write_errors=w, dropped=d)

    def _nas_check(self) -> None:
        """NAS 사본(W-30 보완 F28) — 이어서 NAS_FAIL_ROUNDS 회차 실패하거나 한 건이 NAS_HANG_S 넘게 끝나지 않으면 경고 한 번,
        다시 복사되면 알림 한 번. 노트북 기록은 그대로 남아 있다(NAS 는 사본)."""
        rec = self.recorder
        n, t0 = rec.nas_fail_rounds, rec.nas_busy_since
        hung = 0.0 if t0 is None else rec.mono_fn() - t0
        if not self._nas_bad and (n >= NAS_FAIL_ROUNDS or hung > NAS_HANG_S):
            self._nas_bad = True
            why = f"{n}회 이어서 실패({rec.nas_last_error[:200]})" if n >= NAS_FAIL_ROUNDS else f"복사 한 건이 {hung / 60:.0f}분째 끝나지 않음"
            self._sysev("nas_copy_failed", "NAS_COPY_FAILED",
                        f"기록 파일을 NAS 로 복사하지 못함. {why}. 노트북 기록은 그대로이고, 다시 복사되면 알림", "warn", where="nas", rounds=n)
        elif self._nas_bad and n == 0 and hung <= NAS_HANG_S:
            self._nas_bad = False
            self._sysev("nas_copy_recovered", "NAS_COPY_RECOVERED", "기록 파일이 다시 NAS 로 복사됨", "info", where="nas")

    def recorder_state(self) -> dict:
        """state.recorder(W-29 L) — ok 거짓이면 기록이 저장되지 않는 중."""
        rec = self.recorder
        return {"ok": not self._rec["bad"], "writeErrors": rec.write_errors, "dropped": rec.dropped,
                "lastError": rec.last_error or None}

    def _extra(self, t) -> dict:
        out: Dict[str, Any] = {}

        def heater_fields():
            out["heater.hold"] = self.heater.hold_label
            out.update(self.heater.casc_fields())
        self._guarded("extra.heater", heater_fields)
        if hasattr(self.process, "snapshot_fields"):
            self._guarded("extra.process", lambda: out.update(self.process.snapshot_fields()))
        return out

    def _clock_changed(self, step: float) -> None:
        """노트북 시계가 한 번에 1 s 넘게 바뀜(NTP 맞춤·손으로 바꿈) — 바뀔 때마다 경고 사건 한 번(W-30 보완 F29)."""
        n = f"{abs(step):.1f}".rstrip("0").rstrip(".")
        after = "기록 시각은 바뀐 시계를 따름"
        if step < 0:
            minutes = max(1, round(abs(step) / TickScheduler.SLEW_S / 60))
            after = f"기록 시각은 겹치지 않게 이어서 적고, {minutes}분쯤에 걸쳐 시계에 맞춤"
            if minutes > 60:
                after = "기록 시각은 겹치지 않게 이어서 적음(시계보다 앞섬). 공정이 없을 때 프로그램을 다시 시작하면 바로 맞음"
        self._sysev("clock_changed", "CLOCK_CHANGED",
                    f"노트북 시계가 {n}초 {'앞으로' if step > 0 else '뒤로'} 바뀜. 공정과 1초 처리는 그대로. {after}", "warn",
                    where="clock", step_s=round(step, 3))

    def _tick(self, t) -> None:
        if getattr(t, "wall_step", 0.0):
            self._guarded("clock.changed", self._clock_changed, t.wall_step)
        self._guarded("plc.on_tick", lambda: self.plc.on_tick(t))
        self._guarded("ig.on_tick", lambda: self.ig.on_tick(t))
        if hasattr(self.process, "on_tick_start"):
            self._guarded("process.on_tick_start", lambda: self.process.on_tick_start(t))
        if self._scenario_hook is not None:
            self._guarded("scenario", lambda: self._scenario_hook(t))

    # ── 1초 처리 보호(W-27 A) ──
    def _guarded(self, where: str, fn: Callable, *a) -> tuple:
        """(성공, 결과) — 예외는 _internal_error 로, 성공은 연속 실패를 끝낸다."""
        try:
            r = fn(*a)
        except Exception as e:
            self._internal_error(where, e)
            return False, None
        if self._err_streak.get(where):
            self._internal_ok(where)
        return True, r

    def _call_ok(self, where: str) -> None:
        if self._err_streak.get(where):
            self._internal_ok(where)

    def _sysev(self, kind: str, code: str, detail: str, level: str = "error", **data) -> None:
        e = SystemEvent(kind, code, detail, level, data)
        self.events.append(e)
        if self.recorder is not None:
            try:
                self.recorder.put_event(iso_local(self.clock.wall()), level, code, data.get("where") or data.get("thread")
                                        or "program", detail)
            except Exception:
                pass
        self._hub(e)

    def _internal_ok(self, where: str) -> None:
        with self._err_lock:
            n = self._err_streak.pop(where, 0)
            self._err_acted.pop(where, None)
        if n:
            self._sysev("internal_recovered", "INTERNAL_ERROR_RECOVERED", f"{where} 오류가 {n}번 이어진 뒤 다시 정상", "info",
                        where=where, count=n)

    def _internal_error(self, where: str, e: BaseException) -> None:
        """예외 한 건 — 로그 파일(traceback)·기록·웹 error 사건(같은 곳 반복은 줄여서), 제어 호출이면 조치."""
        with self._err_lock:
            n = self._err_streak[where] = self._err_streak.get(where, 0) + 1
            self._err_total[where] = self._err_total.get(where, 0) + 1
        f, ln = exc_where(e)
        lim = int(self.cfg.get("INTERNAL_ERROR_ALL_STOP_COUNT", 3) or 3)
        if n == 1 or n % REPORT_EVERY == 0:
            log.error("프로그램 오류 — %s (%d번째 이어서): %s: %s", where, n, type(e).__name__, e, exc_info=e)
            self._sysev("internal_error", "INTERNAL_ERROR",
                        f"{where} 에서 프로그램 오류 {type(e).__name__}: {e} ({f}:{ln})" + (f" — {n}번째 이어서" if n > 1 else ""),
                        "error", where=where, file=f, line=ln, count=n, exc=type(e).__name__)
        if where in CONTROL_CALLS:
            self._control_failed(where, n, lim)

    def _soft_error(self, where: str, e: BaseException) -> None:
        """제어는 계속 가는 곳의 예외(W-29 N) — 같은 곳의 누적 횟수로 처음·REPORT_EVERY 번마다만 알린다. 조치는 없다."""
        with self._err_lock:
            n = self._err_total[where] = self._err_total.get(where, 0) + 1
        if n == 1 or n % REPORT_EVERY == 0:
            f, ln = exc_where(e)
            log.error("프로그램 오류(계속 진행): %s (%d번째): %s: %s", where, n, type(e).__name__, e, exc_info=e)
            self._sysev("internal_error", "INTERNAL_ERROR",
                        f"{where} 에서 프로그램 오류 {type(e).__name__}: {e} ({f}:{ln})" + (f", 누적 {n}번째" if n > 1 else ""),
                        "error", where=where, file=f, line=ln, count=n, exc=type(e).__name__)

    def _control_failed(self, where: str, n: int, lim: int) -> None:
        p, eng, h = self.process, self.safety.engine, self.heater
        acted = self._err_acted.setdefault(where, set())
        if getattr(p, "active", False) and eng.stopping is None:
            eng.abort(PROGRAM_INTERNAL_ERROR, rule="program")          # 공정 중단(정지 순서)
        try:
            heater_on = bool(h.recipe_running) or bool(self.plc.last is not None and self.plc.last.values.get("heater.run"))
        except Exception:
            heater_on = True                                              # 모르면 끈다
        if heater_on and "heater" not in acted:
            acted.add("heater")
            if getattr(h, "recipe_running", False):
                self._guarded("heater.recipe_abort", lambda: h.recipe_abort(PROGRAM_INTERNAL_ERROR))
            self._guarded("heater.force_off", lambda: eng._do(Act("HEATER_FORCE_OFF"), "program", self.clock.wall()))
        if n >= lim and "output_off" not in acted and self.outputs_on():
            acted.add("output_off")
            self._sysev("internal_error_repeated", "INTERNAL_ERROR_REPEATED",
                        f"{where} 가 {n}번 이어서 프로그램 오류. 출력이 켜져 있어 공정 출력 끄기", "error", where=where, count=n)
            self.safety.output_off(f"{where} 가 {n}번 이어서 프로그램 오류", PROGRAM_INTERNAL_ERROR)   # W-30 B(펌프·밸브는 그대로)

    def outputs_on(self) -> bool:
        """켜졌을 수 있는 출력(파워·가스·히터·필라멘트·RF 허용)이 있나 — 공정·정지 순서 중이면 참. 펌프·밸브(MV)는 세지 않는다."""
        p = self.process
        try:
            if getattr(p, "active", False) or p.state == "STOPPING" or self.safety.engine.stopping:
                return True
            h = self.heater
            if h.recipe_running or h.atm.is_active():
                return True
            last = self.plc.last.values if self.plc.last is not None else {}
            if last.get("heater.run") or (last.get("rf.dac") or 0) > 0 or last.get("rf.dac_enable"):
                return True
            if last.get("plc.ar_valve") or last.get("plc.o2_valve"):
                return True
            if getattr(self.dc, "maybe_on", False) or getattr(self.rfp, "maybe_on", False):
                return True
            bits = getattr(self.mfc, "onoff_bits", None)
            if isinstance(bits, str) and "1" in bits[:2]:
                return True
            ig = getattr(self.ig, "last", None)
            if ig is not None and getattr(ig, "filament", False):
                return True
        except Exception:
            return True                                                   # 모르면 켜진 것으로
        return False

    def tick_stalled(self, why: str) -> None:
        """감시(W-27 B) — 1초 처리 멈춤·스레드 죽음: 안전 규칙 상태와 관계없이, 출력이 켜져 있으면 공정 출력 끄기 한 번
        (W-30 B — 예전 무조건 ALL STOP). 출력이 없으면(진공만 잡아 둔 대기) error 사건·로그만 — 펌프·MV 는 그대로."""
        act = self.outputs_on()
        tail = "공정 출력 끄기" if act else "켜진 출력이 없어 끄지 않음"
        log.error("1초 처리 멈춤 — %s — %s", why, tail)
        self._sysev("tick_stalled", "TICK_STALLED", f"{why}. {tail}", "error", rows=self.loop.rows, outputOff=act)
        if act:
            self.safety.output_off(f"1초 처리 멈춤({why})", "TICK_STALLED")

    def thread_died(self, name: str, exc: Optional[BaseException], restarted: bool = False) -> None:
        """처리하지 않은 스레드 예외(W-27 C — watchdog.install_excepthooks). tick·safety-* 이고 출력이 켜져 있으면 공정 출력 끄기
        (W-30 B — 예전 ALL STOP). 출력이 없으면 error 사건·로그만."""
        f, ln = exc_where(exc) if exc is not None else ("", 0)
        ctrl = name in STOP_THREADS or name.startswith("safety-")
        act = ctrl and self.outputs_on()                                  # W-30 B — 출력이 켜져 있을 때만 공정 출력 끄기
        tail = (". 다시 시작함" if restarted else "") if not ctrl else (". 공정 출력 끄기" if act else ". 켜진 출력이 없어 끄지 않음")
        self._sysev("thread_died", "THREAD_DIED",
                    f"스레드 {name} 가 처리하지 않은 예외로 끝남 {type(exc).__name__}: {exc} ({f}:{ln}){tail}", "error",
                    thread=name, file=f, line=ln, outputOff=act)
        if ctrl and name == "tick":
            self.watchdog._fired = True                                   # 감시가 같은 일로 한 번 더 하지 않게
        if act:
            self.safety.output_off(f"스레드 {name} 가 오류로 멈춤", "THREAD_DIED")

    def _config_applied(self, keys) -> None:
        recheck = getattr(self.process, "recheck_loaded", None)
        if recheck is not None:
            recheck()
        ks = set(keys)
        if "UPLINK_SPOOL_MAX_MB" in ks and self.uplink is not None:
            self.uplink.spool.set_max(int(self.cfg["UPLINK_SPOOL_MAX_MB"]) * 1024 * 1024)
        skip = {k for k, on in (("dc", self.cfg["DC_SET_PROTECTION"]), ("plc", self.cfg["HEATER_ENABLED"])) if not on}   # 쓸 것이 없음
        with self._dev_lock:
            for dev, (_, dk) in DEVICE_SETTINGS.items():
                if ks & set(dk) and self.enabled[dev] and self.policy.device_writes and dev not in skip:
                    e = self._dev_due.setdefault(dev, {"gen": 0, "busy": False, "said": False})
                    e.update(gen=e["gen"] + 1, at=float("-inf"), said=False)
        self._write_device_settings()

    def config_fallback(self, version: int, why: str) -> None:
        """config_active.json 을 쓸 수 없어 이전 버전으로 시작함(app — W-30 보완 F30). 이전 버전도 못 쓰면 시작하지 않는다."""
        self._sysev("config_fallback", "CONFIG_FALLBACK",
                    f"마지막으로 적용한 설정을 읽지 못해 이전 설정(버전 {version})으로 시작함. 웹에서 설정을 확인하고 다시 적용하세요 "
                    f"({why[:300]})", "warn", where="config", version=version)

    def _write_device_settings(self) -> None:
        """적용한 설정을 장비에도 쓴다(W-30 보완 F30) — 적용 직후 한 번, 실패하면 SETTING_RETRY_S 마다(공정·정지 순서 중에는 쉰다)
        쓸 때까지. 처음 실패만 알린다. 끊긴 장비는 연결할 때 드라이버가 쓰므로 알리지 않는다."""
        if not self._dev_due or self.busy():
            return
        now, due = self.clock.monotonic(), []
        with self._dev_lock:
            for dev, e in self._dev_due.items():
                if not e["busy"] and now >= e["at"]:
                    e["busy"] = True
                    due.append((dev, e["gen"]))
        write = {"dc": self.dc.apply_protection, "rfpulse": self.rfp.apply_auto_off, "plc": self.plc.apply_heater_limits}
        for dev, gen in due:
            write[dev](lambda res, dev=dev, gen=gen: self._device_setting_done(dev, gen, res))

    def _device_setting_done(self, dev: str, gen: int, res) -> None:
        ok, say = res.status == "ok" and res.value is not False, False
        with self._dev_lock:
            e = self._dev_due[dev]
            e["busy"] = False
            if e["gen"] != gen:                          # 쓰는 사이 또 적용함 — 새 값으로 다시
                e["at"] = float("-inf")
            elif ok:
                del self._dev_due[dev]
            else:
                e["at"] = self.clock.monotonic() + SETTING_RETRY_S
                say, e["said"] = not e["said"] and res.status != "link_down", True
        if say:
            what = DEVICE_SETTINGS[dev][0]
            why = "RF 출력 중이라 쓰지 않음" if res.status == "ok" else WRITE_FAIL_WHY[res.status]
            self._sysev("command_write_failed", "COMMAND_WRITE_FAILED",
                        f"적용한 설정이 장비에 전달되지 않음: {what} ({why}) · 쓸 수 있게 되면 자동으로 다시 씀", "warn",
                        command="CONFIG_APPLY", what=what, status=res.status, error=(res.error or res.reason or "")[:200])

    # ── 내부 이벤트 → 링 버퍼·기록·장비 메시지 ──
    def _dispatch_error(self, where: str, e: Exception) -> None:
        if self.recorder is not None:
            self.recorder.put_event(iso_local(self.clock.wall()), "error", "INTERNAL_ERROR", where, repr(e))

    def _hub(self, e) -> None:
        try:
            self.hub.on_event(e)
        except Exception as x:                    # 메시지 만들기 실패가 제어를 막지 않는다
            self._dispatch_error("hub", x)

    def _pev(self, e) -> None:
        self.events.append(e)
        if self.recorder is not None and e.kind in ("run_start", "run_end", "state", "warn", "plc_manual"):
            level = (e.data or {}).get("level") or ("warn" if e.code else "info")
            self.recorder.put_event(iso_local(self.clock.wall()), level, (e.code or e.kind).upper(), "process", e.detail)
        self._hub(e)

    def _hev(self, e) -> None:
        self.events.append(e)
        if self.recorder is not None and e.kind != "message":
            self.recorder.put_event(iso_local(self.clock.wall()), e.level, (e.code or e.kind).upper(), "heater", e.detail)
        self._hub(e)

    def _sev(self, e) -> None:
        self.events.append(e)
        if self.recorder is not None:
            self.recorder.put_event(iso_local(self.clock.wall()), e.level, (e.code or e.kind).upper(),
                                    f"safety:{e.rule}", e.detail)
        self._hub(e)

    def _ev(self, e) -> None:
        self.events.append(e)
        if getattr(self, "safety", None) is not None:
            self.safety.on_driver_event(e)
        if self.recorder is not None:
            kind = getattr(e, "kind", "?")
            reason = getattr(e, "reason", None)
            level = getattr(e, "level", None) or ("warn" if reason else "info")
            self.recorder.put_event(iso_local(self.clock.wall()), level, (reason or kind).upper(),
                                    getattr(e, "device", type(e).__name__), getattr(e, "detail", ""))
        self._hub(e)

    # ── 생명주기 ──
    def start(self, ready_timeout_s: float = 15.0) -> bool:
        """worker 를 시작하고, 모두 연결·초기화가 끝날 때까지(최대 ready_timeout_s) 기다린 뒤 돌아온다 —
        첫 tick 의 읽기가 연결 초기화 뒤에 줄 서서 실패로 남지 않게. 모두 준비되면 True(아니어도 worker 는 계속 재연결)."""
        self.recorder.start()
        self.hub.hello()                             # 첫 메시지(장비 연결 이벤트보다 먼저)
        with self.clock.hold():
            for k, x in self.workers.items():
                if self.enabled[k]:                  # 설정에서 꺼진 장비는 포트를 열지 않는다
                    x.start()
            self.fast.start()
            self.watchdog.start()                    # 1초 처리 감시(W-27 B) — 루프가 돌 때만 본다
        self.started = True
        return self.clock.wait_until(self.clock.monotonic() + ready_timeout_s,
                                     lambda: all(x.ready for k, x in self.workers.items() if self.enabled[k]))

    def start_tick(self) -> threading.Thread:
        """1초 처리 스레드(이름 tick) — 감시가 살아 있는지도 본다(app 이 쓰는 길)."""
        self.tick_thread = self.clock.start_thread(self.loop.run, "tick")
        self.watchdog.thread = self.tick_thread
        return self.tick_thread

    def stop(self) -> None:
        self.watchdog.stop()
        self.loop.stop()
        self.fast.stop()
        for k, x in self.workers.items():
            if self.enabled[k]:
                x.stop()
        self.recorder.stop()
        self.hub.close()

    def command(self, kind: str, args: Optional[dict] = None, source: Source = Source.WEB, cid: Any = None,
                by: Optional[str] = None):
        return self.core.command(kind, args, source=source, cid=cid, by=by)


def _named(where: str, fn: Callable) -> Callable:
    """1초 루프가 오류를 알릴 때 쓰는 이름(TickLoop.name_of)."""
    def f(*a):
        return fn(*a)
    f.where = where
    return f


class _NullLock:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def param_schema_hash() -> str:
    return schema_hash(P.PARAMS, P.CROSS_RULES)


def new_store(directory: Path) -> ConfigStore:
    return ConfigStore(Path(directory), P.PARAMS, P.CROSS_RULES, param_schema_hash())
