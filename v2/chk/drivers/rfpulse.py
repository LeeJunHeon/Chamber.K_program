"""챔버K RF Pulse 드라이버 — AE CESAR 1310(AE Bus, 주소 RFPULSE_ADDR). v1 device/RFpulse.py 를 읽고 다시 쓴 것(import 안 함).

읽기(스냅샷 묶기 소스): 162(상태)·165(순방향)·166(반사), 질의 하나 RFPULSE_QUERY_TIMEOUT_MS(250), 사이 RFPULSE_CMD_GAP_MS.
  RFPULSE_READ_PLAN: full=매초 셋, alternate=166 매초 + 165(짝수 tick)/162(홀수 tick), auto=느린 읽기가 이어지면 번갈아,
  다시 빨라지면 매초(5-20 ① — 판정은 drivers/readplan.py, 기준은 설정 RFPULSE_READ_PLAN_*). 느린 읽기 = 질의 하나가 응답
  제한을 다 썼거나(요청 마감이 먼저 끝난 것은 세지 않음) 한 번 읽기가 마감의 SLOW_PCT % 를 넘음. 번갈아 읽는 동안의 판정
  시간 = 이번 읽기 + 명령 간격 + 이번 읽기에서 가장 긴 응답 시간(셋 다 읽었다면 걸렸을 시간). 지금 계획은 스냅샷 rfp.read_plan.
  순방향·상태 필드는 자기 품질(own_quality)이라 번갈아면 stale·나이 1.
START(v1 순서·대기, RFpulse.py:925-960): 14 Host → 1 RF OFF(사전) → 200 ms → 3 조절 모드 6(FWD) → 8 셋포인트 → [93 주파수]
  → [96 듀티] → 27 펄싱 1 → 2 RF ON → 800 ms → 193·196 되읽기. I/O 하나가 worker 요청 하나(그 사이 tick 읽기가 끼어든다).
  단계마다 3회 재시도(v1 _make_cmd retries=3): 백오프 max(150 ms, 간격), CSR 5 는 max(간격 × 1.5, 1200 ms)(v1 745-751).
  응답 한도는 설정 명령 2000 ms, RF ON/OFF 2500 ms(v1 RFPULSE_ACK_TIMEOUT_MS·927-956). CSR 1(Host 아님) → 14 Host 뒤,
  CSR 2(RF ON 중) → 1 RF OFF 뒤 다시(이것도 재시도 한 번). 그 밖의 실패가 남으면 RFP_START_FAILED.
  되읽기는 요청한 항목만 판정, 질의 1회 재시도, 요청 안 한 항목의 실패는 무시(v1 1023-1034·1077-1080). 불일치는
  RFPULSE_VERIFY_PULSE_CONFIG: true 면 RF OFF 하고 실패(RFP_CONFIG_MISMATCH), false 면 경고만.
RF OFF(안전): 1 → CSR 1 이면 14 Host 뒤 다시 1(v1 595-606) → 162 로 출력 꺼짐 확인, 안 되면 한 번 더, 끝내 못 하면 RFP_OFF_UNCONFIRMED.
  요청 마감 RFPULSE_OFF_DEADLINE_SEC. 켠 적 있으면(maybe_on) DC 처럼 다시 끈다(W-28 I): 첫 간격 RFPULSE_OFF_RETRY_SEC,
  실패마다 2배·최대 COMM_OUTAGE_LOG_SEC, 꺼짐이 확인되거나 새로 켤 때(start)까지. 상태가 바뀔 때만 사건
  (off_unconfirmed → off_confirmed 또는 off_retry_stop). maybe_on = RF ON 을 보낸 뒤 True, 확인된 OFF 에서만 False.
연결: 128·130·198 로 기종·용량·SW 버전 기록. 쓰기 허용(prod·sim)이면 명령 33 = RFPULSE_REFP_AUTO_OFF_SEC 를 쓰고 152 로 되읽기
  (Host 모드가 아니면 출력이 꺼져 있을 때만 14 Host 로 바꾼 뒤 — 켜져 있으면 건너뛰고 이벤트).
bench: 162·165·166·155·128·130·198·152 질의만(152 = 명령 33 현재 값), 상태를 바꾸는 명령(1~127)은 모두 거부.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

from v2.common import aebus
from v2.common.transport import Cancelled, ReadTimeout
from v2.common.worker import SETTING_SUBMIT_S, Request, Result, Worker
from v2.chk.drivers.readplan import ReadPlan

RF_OFF, RF_ON, SET_MODE, SET_SETPOINT, SET_CONTROL, SET_PULSING, SET_AUTO_OFF, SET_FREQ, SET_DUTY = 1, 2, 3, 8, 14, 27, 33, 93, 96
Q_MODEL, Q_CAPACITY, Q_AUTO_OFF, Q_CONTROL, Q_STATUS, Q_FWD, Q_REF, Q_FREQ, Q_DUTY, Q_SW = 128, 130, 152, 155, 162, 165, 166, 193, 196, 198
# 통신 시간·횟수는 설정(5-17): RFPULSE_ACK_TIMEOUT_MS(2000 — v1 lib/config.py:649, 설정 명령 CSR 대기) ·
# RFPULSE_ONOFF_TIMEOUT_MS(2500 — v1 max(RFPULSE_ACK_TIMEOUT_MS, 2500), RF ON·OFF) ·
# RFPULSE_ON_SETTLE_MS(800 — v1 RFPULSE_POLL_START_DELAY_AFTER_RF_ON_MS) · RFPULSE_CMD_RETRIES(3 — v1 _make_cmd(retries=3)).
# 그대로 고정: 사전 RF OFF 뒤 200 ms·재시도 백오프 max(150 ms, 간격)·CSR 5 max(간격 × 1.5, 1200 ms) — v1 시작 순서 그대로.
BENCH_QUERIES = frozenset({Q_STATUS, Q_FWD, Q_REF, Q_CONTROL, Q_MODEL, Q_CAPACITY, Q_SW, Q_AUTO_OFF})   # 152: 명령 33 현재 값(읽기만)
CSR_TEXT = {0: "accepted", 1: "wrong control mode(Host 아님)", 2: "RF output is on", 4: "data out of range",
            5: "User Port RF signal off", 7: "active fault(s)", 9: "data byte count", 19: "recipe mode",
            50: "frequency out of range", 51: "duty out of range", 99: "not implemented"}   # [CESAR p.96 / 4-62]


class RfpError(Exception):
    reason = "RFP_FAULT"


class RfpReadOnly(RfpError):
    reason = "BENCH_READ_ONLY"


class RfpCsr(RfpError):
    reason = "RFP_START_FAILED"

    def __init__(self, cmd: int, csr: int) -> None:
        super().__init__(f"명령 {cmd} CSR {csr}({CSR_TEXT.get(csr, '?')})")
        self.cmd, self.csr = cmd, csr


class RfpConfigMismatch(RfpError):
    reason = "RFP_CONFIG_MISMATCH"


@dataclass(frozen=True)
class RfpEvent:
    kind: str     # identity / auto_off / csr_recovery / config_readback / read_plan(두 방향, 5-20) / off_confirmed / off_unconfirmed
    detail: str
    reason: Optional[str] = None


def parse_status(b: bytes) -> Dict[str, bool]:
    """162 상태 4바이트 [CESAR p.114-115 / 4-80~81]."""
    return {"out_on": bool(b[0] & 0x20), "rf_on_req": bool(b[0] & 0x40), "sp_out_of_tol": bool(b[0] & 0x80),
            "itl_open": bool(b[1] & 0x80), "overtemp": bool(b[1] & 0x08), "current_limit": bool(b[3] & 0x01),
            "ext_fault": bool(b[3] & 0x20), "cex_lock": bool(b[3] & 0x80)}


class RfPulseDriver:
    def __init__(self, clock, worker: Worker, cfg: Dict[str, Any], writes_allowed: bool,
                 on_event: Optional[Callable[[RfpEvent], None]] = None) -> None:
        self.clock, self.worker, self.cfg = clock, worker, cfg            # 같은 설정 사전(웹 설정 적용이 그 자리에서 바꾼다)
        self.writes_allowed = writes_allowed
        self.on_event = on_event
        self.addr = cfg["RFPULSE_ADDR"]
        self.gap_s = cfg["RFPULSE_CMD_GAP_MS"] / 1000.0
        self.q_timeout_s = cfg["RFPULSE_QUERY_TIMEOUT_MS"] / 1000.0
        self.ack_timeout_s = cfg["RFPULSE_ACK_TIMEOUT_MS"] / 1000.0
        self.onoff_timeout_s = cfg["RFPULSE_ONOFF_TIMEOUT_MS"] / 1000.0
        self.on_settle_s = cfg["RFPULSE_ON_SETTLE_MS"] / 1000.0
        self.cmd_retries = int(cfg["RFPULSE_CMD_RETRIES"])
        self.read_plan = ReadPlan(cfg, "RFPULSE")         # 읽기 계획(5-20 ① — auto 면 느려지면 번갈아, 빨라지면 매초)
        self._q_lat = 0.0                                 # 마지막 주고받기 시간(간격 대기 뺌, s)
        self.model: Optional[str] = None
        self.set_w: Optional[float] = None
        self.out_at_connect: Optional[bool] = None        # 연결 때 RF 출력(162)
        self.control_at_connect: Optional[int] = None     # 연결 때 제어 모드(155, 2 = Host)
        self.freq_hz: Optional[int] = None
        self.duty_pct: Optional[int] = None
        self._last = -1e9
        self.maybe_on = False                             # RF ON 을 보냈다(부분 전송 포함) — 확인된 OFF 에서만 False(W-28 H)
        self.running = False                              # 켜는 중·켜진 출력의 주인이 있다(start ~ OFF 요청) — 재시도가 새로 켠 출력을 끄지 않게
        self._start_gen = 0                               # START 세대(W-30 보완 B4)
        self.off_retry_s: Optional[float] = None          # OFF 미확인 에피소드의 다음 재시도 간격(없으면 None)
        self._off_unconfirmed_since: Optional[float] = None
        self._off_retry_queued = False
        worker.on_connect = self._on_connect

    def _emit(self, kind: str, detail: str, reason: Optional[str] = None) -> None:
        if self.on_event:
            self.on_event(RfpEvent(kind, detail, reason))

    @property
    def alternate(self) -> bool:
        return self.read_plan.alternate

    # ───────── 한 번 주고받기 ─────────
    def _x(self, session, cmd: int, data: bytes = b"", timeout_s: Optional[float] = None,
           ready_to_send: Optional[Callable[[], None]] = None) -> bytes:
        """ready_to_send: 명령 간격을 기다린 뒤 보내기 직전에 부른다 — 그 사이 정지가 나왔으면 Cancelled 를 던져 보내지 않게(W-30 보완 H)."""
        if cmd < 128 and not self.writes_allowed:
            raise RfpReadOnly(f"bench — 명령 {cmd} 보내지 않음")
        if cmd >= 128 and not self.writes_allowed and cmd not in BENCH_QUERIES:
            raise RfpReadOnly(f"bench — 허용 질의 아님: {cmd}")
        ready = self._last + self.gap_s
        if ready > self.clock.monotonic():
            self.clock.sleep_until(ready)
        if ready_to_send is not None:
            ready_to_send()
        t_send = self.clock.monotonic()
        try:
            return aebus.transact(session, self.addr, cmd, data, self.q_timeout_s if timeout_s is None else timeout_s)
        finally:
            self._last = self.clock.monotonic()
            self._q_lat = self._last - t_send

    def _exec(self, session, cmd: int, data: bytes = b"", timeout_s: Optional[float] = None) -> int:
        out = self._x(session, cmd, data, timeout_s)
        return out[0] if out else -1

    # ───────── 연결 ─────────
    def _on_connect(self, session) -> None:
        self._last = -1e9
        self.model = self._x(session, Q_MODEL).decode("ascii", errors="replace")
        cap = aebus.u16(self._x(session, Q_CAPACITY))
        sw = self._x(session, Q_SW).decode("ascii", errors="replace")
        self._emit("identity", f"{self.model} · {cap} W · SW {sw}")
        try:                                              # 연결 때 출력·제어 모드(S51 남은 출력 판단 — 읽기만)
            self.out_at_connect = parse_status(self._x(session, Q_STATUS))["out_on"]
            if self.out_at_connect:
                self.maybe_on = True                      # 켜진 채 연결 — 꺼짐을 확인할 때까지 켜졌을 수 있는 것으로
            ctl = self._x(session, Q_CONTROL)
            self.control_at_connect = ctl[0] if ctl else None
        except Cancelled:
            raise
        except Exception:
            self.out_at_connect = self.control_at_connect = None
        if not self.writes_allowed:
            try:                                          # bench: 명령 33 현재 값·제어 모드를 읽기만(보고용)
                cur = self._x(session, Q_AUTO_OFF)
                ctl = self._x(session, Q_CONTROL)
                self._emit("auto_off_read", f"명령 33 현재 {cur[0] if cur else '?'} s · 제어 모드 {ctl[0] if ctl else '?'}")
            except Cancelled:
                raise
            except Exception as e:
                self._emit("auto_off_read", f"명령 33 현재 값 못 읽음: {type(e).__name__}")
            return
        if not self._write_auto_off(session):
            self._emit("auto_off", "RF 출력 중이라 Host 로 바꾸지 않음(명령 33 은 다음 연결 때)", "STATE_NOT_ALLOWED")

    def apply_auto_off(self, on_done: Optional[Callable[[Result], None]] = None) -> None:
        """설정을 적용한 뒤 장비에도 쓴다(W-30 보완 F30 — 예전에는 다음 연결 때까지 옛 값이 남았다). 결과 value 가 False 면
        RF 출력 중이라 쓰지 않았다(부르는 쪽이 나중에 다시)."""
        self.worker.submit(Request("write", self._write_auto_off, deadline=self.clock.monotonic() + SETTING_SUBMIT_S,
                                   exec_timeout_s=float(self.cfg["CONNECT_INIT_TIMEOUT_SEC"]), on_done=on_done, name="rfp:명령 33"))

    def _write_auto_off(self, session) -> bool:
        """명령 33(반사 전력 자동 차단 시간) 쓰기 + 되읽기 — 연결 때와 설정 적용 때. 쓰지 않았으면 False."""
        sec = int(self.cfg["RFPULSE_REFP_AUTO_OFF_SEC"])
        if self._x(session, Q_CONTROL)[0] != 2:
            # 명령 33 은 Host 모드에서만 받는다(CSR 1). 출력이 켜져 있을 때 제어 모드를 바꾸면 장비가 RF 를 끄므로
            # (매뉴얼 명령 14) 앞면에서 쓰는 중일 수 있는 RF 를 끄지 않도록, 출력이 꺼져 있을 때만 Host 로 바꾼다.
            if parse_status(self._x(session, Q_STATUS))["out_on"]:
                return False
            self._exec(session, SET_CONTROL, b"\x02")
        csr = self._exec(session, SET_AUTO_OFF, bytes([sec]))
        back = self._x(session, Q_AUTO_OFF)
        if csr == 0 and back and back[0] == sec:
            self._emit("auto_off", f"명령 33 반사 전력 자동 차단 {sec} s 확인")
        else:
            self._emit("auto_off", f"명령 33 쓰기 CSR {csr}, 되읽기 {back.hex()} ≠ {sec}", "VERIFY_MISMATCH")
        return True

    # ───────── 읽기 ─────────
    def source_read(self, session, seq: int) -> Dict[str, Any]:
        t0 = self.clock.monotonic()
        out: Dict[str, Any] = {}
        used = self.read_plan.plan                          # 이번 읽기의 계획(행의 품질과 맞게 — 바꾸면 다음 읽기부터)
        dl = float(self.cfg["RFPULSE_READ_DEADLINE_MS"])
        plan = [Q_STATUS, Q_FWD, Q_REF] if not self.alternate else ([Q_REF, Q_FWD] if seq % 2 == 0 else [Q_REF, Q_STATUS])
        lat: List[float] = []
        for q in plan:
            try:
                data = self._x(session, q)
            except ReadTimeout:
                # 질의 자체가 제한을 다 쓴 경우만 느린 읽기(요청 마감이 먼저 끝난 경우 — 앞 작업에 밀림 — 는 장비가 느린 게 아니다)
                if self._q_lat >= self.q_timeout_s - 1e-6:
                    changed = self.read_plan.note(t0, None, dl, slow=True)
                    if changed:
                        self._emit_plan(changed, None)
                raise
            lat.append(self._q_lat)
            if q == Q_STATUS:
                st = parse_status(data)
                out.update({"rfp.out_on": st["out_on"], "rfp.itl_open": st["itl_open"], "rfp.status_raw": data.hex()})
            elif q == Q_FWD:
                out["rfp.fwd_w"] = float(aebus.u16(data))
            else:
                out["rfp.ref_w"] = float(aebus.u16(data))
        took = self.clock.monotonic() - t0
        ms = took * 1000.0 if len(plan) >= 3 else (took + self.gap_s + max(lat)) * 1000.0
        changed = self.read_plan.note(t0, ms, dl)
        if changed:
            self._emit_plan(changed, ms)
        out.update({"rfp.set_w": self.set_w, "rfp.freq_hz": self.freq_hz, "rfp.duty_pct": self.duty_pct,
                    "rfp.read_plan": used})
        return out

    def _emit_plan(self, plan: str, ms: Optional[float]) -> None:
        rp, dl = self.read_plan, float(self.cfg["RFPULSE_READ_DEADLINE_MS"])
        last = f", 마지막 {ms:.0f} ms" if ms is not None else ", 마지막 읽기는 질의 응답 제한을 다 씀"
        if plan == "alternate":
            self._emit("read_plan", f"느린 읽기가 이어져 순방향(165)과 상태(162)를 번갈아 읽음(2초마다, 반사 166 은 매초). "
                                    f"최근 {rp.switch_of}번 중 {rp.switch_slow}번이 느림(질의 하나가 "
                                    f"{self.q_timeout_s * 1000:.0f} ms 를 다 쓰거나 한 번 읽기가 {rp.slow_ms(dl):.0f} ms 를 넘음){last}")
        else:
            self._emit("read_plan", f"읽기가 다시 빨라져 상태·순방향·반사를 매초 모두 읽음. "
                                    f"{rp._c('RETURN_SEC'):.0f}초 동안 셋 다 읽는 시간이 {rp.fast_ms(dl):.0f} ms 안{last}")

    # ───────── START(v1 device/RFpulse.py:925-1080 — 단계마다 재시도, I/O 하나가 worker 요청 하나) ─────────
    def _op(self, name: str, gen, on_done=None, alive: Optional[Callable[[], bool]] = None) -> None:
        """gen: yield ("x", 명령, 데이터, 응답 한도) → ("ok", 바이트) | ("err", 예외 문구) / ("sleep", 초).
        정상 끝나면 성공. RfpError 류를 던지면 그 사유로 실패.
        alive: 이 절차가 아직 최신인가(W-30 보완 B4) — 거짓이면 다음 단계를 넣지 않고 CANCELLED 로 끝낸다. RF ON 은 보내기 직전에
        한 번 더 본다(OFF 가 진행 중 단계 뒤에 와도 나머지가 다시 켜지 않게)."""
        if not self.writes_allowed:
            if on_done:
                on_done(f"rfp:{name}", "BENCH_READ_ONLY", [])
            return
        st: Dict[str, Any] = {"nb": None, "results": [], "done": False}

        def finish(reason: Optional[str], why: str = "") -> None:
            if st["done"]:
                return
            st["done"] = True
            if on_done:
                on_done(f"rfp:{name}", reason, st["results"])

        def advance(value=None) -> None:
            if alive is not None and not alive():
                finish("CANCELLED", "끄기가 뒤에 나옴")
                return
            try:
                item = gen.send(value)
            except StopIteration:
                finish(None)
                return
            except RfpError as e:
                st["results"].append(Result(Request("write", lambda s: None, name=name), "fail", reason=e.reason,
                                            error=f"{type(e).__name__}: {e}"))
                finish(e.reason, str(e))
                return
            if item[0] == "sleep":
                st["nb"] = self.clock.monotonic() + float(item[1])
                advance(None)
                return
            _, cmd, data, limit = item
            nb, st["nb"] = st["nb"], None

            def ready_to_send():
                if alive is not None and not alive():
                    raise Cancelled()
                if cmd == RF_ON:
                    self.maybe_on = True                 # 부분 전송도 켜졌을 수 있다 — 보내기 직전에(DC 와 같게)

            def fn(s):
                return self._x(s, cmd, data, limit, ready_to_send)
            self.worker.submit(Request("write", fn, name=f"rfp:{name}:{cmd}",
                                       not_before=nb, exec_timeout_s=limit + self.gap_s + 0.2, confirms_link=True,
                                       on_done=lambda r: result(r)))

        def result(r: Result) -> None:
            st["results"].append(r)
            if st["done"]:
                return
            if r.status == "ok":
                advance(("ok", r.value))
            elif r.status in ("cancelled", "rejected"):
                finish(r.reason or r.status)
            else:
                advance(("err", r.error or r.reason or r.status))
        advance(None)

    def _exec_retry(self, name: str, cmd: int, data: bytes = b"", limit: Optional[float] = None, off_fix: bool = True):
        """설정 명령 한 단계 — v1 _make_cmd(retries=3)·_fail_inflight·_try_csr_recovery:
        실패(무응답·NAK·CSR ≠ 0)면 max(150 ms, 간격) 뒤(CSR 5 는 max(간격 × 1.5, 1200 ms)) 다시, 3회.
        CSR 1(Host 아님) → 14 Host 뒤, CSR 2(RF ON 중) → 1 RF OFF 뒤 다시 — 이것도 재시도 한 번을 쓴다.
        off_fix=False(공정 중 수정 — RF 를 켠 채 바꾸는 것)면 CSR 2 에 RF OFF 를 하지 않고 실패로."""
        tries = 0
        if limit is None:
            limit = self.ack_timeout_s
        while True:
            r = yield ("x", cmd, data, limit)
            csr = (r[1][0] if r[1] else -1) if r[0] == "ok" else None
            if csr == 0:
                return
            if (csr == 1 or (csr == 2 and off_fix)) and cmd not in (SET_CONTROL, RF_OFF) and tries < self.cmd_retries:
                fix = SET_CONTROL if csr == 1 else RF_OFF
                f = yield ("x", fix, b"\x02" if fix == SET_CONTROL else b"", self.onoff_timeout_s if fix == RF_OFF else self.ack_timeout_s)
                self._emit("csr_recovery", f"{name}: CSR {csr}({CSR_TEXT[csr]}) → 명령 {fix} 뒤 다시 ({f[0]})")
                tries += 1
                yield ("sleep", max(0.2, self.gap_s))
                continue
            if tries >= self.cmd_retries:
                if csr is None:
                    raise RfpError(f"{name}: 명령 {cmd} 응답 없음·오류({r[1]})")
                raise RfpCsr(cmd, csr)
            tries += 1
            backoff = max(self.gap_s * 1.5, 1.2) if csr == 5 else max(0.15, self.gap_s)
            self._emit("retry", f"{name}: 명령 {cmd} {'CSR ' + str(csr) if csr is not None else r[1]}, {tries}/{self.cmd_retries} 번째 다시 보냄")
            yield ("sleep", backoff)

    def start(self, target_w: float, freq_hz: Optional[int] = None, duty: Optional[int] = None,
              on_done: Optional[Callable[[str, Optional[str], list], None]] = None, tick=None) -> None:
        """v1 순서와 대기(RFpulse.py:925-960): 14 Host → 1 RF OFF(2.5 s) → 200 ms → 3 FWD → 8 셋포인트 → [93 주파수] → [96 듀티]
        → 27 펄싱 1 → 2 RF ON(2.5 s) → 800 ms → 193·196 되읽기(요청한 항목만 판정, 1회 재시도, 요청 안 한 항목 실패는 무시)."""
        if target_w > self.cfg["RFPULSE_MAX_POWER"]:
            raise ValueError(f"목표 {target_w} W > RFPULSE_MAX_POWER")
        sp = int(round(target_w))
        self.running = True                                      # 이제 이 출력의 주인이 있다 — 남은 OFF 재시도는 멈춘다
        self._start_gen += 1                                     # 켜기·끄기마다 +1 — 이 START 는 자기 세대일 때만 이어 간다(W-30 보완 B4)
        my_gen = self._start_gen
        if self._off_unconfirmed_since is not None:
            self._off_unconfirmed_since, self.off_retry_s = None, None
            self._emit("off_retry_stop", "RF Pulse 를 다시 켜서 OFF 재시도 멈춤")

        def query_retry(cmd: int, n: int):
            for _ in range(2):                                   # v1 _enqueue_query(retries=1)
                r = yield ("x", cmd, b"", self.q_timeout_s)
                if r[0] == "ok" and len(r[1]) >= n:
                    return r[1]
            return None

        def gen():
            yield from self._exec_retry("Host", SET_CONTROL, b"\x02")
            yield from self._exec_retry("사전 RF OFF", RF_OFF, b"", self.onoff_timeout_s)   # RF 가 켜진 채 설정이 바뀌지 않게
            yield ("sleep", 0.2)
            yield from self._exec_retry("조절 모드", SET_MODE, b"\x06")
            yield from self._exec_retry("셋포인트", SET_SETPOINT, aebus.le(sp, 2))
            if freq_hz is not None:
                yield from self._exec_retry("주파수", SET_FREQ, aebus.le(int(freq_hz), 3))
            if duty is not None:
                yield from self._exec_retry("듀티", SET_DUTY, aebus.le(int(duty), 2))
            yield from self._exec_retry("펄싱", SET_PULSING, b"\x01")
            yield from self._exec_retry("RF ON", RF_ON, b"", self.onoff_timeout_s)   # maybe_on 은 보내기 직전(_op)
            self.set_w = float(target_w)
            yield ("sleep", self.on_settle_s)
            fb = yield from query_retry(Q_FREQ, 3)
            db = yield from query_retry(Q_DUTY, 2)
            f = aebus.u24(fb) if fb is not None else None
            d = aebus.u16(db) if db is not None else None
            self.freq_hz, self.duty_pct = f, d
            bad = []
            if freq_hz is not None:
                if f is None:
                    bad.append("주파수 되읽기 실패")
                elif abs(f - int(freq_hz)) > 1:
                    bad.append(f"주파수 요청 {freq_hz} → {f}")
            if duty is not None:
                if d is None:
                    bad.append("듀티 되읽기 실패")
                elif d != int(duty):
                    bad.append(f"듀티 요청 {duty} → {d}")
            if bad:
                if self.cfg["RFPULSE_VERIFY_PULSE_CONFIG"]:
                    yield ("x", RF_OFF, b"", self.onoff_timeout_s)
                    self.set_w = 0.0
                    self._emit("config_readback", "펄스 설정 되읽기가 달라 RF OFF: " + ", ".join(bad), "RFP_CONFIG_MISMATCH")
                    raise RfpConfigMismatch(", ".join(bad))
                self._emit("config_readback", "펄스 설정 되읽기 불일치(경고만): " + ", ".join(bad), "RFP_CONFIG_MISMATCH")
            else:
                self._emit("config_readback", f"되읽기 {f if f is not None else '?'} Hz · {d if d is not None else '?'} %")

        def done(name, reason, results):
            r = reason
            if reason and reason not in ("BENCH_READ_ONLY", "RFP_CONFIG_MISMATCH"):
                r = "RFP_START_FAILED"
            if on_done:
                on_done(name, r, results)
        g = gen()
        alive = lambda: my_gen == self._start_gen
        if tick is not None:                                     # 같은 tick 의 읽기 뒤에 시작
            def delayed():
                yield ("sleep", max(0.0, tick.t_mono + 0.1 - self.clock.monotonic()))
                yield from g
            self._op("start", delayed(), done, alive=alive)
        else:
            self._op("start", g, done, alive=alive)

    # ───────── 공정 중 수정(PROCESS_ADJUST) ─────────
    def adjust(self, power_w: Optional[float] = None, freq_hz: Optional[int] = None, duty: Optional[int] = None,
               on_done: Optional[Callable[[str, Optional[str], list], None]] = None) -> None:
        """RF 를 켠 채 셋포인트(8)·주파수(93)·듀티(96) 바꾸기 — START 와 같은 재시도(CSR·3회, CSR 2 에 RF OFF 는 하지 않음),
        주파수·듀티는 193·196 되읽기(요청한 항목만, 질의 1회 재시도). 불일치는 RFP_CONFIG_MISMATCH(RF 는 끄지 않음)."""
        if power_w is not None and power_w > self.cfg["RFPULSE_MAX_POWER"]:
            raise ValueError(f"목표 {power_w} W > RFPULSE_MAX_POWER")

        def query_retry(cmd: int, n: int):
            for _ in range(2):
                r = yield ("x", cmd, b"", self.q_timeout_s)
                if r[0] == "ok" and len(r[1]) >= n:
                    return r[1]
            return None

        def gen():
            if power_w is not None:
                yield from self._exec_retry("셋포인트(수정)", SET_SETPOINT, aebus.le(int(round(power_w)), 2), off_fix=False)
                self.set_w = float(power_w)
            if freq_hz is not None:
                yield from self._exec_retry("주파수(수정)", SET_FREQ, aebus.le(int(freq_hz), 3), off_fix=False)
            if duty is not None:
                yield from self._exec_retry("듀티(수정)", SET_DUTY, aebus.le(int(duty), 2), off_fix=False)
            bad = []
            if freq_hz is not None:
                fb = yield from query_retry(Q_FREQ, 3)
                f = aebus.u24(fb) if fb is not None else None
                self.freq_hz = f if f is not None else self.freq_hz
                if f is None or abs(f - int(freq_hz)) > 1:
                    bad.append(f"주파수 요청 {freq_hz} → {f}")
            if duty is not None:
                db = yield from query_retry(Q_DUTY, 2)
                d = aebus.u16(db) if db is not None else None
                self.duty_pct = d if d is not None else self.duty_pct
                if d is None or d != int(duty):
                    bad.append(f"듀티 요청 {duty} → {d}")
            if bad:
                self._emit("config_readback", "공정 중 수정 되읽기 불일치: " + ", ".join(bad), "RFP_CONFIG_MISMATCH")
                raise RfpConfigMismatch(", ".join(bad))
            self._emit("adjusted", f"공정 중 수정 확인 — {power_w} W · {self.freq_hz} Hz · {self.duty_pct} %")
        self._op("adjust", gen(), on_done)

    # ───────── RF OFF(안전) ─────────
    def cancel_start(self) -> None:
        """진행 중인 START 를 멈춘다(끄기는 보내지 않는다) — 다음 단계·RF ON 을 내지 않는다. 정지가 시작된 순간에 부른다: ALL STOP 의
        RF Pulse 끄기는 맨 끝이라 그 사이에 켜졌다(W-30 보완 H)."""
        self._start_gen += 1

    def off_now(self) -> None:
        """켜져 있을 수 있으면 RF OFF(1)를 바로 한 번 보낸다 — ALL STOP 을 누른 순간(v1 처럼). 확인과 다시 끄기는 표의 RF Pulse 끄기
        단계가 한다 — 그 단계는 PLC·MFC 단계 뒤라 5 s 넘게 켜져 있었다(W-30 보완 H)."""
        self.running = False
        self.cancel_start()
        if self.maybe_on and self.writes_allowed:
            self.worker.submit(Request("safety", lambda s: self._exec(s, RF_OFF, b"", self.onoff_timeout_s), name="rfp:바로 끄기",
                                       deadline=self.clock.monotonic() + self.onoff_timeout_s,
                                       exec_timeout_s=self.onoff_timeout_s + self.gap_s + 0.2, confirms_link=True))

    def rf_off_confirmed(self, on_done: Optional[Callable[[Any], None]] = None, where: str = "OFF") -> None:
        """1 RF OFF(2.5 s) → CSR 0 → 162 로 출력 꺼짐 확인, 안 되면 한 번 더. CSR 1(Host 아님)이면 14 Host 뒤 다시 RF OFF
        (v1 _try_csr_recovery, RFpulse.py:595-606). 확인되지 않으면(무응답·마감 지남·끊김) 켠 적 있을 때 다시 시도(W-28 I)."""
        self.running = False
        self.cancel_start()                                      # 켜기가 뒤늦게 이기지 않게(W-30 보완 B4)

        def fn(s):
            for attempt in (1, 2):
                try:
                    csr = self._exec(s, RF_OFF, b"", self.onoff_timeout_s)
                    if csr == 1:
                        hc = self._exec(s, SET_CONTROL, b"\x02", self.ack_timeout_s)
                        self._emit("csr_recovery", f"RF OFF: CSR 1(Host 아님) → 명령 14 뒤 다시 (CSR {hc})")
                        csr = self._exec(s, RF_OFF, b"", self.onoff_timeout_s)
                    st = parse_status(self._x(s, Q_STATUS))
                    if csr == 0 and not st["out_on"]:
                        self.set_w = 0.0
                        self.maybe_on = False
                        since, self._off_unconfirmed_since, self.off_retry_s = self._off_unconfirmed_since, None, None
                        self._emit("off_confirmed", f"RF OFF 확인({attempt}회째, {where})"
                                   + (f", 미확인 {self.clock.monotonic() - since:.0f} s 뒤" if since is not None else ""))
                        return True
                except Cancelled:
                    raise
                except (ReadTimeout, aebus.AeBusError):
                    pass
            raise RfpError("RF OFF 확인 실패")

        def done(res: Result) -> None:
            if res.status not in ("ok", "rejected", "cancelled"):
                self._off_failed(where, res.reason or res.status)
            if on_done:
                on_done(res)
        self.worker.submit(Request("safety", fn, deadline=self.clock.monotonic() + float(self.cfg["RFPULSE_OFF_DEADLINE_SEC"]),
                                   on_done=done, name="rfp:RF OFF", purge=True,
                                   exec_timeout_s=4 * (self.onoff_timeout_s + self.gap_s) + 2 * (self.q_timeout_s + self.gap_s),
                                   confirms_link=False))

    def _off_failed(self, where: str, why: str) -> None:
        """RF OFF 를 확인하지 못함. 켠 적 없으면 정보 한 줄(DC 와 같게), 켠 적 있으면 첫 번째만 경고하고 다시 시도를 건다."""
        if not self.maybe_on:
            self._emit("off_unverified", f"RF Pulse OFF 미확인({why}): 이번 실행에서 출력을 켠 적 없음")
            return
        if self._off_unconfirmed_since is None:
            self._off_unconfirmed_since = self.clock.monotonic()
            self._emit("off_unconfirmed", f"RF Pulse OFF 를 확인할 수 없음({where}: {why}). 장비 앞면을 확인하고, "
                                          "통신되면 자동으로 다시 시도함", "RFP_OFF_UNCONFIRMED")
        self._schedule_off_retry()

    def _schedule_off_retry(self) -> None:
        """OFF 미확인 재시도 — 첫 간격 RFPULSE_OFF_RETRY_SEC, 실패마다 2배, 최대 COMM_OUTAGE_LOG_SEC(DC_OFF_RETRY_START_SEC 와 같은 방식)."""
        if self._off_retry_queued:
            return
        cap = float(self.cfg["COMM_OUTAGE_LOG_SEC"])
        start = float(self.cfg["RFPULSE_OFF_RETRY_SEC"])
        self.off_retry_s = start if self.off_retry_s is None else min(cap, max(start, self.off_retry_s * 2.0))
        self._off_retry_queued = True

        def fire(res: Result) -> None:
            self._off_retry_queued = False
            if res.status == "cancelled":
                return                                     # 다른 안전 OFF 가 큐를 비웠다 — 그 OFF 의 결과가 다시 건다
            if self.running or not self.maybe_on:
                return                                     # 다시 켰거나(새 공정이 주인) 이미 꺼짐 확인 — 하지 않는다
            self.rf_off_confirmed(where="OFF 재시도")
        self.worker.submit(Request("write", lambda s: None, name="rfp:OFF 재시도 대기", on_done=fire,
                                   not_before=self.clock.monotonic() + self.off_retry_s, confirms_link=False))
