"""챔버K MFC 드라이버 — ATOVAC GPC3000(ASCII + CR, 값은 %FS). v1 device/MFC.py 를 읽고 다시 쓴 것(import 안 함).

읽기(스냅샷 묶기 소스): R5(압력) 매초 + R60(유량) + R6(밸브 위치) — MFC_READ_PLAN: full=셋 다 매초, alternate=R5 매초·
  R60 짝수 tick·R6 홀수 tick(tick 마다 질의 둘), auto=느린 읽기가 이어지면 번갈아, 다시 빨라지면 매초(5-20 ① — 판정은
  drivers/readplan.py, 기준은 설정 MFC_READ_PLAN_*). 번갈아 읽는 동안의 판정 시간 = 셋 다 읽었다면 걸렸을 시간
  (이번 읽기 마지막 질의를 보낸 때 + 명령 간격 + 이번 읽기에서 가장 긴 응답 시간). 지금 계획은 스냅샷 mfc.read_plan,
  밸브 위치를 이번 초에 읽었는지·왜 안 읽었는지는 mfc.valve_read(read·alternate·yielded·no_reply).
  유량·밸브 위치 필드는 자기 품질(own_quality)이라 안 읽은 tick 은 stale·나이 1.
  밸브 위치(mfc.valve_pct, 5-17 — v1 12ecc2d 의 1초 CSV "V" 열)는 기록용 읽기다: 응답이 "V" 로 시작하지 않거나 무응답이면
  그 tick 의 밸브 값만 비우고(stale) 압력·유량은 그대로 쓴다. 설정 명령(공정 명령)이 진행·대기 중인 tick, 또는 설정 명령에
  밀려 R6 응답 제한까지 기다리면 읽기 마감을 넘기는 tick 에는 R6 를 보내지 않고 양보한다(v1 원칙 — 기록용 읽기는 공정 명령보다 뒤).
  명령 사이는 MFC_CMD_GAP_MS, 질의 하나는 MFC_QUERY_TIMEOUT_MS.
단위: 유량 %FS ↔ sccm = %FS/100 × FS(연결 때 R70·R71 로 읽음, 못 읽으면 MFC_AR/O2_FS_SCCM). 읽기·설정 모두 환산.
  FS 가 100 이 아니면 이벤트 fs_not_100(v1 레시피 유량이 %FS 였을 수 있음 — 공정 전에 사용자 확인).
  압력 %FS ↔ mTorr = %FS/100 × MFC_PRESSURE_FS_TORR × 1000 (FS 1 Torr 면 v1 의 ×0.1 과 같다).
쓰기(응답 없음): v1 device/MFC.py 와 같은 재시도로 쓰고 되읽어 확인(I/O 하나가 worker 요청 하나 — 그 사이 tick 읽기가 끼어든다).
  - Q(유량): 되읽기 R65~ 가 다르면 Q 를 다시 보내고 1 s 뒤 다시 확인, 5회(v1 MFC.py:1058-1082, 비교 |값−목표| < 0.1)
  - FLOW ON/OFF: R69 로 지금 마스크 → 그 채널만 바꿔 L0 → R69 확인, 다르면 L0 1회 다시(v1 1084-1170). R69 를 못 읽으면 실패
    (v1 의 "0000" 대체값은 다른 채널을 끌 수 있어 옮기지 않음 — v1 1086)
  - O·C(밸브): MFC_VALVE_SETTLE_SEC 뒤 R6 확인 5회, 2·4번째 뒤 다시 보내고 밸브 대기(v1 1172-1211, 닫힘 < 1·열림 > 99)
  - S1·S2·S3·S5: 한 검증 경로(v1 fa85e15 _sp_set_start·_sp_set_verify) — "Sn 값" 쓰기 → 읽기(SP1~SP3 = R1~R3, SP5 = R10 —
    R5 는 압력) → 응답이 "Sn" 으로 시작하고 |값 − 기대| ≤ MFC_SP_VERIFY_TOL 이면 통과. 값이 읽혔는데 다르면 Sn 을 다시 쓰고,
    무응답·형식 다름(접두어 다름 포함)이면 다시 읽기만. MFC_VERIFY_RETRY_MS 간격 최대 MFC_VERIFY_TRIES 회. 매 시도의 원본 응답을
    sp_readback 이벤트로 남기고, 실패 사유에 기대값·마지막 원본 응답을 넣는다(VERIFY_MISMATCH).
  - S4: v2 의 기존 결정(SP4_FROM_CONFIG) 그대로 — 설정 SP4_MTORR 를 S4 로 쓰고 R4 를 한 번 읽어 다르면 경고만(v1 은 D4 만)
  - D1~D5: R7 응답 'MXYZ' 의 두 번째 글자(X) 확인, MFC_VERIFY_RETRY_MS 간격 MFC_VERIFY_TRIES 회(v1 _verify_simple_async SPn_ON)
  - 질의 하나는 무응답이면 MFC_QUERY_RETRIES 회 다시(v1 enqueue retries_left=5). 링크가 없으면(재연결 중) MFC_CMD_GUARD_S 안에서
    MFC_LINK_RETRY_MS 마다 다시(v1 — 포트가 닫혀 있으면 큐에서 기다림). 영점(L5~L8 1, Z1)은 되읽기 없음.
  횟수·간격 4개(MFC_QUERY_RETRIES·MFC_VERIFY_RETRY_MS·MFC_VERIFY_TRIES·MFC_LINK_RETRY_MS)는 설치값 — 기본값 = v1 값.
bench: 질의(R…)만 — 설정 명령은 worker 거부 + 드라이버 이중 보호.
컨트롤러 값(W-22 E — dev_params): 연결 뒤 한 번·DEVICE_PARAMS_READ 때 장비 안의 설정값(SP 값·종류·Gain·P.Lead·자동 제어 방식·
  밸브·센서·공정 한계·유량 범위·상태·버전)을 질의로 읽는다. 1초 읽기에는 넣지 않는다 — source_read 가 끝난 뒤 그 초에 남는 시간에만
  읽기 요청 하나(질의 여러 개, 다음 tick 전에 끝나게)를 넣고, 공정·수동 조작 중이거나 설정 명령이 진행 중이면 미룬다(params_state
  waiting). 바꾸기(param_write)는 쓰기 → 되읽기 비교(MFC_VERIFY_TRIES 회, 다르면 다시 쓰기) → param_write 이벤트(누가·항목·이전 → 새 값·결과).
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Callable, Dict, List, Optional

from v2.common.transport import Cancelled, ReadTimeout
from v2.common.worker import Request, Result, Status, Worker
from v2.chk.process_steps import MFC_CMD_GUARD_S
from v2.chk.drivers.readplan import ReadPlan
from v2.chk import dev_params as DP

CH_AR, CH_O2 = 1, 2
L0_TRIES = 2               # v1 _set_onoff_mask_and_verify max_attempts=2
SP_READ_CMD = {1: "R1", 2: "R2", 3: "R3", 4: "R4", 5: "R10"}     # 설정점 값 읽기 [MFC p.80] — R5 는 압력
SP_VERIFIED = (1, 2, 3, 5)  # 한 검증 경로(v1 SP_SET_COMMANDS) — SP4 는 v2 결정 SP4_FROM_CONFIG(경고만)
_NUM = r"([+\-]?\d+(?:\.\d+)?)"


class MfcError(Exception):
    pass


class MfcReadOnly(MfcError):
    reason = "BENCH_READ_ONLY"


class MfcVerifyError(MfcError):
    reason = "VERIFY_MISMATCH"


@dataclass(frozen=True)
class MfcEvent:
    kind: str     # fs / fs_not_100 / verify_ok / verify_mismatch / read_plan(두 방향, 5-20) / sp_device(장비 설정점 값, 5-19)
    detail: str
    reason: Optional[str] = None


# ───────── 파서(v1 _parse_* 와 같은 규칙) ─────────
def parse_r60(line: str) -> Optional[List[float]]:
    s = (line or "").strip()
    if not s.startswith("Q0"):
        return None
    nums = re.findall(_NUM, s[2:])
    return [float(x) for x in nums] if nums else None


def parse_prefixed(line: str, prefix: str) -> Optional[float]:
    m = re.match("^" + re.escape(prefix) + r"\s*" + _NUM + "$", (line or "").strip())
    return float(m.group(1)) if m else None


def parse_pressure(line: str) -> Optional[float]:
    s = (line or "").strip()
    m = re.search(r"\+\s*" + _NUM, s)
    if m:
        return float(m.group(1))
    nums = re.findall(_NUM, s)
    return float(nums[-1]) if nums else None


def parse_sp_reply(line: Optional[str], n: int) -> Optional[float]:
    """설정점 읽기 응답 "Sn+값"(앞뒤 공백 무시) → 값. 접두어가 "Sn" 이 아니면 None — 다른 명령의 응답(v1 _parse_sp_reply)."""
    s = (line or "").strip()
    if not s.upper().startswith(f"S{int(n)}"):
        return None
    return parse_pressure(s[2:]) if len(s) > 2 else None


def parse_valve(line: Optional[str]) -> Optional[float]:
    """밸브 위치 R6 응답 "V+값"(0 닫힘 ~ 100 열림 [MFC p.80]) → 값. "V" 로 시작하지 않으면 None — 다른 명령의 응답
    (v1 12ecc2d parse_valve_reply)."""
    m = re.match(r"^V\s*" + _NUM + "$", (line or "").strip())
    return float(m.group(1)) if m else None


def parse_r69(line: str) -> str:
    """R69 응답 "L0 bbbb"(실측 'L0 1010'·'L01100') → "bbbb". "L" 로 시작하지 않으면 다른 명령의 늦은 응답(예: 밸브 "V+100.0")
    으로 보고 버린다(W-30 보완 B9 — 전에는 숫자만 골라 ON/OFF 로 읽었다)."""
    s = (line or "").strip()
    if not s.startswith("L"):
        return ""
    payload = s[2:] if s.startswith("L0") else s[1:]
    return "".join(c for c in payload if c in "01")[:4]


class NoValidResponse(ReadTimeout):
    """연결 초기화에서 유효한 응답이 하나도 없음(W-29 M) — Worker 가 1회 다시 하고, 그래도 없으면 끊고 재연결."""

    def __init__(self, detail: str) -> None:
        super().__init__(b"")
        self.args = (detail,)


class MfcDriver:
    def __init__(self, clock, worker: Worker, cfg: Dict[str, Any], writes_allowed: bool,
                 on_event: Optional[Callable[[MfcEvent], None]] = None) -> None:
        self.clock, self.worker, self.cfg = clock, worker, cfg            # 같은 설정 사전(웹 설정 적용이 그 자리에서 바꾼다)
        self.writes_allowed = writes_allowed
        self.on_event = on_event
        self.gap_s = cfg["MFC_CMD_GAP_MS"] / 1000.0
        self.q_timeout_s = cfg["MFC_QUERY_TIMEOUT_MS"] / 1000.0
        self.query_retries = int(cfg["MFC_QUERY_RETRIES"])            # 무응답 질의를 다시 보내는 횟수(v1 retries_left=5)
        self.verify_retry_s = cfg["MFC_VERIFY_RETRY_MS"] / 1000.0     # 되읽기 다시 하기 전 대기(v1 MFC_DELAY_MS)
        self.verify_tries = int(cfg["MFC_VERIFY_TRIES"])              # 되읽기 최대 횟수(v1 max_attempts=5)
        self.link_retry_s = cfg["MFC_LINK_RETRY_MS"] / 1000.0         # 재연결을 기다리며 다시 내는 간격
        self.fs = {CH_AR: cfg["MFC_AR_FS_SCCM"], CH_O2: cfg["MFC_O2_FS_SCCM"]}
        self.fs_source = "param"
        self.scale_mismatch: Optional[str] = None      # 연결 때 R33·R34·R74·R75·R37 대조 — 다르면 공정 시작 거부
        self.scale_raw: Dict[int, Optional[str]] = {}
        self.onoff_at_connect: Optional[str] = None     # 연결 때 R69 'bbbb'
        self.onoff_bits: Optional[str] = None           # 마지막으로 확인된 ON/OFF 마스크(연결 때 R69·L0 확인 뒤) — 영점 보호(W-22)
        self.read_plan = ReadPlan(cfg, "MFC")             # 읽기 계획(5-20 ① — auto 면 느려지면 번갈아, 빨라지면 매초)
        self._q_lat = 0.0                               # 마지막 질의의 응답 시간(보낸 뒤 응답까지, s)
        self.ar_set: Optional[float] = None
        self.o2_set: Optional[float] = None
        self.sp_active: Optional[int] = None
        self.sp_mtorr: Optional[float] = None           # SP1 되읽기 확인값(뜻 그대로 — 공정 중 수정·시험이 본다)
        # 설정점마다 마지막으로 쓴 값(mTorr, 5-18) — SP1·SP2·SP3·SP5 는 되읽기 확인된 값, SP4 는 쓴 SP4_MTORR 값(경고만 경로).
        # 쓰기를 시작하면 그 설정점 값은 지우고(모름), 확인되면 넣는다. 스냅샷 mfc.sp_sel_mtorr = 지금 선택된 설정점(sp_active)의 값
        self.sp_written: Dict[int, float] = {}
        # 설정점마다 장비에 저장된 값(mTorr, 5-19 ③) — R1·R2·R3·R4·R10 을 parse_sp_reply 로 푼 값. 못 읽었거나 형식이 다르면 없음(모름).
        # 읽는 때: ㉠ 연결 직후 한 번씩 ㉡ 선택(D{n}·R7 확인)했는데 이번 연결에서 그 설정점에 확인된 쓴 값이 없을 때 한 번
        # ㉢ 값을 쓰고 확인이 끝나면 그 확인값 ㉣ 공정이 돌지 않는 동안 MFC_SP_REFRESH_SEC 마다(한 tick 에 하나씩, R6 처럼 양보)
        self.sp_device: Dict[int, float] = {}
        self.idle: Callable[[], bool] = lambda: True     # 공정이 돌지 않는가 — 조립(system)이 공정 엔진으로 바꾼다(㉣)
        self._sp_refresh_t = -1e18                       # 마지막 주기 갱신을 끝낸 시각
        self._sp_refresh_todo: List[int] = []            # 이번 주기 갱신에서 남은 설정점
        self._last_cmd = -1e9
        self._ops = 0                                   # 진행 중인 설정 명령(_op) 수 — 0 이 아니면 기록용 읽기(R6)가 양보
        # W-30 보완 B6·B7 — 대상(밸브·채널 ON/OFF·채널 유량)별 세대: 같은 대상에 새 명령이 오면 앞 절차(되읽기 재전송 포함)를 멈춘다.
        # 끄기·배기가 긴 끊김으로 끝나면 기억했다가 재연결 뒤 다시(그 사이 같은 대상에 새 명령이 없을 때만)
        self._keys: Dict[str, int] = {}
        self._turning_on: set = set()                    # 유량 켜기가 진행 중인 채널 — cancel_start() 가 멈출 것
        self._resume: Dict[str, tuple] = {}
        self._ops_until = 0.0                           # 양보 기한 — 끝 콜백을 못 받은 명령이 R6 를 영영 막지 않게(스텝 한도)
        self.valve_yielded = 0                          # 양보해서 R6 를 보내지 않은 tick 수(시험·점검용)
        # 컨트롤러 값(W-22 E) — 읽기 상태는 워커 스레드가 바꾸고, 화면 값(params_view)은 통째로 바꿔 넣는다(허브가 읽기만)
        self._pr: Optional[Dict[str, Any]] = None       # 진행 중 읽기 {todo, raw, by, why, busy, total}
        self._pr_raw: Dict[int, Optional[str]] = {}      # 마지막으로 읽은 원문(R 번호 → 응답)
        self.params_view: Optional[Dict[str, Any]] = None   # 마지막 읽기 화면 값 + readAt
        self.params_state = "none"                       # none / reading / waiting / done / failed
        self.params_write: Optional[Dict[str, Any]] = None  # 마지막 바꾸기 결과
        self.params_writing = False
        self._pr_done_t: Optional[float] = None          # 마지막 읽기를 끝낸 시각(주기 다시 읽기 — W-23 H6)
        self._pr_busy_seen = False                       # 공정·수동 조작을 본 뒤 — 끝나면 한 번 다시 읽기
        self._prog_touched: set = set()                  # 앞 읽기 뒤 프로그램이 쓴 질의 번호(바뀜 경고에서 뺀다)
        worker.on_connect = self._on_connect

    def _emit(self, kind: str, detail: str, reason: Optional[str] = None) -> None:
        if self.on_event:
            self.on_event(MfcEvent(kind, detail, reason))

    @property
    def alternate(self) -> bool:
        return self.read_plan.alternate

    # ───────── 단위 ─────────
    def pct_to_sccm(self, ch: int, pct: float) -> float:
        return pct / 100.0 * self.fs[ch]

    def sccm_to_pct(self, ch: int, sccm: float) -> float:
        return sccm / self.fs[ch] * 100.0

    def pct_to_mtorr(self, pct: float) -> float:
        return pct / 100.0 * self.cfg["MFC_PRESSURE_FS_TORR"] * 1000.0

    def mtorr_to_pct(self, mtorr: float) -> float:
        return mtorr / 1000.0 / self.cfg["MFC_PRESSURE_FS_TORR"] * 100.0

    # ───────── 줄 입출력 ─────────
    def _wait_gap(self) -> None:
        ready = self._last_cmd + self.gap_s
        if ready > self.clock.monotonic():
            self.clock.sleep_until(ready)

    def _send(self, session, cmd: str, alive: Optional[Callable[[], bool]] = None) -> None:
        """alive: 이 명령이 아직 필요한가 — 명령 간격을 기다린 뒤 보내기 직전에 본다(기다리는 동안 정지가 나왔으면 보내지 않게, W-30 보완 H)."""
        if not cmd.startswith("R") and not self.writes_allowed:
            raise MfcReadOnly(f"bench — 보내지 않음: {cmd}")
        self._wait_gap()
        if alive is not None and not alive():
            raise Cancelled()
        session.transport.reset_input()
        session.write((cmd + "\r").encode("ascii"))
        self._last_cmd = self.clock.monotonic()

    def _query(self, session, cmd: str) -> str:
        if not cmd.startswith("R"):
            raise ValueError("질의는 R…")
        self._send(session, cmd)
        dl = min(session.deadline, self.clock.monotonic() + self.q_timeout_s)
        ans = session.read_until(b"\r", deadline=dl).decode("ascii", errors="replace").strip()
        self._q_lat = self.clock.monotonic() - self._last_cmd
        return ans

    # ───────── 연결 ─────────
    def _on_connect(self, session) -> None:
        self._last_cmd = -1e9
        self._conn_raw: Dict[int, Optional[str]] = {}    # 연결 때 읽은 원문 — 연결 뒤 컨트롤러 값 읽기가 다시 묻지 않게(W-22 E)
        valid = 0                                         # 형식이 맞는 응답 수(W-29 M)
        for ch, key in ((CH_AR, "MFC_AR_FS_SCCM"), (CH_O2, "MFC_O2_FS_SCCM")):
            try:
                ans = self._query(session, f"R{69 + ch}")
                self._conn_raw[69 + ch] = ans
                v = parse_prefixed(ans, f"W{ch}")
            except Cancelled:
                raise
            except Exception:
                v = None
            valid += v is not None
            if v and v > 0:
                self.fs[ch], self.fs_source = v, "R70/R71"
            else:
                self.fs[ch] = self.cfg[key]
        r69 = None
        if not valid:                                     # FS 둘 다 응답 없음 — R69(ON/OFF, 읽기만)로 한 번 더 확인
            try:
                r69 = self._query(session, "R69")
            except Cancelled:
                raise
            except Exception:
                r69 = None
            if len(parse_r69(r69 or "")) != 4:
                # 응답이 하나도 없는데 설정값 FS 로 '연결됨'이 되면 읽기마다 실패만 쌓인다. 연결 실패로 보고 재연결(W-29 M)
                raise NoValidResponse("MFC 연결 초기화에 유효한 응답 없음(R70·R71·R69)")
        self._emit("fs", f"FS Ar {self.fs[CH_AR]:g} sccm · O2 {self.fs[CH_O2]:g} sccm ({self.fs_source})")
        self._check_scale(session)
        self.sp_written.clear()                           # '이번 연결에서 확인된 쓴 값' — 새 연결이면 처음부터(5-19 ③ ㉡)
        for n in SP_READ_CMD:                             # ㉠ 연결 직후 장비에 저장된 설정점 값(질의만 — bench 허용 목록)
            try:
                ans = self._query(session, SP_READ_CMD[n])
            except Cancelled:
                raise
            except Exception:
                ans = None
            self._conn_raw[DP.SP_Q[n]] = ans
            self._store_device_sp(n, ans, "연결")
        self._sp_refresh_t = self.clock.monotonic()
        try:                                              # 연결 때 ON/OFF(S51 남은 가스 판단 — 읽기만)
            self.onoff_at_connect = parse_r69(r69 if r69 is not None else self._query(session, "R69"))
            self.onoff_bits = self.onoff_at_connect if len(self.onoff_at_connect or "") == 4 else None
        except Cancelled:
            raise
        except Exception:
            self.onoff_at_connect = None
        self._params_after_connect()
        self._resume_after_connect()
        odd = [f"ch{ch}={v:g}" for ch, v in self.fs.items() if abs(v - 100.0) > 1e-9]
        if odd:
            self._emit("fs_not_100", "MFC 풀스케일이 100 이 아님(" + ", ".join(odd) + "). v1 레시피 유량이 %FS 였을 수 있으니 "
                       "실제 공정 전에 사용자 확인 필요", "MFC_FS_NOT_100")

    def _resume_after_connect(self) -> None:
        """긴 끊김으로 끝난 끄기·배기(W-30 보완 B6) — 그 뒤 같은 대상에 새 명령이 없었으면 다시 낸다(연결 초기화 뒤 줄에 선다)."""
        todo, seen = [], set()
        for k, (tok, name, fn) in list(self._resume.items()):
            if id(fn) in seen:
                continue
            seen.add(id(fn))
            if self._alive(tok):
                todo.append((name, fn))
        self._resume.clear()
        for name, fn in todo:
            self._emit("off_resumed", f"{name}: 재연결 뒤 미뤄 둔 끄기·배기를 다시 보냄")
            fn()

    def _check_scale(self, session) -> None:
        """R33·R34(압력 레인지·단위 → FS)·R70·R71(유량 FS)·R74·R75(유량 단위)를 설정과 대조 — 확실히 다르면
        MFC_SCALE_MISMATCH(공정 시작 거부), 못 읽으면 경고만(설정값 사용). 값은 자동으로 바꾸지 않는다.
        R37(MXYZ, X=Remote)은 정보로만: 10/20 bench 에서 'M006'(X=0, 매뉴얼상 Local)인데 v1 은 실제로 원격 제어가 됐다."""
        from v2.chk import inventory as INV
        raw = {}
        for n in (33, 34, 74, 75, 37):
            try:
                raw[n] = self._query(session, f"R{n}")
            except Cancelled:
                raise
            except Exception:
                raw[n] = None
        bad, unknown = [], []
        sc = INV.mfc_scale(raw[33], raw[34])
        if sc is None:
            unknown.append(f"압력 레인지·단위(R33 {raw[33]!r}, R34 {raw[34]!r})")
        elif abs(sc[2] - float(self.cfg["MFC_PRESSURE_FS_TORR"])) > 1e-9:
            bad.append(f"압력 FS {sc[2]:g} Torr(레인지 {sc[0]:02d}·단위 {sc[1]}) ≠ MFC_PRESSURE_FS_TORR {self.cfg['MFC_PRESSURE_FS_TORR']}")
        for ch, n in ((1, 74), (2, 75)):
            u = INV.mfc_int(raw[n], f"W{ch + 4}")
            if u is None:
                unknown.append(f"ch{ch} 단위(R{n} {raw[n]!r})")
            elif u != 1:
                bad.append(f"ch{ch} 단위 {INV.MFC_FLOW_UNIT.get(u, u)} ≠ SCCM")
        if self.fs_source == "R70/R71":
            for ch, v in self.fs.items():
                if abs(v - 100.0) > 1e-9:
                    bad.append(f"ch{ch} 유량 FS {v:g} ≠ 100(v1 레시피 유량 = %FS)")
        st = (raw[37] or "").strip()
        self._emit("remote_state", f"R37 {st!r}" + (": X=0(매뉴얼상 Local)이지만 v1 은 원격 제어가 됨(10/20 bench). 정보로만 씀"
                                                    if len(st) == 4 and st[:2] == "M0" else ": 정보로만 씀"))
        self.scale_raw = raw
        self.scale_mismatch = "; ".join(bad) or None
        if bad:
            self._emit("scale", "MFC 설정이 v2 설정과 달라 공정 시작을 거부함: " + "; ".join(bad), "MFC_SCALE_MISMATCH")
        if unknown:
            self._emit("scale", "MFC 설정을 못 읽음(설정값 사용): " + "; ".join(unknown), "MFC_SCALE_UNREAD")
        if not bad and not unknown:
            self._emit("scale", f"MFC 압력 FS {sc[2]:g} Torr · 유량 FS 100·단위 SCCM 확인")

    # ───────── 읽기 ─────────
    def source_read(self, session, seq: int) -> Dict[str, Any]:
        t0 = self.clock.monotonic()
        out: Dict[str, Any] = {}
        sent: List[float] = []                              # 이번 읽기 질의를 보낸 시각
        lat: List[float] = []                               # 이번 읽기 질의의 응답 시간

        def q(cmd: str) -> str:
            ans = self._query(session, cmd)
            sent.append(self._last_cmd)
            lat.append(self._q_lat)
            return ans
        p = parse_pressure(q("R5"))
        if p is None:
            raise MfcError("R5 형식 다름")
        out["mfc.pressure_mtorr"] = round(self.pct_to_mtorr(p), 3)
        plan = self.read_plan.plan                         # 이번 읽기의 계획(행의 품질과 맞게 — 바꾸면 다음 읽기부터)
        full = not self.alternate
        if full or seq % 2 == 0:
            vals = parse_r60(q("R60"))
            if not vals or len(vals) < 2:
                raise MfcError("R60 형식 다름")
            out["mfc.ar_sccm"] = round(self.pct_to_sccm(CH_AR, vals[0]), 3)
            out["mfc.o2_sccm"] = round(self.pct_to_sccm(CH_O2, vals[1]), 3)
        valve = "alternate"
        if full or seq % 2 == 1:
            v, valve = self._read_valve(session, q)
            if v is not None:
                out["mfc.valve_pct"] = v
        took = self.clock.monotonic() - t0
        # 판정(5-20 ①): R6 무응답(응답 제한까지 기다림)으로 길어진 읽기는 세지 않는다. 셋 다 읽었으면 잰 시간, 질의 둘이면
        # 셋 다 읽었을 때 예상(마지막 질의를 보낸 때 + 명령 간격 + 가장 긴 응답), 하나면 세지 않는다.
        ms: Optional[float] = None
        if valve != "no_reply":
            if len(sent) >= 3:
                ms = took * 1000.0
            elif len(sent) == 2:
                ms = ((sent[-1] - t0) + self.gap_s + max(lat)) * 1000.0
        changed = self.read_plan.note(t0, ms, float(self.cfg["MFC_READ_DEADLINE_MS"]))
        if changed:
            self._emit_plan(changed, ms)
        self._refresh_sp(session, self.clock.monotonic())  # ㉣ 계획 판단(took) 뒤 — 갱신 읽기는 번갈아 읽기 판단에 넣지 않는다
        bits = self.onoff_bits if isinstance(self.onoff_bits, str) and len(self.onoff_bits) == 4 else None
        out.update({"mfc.ar_on": None if bits is None else bits[0] == "1", "mfc.o2_on": None if bits is None else bits[1] == "1"})
        out.update({"mfc.ar_set": self.ar_set, "mfc.o2_set": self.o2_set, "mfc.sp_active": self.sp_active,
                    "mfc.sp_mtorr": self.sp_mtorr, "mfc.sp_sel_mtorr": self.sp_sel_mtorr(),
                    "mfc.read_plan": plan, "mfc.valve_read": valve})
        out.update({f"mfc.sp{n}_dev_mtorr": self.sp_device.get(n) for n in SP_READ_CMD})
        self._params_kick(session)                        # 컨트롤러 값 — 이 행은 기다리지 않는다(요청만 넣음, W-22 E)
        return out

    def _emit_plan(self, plan: str, ms: Optional[float]) -> None:
        rp, dl = self.read_plan, float(self.cfg["MFC_READ_DEADLINE_MS"])
        last = f", 마지막 {ms:.0f} ms" if ms is not None else ""
        if plan == "alternate":
            self._emit("read_plan", f"느린 읽기가 이어져 유량(R60)과 밸브 위치(R6)를 번갈아 읽음(2초마다). "
                                    f"최근 {rp.switch_of}번 중 {rp.switch_slow}번이 {rp.slow_ms(dl):.0f} ms 를 넘음{last}")
        else:
            self._emit("read_plan", f"읽기가 다시 빨라져 압력·유량·밸브 위치를 매초 모두 읽음. "
                                    f"{rp._c('RETURN_SEC'):.0f}초 동안 셋 다 읽는 시간이 {rp.fast_ms(dl):.0f} ms 안{last}")

    def sp_sel_mtorr(self) -> Optional[float]:
        """지금 선택된 설정점(sp_active 1~5)의 값 — 이번 연결에서 쓰고 확인한 값이 있으면 그 값, 없으면 장비에서 읽은 값
        (5-19 ③). 선택이 없거나(0·None) 그 설정점 값을 모르면 None."""
        if not self.sp_active:
            return None
        n = self.sp_active
        return self.sp_written[n] if n in self.sp_written else self.sp_device.get(n)

    def _store_device_sp(self, n: int, ans: Optional[str], when: str) -> Optional[float]:
        """설정점 읽기 응답 → 장비 값(mTorr). 못 읽었거나 형식이 다르면 '모름'으로 두고 원문 응답을 이벤트로(다른 값으로 채우지 않는다)."""
        v = parse_sp_reply(ans, n)
        if v is None:
            self.sp_device.pop(n, None)
            self._emit("sp_device", f"SP{n} 장비 값을 읽지 못함({when}): {SP_READ_CMD[n]} 응답={ans!r}, 모름으로 둠")
            return None
        self.sp_device[n] = round(self.pct_to_mtorr(v), 3)
        return self.sp_device[n]

    def _refresh_sp(self, session, now: float) -> None:
        """㉣ 공정이 돌지 않는 동안 MFC_SP_REFRESH_SEC 마다 장비 설정점 값을 다시 읽는다 — 한 tick 에 하나, 설정 명령이 진행 중이거나
        응답을 기다리면 읽기 마감을 넘길 tick 에는 보내지 않는다(R6 처럼 양보). 0 이면 하지 않는다."""
        period = float(self.cfg["MFC_SP_REFRESH_SEC"])
        if period <= 0:
            return
        if not self._sp_refresh_todo:
            if now - self._sp_refresh_t < period:
                return
            self._sp_refresh_todo = list(SP_READ_CMD)
        late = max(now, self._last_cmd + self.gap_s) + self.q_timeout_s > session.deadline
        if late or (self._ops > 0 and now < self._ops_until) or not self.idle():
            return
        n = self._sp_refresh_todo.pop(0)
        try:
            ans = self._query(session, SP_READ_CMD[n])
        except Cancelled:
            raise
        except Exception:
            ans = None
        if n in self.sp_written:                          # 이번 연결에서 쓴 값이 있으면 장비 값은 그 확인값과 같아야 한다 — 다르면 알림
            v = parse_sp_reply(ans, n)
            if v is not None and abs(self.pct_to_mtorr(v) - self.sp_written[n]) > self.pct_to_mtorr(
                    float(self.cfg["MFC_SP_VERIFY_TOL"])) + 1e-9:
                old = self.sp_written.pop(n)              # 장비 쪽에서 바뀜(앞면 조작 등) — 장비 값을 따른다
                self._emit("sp_device", f"SP{n} 장비 값이 바뀜(쓴 값 {old:.2f} → 장비 {self.pct_to_mtorr(v):.2f} mTorr), 장비 값을 따름")
        self._store_device_sp(n, ans, "주기 갱신")
        if not self._sp_refresh_todo:
            self._sp_refresh_t = now

    def _read_valve(self, session, q=None):
        """R6(밸브 위치 %) — 기록용. (값, 까닭) — 까닭 read·yielded·no_reply(스냅샷 mfc.valve_read).
        설정 명령이 진행·대기 중이면 보내지 않고(양보 — yielded), 무응답·"V" 아닌 응답이면 값 없음(no_reply — 그 tick 의
        밸브 값만 stale, 압력·유량 읽기는 실패로 만들지 않는다). 설정 명령에 밀려 읽기가 늦게 시작해 응답 제한까지 기다리면
        읽기 마감을 넘길 때도 보내지 않는다(yielded) — 압력·유량이 그 행에 제때 들어가게."""
        now = self.clock.monotonic()
        late = max(now, self._last_cmd + self.gap_s) + self.q_timeout_s > session.deadline
        if late or (self._ops > 0 and now < self._ops_until):
            self.valve_yielded += 1
            return None, "yielded"
        try:
            v = parse_valve((q or (lambda c: self._query(session, c)))("R6"))
        except Cancelled:
            raise
        except Exception:
            return None, "no_reply"
        return (None, "no_reply") if v is None else (round(v, 1), "read")

    # ───────── 컨트롤러 값(W-22 E) ─────────
    def params_request(self, by: str = "", why: str = "요청") -> None:
        """DEVICE_PARAMS_READ — 전부 다시 읽기. 읽는 중이면 처음부터 다시(남은 것 + 이미 읽은 것)."""
        self._pr = {"todo": list(DP.MFC_QUERIES), "raw": {}, "by": by, "why": why, "busy": False,
                    "total": len(DP.MFC_QUERIES)}
        self.params_state = "waiting" if not self.idle() else "reading"

    def _params_after_connect(self) -> None:
        """연결 뒤 한 번 — 연결 때 읽은 질의(SP 값·FS·눈금·상태)는 그 응답을 쓰고 나머지만 묻는다."""
        raw = dict(getattr(self, "_conn_raw", {}) or {})
        raw.update({n: v for n, v in (self.scale_raw or {}).items()})
        todo = [n for n in DP.MFC_QUERIES if n not in raw]
        self._pr = {"todo": todo, "raw": {n: raw.get(n) for n in DP.MFC_QUERIES if n in raw}, "by": "", "why": "연결",
                    "busy": False, "total": len(DP.MFC_QUERIES)}
        self.params_state = "reading" if self.idle() else "waiting"

    def _params_kick(self, session) -> None:
        """source_read 끝에서 — 남은 질의가 있으면 이번 초의 남는 시간에 읽기 요청 하나를 넣는다(행은 기다리지 않음).
        공정·수동 조작 중이거나 설정 명령이 진행 중이면 미룬다(waiting). 요청은 다음 tick 읽기 전에 끝나게 마감을 둔다."""
        now = self.clock.monotonic()
        idle = self.idle()
        if not idle:
            self._pr_busy_seen = True
        elif self._pr is None:                            # 자동 다시 읽기(W-23 H6) — 공정·수동 조작이 끝난 뒤 한 번, 대기 중 주기
            period = float(self.cfg.get("DEVICE_PARAMS_REFRESH_MIN", 0) or 0) * 60.0
            if self._pr_busy_seen:
                self._pr_busy_seen = False
                self.params_request(why="공정 끝")
            elif period > 0 and self._pr_done_t is not None and now - self._pr_done_t >= period:
                self.params_request(why="주기")
        elif self._pr_busy_seen and len(self._pr["todo"]) == len(DP.MFC_QUERIES):
            self._pr_busy_seen = False                    # 미뤄 둔 읽기가 아직 하나도 읽지 않았다 — 공정 끝 뒤에 전부 읽으므로 따로 안 읽는다
        pr = self._pr
        if pr is None or pr["busy"]:
            return
        if not idle or (self._ops > 0 and now < self._ops_until):
            self.params_state = "waiting"
            return
        tick0 = session.deadline - float(self.cfg["MFC_READ_DEADLINE_MS"]) / 1000.0
        end = tick0 + 1.0 - self.gap_s                       # 다음 tick 의 첫 질의가 명령 간격을 지킬 수 있게
        if max(now, self._last_cmd + self.gap_s) + self.q_timeout_s > end:
            return
        pr["busy"] = True
        self.params_state = "reading"
        self.worker.submit(Request("read", lambda s: self._params_batch(s, pr, end), deadline=end,
                                   on_done=lambda r: self._params_done(pr, r), name="mfc:params", confirms_link=False))

    def _params_batch(self, session, pr: Dict[str, Any], end: float) -> None:
        while pr["todo"]:
            now = self.clock.monotonic()
            if max(now, self._last_cmd + self.gap_s) + self.q_timeout_s > end or self._ops > 0 or not self.idle():
                return
            n = pr["todo"][0]
            try:
                ans: Optional[str] = self._query(session, f"R{n}")
            except Cancelled:
                raise
            except Exception:
                ans = None                                  # 무응답 — 그 값만 모름(다른 값은 계속 읽는다)
            pr["raw"][n] = ans or None
            pr["todo"].pop(0)

    def _params_done(self, pr: Dict[str, Any], r: Result) -> None:
        pr["busy"] = False
        if pr is not self._pr:                              # 그 사이 새 읽기 요청 — 이 결과는 버린다
            return
        if pr["todo"]:
            return                                          # 다음 tick 에 이어서
        self._pr = None
        self._pr_done_t = self.clock.monotonic()
        prev = self.params_view
        self._pr_raw.update(pr["raw"])
        view = DP.mfc_view(self._pr_raw, float(self.cfg["MFC_PRESSURE_FS_TORR"]))
        # 앞 읽기와 달라진 값 중 프로그램이 쓰지 않은 것 — 장비 앞면에서 바꿨을 수 있다(W-23 H6, 경고 한 줄)
        diffs = DP.diff_views(prev, view, skip=self._prog_touched, read=set(n for n in DP.MFC_QUERIES if pr["raw"].get(n)))
        self._prog_touched = set()
        if prev is not None and diffs:
            self._emit("params_changed", "컨트롤러 값이 바뀌었습니다 · " + " · ".join(f"{k} {a} → {b}" for k, a, b in diffs[:6])
                       + (" …" if len(diffs) > 6 else "") + " — 장비 앞면에서 바꿨는지 확인하세요", "DEVICE_PARAMS_CHANGED")
        got = sum(1 for n in DP.MFC_QUERIES if pr["raw"].get(n))
        missing = [f"R{n}" for n in DP.MFC_QUERIES if not pr["raw"].get(n)]
        view.update({"readAt": self.clock.wall(), "by": pr["by"] or None, "why": pr["why"],
                     "missing": missing})
        self.params_view = view
        self.params_state = "done" if not missing else ("failed" if got == 0 else "done")
        who = f" · {pr['by']}" if pr["by"] else ""
        if missing:
            self._emit("params_read", f"컨트롤러 값을 읽었습니다({pr['why']}{who}) · {got}/{len(DP.MFC_QUERIES)}개 · 못 읽음 "
                       + ", ".join(missing[:8]) + (" …" if len(missing) > 8 else ""))
        else:
            self._emit("params_read", f"컨트롤러 값을 읽었습니다({pr['why']}{who}) · {got}개")

    def params_progress(self) -> Optional[Dict[str, int]]:
        pr = self._pr
        return None if pr is None else {"done": pr["total"] - len(pr["todo"]), "total": pr["total"]}

    def param_write(self, item: str, no: Optional[int], value: float, by: str = "", on_done=None) -> None:
        """DEVICE_PARAM_WRITE — 쓰기 → 되읽기 비교(MFC_VERIFY_TRIES 회, 읽혔는데 다르면 다시 쓰기). 끝나면 param_write 이벤트."""
        fs_t = float(self.cfg["MFC_PRESSURE_FS_TORR"])
        cmd, rq, parse, same = DP.write_plan(item, no, value, fs_t)
        label = DP.item_label(item, no)
        old = DP.mfc_value(self.params_view, item, no)
        st: Dict[str, Any] = {"ans": None, "got": None}
        tries = self.verify_tries
        self.params_writing = True
        self._prog_touched.add(int(rq[1:]))

        def gen():
            if item == "sp":
                self.sp_written.pop(no, None)
                self.sp_device.pop(no, None)
            yield ("w", cmd)
            for k in range(1, tries + 1):
                ans = yield ("q", rq)
                st["ans"], st["got"] = ans, parse(ans)
                if same(st["got"]):
                    return
                if k >= tries:
                    raise MfcVerifyError(f"{label}: {cmd} 뒤 {rq} = {ans!r} ({tries}회)")
                yield ("sleep", self.verify_retry_s)
                if st["got"] is not None:
                    yield ("w", cmd)                         # 값이 읽혔는데 다름 → 다시 쓰기(무응답·형식 다름은 다시 읽기만)

        def done(name, reason, results):
            self.params_writing = False
            ok = reason is None
            if st["ans"] is not None:
                self._pr_raw[int(rq[1:])] = st["ans"]
                view = DP.mfc_view(self._pr_raw, fs_t)
                prev = self.params_view or {}
                view.update({k: prev.get(k) for k in ("readAt", "by", "why", "missing")})
                self.params_view = view
            if item == "sp" and ok:
                self.sp_written[no] = round(float(value), 3)
                self.sp_device[no] = round(float(value), 3)
                if no == 1:
                    self.sp_mtorr = float(value)
            new = st["got"]
            self.params_write = {"item": item, "no": no, "label": label, "target": value, "old": old, "new": new,
                                 "ok": ok, "reason": reason, "by": by or None, "at": self.clock.wall(), "cmd": cmd,
                                 "readback": st["ans"]}
            who = f"{by} · " if by else ""
            if ok:
                self._emit("param_write", f"컨트롤러 값을 바꿨습니다 · {who}{label} · {DP.value_text(item, old)} → "
                                          f"{DP.value_text(item, new)}")
            else:
                self._emit("param_write", f"컨트롤러 값을 바꾸지 못했습니다 · {who}{label} · {DP.value_text(item, old)} → 목표 "
                                          f"{DP.value_text(item, value)} · 되읽은 값 {DP.value_text(item, new)} ({reason})",
                           "DEVICE_PARAM_MISMATCH")
            if on_done:
                on_done(name, reason, results)
        self._op(f"param_{item}{no or ''}", gen(), done)

    # ───────── 쓰기(v1 재시도 — 한 I/O 씩 worker 요청) ─────────
    def _claim(self, keys) -> Dict[str, int]:
        tok = {}
        for k in keys or ():
            self._keys[k] = self._keys.get(k, 0) + 1
            tok[k] = self._keys[k]
        return tok

    def _alive(self, tok: Dict[str, int]) -> bool:
        return all(self._keys.get(k) == g for k, g in tok.items())

    def cancel_start(self, channels=None) -> None:
        """진행 중인 유량 켜기만 멈춘다(끄기·설정은 그대로, 보내는 것은 없다) — 정지가 시작된 순간에 부른다. 정지 순서의 유량 끄기보다
        먼저 켜지지 않게(W-30 보완 H). channels 를 주면 그 채널만(히터가 자기 가스를 그만둘 때)."""
        on = tuple(self._turning_on)
        if channels is not None:
            on = tuple(k for k in on if k in {f"ch{c}" for c in channels})
        self._claim(on)
        self._turning_on.difference_update(on)

    def _op(self, name: str, gen, on_done=None, keys=(), resume: Optional[Callable[[], None]] = None,
            turns_on: bool = False) -> None:
        """gen: 생성기 — yield ("w", 명령) / ("q", 질의) → 응답(재시도 뒤에도 무응답이면 None) / ("sleep", 초).
        정상 끝나면 성공, MfcVerifyError 면 VERIFY_MISMATCH. 링크가 없으면 MFC_CMD_GUARD_S 안에서 기다렸다 같은 I/O 를 다시.
        keys: 이 절차가 다루는 대상 — 같은 대상에 뒤 명령이 오면 이 절차는 다음 I/O 를 내지 않고 CANCELLED(W-30 보완 B7).
        resume: 끄기·배기 — 링크 없음으로 끝나면 기억했다가 재연결 뒤 다시 부른다(B6).
        turns_on: 유량 켜기 — 정지가 시작되면 cancel_start() 가 멈춘다(W-30 보완 H)."""
        if not self.writes_allowed:
            if on_done:
                on_done(f"mfc:{name}", "BENCH_READ_ONLY", [])
            return
        tok = self._claim(keys)
        for k in keys or ():
            self._resume.pop(k, None)                 # 같은 대상의 새 명령 — 기억해 둔 끄기는 버린다(나중 명령이 이긴다)
        self._turning_on.difference_update(keys or ())
        if turns_on:
            self._turning_on.update(keys)
        t0 = self.clock.monotonic()
        guard = MFC_CMD_GUARD_S - 2.0                 # 공정 스텝 한도(MFC_CMD_GUARD_S)보다 먼저 결과를 낸다
        st: Dict[str, Any] = {"nb": None, "results": [], "done": False}
        self._ops += 1
        self._ops_until = t0 + MFC_CMD_GUARD_S

        def finish(reason: Optional[str]) -> None:
            if st["done"]:
                return
            st["done"] = True
            self._ops = max(0, self._ops - 1)
            if turns_on and self._alive(tok):
                self._turning_on.difference_update(keys)
            if reason and reason not in ("BENCH_READ_ONLY", "CANCELLED"):
                self._emit("verify_mismatch" if reason == "VERIFY_MISMATCH" else "write_failed",
                           f"{name}: {st.get('why') or reason}", reason)
            if reason == "LINK_DOWN" and resume is not None and self._alive(tok):
                for k in keys:
                    self._resume[k] = (tok, name, resume)
                self._emit("off_pending", f"{name}: MFC 끊김이 길어 연결되면 다시 보냄", "MFC_OFF_PENDING")
            if on_done:
                on_done(f"mfc:{name}", reason, st["results"])

        def advance(value=None) -> None:
            if not self._alive(tok):
                finish("CANCELLED")                   # 같은 대상에 뒤 명령 — 앞 절차의 재전송이 뒤 명령을 되돌리지 않게
                return
            try:
                item = gen.send(value)
            except StopIteration:
                finish(None)
                return
            except MfcVerifyError as e:
                st["why"] = str(e)
                finish("VERIFY_MISMATCH")
                return
            except Exception as e:                    # 생성기 오류(형식 등)
                st["why"] = repr(e)
                finish("DEVICE_REJECTED")
                return
            if item[0] == "sleep":
                st["nb"] = self.clock.monotonic() + float(item[1])
                advance(None)
                return
            issue(item, 0)

        def issue(item, tries: int, not_before: Optional[float] = None) -> None:
            kind, cmd = item
            nb = not_before if not_before is not None else st["nb"]
            st["nb"] = None
            def fn(s):
                if not self._alive(tok):
                    raise Cancelled()
                return self._send(s, cmd, lambda: self._alive(tok)) if kind == "w" else self._query(s, cmd)
            self.worker.submit(Request("write", fn, on_done=lambda r: result(item, tries, r), name=f"mfc:{name}:{cmd}",
                                       not_before=nb, exec_timeout_s=self.q_timeout_s + self.gap_s + 0.2,
                                       confirms_link=(kind == "q")))

        def result(item, tries: int, r: Result) -> None:
            st["results"].append(r)
            if st["done"]:
                return
            if r.status == Status.OK:
                advance(r.value if item[0] == "q" else None)
            elif r.status == Status.TIMEOUT and item[0] == "q":
                if tries < self.query_retries:
                    issue(item, tries + 1)            # v1: 무응답 질의는 다시(재연결 뒤)
                else:
                    advance(None)                     # v1: 재시도 소진 — 응답 없음(None)으로 판정
            elif r.status in (Status.LINK_DOWN, Status.EXPIRED) or r.reason == "LINK_DOWN":
                if self.clock.monotonic() - t0 < guard:
                    issue(item, tries, self.clock.monotonic() + self.link_retry_s)     # 재연결 중 — 기다렸다 다시
                else:
                    st["why"] = f"{item[1]}: 링크 없음 {guard:.0f} s"
                    finish("LINK_DOWN")
            elif r.status == Status.CANCELLED:
                finish("CANCELLED")                   # safety 요청이 큐를 비웠거나 뒤 명령이 이 절차를 멈췄다
            elif r.status == Status.REJECTED:
                finish(r.reason or "BENCH_READ_ONLY")
            else:
                st["why"] = f"{item[1]}: {r.error or r.reason}"
                finish(r.reason or "DEVICE_REJECTED")
        advance(None)

    def _verify_loop(self, name: str, query: str, check: Callable[[Optional[str]], bool], tries: int,
                     resend: Optional[str] = None, resend_on=None, resend_wait: float = 0.0):
        """되읽기 × tries — 맞으면 끝. resend 가 있으면 resend_on 회차(None = 매번) 뒤 다시 보내고 resend_wait 대기."""
        seen: List[str] = []
        for k in range(1, tries + 1):
            ans = yield ("q", query)
            seen.append(repr(ans))
            if check(ans):
                self._emit("verify_ok", f"{name}: {query}={ans} ({k}회째)")
                return
            if k < tries:
                if resend and (resend_on is None or k in resend_on):
                    yield ("w", resend)
                    yield ("sleep", max(self.verify_retry_s, resend_wait))
                else:
                    yield ("sleep", self.verify_retry_s)
        raise MfcVerifyError(f"{name}: {query} = " + "/".join(seen))

    def set_flow(self, ch: int, sccm: float, on_done=None) -> None:
        """FLOW_SET — v1 _verify_flow_set_async(MFC.py:1058-1082): Q → R6(4+ch) 확인, 다르면 Q 다시 + 1 s, 5회."""
        cmd, pct = flow_cmd(ch, sccm, self.fs[ch])

        def gen():
            yield ("w", cmd)
            yield from self._verify_loop(
                f"flow{ch}", f"R6{4 + ch}",
                lambda a: (v := parse_prefixed(a or "", f"Q{4 + ch}")) is not None and abs(v - pct) < 0.1,
                self.verify_tries, resend=cmd)
            if ch == CH_AR:
                self.ar_set = sccm
            elif ch == CH_O2:
                self.o2_set = sccm
        self._op(f"flow{ch}", gen(), on_done, keys=(f"q{ch}",))

    def _l0_gen(self, name: str, bits: str):
        """L0 쓰기 → R69 확인, 다르면 L0 1회 다시(v1 _set_onoff_mask_and_verify, MFC.py:1131-1170)."""
        cmd = f"L0{bits}"
        prev = self.onoff_bits if isinstance(self.onoff_bits, str) and len(self.onoff_bits) == 4 else None
        if not (prev is not None and prev[:2] == "00" and bits[:2] == "00"):
            self.onoff_bits = None                       # 보내는 동안은 모름 — Ar·O₂ 가 꺼진 채로 다시 끄기만 하면 그대로(영점 보호 시간이 끊기지 않게)
        yield ("w", cmd)
        yield from self._verify_loop(name, "R69", lambda a: parse_r69(a or "") == bits, L0_TRIES, resend=cmd)
        self.onoff_bits = bits

    def set_onoff(self, bits: str, on_done=None) -> None:
        if not re.fullmatch(r"[01]{4}", bits):
            raise ValueError(bits)
        self._op("onoff", self._l0_gen("onoff", bits), on_done, keys=("ch1", "ch2", "ch3", "ch4"),
                 resume=(lambda: self.set_onoff(bits)) if bits == "0000" else None, turns_on="1" in bits)

    def all_flow_off(self, on_done=None) -> None:
        self.set_onoff("0000", on_done)

    def set_channel(self, ch: int, on: bool, on_done=None) -> None:
        """v1 FLOW_ON/FLOW_OFF(_apply_flow_onoff_with_L0, MFC.py:1084-1129): R69 로 지금 마스크를 읽고 그 채널만 바꿔 L0 → R69 확인.
        R69 를 끝내 못 읽으면 실패 — v1 의 "0000" 대체값(1086)은 다른 채널을 끌 수 있어 쓰지 않는다."""
        if ch not in (1, 2, 3, 4):
            raise ValueError(ch)
        name = f"ch{ch}_{'on' if on else 'off'}"

        def gen():
            ans = yield ("q", "R69")
            bits = parse_r69(ans or "")
            if ans is None or len(bits) != 4:
                raise MfcVerifyError(f"{name}: R69 를 읽지 못함({ans!r}) — L0 를 보내지 않음")
            b = list(bits)
            b[ch - 1] = "1" if on else "0"
            yield from self._l0_gen(name, "".join(b))
        self._op(name, gen(), on_done, keys=(f"ch{ch}",), resume=None if on else (lambda: self.set_channel(ch, False)),
                 turns_on=on)

    def set_sp(self, n: int, mtorr: float, on_done=None) -> None:
        """SP1·SP2·SP3·SP5: 한 검증 경로(v1 fa85e15) — Sn 쓰기 → 읽기(R1~R3·R10) → "Sn" 접두어·값(±MFC_SP_VERIFY_TOL) 확인.
        값이 읽혔는데 다르면 Sn 다시 쓰기, 무응답·형식 다름이면 다시 읽기만, MFC_VERIFY_RETRY_MS 간격 최대 MFC_VERIFY_TRIES 회.
        SP4: v2 결정 SP4_FROM_CONFIG 그대로 — S4 쓰기 뒤 R4 한 번 읽어 다르면 경고만."""
        if n not in SP_READ_CMD:
            raise ValueError(n)
        cmd, _ = sp_cmd(n, mtorr, float(self.cfg["MFC_PRESSURE_FS_TORR"]))
        hw = float(cmd.split(" ", 1)[1])                       # 장비에 보낸 글자(소수 둘째 자리)와 비교 — v1 float(val_str)
        tol = float(self.cfg["MFC_SP_VERIFY_TOL"])
        rd, tries = SP_READ_CMD[n], self.verify_tries

        self._prog_touched.add(DP.SP_Q[n])                     # 프로그램이 쓴 값 — 컨트롤러 값 바뀜 경고에서 뺀다(W-23 H6)

        def gen():
            self.sp_written.pop(n, None)                       # 쓰는 동안·확인 못 하면 그 설정점 값은 모름
            self.sp_device.pop(n, None)                        # 장비 값도(쓰는 중 — 확인되면 그 확인값, 5-19 ③ ㉢)
            yield ("w", cmd)
            if n not in SP_VERIFIED:
                ans = yield ("q", rd)
                v = parse_sp_reply(ans, n)
                self._store_device_sp(n, ans, "쓴 뒤 되읽기")      # SP4(경고만 경로): 되읽은 값이 장비 값
                if v is not None and abs(v - hw) <= tol + 1e-9:
                    self._emit("verify_ok", f"S{n}: {rd}={ans}")
                else:
                    self._emit("sp_readback", f"S{n}: {cmd} 뒤 {rd} = {ans!r} — 경고만(v1 은 되읽기 없이 진행)",
                               "VERIFY_MISMATCH")
                self.sp_written[n] = mtorr                     # SP4: 경고만 경로 — 쓴 값(SP4_MTORR)을 화면 목표로
                return
            for k in range(1, tries + 1):
                ans = yield ("q", rd)
                v = parse_sp_reply(ans, n)
                self._emit("sp_readback", f"S{n} 검증 {k}/{tries}: {rd} 응답={ans!r}")      # 매 시도의 원본 응답
                if v is not None and abs(v - hw) <= tol + 1e-9:
                    self._emit("verify_ok", f"S{n}: {rd}={ans} ({k}회째)")
                    if n == 1:
                        self.sp_mtorr = mtorr
                    self.sp_written[n] = mtorr
                    self._store_device_sp(n, ans, "쓴 뒤 확인")         # ㉢ 확인값
                    return
                if k >= tries:
                    raise MfcVerifyError(f"SP{n} 설정 확인 실패 — 기대 {cmd}({mtorr:.2f} mTorr), 마지막 응답 {ans!r} ({tries}회)")
                yield ("sleep", self.verify_retry_s)
                if v is not None:
                    yield ("w", cmd)                           # 값이 읽혔는데 다름 → 다시 쓰기(무응답·형식 다름은 다시 읽기만)
        self._op(f"S{n}", gen(), on_done)

    def select_sp(self, n: int, on_done=None) -> None:
        """D1~D5 → R7 'MXYZ' 의 두 번째 글자 확인, MFC_VERIFY_RETRY_MS 간격 MFC_VERIFY_TRIES 회(v1 _verify_simple_async SPn_ON)."""
        if n not in SP_READ_CMD:
            raise ValueError(n)
        def gen():
            yield ("w", f"D{n}")
            yield from self._verify_loop(
                f"D{n}", "R7", lambda a: bool(a) and a.startswith("M") and len(a) > 1 and a[1] == str(n), self.verify_tries)
            self.sp_active = n
            if n not in self.sp_written:                   # ㉡ 이번 연결에서 쓴 값이 없으면 장비에 저장된 값을 한 번 읽는다(v1 에 없는 질의)
                ans = yield ("q", SP_READ_CMD[n])
                self._store_device_sp(n, ans, "선택")
        self._op(f"D{n}", gen(), on_done, keys=("valve",))

    def valve(self, open_: bool, on_done=None) -> None:
        """O·C → 밸브 대기(MFC_VALVE_SETTLE_SEC) → R6 확인 5회, 2·4번째 뒤 다시 보내고 밸브 대기(v1 MFC.py:1172-1211)."""
        cmd = "O" if open_ else "C"
        settle = float(self.cfg["MFC_VALVE_SETTLE_SEC"])

        def pos_ok(a):
            m = re.match(r"^(?:V\s*)?\+?([+\-]?\d+(?:\.\d+)?)$", (a or "").strip())
            pos = float(m.group(1)) if m else None
            return pos is not None and (pos > 99.0 if open_ else pos < 1.0)

        def gen():
            yield ("w", cmd)
            yield ("sleep", settle)
            yield from self._verify_loop(f"valve_{cmd}", "R6", pos_ok, self.verify_tries, resend=cmd, resend_on=(2, 4),
                                         resend_wait=settle)
            self.sp_active = 0
        self._op(f"valve_{cmd}", gen(), on_done, keys=("valve",), resume=(lambda: self.valve(True)) if open_ else None)

    def valve_hold(self, on_done=None) -> None:
        """H — 밸브를 그 자리에(압력 제어 멈춤) [MFC p.74]. 응답 규정이 없고 v1 은 쓰지 않았다 — 되읽기 없음(블록 공정 '밸브 정지')."""
        def gen():
            yield ("w", "H")
            self.sp_active = 0
        self._op("valve_H", gen(), on_done, keys=("valve",))

    def zero(self, cmd: str, on_done=None) -> None:
        """영점(L5~L8 1, Z1) — 되읽기 없음."""
        if not re.fullmatch(r"L[5-8] 1|Z1", cmd):
            raise ValueError(cmd)

        def gen():
            yield ("w", cmd)
        self._op(cmd, gen(), on_done)


# ───────── 쓰기 명령 글자(v1 lib/config.py:811-834 MFC_COMMANDS 와 같은 바이트) ─────────
def flow_cmd(ch: int, sccm: float, fs: float) -> tuple:
    """Q{ch} 값 — (명령, 되읽기 비교 %FS). v1 은 설정값을 반올림 없이 그대로 보낸다(f"Q{channel} {value}", value 는 float,
    device/MFC.py:609-614) — 장비는 소수 둘째 자리까지 저장(10/20 bench R65 'Q5+014.00'). FS 가 100 이면 %FS = sccm 이라
    v1 과 같은 글자, FS 가 100 이 아니면 공정 시작이 거부되므로(MFC_SCALE_MISMATCH) 환산값은 소수 둘째 자리로만."""
    if abs(float(fs) - 100.0) < 1e-9:
        v = float(sccm)
    else:
        v = round(float(sccm) / float(fs) * 100.0, 2)
    return f"Q{ch} {v}", v


def sp_cmd(n: int, mtorr: float, fs_torr: float) -> tuple:
    """S{n} 값 — (명령, 되읽기 비교 %FS). v1: hw = UI × MFC_PRESSURE_SCALE(0.1), f"S{n} {hw:.2f}"(device/MFC.py:551·644·663·686).
    FS 1 Torr 면 100 / (1 × 1000) = 0.1 — 같은 곱셈이라 같은 바이트."""
    hw = float(mtorr) * (100.0 / (float(fs_torr) * 1000.0))
    return f"S{n} {hw:.2f}", hw
