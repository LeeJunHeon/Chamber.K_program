"""챔버K 명령 처리 — 웹·로컬 화면 명령을 검사(commands.check_command + 장비 값 조건)하고 엔진에 넘긴다.

결과는 (성공, 사유 코드, 이유 문구 detail). 다음 단계(로컬 HMI·웹 연동)가 이 함수 하나를 부른다. 골든 하니스도 이것으로 v1 원격 명령을 흉내 낸다.
- PROCESS_STOP: 공정이 없으면 지난 공정이 남긴 출력만 정리(OUTPUTS_CLEANUP), 남은 게 없으면 아무것도 하지 않고 성공(v1). RECIPE_CLEAR: 적재가 없으면 성공, 공정 중이면 PROCESS_RUNNING(v1 B5).
- PLC_BUTTON: PLC 링크가 없으면 LINK_DOWN(v1 B6). 공정 중에도 모두 허용(v1, 사용자 결정 2026-10-20) — 공정 중 실행은
  공정 기록에 PLC_MANUAL_IN_PROCESS(info: 대상·켬/끔·출처·시각).
- ALL_STOP: 공정 여부와 무관 — SafetyEngine.all_stop.
- CONFIG_APPLY·CONFIG_ROLLBACK(웹만): system.ConfigApply → ConfigStore.apply/rollback. 결과는 config_ack 메시지.
- 결과는 on_result(cid, kind, 결과, 출처, 요청자) — MessageHub 가 cmd_result 메시지로(어느 화면이든 누가 무엇을 했는지 보게).
- by(요청자): 웹은 명령의 requestedBy, 로컬 화면은 "local". cmd_result·config_ack·공정 기록(공정 중 수정·PLC 버튼·run_start)에 남는다.
- 여러 스레드(로컬 서버·웹 연결·시험)가 동시에 불러도 명령은 잠금 하나로 하나씩(검사와 실행 사이에 다른 명령이 끼지 않게).
  처리는 큐에 넣기·상태 바꾸기뿐이라 짧다. ALL_STOP 은 잠금을 기다리지 않는다(SafetyEngine.all_stop 이 자기 잠금으로 안전).
- 인자는 check_command(경로·상태) 다음에 commands.check_args(명령 표 ArgDef — 형식·범위)로 — 웹·로컬 화면이 같은 길.
  틀리면 BAD_ARGS + detail(예: "value 5000 — 범위 0 ~ 700 °C (HEATER_MAX_TEMP)"). 이유 문구가 없는 결과는 detail 이 빈 문자열.
  엔진이 문구와 함께 거부하면(행 검사 RECIPE_INVALID·IG_DISABLED·DEVICE_DISABLED 의 첫 오류, 히터 가스 준비 거부, 공정 중 수정 형식·범위,
  히터 레시피 검사) 그 첫 문구도 detail 로(300자) — 엔진의 reject_detail.
- bench(장비 쓰기 금지)에서는 장비에 쓰는 명령을 BENCH_READ_ONLY 로 거부한다 — worker 도 막지만 결과가 accepted 로 보이지 않게.
- 수동 조작(5-20 ③): MANUAL_BLOCK·MANUAL_END → 공정 엔진(manual_block·manual_end). 수동 조작 중 공정 시작·적재·시작·해제·
  순서 고치기는 MANUAL_ACTIVE, 필라멘트는 공정이 없을 때처럼(허용 상태를 대기로 본다).
- 웹 레시피 사본(W-22 F): RECIPE_LOAD·HEATER_RECIPE_RUN 에 rows·steps 없이 id(+ updatedAt)만 오면 사본(recipe_copy)에서 꺼낸다 —
  행은 장비가 다시 검사(적재와 같은 길), updatedAt 이 다르면 RECIPE_COPY_STALE, 없으면 RECIPE_COPY_MISSING. 노트북의 RECIPE_LOAD 는
  이 길만(행을 직접 보내면 BAD_ARGS — 편집은 웹에서만). 공정 기록에 레시피 id·웹 수정 시각(origin)이 남는다.
- 컨트롤러 값(W-22 E): DEVICE_PARAMS_READ → MFC 드라이버 params_request(질의만 — bench 도 받는다, 공정 중이면 끝난 뒤 읽음).
  DEVICE_PARAM_WRITE(관리자 — 웹이 role 로) → 대기·적재 상태에서 공정·정지 순서·남은 출력 정리·수동 조작·히터 레시피·히터 가스가
  없을 때만, 범위는 dev_params.check_write, 앞 바꾸기를 확인하는 중이면 DEVICE_PARAM_BUSY. bench·노트북은 받지 않는다.
- 정지와 시작(W-30 보완 G31): 먼저 온 시작이 실행되기 전에(타겟 읽기·줄 서기) 정지가 오면 그 시작은 START_CANCELLED 로 끝낸다 —
  정지는 받자마자 표시(_note_stop)하고 시작은 받은 때의 표시(stop_mark)와 견준다. 웹에서 누른 시각(asked)이 정지보다 이른 시작이 통신에
  밀려 늦게 와도 같다. ALL STOP 은 잠금을 기다리지 않으므로, 시작을 처리하는 사이에 겹치면 그 시작이 켠 것을 공정 출력 끄기로 다시 끈다.
- RECIPE_START 에 name·updatedAt 이 있으면 지금 적재한 레시피와 견줘 다르면 RECIPE_STALE(W-30 보완 G34).
- 조작의 쓰기 결과(W-30 보완 F27): 명령은 쓰기를 큐에 넣고 바로 끝난다(명령 스레드를 막지 않는다). PLC_BUTTON 켜기·BUZZ_STOP·
  HEATER_RESET·HEATER_SV·HEATER_ON·IG_FILAMENT 의 쓰기가 뒤에 실패하면 어떤 조작이었는지 on_write_failed 로 한 번 알린다
  (ChkSystem → 경고 사건 COMMAND_WRITE_FAILED). PLC 버튼·히터 끄기는 드라이버의 끄기 기억이 알리고 스스로 다시 끈다.
"""
from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional

from v2.common.commands import Source
from v2.common.errsink import report_exc
from v2.chk import commands as C
from v2.chk import dev_params as DP
from v2.chk import targets as TG
from v2.chk.heater_engine import parse_recipe_steps
from v2.chk import recipe as RC


NO_DEVICE_WRITE = tuple(c.kind for c in C.COMMANDS if c.bench_ok)   # bench 에서도 받는 명령(commands.CommandDef.bench_ok)
# 쓰기가 실패한 까닭(worker Status → 글) — 조작의 쓰기 결과(W-30 보완 F27)
WRITE_FAIL_WHY = {"link_down": "통신 끊김", "fail": "쓰기 실패", "timeout": "응답 없음", "expired": "통신이 밀려 제때 보내지 못함",
                  "cancelled": "정지 명령이 먼저 나와 보내지 않음", "rejected": "쓰기를 막음"}
OPENS = ("rv", "fv", "mv", "vent", "ar_valve", "o2_valve", "ms", "s1", "s2")      # 켜기 = 열기인 PLC 버튼
PUSHES = ("door_up", "door_down", "buzz_stop")                                      # 이름이 곧 동작인 PLC 버튼
TRY_AGAIN = "상태를 확인하고 필요하면 다시 조작하세요"
LATE_START_S = 60.0             # 정지보다 이만큼까지 먼저 누른 시작만 '늦게 도착한 시작'으로 본다 — 더 이르면 웹 시계가 바뀐 것이다


@dataclass
class CmdResult:
    ok: bool
    reason: Optional[str] = None
    detail: str = ""                # 사람이 읽는 거부 이유(없으면 "") — cmd_result.detail·로컬 /api/v1/command


class Accepted(str):
    """_run 이 성공과 함께 사람이 읽는 문구를 돌려줄 때(W-28 K — 'PLC 끊김. 복구되면 히터를 끔')."""


class Rejected(Exception):
    """_run 안에서 사유 코드와 이유 문구를 함께 돌려줄 때."""

    def __init__(self, reason: str, detail: str = "") -> None:
        super().__init__(reason)
        self.reason, self.detail = reason, detail


class ChkCore:
    def __init__(self, cfg: Dict[str, Any], process, heater, safety, plc, ig, links: Dict[str, Callable[[], bool]],
                 on_result: Optional[Callable[..., None]] = None, config=None, writes_allowed: bool = True, mfc=None,
                 recipe_copy=None) -> None:
        self.cfg, self.process, self.heater, self.safety, self.plc, self.ig = cfg, process, heater, safety, plc, ig
        self.mfc = mfc                          # 컨트롤러 값(W-22 E) — 없으면 그 명령은 UNKNOWN_COMMAND
        self.recipe_copy = recipe_copy          # 웹 레시피 사본(W-22 F) — 없으면 id 적재는 RECIPE_COPY_MISSING
        self.targets = None                     # 재고관리 읽기(W-22 G — app 이 붙인다). 공정 시작 전에 새로 읽는다
        self.links = links
        self.on_result = on_result
        self.on_error = None                    # (where, 예외) — INTERNAL_ERROR 알림(W-29 N, ChkSystem 이 붙인다)
        self.on_write_failed: Optional[Callable[..., None]] = None    # (문구, **자료) — 조작의 쓰기 실패(F27, ChkSystem 이 붙인다)
        self.config = config                    # system.ConfigApply(없으면 설정 명령은 UNKNOWN_COMMAND)
        self.writes_allowed = writes_allowed
        self._lock = threading.Lock()
        self._stop_lock = threading.Lock()      # 정지 표시 — _lock 을 쥔 명령을 기다리지 않게 따로
        self._stops = {"process": 0, "heater": 0, "all": 0}      # 받은 정지의 수(commands.STOP_CANCELS)
        self._stop_asked: Dict[str, float] = {}                  # 그 정지를 웹에서 누른 시각(웹 시계) — 가장 늦은 것

    def _plc_up(self) -> bool:
        return self.links.get("plc", lambda: False)()

    @staticmethod
    def default_by(source: Source, args: dict) -> str:
        if source == Source.HMI:
            return "local"
        return str(args.get("requestedBy") or args.get("by") or getattr(source, "value", source))

    # ── 정지와 시작(W-30 보완 G31) ──
    def stop_mark(self) -> Dict[str, int]:
        """지금까지 받은 정지의 수 — 명령을 받은 때 적어 두고 command(mark=)로 넘기면, 실행할 때 그 사이에 정지가 왔는지 안다."""
        with self._stop_lock:
            return dict(self._stops)

    def _note_stop(self, kind: str, asked: Optional[float]) -> None:
        with self._stop_lock:
            for k in C.STOP_CANCELS.get(kind, ()):
                self._stops[k] += 1
                if asked is not None:
                    self._stop_asked[k] = max(asked, self._stop_asked.get(k, asked))

    def _start_uses_heater(self, kind: str, a: dict) -> bool:
        """이 시작이 히터를 켜는가 — 히터 쪽 정지가 취소할 시작을 가린다. 모르면 켜는 것으로 본다(끄는 쪽)."""
        try:
            if kind == "RECIPE_START":
                return bool(self.process.list_uses_heater)
            if kind in ("PROCESS_START", "MANUAL_BLOCK"):
                bl = [a["block"]] if kind == "MANUAL_BLOCK" else a["blocks"] if "row" not in a else []   # 수동 행은 히터를 쓰지 않는다
                return any(str(b.get("type", "")).startswith("heater") for b in bl)
        except Exception:
            pass
        return True

    def _check_cancelled(self, kind: str, a: dict, mark: Dict[str, int], asked: Optional[float]) -> int:
        """시작 명령을 실행하기 바로 앞 — 받은 뒤에 정지가 왔거나 정지보다 먼저 누른 것이면 거부. 돌려주는 값 = 지금까지의 ALL STOP 수."""
        keys = ("process", "heater") if self._start_uses_heater(kind, a) else ("process",)
        with self._stop_lock:
            late = any(self._stops[k] != mark[k] for k in keys)
            old = asked is not None and any(0.0 <= self._stop_asked[k] - asked <= LATE_START_S
                                            for k in keys if k in self._stop_asked)
            n = self._stops["all"]
        if late or old:
            raise Rejected("START_CANCELLED", "시작을 처리하는 동안 정지 명령이 왔습니다" if late
                           else "정지보다 먼저 누른 시작이 늦게 도착했습니다")
        return n

    def _start(self, kind: str, a: dict, source: Source, by: str, cid: Any, mark: Dict[str, int],
               asked: Optional[float]) -> Optional[str]:
        """시작 명령(_lock 안) — 정지가 이미 왔으면 하지 않고, 처리하는 사이에 ALL STOP 이 겹치면 켠 것을 다시 끈다."""
        n = self._check_cancelled(kind, a, mark, asked)
        r = self._run(kind, a, source, by, cid)
        if (r is None or isinstance(r, Accepted)) and self.stop_mark()["all"] != n:
            self.safety.output_off("시작 명령과 ALL STOP 이 겹쳐 다시 끔", "ALL_STOP")
            raise Rejected("START_CANCELLED", "시작하는 동안 ALL STOP 이 와서 다시 껐습니다")
        return r

    def command(self, kind: str, args: Optional[dict] = None, source: Source = Source.WEB, cid: Any = None,
                by: Optional[str] = None, mark: Optional[Dict[str, int]] = None, asked: Optional[float] = None) -> CmdResult:
        """mark = 명령을 받은 때의 stop_mark()(줄을 섰다가 실행하는 웹 명령 — 없으면 지금), asked = 웹에서 누른 시각(웹 시계 epoch 초)."""
        args = dict(args or {})
        by = str(by) if by else self.default_by(source, args)
        detail = ""
        starting = kind in C.START_KINDS
        if starting and mark is None:
            mark = self.stop_mark()
        elif kind in C.STOP_CANCELS:
            self._note_stop(kind, asked)                  # 잠금을 기다리기 전에 — 기다리는 시작이 바로 알게
        tr = self.targets
        try:
            if starting:
                self._check_cancelled(kind, args, mark, asked)      # 이미 취소된 시작은 타겟도 읽지 않는다
            if tr is not None and kind in ("PROCESS_START", "RECIPE_START") and self.process.state in C.IDLE_STATES:
                try:
                    tr.refresh_wait(TG.START_WAIT_S)      # 장착 타겟을 새로 읽고 시작(최대 3 s — 잠금 밖에서, W-22 G)
                except Exception:
                    pass
            if kind == "ALL_STOP":
                r = self._run(kind, args, source, by, cid)
            else:
                with self._lock:
                    r = (self._start(kind, args, source, by, cid, mark, asked) if starting
                         else self._run(kind, args, source, by, cid))
        except Rejected as e:
            r, detail = e.reason, e.detail
        except Exception as e:                    # traceback 로그 + error 사건(W-29 N)
            r = "INTERNAL_ERROR"
            report_exc(self.on_error, f"core.command:{kind}", e)
        if isinstance(r, Accepted):
            r, detail = None, str(r)
        res = CmdResult(r is None, r, detail)
        if self.on_result:
            try:
                self.on_result(cid, kind, res, source, by)
            except Exception as e:
                report_exc(self.on_error, "core.on_result", e)
        return res

    def _watch(self, kind: str, what: str, then: str, by: str, cid: Any) -> Callable[[Any], None]:
        """조작 하나가 낸 쓰기들의 on_done — 하나라도 실패하면 어떤 조작이 장비에 가지 않았는지 한 번 알린다(F27)."""
        said = []

        def done(res) -> None:
            if res.status == "ok" or said:
                return
            said.append(True)
            why = WRITE_FAIL_WHY[res.status]
            tail = "" if res.status == "cancelled" else f" · {then}"
            if self.on_write_failed is not None:
                self.on_write_failed(f"조작이 장비에 전달되지 않음: {what} ({why}){tail}", command=kind, what=what,
                                     cmdId=None if cid is None else str(cid), by=by, status=res.status,
                                     error=(res.error or res.reason or "")[:200])
        return done

    @staticmethod
    def _button_text(target: str, on: bool) -> str:
        label = next((b.label for b in C.PLC_BUTTONS if b.target == target), target)
        if target in PUSHES:
            return label
        return f"{label} " + (("열기" if on else "닫기") if target in OPENS else ("켜기" if on else "끄기"))

    def _run(self, kind: str, a: dict, source: Source, by: str = "", cid: Any = None) -> Optional[str]:
        p, h = self.process, self.heater
        state = p.state
        manual = bool(getattr(p, "manual", False))
        if manual and kind in C.IDLE_IN_MANUAL:
            state = "IDLE"                                # 수동 조작 중 필라멘트는 공정이 없을 때처럼(5-20 ③)
        why = C.check_command(kind, source, state, a, self.cfg.get("LOCAL_HMI_CONTROL"))
        if why in (None, "STATE_NOT_ALLOWED") and manual and kind in C.MANUAL_EXCLUSIVE:
            raise Rejected("MANUAL_ACTIVE", "수동 조작 중입니다. 수동 조작을 먼저 끝내세요")
        if why:
            return why
        bad = C.check_args(C.by_kind()[kind], a, self.cfg, self._sv_limit() if kind in C.SV_LIMIT_KINDS else None)
        if bad:
            raise Rejected("BAD_ARGS", bad)
        if not self.writes_allowed and kind not in NO_DEVICE_WRITE:
            return "BENCH_READ_ONLY"
        if kind == "PROCESS_STOP":
            return p.stop()                               # 정지 순서를 시작하지 못하면 사유(W-27 E)
        if kind == "ALL_STOP":
            self.safety.all_stop()
            return None
        if kind in ("CONFIG_APPLY", "CONFIG_ROLLBACK"):
            if self.config is None:
                return "UNKNOWN_COMMAND"
            return self.config.apply(a, by) if kind == "CONFIG_APPLY" else self.config.rollback(a, by)
        if kind == "BUZZ_STOP":
            if not self._plc_up():
                return "LINK_DOWN"
            self.plc.set_button("buzz_stop", True, self._watch(kind, "부저 정지", TRY_AGAIN, by, cid),
                                by="hmi" if source == Source.HMI else "web")
            self._note_plc_manual("buzz_stop", True, source, by)
            return None
        if kind in ("PROCESS_START", "RECIPE_START"):
            p.started_by = by                     # run_start 에 남는다(hub)
        if kind == "PROCESS_START":
            if isinstance(a.get("blocks"), list) and "row" not in a:
                return self._why(p, lambda: p.start_manual({"process_name": str(a.get("name") or ""), "blocks": a["blocks"]},
                                                           str(a.get("name") or "")))
            if not isinstance(a.get("row"), dict):
                raise Rejected("BAD_ARGS", "row 또는 blocks 하나 필요")
            return self._why(p, lambda: p.start_manual(a["row"], str(a.get("name") or "")))
        if kind == "RECIPE_LOAD":
            origin = self._origin(a, "web" if source != Source.HMI else "local")
            if "rows" not in a and "blocks" not in a and a.get("id") is not None:    # 웹 레시피 사본에서(W-22 F)
                r = self._copy_recipe(a, "process")
                return self._why(p, lambda: p.load(r["name"], r["rows"], origin=dict(origin, name=r["name"], via="copy")))
            if source == Source.HMI:
                raise Rejected("BAD_ARGS", "노트북은 웹 레시피 사본에서 골라 적재합니다(id). 레시피 편집은 웹에서 하세요")
            if isinstance(a.get("blocks"), list) and "rows" not in a:      # 블록 목록 하나 = 블록 행 하나
                return self._why(p, lambda: p.load(str(a.get("name") or ""),
                                                   [{"process_name": str(a.get("name") or ""), "blocks": a["blocks"]}],
                                                   origin=origin))
            if not isinstance(a.get("rows"), list):
                raise Rejected("BAD_ARGS", "rows·blocks·id 중 하나 필요")
            return self._why(p, lambda: p.load(str(a.get("name") or ""), a["rows"], origin=origin))
        if kind == "RECIPE_CLEAR":
            return p.clear()
        if kind == "PROCESS_ADJUST":
            src = a.get("source") or ("local" if source == Source.HMI else "web")
            return self._why(p, lambda: p.adjust(str(a.get("device") or ""), str(a.get("item") or ""), a["value"], src, by=by,
                                                  no=a.get("no")))
        if kind in ("PROCESS_SKIP", "PROCESS_PAUSE", "PROCESS_RESUME", "PROCESS_EDIT"):
            src = "local" if source == Source.HMI else "web"
            if kind == "PROCESS_SKIP":
                return self._why(p, lambda: p.skip(a["no"], int(a["revision"]), by=by, source=src))
            if kind == "PROCESS_PAUSE":
                return self._why(p, lambda: p.pause(a["no"], int(a["revision"]), by=by, source=src))
            if kind == "PROCESS_RESUME":
                return self._why(p, lambda: p.resume(int(a["revision"]), by=by, source=src))
            return self._why(p, lambda: p.edit(int(a["revision"]), a["blocks"], by=by, source=src))
        if kind == "RECIPE_START":
            self._check_seen_recipe(a)
            return self._why(p, p.start_recipe)               # 다시 검사 거부의 이유 문구도(W-27 F)
        if kind in ("MANUAL_BLOCK", "MANUAL_END"):
            if not hasattr(p, "manual_block"):
                return "UNKNOWN_COMMAND"
            src = "local" if source == Source.HMI else "web"
            if kind == "MANUAL_BLOCK":
                if not manual:
                    p.started_by = by                     # run_start 에 남는다(hub)
                return self._why(p, lambda: p.manual_block(a.get("block"), by=by, source=src))
            return self._why(p, lambda: p.manual_end(by=by, source=src))
        if kind == "PLC_BUTTON":
            if not self._plc_up():
                return "LINK_DOWN"
            btn = {b.target: b for b in C.PLC_BUTTONS}[a["target"]]
            on = bool(a["on"])                             # 끄기의 실패는 끄기 기억이 알리고 다시 끈다(OUTPUT_OFF_PENDING)
            self.plc.set_button(btn.addr, on, self._watch(kind, self._button_text(btn.target, on), TRY_AGAIN, by, cid)
                                if on else None, by="hmi" if source == Source.HMI else "web")
            self._note_plc_manual(btn.target, bool(a["on"]), source, by)
            return None
        if kind == "HEATER_RECIPE_RUN" and "steps" not in a:
            if a.get("id") is None:
                raise Rejected("BAD_ARGS", "steps 또는 id 하나 필요")
            r = self._copy_recipe(a, "heater")                      # 웹 히터 레시피 사본에서(W-22 F)
            a = dict(a, name=r["name"], steps=r["rows"], gas=r.get("gas"))
        if kind in ("HEATER_ON", "HEATER_OFF", "HEATER_SV", "HEATER_RESET", "HEATER_STOP", "HEATER_GAS_RELEASE",
                    "HEATER_RECIPE_RUN", "HEATER_RECIPE_STOP", "HEATER_RECIPE_HOLD", "HEATER_RECIPE_SKIP"):
            return self._heater(kind, a, by, cid)
        if kind in ("DEVICE_PARAMS_READ", "DEVICE_PARAM_WRITE"):
            return self._dev_params(kind, a, by)
        if kind == "IG_FILAMENT":
            last = self.plc.last
            atm = None if last is None else last.values.get("plc.atm")
            why = C.check_ig_filament(source, state, bool(a.get("on")), atm, self._plc_up() and last is not None,
                                      self.cfg.get("LOCAL_HMI_CONTROL"))
            if why:
                return why
            if a.get("on"):
                self.ig.filament_on(self._watch(kind, "Filament 켜기", TRY_AGAIN, by, cid))
            else:
                self.ig.filament_off(self._watch(kind, "Filament 끄기", "꺼짐이 읽힐 때까지 다시 보냄", by, cid))
            return None
        return "UNKNOWN_COMMAND"

    def _check_seen_recipe(self, a: dict) -> None:
        """RECIPE_START 의 name·updatedAt(확인창에서 본 레시피)이 지금 적재한 것과 다르면 거부(W-30 보완 G34). 없으면 보지 않는다."""
        p = self.process
        if not p.rows:
            return                                            # 적재 없음 — 엔진이 RECIPE_NOT_LOADED
        now = {"name": p.recipe_name or "", "updatedAt": str((p.recipe_origin or {}).get("updatedAt") or "")}
        if any(a.get(k) is not None and a[k] != v for k, v in now.items()):
            raise Rejected("RECIPE_STALE", f"지금 적재한 레시피는 '{now['name']}'입니다"
                                           + (f"(웹 수정 {now['updatedAt']})" if now["updatedAt"] else ""))

    @staticmethod
    def _origin(a: dict, via: str) -> dict:
        """공정 기록에 남길 레시피 출처(웹 id·웹 수정 시각) — 없으면 빈 값."""
        rid, upd = a.get("id"), a.get("updatedAt")
        return {"id": rid if isinstance(rid, str) else None, "updatedAt": upd if isinstance(upd, str) else None, "via": via}

    def _copy_recipe(self, a: dict, kind: str) -> dict:
        rc = self.recipe_copy
        r = rc.get(a.get("id")) if rc is not None else None
        if r is None or r["kind"] != kind:
            raise Rejected("RECIPE_COPY_MISSING", "고른 레시피가 장비 사본에 없습니다. 웹과 다시 맞춘 뒤 고르세요")
        upd = a.get("updatedAt")
        if upd is not None and upd != r["updatedAt"]:
            raise Rejected("RECIPE_COPY_STALE", f"웹에서 레시피가 바뀌었습니다(사본 {r['updatedAt']}). 목록을 다시 보고 고르세요")
        return r

    def _dev_params(self, kind: str, a: dict, by: str) -> Optional[str]:
        m, p, h = self.mfc, self.process, self.heater
        if m is None or not hasattr(m, "params_request"):
            return "UNKNOWN_COMMAND"
        if not self.links.get("mfc", lambda: False)():
            return "LINK_DOWN"
        if kind == "DEVICE_PARAMS_READ":
            m.params_request(by=by, why="다시 읽기")
            return None
        if p.active or p.state == "STOPPING" or getattr(p, "cleaning", False) or getattr(p, "list_active", False) \
                or self.safety.engine.stopping:
            return "PROCESS_RUNNING"
        if h.recipe_running:
            return "HEATER_RECIPE_RUNNING"
        if h.atm.is_active():
            return "HEATER_GAS_ACTIVE"
        if getattr(m, "params_writing", False):
            raise Rejected("DEVICE_PARAM_BUSY", "앞에서 바꾼 컨트롤러 값을 아직 확인하는 중입니다")
        err, no, v = DP.check_write(str(a.get("item")), a.get("no"), a.get("value"), float(self.cfg["MFC_PRESSURE_FS_TORR"]))
        if err:
            raise Rejected("BAD_ARGS", err)
        m.param_write(str(a["item"]), no, v, by=by)
        return None

    @staticmethod
    def _why(engine, call: Callable[[], Optional[str]]) -> Optional[str]:
        """엔진 호출 — 거부하면서 이유 문구(engine.reject_detail)를 남겼으면 detail 과 함께."""
        if hasattr(engine, "reject_detail"):
            engine.reject_detail = ""
        r = call()
        detail = str(getattr(engine, "reject_detail", "") or "") if r else ""
        if detail:
            raise Rejected(r, detail[:300])
        return r

    def _sv_limit(self) -> Optional[float]:
        """PLC 가 보고한 히터 목표 상한(heater.sv_limit, D00013 °C) — 모르면 None."""
        return (getattr(self.heater, "st", None) or {}).get("sv_limit")

    def _note_plc_manual(self, target: str, on: bool, source: Source, by: str = "") -> None:
        """공정 중(진행·정지 순서) 실행한 PLC 버튼 — 공정 기록에 이벤트(info)."""
        p = self.process
        if (p.active or p.state == "STOPPING") and hasattr(p, "note_plc_manual"):
            p.note_plc_manual(target, on, getattr(source, "value", str(source)), by=by or None)

    def _heater(self, kind: str, a: dict, by: str = "", cid: Any = None) -> Optional[str]:
        h, p, c = self.heater, self.process, self.cfg
        st = h.st
        if kind not in ("HEATER_STOP", "HEATER_RECIPE_STOP", "HEATER_GAS_RELEASE") and not c["HEATER_ENABLED"]:
            return "HEATER_DISABLED"
        plc_up = self._plc_up()
        if not plc_up and kind not in ("HEATER_GAS_RELEASE", "HEATER_STOP", "HEATER_RECIPE_STOP"):
            return "LINK_DOWN"
        # W-28 K — 끄는 쪽(HEATER_STOP·HEATER_RECIPE_STOP)은 PLC 가 끊겨도 받는다: 레시피는 바로 멈추고 RUN=0 은
        # plc.heater_run(False) 의 보류 쓰기로 링크가 돌아오면 쓴다
        done = None if plc_up else Accepted("PLC 끊김. 복구되면 히터를 끔")
        owned = p.uses_heater and (p.active or p.state == "STOPPING")
        if kind == "HEATER_STOP":
            h.recipe_stop("사용자 정지")
            h.manual_off()
            if owned:
                why = p.stop()
                if why:
                    return why
            return done
        if kind in ("HEATER_ON", "HEATER_RECIPE_RUN", "HEATER_SV", "HEATER_OFF") and owned:
            return "HEATER_OWNED_BY_PROCESS"
        if kind == "HEATER_RECIPE_RUN" and (p.active or p.state == "STOPPING") and getattr(p, "list_uses_heater", False):
            return "HEATER_OWNED_BY_PROCESS"           # 진행 중(딜레이·행 사이 포함) 리스트의 어느 행이 히터를 쓰면(v1 main.py:2618-2620)
        if kind in ("HEATER_ON", "HEATER_SV", "HEATER_OFF") and h.recipe_running:
            return "HEATER_RECIPE_RUNNING"
        if kind in ("HEATER_ON", "HEATER_RECIPE_RUN"):
            if self.safety.engine.stopping in ("all_stop", "output_off") and not self.safety.engine.stuck():
                raise Rejected("STATE_NOT_ALLOWED", "정지 순서 중")      # 끄는 중인 히터를 다시 켜지 않게(W-30 보완 G31)
            if st.get("fault"):
                return "HEATER_FAULT_ACTIVE"
            if not st.get("itl"):
                return "HEATER_ITL_OFF"
        if kind == "HEATER_ON":
            gas = {k: a.get(k) for k in ("use_ar", "ar_flow", "use_o2", "o2_flow", "wp_mtorr")}
            if (gas["use_ar"] or gas["use_o2"]) and (p.active or p.state == "STOPPING"):
                return "PROCESS_RUNNING"
            if (gas["use_ar"] or gas["use_o2"]) and h.atm.state != "READY":
                why = self.safety.check_mv(self.safety.plc_view())       # 히터 가스도 MV 열림·인터록(v1 main.py:3158·1692)
                if why:
                    return why
            return self._why(h, lambda: h.manual_on(float(a["value"]), gas if (gas["use_ar"] or gas["use_o2"]) else None,
                                                    on_done=self._watch(kind, "히터 켜기", TRY_AGAIN, by, cid)))
        if kind == "HEATER_OFF":
            h.manual_off()
            return None
        if kind == "HEATER_SV":
            v = float(a["value"])
            h.set_sv(v, on_done=self._watch(kind, f"히터 목표 {v:g} °C", "통신이 돌아오면 다시 씀", by, cid))
            return None
        if kind == "HEATER_RESET":
            if not st.get("fault"):
                return "HEATER_NOT_FAULT"
            if st.get("run"):
                return "HEATER_RUN_ON"
            self.plc.heater_reset(self._watch(kind, "히터 이상 리셋", TRY_AGAIN, by, cid))
            return None
        if kind == "HEATER_GAS_RELEASE":
            if not h.atm.is_active():
                return "HEATER_GAS_NOT_ACTIVE"
            h.gas_release()
            return None
        if kind == "HEATER_RECIPE_RUN":
            gas = a.get("gas") or None
            errs, _ = RC.check_heater_recipe(a.get("steps") or [], gas, c)
            if errs:
                raise Rejected("RECIPE_INVALID", errs[0][:300])
            if gas and (gas.get("use_ar") or gas.get("use_o2")) and (p.active or p.state == "STOPPING"):
                return "PROCESS_RUNNING"
            if gas and (gas.get("use_ar") or gas.get("use_o2")) and h.atm.state != "READY":
                why = self.safety.check_mv(self.safety.plc_view())       # v1 main.py:2665 _heater_gas_start_guard
                if why:
                    return why
            try:
                steps = parse_recipe_steps(a["steps"], c)
            except ValueError as e:
                raise Rejected("RECIPE_INVALID", str(e)[:300])
            return self._why(h, lambda: h.recipe_run(str(a.get("name") or ""), steps, gas))
        if kind == "HEATER_RECIPE_STOP":
            # 레시피가 없어도 v1 처럼 안전 종료(RUN=0·램프 복구·SV=PV). 공정이 히터를 쓰는 중이어도 v1 은 그대로 끄고
            # 공정은 중단하지 않는다(main.py:1952-1953 — 소유 검사 없음)
            h.recipe_stop("사용자 정지")
            return done
        if not h.recipe_running:
            return "HEATER_RECIPE_NOT_RUNNING"
        if kind == "HEATER_RECIPE_HOLD":
            if not h.recipe_hold(bool(a.get("on"))):
                return "HEATER_RECIPE_NOT_RUNNING" if a.get("on") else "HEATER_ALREADY"     # v1: 일시정지 상태가 아님
        elif kind == "HEATER_RECIPE_SKIP":
            h.recipe_skip()
        return None
