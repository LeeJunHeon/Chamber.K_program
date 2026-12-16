"""W-27 B·C — 1초 처리 감시와 처리하지 않은 예외.

B TickWatchdog(스레드 tick-watch): 1초 기록 한 줄이 TICK_STALL_ALL_STOP_SEC 동안 닫히지 않거나(TickLoop.last_row_mono)
  1초 처리 스레드(tick)가 죽으면 ChkSystem.tick_stalled → 안전 규칙 상태와 관계없이 출력이 켜져 있으면 공정 출력 끄기 한 번(W-30), 늘 error 사건·로그.
  루프가 돌지 않는 동안(TickLoop.active 거짓 — 시작 전·정상 끝)은 보지 않는다. 다시 행이 닫히면 풀린다(다음 멈춤에 또 한 번).
  1초마다 깨어 본다(가상 시계에서도 같은 길 — 시험이 멈춤을 가상 시간으로 흉내 낸다).
C install_excepthooks(system, log): threading.excepthook·sys.excepthook — traceback 을 로그 파일(log.error exc_info)과
  사건(THREAD_DIED)에 남기고, 죽은 스레드가 1초 처리(tick)·정지 순서(safety-*)고 출력이 켜져 있으면 공정 출력 끄기(ChkSystem.thread_died, W-30).
"""
from __future__ import annotations

import logging
import sys
import threading
from typing import Optional

WATCH_PERIOD_S = 1.0          # 감시가 깨어나는 간격(판정 기준은 설정 TICK_STALL_ALL_STOP_SEC)


class TickWatchdog:
    def __init__(self, system) -> None:
        self.system = system
        self.clock = system.clock
        self.thread: Optional[threading.Thread] = None     # 1초 처리 스레드(있으면 살아 있는지도 본다 — app)
        self._stop = False
        self._fired = False
        self._th: Optional[threading.Thread] = None

    def start(self) -> None:
        self._stop = False
        self._th = self.clock.start_thread(self._run, "tick-watch")

    def stop(self) -> None:
        self._stop = True
        self.clock.notify()

    def check(self) -> Optional[str]:
        """지금 멈춤인가 — 이유 문구 또는 None(시험이 바로 부를 수도 있다)."""
        loop = self.system.loop
        if not loop.active:
            self._fired = False
            return None
        now = self.clock.monotonic()
        th = self.thread
        dead = th is not None and not th.is_alive()
        last = loop.last_row_mono if loop.last_row_mono is not None else now
        idle = now - last
        if idle < float(self.system.cfg["TICK_STALL_ALL_STOP_SEC"]) and not dead:
            self._fired = False
            return None
        if self._fired:
            return None
        self._fired = True
        return "1초 처리 스레드 죽음" if dead else f"1초 기록이 {idle:.1f} s 동안 닫히지 않음"

    def _run(self) -> None:
        while not self._stop:
            self.clock.wait_until(self.clock.monotonic() + WATCH_PERIOD_S, lambda: self._stop)
            if self._stop:
                return
            try:
                why = self.check()
                if why:
                    self.system.tick_stalled(why)
            except Exception as e:                       # 감시 자체의 실패는 로그만 — 감시는 계속
                logging.getLogger("chk").exception("1초 처리 감시 오류: %r", e)


def install_excepthooks(system, log: logging.Logger):
    """앱 시작 때 — 스레드·주 스레드의 처리하지 않은 예외를 로그·사건으로, tick·safety-* 이고 출력이 켜져 있으면 공정 출력 끄기(W-30).
    돌려주는 함수를 부르면 전에 있던 처리기로 되돌린다(app 정리 — 같은 프로세스의 시험이 물려받지 않게)."""
    prev = (threading.excepthook, sys.excepthook)

    def thread_hook(args) -> None:
        if args.exc_type is SystemExit:
            return
        name = getattr(args.thread, "name", None) or "?"
        try:
            log.error("스레드 %s 가 처리하지 않은 예외로 끝남", name,
                      exc_info=(args.exc_type, args.exc_value, args.exc_traceback))
        except Exception:
            pass
        try:
            system.thread_died(name, args.exc_value)
        except Exception:
            pass

    def main_hook(et, ev, tb) -> None:
        try:
            log.error("주 스레드가 처리하지 않은 예외", exc_info=(et, ev, tb))
        except Exception:
            pass
        try:
            system.thread_died(threading.current_thread().name or "main", ev)
        except Exception:
            pass

    threading.excepthook = thread_hook
    sys.excepthook = main_hook

    def restore() -> None:
        if threading.excepthook is thread_hook:
            threading.excepthook = prev[0]
        if sys.excepthook is main_hook:
            sys.excepthook = prev[1]
    return restore
