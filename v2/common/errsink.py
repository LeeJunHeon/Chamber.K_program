"""삼키던 예외를 알리는 한 곳(W-29 N).

듣는 쪽(listener)·사건 전달(_emit)·명령 처리처럼 예외가 나도 제어는 계속 가야 하는 곳은
예외를 그냥 버리지 않고 report_exc(sink, where, e) 로 넘긴다.
- sink 가 있으면 sink(where, e) — ChkSystem 이 traceback 로그 + error 사건(같은 곳 반복은 줄여서)으로 처리
- sink 가 없거나 sink 자체가 예외를 내면 로그 "chk" 에 traceback 만 남긴다(다시 던지지 않음)
- 같은 스레드에서 sink 가 다시 report_exc 를 부르면(사건 전달이 또 실패) 로그만 남긴다(되풀이 방지)
"""
import logging
import threading
from typing import Callable, Optional

log = logging.getLogger("chk")
_busy = threading.local()

Sink = Optional[Callable[[str, BaseException], None]]


def report_exc(sink: Sink, where: str, e: BaseException) -> None:
    if sink is None or getattr(_busy, "on", False):
        log.error("프로그램 오류(알림 없이 계속): %s: %s: %s", where, type(e).__name__, e, exc_info=e)
        return
    _busy.on = True
    try:
        sink(where, e)
    except Exception as e2:
        log.error("프로그램 오류 알림 실패: %s: %s: %s (원래 오류 %s: %s)", where, type(e2).__name__, e2,
                  type(e).__name__, e, exc_info=e)
    finally:
        _busy.on = False
