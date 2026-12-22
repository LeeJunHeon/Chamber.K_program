"""시계와 1초 tick 스케줄러 (장비 공통).

- RealClock   : time.monotonic / time.time. 정해진 시각까지는 time.sleep(고해상도, 3.11+)으로 기다린다.
- VirtualClock: 시험용 가상 시각. 등록된 스레드(register)가 모두 기다리는 중이면 가장 이른 기한으로 시각을 옮긴다
                — 시험은 실제 시간을 기다리지 않고, 장비 지연·마감·백오프가 가상 시각으로 정확히 재현된다.
두 시계는 같은 조건 변수(cond)를 공유 상태 보호에 쓴다(ClockQueue·스냅샷 묶기). wait_until(target, predicate) 가
유일한 대기 방법이다 — 상태를 바꾼 쪽은 clock.notify() 를 부른다.

VirtualClock.close(): 시험이 끝날 때(conftest) 남은 참가자 스레드를 끝낸다 — 기다리던 스레드는 ClockClosed 로 빠져나와
start_thread 의 감싸개가 조용히 끝낸다. 실패한 시험이 worker 를 멈추지 못하고 끝나면 그 worker 가 다음 시험 중에
"진행 없음"(ClockDeadlock, 10 s)으로 경고를 남기던 문제(5-3 중간 실행) — 시험 정리의 문제이고 운전 코드의 잠금 문제가 아니다.

TickScheduler: 간격은 monotonic 으로 잰다 — tick n 의 목표는 m0 + n·period(시작 뒤 첫 정각 초가 tick 0). 상대 sleep 을 누적하지
않으므로 밀림이 쌓이지 않는다. 처리가 밀려 목표를 한 period 이상 지나면 놓친 tick 을 건너뛰고 skipped 로 기록한다.
표시 시각(Tick.t_wall)은 정각 초이고 tick 마다 정확히 한 period 씩 늘어난다 — 벽시계가 바뀌어도(NTP 맞춤·손으로 바꿈) 1초 처리는
멈추지 않는다(W-30 보완 F29. 예전에는 목표를 벽시계로 다시 계산해 20 s 뒤로 바뀌면 21 s 멈췄다):
- 뒤로 : 표시 시각은 뒤로 가지도 겹치지도 않고 이어진다(같은 ts 행을 덮어쓰지 않게). 간격을 1 % 안에서 늘려 천천히 벽시계에 맞춘다.
- 앞으로: 표시 시각만 그만큼 앞으로 뛴다(놓친 tick 이 아니다 — skipped 에 넣지 않는다).
- 한 번에 1 s 넘게 바뀌면 그 tick 의 wall_step 에 바뀐 양(초)을 싣는다 — 받는 쪽이 사건을 한 번 남긴다.
"몇 초 이어지면" 같은 판정은 t_wall 이 아니라 t_mono 를 쓴다.
"""
from __future__ import annotations

import heapq
import itertools
import math
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Iterator, Optional


class ClockDeadlock(RuntimeError):
    """가상 시계에서 모든 스레드가 기한 없이 기다림 — 시험 설계 오류."""


class ClockClosed(BaseException):
    """close() 한 가상 시계에서 기다림 — 참가자 스레드를 끝내는 신호(Exception 이 아니라 일반 except 에 잡히지 않는다)."""


class RealClock:
    virtual = False

    def __init__(self) -> None:
        self.cond = threading.Condition(threading.RLock())

    def monotonic(self) -> float:
        return time.monotonic()

    def wall(self) -> float:
        return time.time()

    def register(self) -> None:          # 가상 시계와 같은 API
        pass

    def unregister(self) -> None:
        pass

    def hold(self):
        import contextlib
        return contextlib.nullcontext()

    def start_thread(self, target: Callable[[], None], name: str) -> threading.Thread:
        t = threading.Thread(target=target, name=name, daemon=True)
        t.start()
        return t

    def notify(self) -> None:
        with self.cond:
            self.cond.notify_all()

    def sleep_until(self, target: float) -> None:
        """정확한 시각 대기(조건 없음) — 틱 시작에 쓴다."""
        while True:
            rem = target - time.monotonic()
            if rem <= 0:
                return
            time.sleep(rem)

    def wait_until(self, target: Optional[float], predicate: Optional[Callable[[], bool]] = None) -> bool:
        """predicate 가 참이 되면 True, target 을 지나면 False. target=None 이면 predicate 만 기다림."""
        with self.cond:
            while True:
                if predicate is not None and predicate():
                    return True
                if target is None:
                    self.cond.wait(1.0)
                    continue
                rem = target - time.monotonic()
                if rem <= 0:
                    return False
                self.cond.wait(rem)


class VirtualClock:
    virtual = True

    def __init__(self, start_wall: float = 1_760_000_000.25, deadlock_real_sec: float = 10.0) -> None:
        self.cond = threading.Condition(threading.RLock())
        self._now = 0.0
        self._wall0 = float(start_wall)
        self._parts: set = set()
        self._waiting: dict = {}
        self._pending = 0          # start_thread 로 시작했지만 아직 등록 전인 스레드
        self._deadlock_real_sec = deadlock_real_sec
        self._closed = False

    def monotonic(self) -> float:
        return self._now

    def wall(self) -> float:
        return self._wall0 + self._now

    def register(self) -> None:
        with self.cond:
            self._parts.add(threading.get_ident())

    def unregister(self) -> None:
        with self.cond:
            ident = threading.get_ident()
            self._parts.discard(ident)
            self._waiting.pop(ident, None)
            self._maybe_advance()
            self.cond.notify_all()

    def notify(self) -> None:
        with self.cond:
            self.cond.notify_all()

    def start_thread(self, target: Callable[[], None], name: str) -> threading.Thread:
        """참가자 스레드 시작 — 등록 전에도 '실행 중'으로 세어 시각이 먼저 넘어가지 않게 한다."""
        with self.cond:
            self._pending += 1

        def run():
            with self.cond:
                self._pending -= 1
                self._parts.add(threading.get_ident())
            try:
                target()
            except ClockClosed:
                pass                       # 시험이 끝나 시계를 닫음 — 조용히 끝
            finally:
                self.unregister()

        t = threading.Thread(target=run, name=name, daemon=True)
        t.start()
        return t

    def hold(self):
        """with clock.hold(): 블록 안에서는 시각을 옮기지 않는다 — 여러 스레드를 함께 시작할 때."""
        clock = self

        class _Hold:
            def __enter__(self_inner):
                with clock.cond:
                    clock._pending += 1

            def __exit__(self_inner, *exc):
                with clock.cond:
                    clock._pending -= 1
                    clock._maybe_advance()
                    clock.cond.notify_all()
                return False

        return _Hold()

    def close(self) -> None:
        """기다리는 참가자 스레드를 모두 끝낸다(시험 정리용). 닫힌 뒤의 wait_until 은 ClockClosed."""
        with self.cond:
            self._closed = True
            self.cond.notify_all()

    def advance(self, dt: float) -> None:
        """등록 안 된 시험 코드가 직접 시각을 옮길 때."""
        with self.cond:
            self._now += dt
            self.cond.notify_all()

    def sleep_until(self, target: float) -> None:
        self.wait_until(target)

    def wait_until(self, target: Optional[float], predicate: Optional[Callable[[], bool]] = None) -> bool:
        ident = threading.get_ident()
        with self.cond:
            if ident not in self._parts:
                raise RuntimeError("VirtualClock: register() 하지 않은 스레드가 기다림")
            try:
                while True:
                    if self._closed:
                        raise ClockClosed()
                    if predicate is not None and predicate():
                        return True
                    if target is not None and self._now >= target:
                        return False
                    self._waiting[ident] = (target, predicate)
                    self._maybe_advance()
                    if predicate is not None and predicate():
                        return True
                    if target is not None and self._now >= target:
                        return False
                    if not self.cond.wait(self._deadlock_real_sec) and not self._closed:
                        raise ClockDeadlock(f"가상 시계 {self._now:.3f}s 에서 {self._deadlock_real_sec}s 동안 진행 없음")
                    self._waiting.pop(ident, None)
            finally:
                self._waiting.pop(ident, None)

    def _maybe_advance(self) -> None:
        # 등록된 스레드가 모두 기다리는 중일 때만 시각을 옮긴다
        if self._pending or not self._parts:
            return
        if any(p not in self._waiting for p in self._parts):
            return
        for tgt, pred in self._waiting.values():
            if pred is not None and pred():
                self.cond.notify_all()
                return
        targets = [t for t, _ in self._waiting.values() if t is not None]
        if not targets:
            raise ClockDeadlock("가상 시계: 모든 스레드가 기한 없이 기다림")
        nxt = min(targets)
        if nxt > self._now:
            self._now = nxt
        self.cond.notify_all()


class ClockQueue:
    """우선순위 + not_before 가 있는 큐. 숫자가 작을수록 먼저. 같은 우선순위는 넣은 순서."""

    def __init__(self, clock) -> None:
        self._clock = clock
        self._heap: list = []
        self._cnt = itertools.count()

    def put(self, priority: int, item: Any, not_before: Optional[float] = None) -> None:
        with self._clock.cond:
            heapq.heappush(self._heap, (priority, next(self._cnt), not_before, item))
            self._clock.cond.notify_all()

    def _ready_index(self) -> Optional[int]:
        now = self._clock.monotonic()
        best = None
        for i, (p, c, nb, _) in enumerate(self._heap):
            if nb is not None and nb > now:
                continue
            if best is None or (p, c) < self._heap[best][:2]:
                best = i
        return best

    def _next_not_before(self) -> Optional[float]:
        now = self._clock.monotonic()
        nbs = [nb for _, _, nb, _ in self._heap if nb is not None and nb > now]
        return min(nbs) if nbs else None

    def get(self, until: Optional[float], stop: Callable[[], bool] = lambda: False) -> Optional[Any]:
        """준비된 항목 하나. until 까지 없으면 None. stop() 이 참이면 None."""
        with self._clock.cond:
            while True:
                if stop():
                    return None
                i = self._ready_index()
                if i is not None:
                    item = self._heap[i][3]
                    self._heap[i] = self._heap[-1]
                    self._heap.pop()
                    heapq.heapify(self._heap)
                    return item
                nb = self._next_not_before()
                target = until if nb is None else (nb if until is None else min(until, nb))
                got = self._clock.wait_until(target, lambda: stop() or self._ready_index() is not None)
                if not got and until is not None and self._clock.monotonic() >= until:
                    return None

    def drain(self, keep: Callable[[Any], bool]) -> list:
        """keep 이 거짓인 항목을 빼서 돌려준다(안전 요청이 쓰기·읽기를 버릴 때)."""
        with self._clock.cond:
            out = [e[3] for e in self._heap if not keep(e[3])]
            self._heap = [e for e in self._heap if keep(e[3])]
            heapq.heapify(self._heap)
            return out

    def __len__(self) -> int:
        with self._clock.cond:
            return len(self._heap)


@dataclass(frozen=True)
class Tick:
    seq: int            # anchor 뒤 n(monotonic 기준 period 수)
    t_wall: float       # 표시 시각(정각 초, 뒤로 가지 않음)
    t_mono: float       # 목표 monotonic 시각
    jitter_ms: float    # 실제 깨어난 시각 − 목표
    skipped: int        # 직전 tick 뒤 놓친 tick 수
    wall_step: float = 0.0     # 직전 tick 뒤 벽시계가 바뀐 양(초, JUMP_S 이상일 때만 — 평소 0)


class TickScheduler:
    JUMP_S = 1.0        # 벽시계가 한 번에 이만큼 바뀌면 알린다. 표시 시각이 초 단위라 이보다 작은 바뀜은 겹침을 만들지 않는다
    SLEW_S = 0.01       # 정각 맞추기 — 한 tick 에 이만큼까지만 당기거나 늦춘다(간격 1 % 안, NTP 의 느린 맞춤보다는 빠르게)
    DEAD_S = 0.02       # 이보다 작은 차이는 그대로 둔다(윈도 시계 눈금 15.6 ms 의 흔들림을 따라가지 않게)

    def __init__(self, clock, period: float = 1.0) -> None:
        self.clock = clock
        self.period = float(period)
        self.anchor: Optional[float] = None    # 첫 next_tick 때 정한다(만든 시각이 아니라 — 그 사이 준비 시간이 있어도 첫 tick 이 늦지 않게)
        self._n = -1
        self._m0 = 0.0              # tick 0 의 monotonic 시각(정각 맞추기로 조금씩 움직인다)
        self._shown = -1            # 표시 시각 = anchor + _shown·period
        self._off = 0.0             # 표시 시각 − monotonic
        self._wall_off = 0.0        # 직전 tick 에 잰 벽시계 − monotonic

    def next_tick(self) -> Tick:
        p = self.period
        if self.anchor is None:
            mono, w = self.clock.monotonic(), self.clock.wall()
            self.anchor = math.floor(w / p + 1e-9) * p + p         # 다음 정각
            self._off = self._wall_off = w - mono
            self._m0 = self.anchor - self._off
        n = self._n + 1
        target = self._m0 + n * p
        self.clock.sleep_until(target)
        now = self.clock.monotonic()
        skipped, late = 0, now - target
        if late >= p:
            skipped = int(math.floor(late / p + 1e-9))
            n += skipped
            target = self._m0 + n * p
            late = now - target
        self._shown += n - self._n
        self._n = n
        step = self._follow_wall(now)
        return Tick(seq=n, t_wall=self.anchor + self._shown * p, t_mono=target, jitter_ms=late * 1000.0,
                    skipped=skipped, wall_step=step)

    def _follow_wall(self, now: float) -> float:
        """표시 시각을 벽시계에 맞춘다 — 앞으로 크게 바뀌면 표시를 뛰게 하고, 나머지는 다음 tick 부터 조금씩. 한 번에 바뀐 양이
        JUMP_S 이상이면 그 양을 돌려준다(아니면 0)."""
        p = self.period
        cur = self.clock.wall() - now
        step, self._wall_off = cur - self._wall_off, cur
        d = cur - self._off                                        # 벽시계 − 표시 시각
        if d >= self.JUMP_S:
            k = int(round(d / p))
            self._shown += k
            self._off += k * p
            d -= k * p
        if abs(d) > self.DEAD_S:
            s = max(-self.SLEW_S, min(self.SLEW_S, d))
            self._off += s
            self._m0 -= s
        return step if abs(step) >= self.JUMP_S else 0.0

    def ticks(self, count: Optional[int] = None) -> Iterator[Tick]:
        i = 0
        while count is None or i < count:
            yield self.next_tick()
            i += 1
