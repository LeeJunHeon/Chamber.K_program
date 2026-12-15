"""v1 tests/test_serial_drivers.py T95~T100(DC 드라이버) → v2 이식. 가상 시계·DcSim 만(포트 없음).

v1 은 Qt 타이머·_io_depth 로 "읽는 중이면 50 ms 뒤 다시" 를 했고, v2 는 장비마다 worker 하나가 요청을 줄 세운다
(우선순위 safety>write>read, Sequence 단계 사이에 다른 요청이 끼어듦 — v2/common/worker.py). 그래서 같은 결과를
"진행 중인 읽기가 끝난 뒤 다음 요청" 으로 본다.

v1 → v2
- T95 off_unconfirmed_episode_retry_and_confirm → test_t95_off_retry_doubles_to_cap_then_confirms
  (재시도 첫 두 간격의 실제 전송 시각: test_v1_parity_power.py::test_dc_off_unconfirmed_retries_with_backoff)
- T96 verify_deferred_while_reading → test_t96_off_waits_for_read_in_flight
- T97 verify_aborts_when_new_process_started
    · 재시도 대기 중 새 공정 → test_t97_retry_skipped_when_new_process_owns_output
    · 확인(OUTP?) 도중 새 공정 → test_t97_verify_does_not_resend_off_after_new_start  ※ xfail(strict) — v2 버그 의심
- T98 start_process_deferred_while_reading → test_t98_start_waits_for_read_in_flight
- T99 timer_tick_guards
    · 겹친 틱 건너뛰기 → v2 는 tick 마다 MEAS 하나 뒤 CURR 하나(test_dc.py::test_tick_order_meas_then_curr) — 겹칠 타이머 없음
    · 읽는 도중 정지 → test_t99_stop_during_read_sends_no_curr
    · (v2 만) 전류 쓰기 지연 창 안의 정지 → test_t99_stop_in_curr_delay_window_keeps_output_off
- T100 safe_off_keeps_probe_when_unconfirmed → test_t100_safe_off_keeps_retry_only_when_unconfirmed
  (링크 복구 → DC_SAFE_OFF 를 내는 안전 단계: test_v1_parity_power.py::test_dc_comm_loss_abort_then_link_back_turns_dc_off_again,
   DC_SAFE_OFF → dc.output_off_confirmed 는 safety.py 처리기 표)

v1 과 다른 점
- 경고 줄 "DCpower(경고) OFF 미확인"·comm_event("OFF확인") → DcEvent off_unconfirmed(DC_OFF_UNCONFIRMED)·off_confirmed(dc.py output_off_confirmed).
- v1 _is_running 은 시작을 미루는 동안 False, v2 running 은 start_output 부르면 바로 True(dc.py:84 "공정이 주인" 표시 — 재시도 생략에만 씀).
- T97 확인 도중: v1 은 새 공정이 주인이면 OUTP OFF 를 다시 보내지 않는다. v2 verify(dc.py:262-280)는 running 을 보지 않고
  "1"·무응답이면 OUTP OFF 를 다시 보내 새 공정 출력을 끈다 → xfail(strict).
- T99 창: DcControl 이 CURR 을 정한 뒤 DC_CURR_WRITE_DELAY_MS(100 ms) 안에 정지가 오면 예약된 CURR 이 OUTP OFF 뒤에 나간다
  (power_control.py:134 → dc.py:177 set_current, stop 이 취소하지 않음). 출력은 꺼진 채 — 결과만 확인(관찰).
"""
import pytest

from v2.common.snapshot_bus import SnapshotBus, Source, TickLoop
from v2.common.worker import Request, Status
from v2.chk import snapshot_fields as SF
from v2.chk.power_control import DcControl
from v2.tests.test_dc import CFG, Rig


def _cmds(r, t):
    return [(tt, d.strip().decode()) for tt, d in r.sim.received if tt >= t]


def _on(r):
    r.seq_wait(lambda on_done: r.d.start_output(600.0, 0.1, on_done=on_done))
    assert r.sim.out and r.d.maybe_on and r.d.running


def _read_in_flight(r, extra_s=0.3):
    """MEAS:ALL? 응답이 extra_s 늦게 오게 하고 읽기를 보낸 뒤, 장비가 받을 때까지 기다린다(읽는 중)."""
    t = r.c.monotonic() + 1.0
    r.c.wait_until(t)
    r.sim.add_fault("delay", t, t + 1.0, extra_s=extra_s)
    box = []
    r.w.submit(Request("read", lambda s: r.d.source_read(s, 0), deadline=t + 1.0,
                       on_done=lambda x: (box.append(x), r.c.notify())))
    r.c.wait_until(None, lambda: any(c.startswith("MEAS") for _, c in _cmds(r, t)))
    return t, box


# ───────── T95 ─────────
def test_t95_off_retry_doubles_to_cap_then_confirms():
    r = Rig()
    _on(r)
    t = r.c.monotonic()
    r.sim.add_fault("no_response", t, t + 700.0)
    assert r.seq_wait(r.d.output_off_confirmed) == "DC_OFF_UNCONFIRMED"
    seen = [r.d.off_retry_s]
    while seen[-1] is not None and r.c.monotonic() < t + 1500.0:
        last = seen[-1]
        r.c.wait_until(t + 1500.0, lambda: r.d.off_retry_s != last)
        seen.append(r.d.off_retry_s)
    cap = float(CFG["COMM_OUTAGE_LOG_SEC"])
    assert seen[:4] == [10.0, 20.0, 40.0, 80.0], seen               # 실패마다 2배
    assert seen[-2] == cap and max(x for x in seen if x) == cap, seen  # COMM_OUTAGE_LOG_SEC 에서 캡
    assert seen[-1] is None                                          # 확인되면 재시도 끝
    unconf = [e for e in r.events if e.kind == "off_unconfirmed"]
    assert len(unconf) == 1 and unconf[0].reason == "DC_OFF_UNCONFIRMED"   # 에피소드당 1회
    ok = [e for e in r.events if e.kind == "off_confirmed"]
    assert ok and "OFF 재시도" in ok[-1].detail and "미확인" in ok[-1].detail
    assert r.d.maybe_on is False and not r.sim.out
    t_ok = r.c.monotonic()
    r.c.wait_until(t_ok + 2 * cap)
    assert "OUTP OFF" not in [c for _, c in _cmds(r, t_ok + 0.1)]    # 프로브 정지
    r.done()


# ───────── T96 ─────────
def test_t96_off_waits_for_read_in_flight():
    r = Rig()
    _on(r)
    t, box = _read_in_flight(r)
    assert r.seq_wait(r.d.output_off_confirmed) is None
    seq = _cmds(r, t)
    assert [c for _, c in seq][:3] == ["MEAS:ALL?", "OUTP OFF", "OUTP?"], seq
    (tm, _), (toff, _), (tq, _) = seq[:3]
    assert toff >= tm + 0.3 - 1e-9                                   # 읽기 응답을 받은 뒤 OFF
    assert tq - toff >= CFG["DC_WRITE_QUERY_GAP_MS"] / 1000 - 1e-9
    assert box and box[0].status == Status.OK                        # 읽기는 끊기지 않음
    assert r.d.maybe_on is False and not r.sim.out
    r.done()


# ───────── T97 ─────────
def test_t97_retry_skipped_when_new_process_owns_output():
    r = Rig()
    _on(r)
    t = r.c.monotonic()
    r.sim.add_fault("no_response", t, t + 10.0)
    assert r.seq_wait(r.d.output_off_confirmed) == "DC_OFF_UNCONFIRMED"
    assert r.d.off_retry_s == CFG["DC_OFF_RETRY_START_SEC"]
    r.c.wait_until(t + 10.5)                                         # 재시도(≈ 끝난 뒤 10 s) 전에 새 공정이 켠다
    _on(r)
    t2 = r.c.monotonic()
    r.c.wait_until(t2 + 40.0)
    assert "OUTP OFF" not in [c for _, c in _cmds(r, t2)]            # 재시도가 새 공정 출력을 끄지 않음(dc.py:241)
    assert r.sim.out
    r.done()


# W-29 Q 에서 찾은 v2 버그(고치기 전 이 시험은 실패 — xfail strict 로 확인): OFF 확인(OUTP?) 도중 start_output 이 주인이 돼도
# OUTP OFF 를 다시 보내 새 출력을 껐다. 고침: dc.py output_off_confirmed 의 각 단계가 running(새 시작)을 보면 끝낸다.
def test_t97_verify_does_not_resend_off_after_new_start():
    r = Rig()
    _on(r)
    t = r.c.monotonic()
    box = []
    r.d.output_off_confirmed(on_done=lambda n, x, res: (box.append(("off", x)), r.c.notify()))
    r.d.start_output(600.0, 0.1, on_done=lambda n, x, res: (box.append(("start", x)), r.c.notify()))
    r.c.wait_until(None, lambda: len(box) == 2)
    r.c.wait_until(r.c.monotonic() + 3.0)
    seq = [c for _, c in _cmds(r, t)]
    assert "OUTP ON" in seq
    assert "OUTP OFF" not in seq[seq.index("OUTP ON"):], seq         # v1: 새 공정이 주인 — 재전송 없음
    assert r.sim.out
    r.done()


# ───────── T98 ─────────
def test_t98_start_waits_for_read_in_flight():
    r = Rig()
    t, box = _read_in_flight(r)
    done = []
    r.d.start_output(600.0, 0.1, on_done=lambda n, x, res: (done.append(x), r.c.notify()))
    assert r.d.running is True                                       # v2: 호출 즉시(dc.py:222) — v1 은 미루는 동안 False
    assert "*RST" not in [c for _, c in _cmds(r, t)]                 # 읽는 중에는 아직 보내지 않음
    r.c.wait_until(None, lambda: bool(done))
    seq = _cmds(r, t)
    tm = [tt for tt, c in seq if c == "MEAS:ALL?"][0]
    trst = [tt for tt, c in seq if c == "*RST"][0]
    assert trst >= tm + 0.3 - 1e-9 and box and box[0].status == Status.OK
    assert done == [None] and r.sim.out
    r.done()


# ───────── T99 ─────────
def _stop_on_4th_meas(first):
    """DC 를 켜 둔 채 1초 tick 을 돌리다 4번째 MEAS 응답 때 정지(dcc.stop + OFF). first=True 면 DcControl 판단 전
    (v1 "읽는 도중 정지"), False 면 판단 뒤 — CURR 이 DC_CURR_WRITE_DELAY_MS 뒤로 이미 예약된 창."""
    r = Rig()
    r.ch.gas_sccm["ar"] = 20.0
    r.c.wait_until(30.0)
    dcc = DcControl(r.cfg, r.d, lambda lv, tx: None)
    n = {"k": 0}

    def stopper(m, t0):
        n["k"] += 1
        if n["k"] == 4:
            dcc.stop()
            r.d.output_off_confirmed()
    if first:
        r.d.meas_listeners.insert(0, stopper)
    else:
        r.d.meas_listeners.append(stopper)
    bus = SnapshotBus(r.c, (SF.DC_BLOCK,), [Source("dc", r.w, r.d.source_read, ("dc",), CFG["DC_READ_DEADLINE_MS"])],
                      CFG["TICK_DEADLINE_MS"])
    loop = TickLoop(r.c, bus, [lambda row: None], tick_hooks=[lambda t: dcc.start(100.0, t) if t.seq == 0 else None])
    loop.run(8)
    seq = [c for _, c in _cmds(r, 30.0)]
    return r, seq, seq.index("OUTP OFF")


def test_t99_stop_during_read_sends_no_curr():
    r, seq, i = _stop_on_4th_meas(first=True)
    assert any(c.startswith("CURR") for c in seq[:i])                # 정지 전에는 제어 루프가 돌았음
    assert not any(c.startswith("CURR") for c in seq[i:]), seq       # 정지 뒤 CURR 없음(v1 T99)
    assert not r.sim.out and "OUTP ON" not in seq[i:]
    r.done()


def test_t99_stop_in_curr_delay_window_keeps_output_off():
    r, seq, i = _stop_on_4th_meas(first=False)
    # 관찰: 이 창에서는 이미 예약된 CURR 이 OUTP OFF 뒤에 나갈 수 있다(power_control.py:134, dc.py:177) — 결과만 본다
    assert not r.sim.out and "OUTP ON" not in seq[i:], seq
    assert sum(c.startswith("CURR") for c in seq[i:]) <= 1           # 정지 뒤 제어 루프는 더 돌지 않음
    r.done()


# ───────── T100 ─────────
def test_t100_safe_off_keeps_retry_only_when_unconfirmed():
    # DC_SAFE_OFF → dc.output_off_confirmed(safety.py 처리기). 미확인 → 재시도(v1 프로브) 유지
    r = Rig()
    _on(r)
    t = r.c.monotonic()
    r.sim.add_fault("no_response", t, t + 30.0)
    assert r.seq_wait(r.d.output_off_confirmed) == "DC_OFF_UNCONFIRMED"
    assert r.d.off_retry_s == CFG["DC_OFF_RETRY_START_SEC"] and r.d._off_retry_queued
    assert [e.reason for e in r.events if e.kind == "off_unconfirmed"] == ["DC_OFF_UNCONFIRMED"]
    r.done()
    # 확인 → 재시도 없음
    r2 = Rig()
    _on(r2)
    t = r2.c.monotonic()
    assert r2.seq_wait(r2.d.output_off_confirmed) is None
    assert r2.d.off_retry_s is None and not r2.d._off_retry_queued and "off_confirmed" in r2.kinds()
    r2.c.wait_until(t + 30.0)
    assert [c for _, c in _cmds(r2, t)].count("OUTP OFF") == 1
    r2.done()
