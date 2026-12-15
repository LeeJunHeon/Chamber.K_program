"""v1 tests/test_heater_watchdog.py → v2 이식. 히터 워치독 하트비트(D00014). 가상 시계·PlcSim 만(포트 없음).

v1 은 RF 스레드가 PLC 잠금을 쥐면 하트비트가 밀렸고(tryLock·재시도·강제 하트비트), v2 는 PLC worker 하나가 버스를
독점해 하트비트도 요청 하나로 줄 선다(params.py DROPPED HEATER_WD_FORCE_SEC). 하트비트는 매 tick
(golden_v2.py INTENDED_DIFFS PLC_HEARTBEAT_EVERY_TICK, params.py HEATER_WD_PERIOD_MS note).
"다른 스레드가 잠금을 쥠" → "worker 가 다른 요청을 처리 중" 으로 흉내 낸다.

v1 → v2
1 kick_waits_for_lock_instead_of_skipping → test_1_heartbeat_waits_behind_busy_worker
2 kick_retries_after_lock_timeout → test_2_heartbeat_after_long_busy_or_next_tick
  (v1 1 s tryLock + 200 ms 재시도 → v2 쓰기 마감 PLC_WRITE_DEADLINE_MS 2 s 안이면 끝난 뒤 바로, 넘으면 다음 tick 것이 씀)
3 no_heartbeat_while_link_down → test_3_no_heartbeat_while_link_down
  (12 s·래더 트립까지: test_plc_driver.py::test_heartbeat_each_tick_and_plc_cuts_heater_when_link_down)
4 poll_forces_heartbeat_after_force_sec → test_4_every_tick_increments_no_force_needed
  (HEATER_WD_FORCE_SEC 는 v2 에서 뺌 — params.py DROPPED. 증가·되읽기·0x7FFF 넘김은 그대로)
5 heartbeat_gap_under_rf_rampup_load_60s → test_5_heartbeat_gap_under_rf_load_60s
6 delay_warning_once_and_recovery_once → test_6_delay_warning_once_and_recovery_once
  (끊김으로 지연 → 회복: test_v1_parity_heater.py::test_heartbeat_delay_warns_once_and_recovers)
7 delay_checked_even_when_poll_skipped_by_busy → test_7_delay_checked_while_worker_busy
8 no_delay_warning_below_5s → test_8_no_delay_warning_below_5s
9 trip_message_has_heartbeat_age → test_9_trip_cause_wd_and_age_in_delay_event
10 heater_csv_wd_age_column → N/A: 히터 CSV 는 1초 스냅샷으로 대체(params.py DROPPED HEATER_LOG_ENABLED·HEATER_LOG_PERIOD_MS)
11 main_passes_wd_age_to_heater_csv → N/A: 같은 이유(main.py 없음)
   10·11 대신 → test_10_11_snapshot_has_wd_counter_each_tick(plc.wd_counter 가 매 행 바뀜 = 하트비트 나이를 스냅샷에서 앎)

v1 과 다른 점
- 문구: v1 "…지연 6.2초 (래더 10초에 트립)" → v2 "…지연 6.2 s (래더 10 s 에 트립)", 회복도 같은 식(plc.py check_wd_delay).
  v1 레벨 "히터(경고)" → v2 이벤트에 reason HEATER_WD_DELAY 가 붙어 기록 레벨 warn(system.py _ev: reason 있으면 warn).
- 트립 문구: v1 "히터 통신 워치독 타임아웃 (마지막 하트비트 성공 후 N초)" → v2 S16 알림 "원인 WD"(safety.py _heater_fault_acts).
  하트비트 나이는 트립 전에 나오는 heater_wd_delay 이벤트와 스냅샷 plc.wd_counter 로 본다(관찰 — 진단 문구가 줄었음).
"""
from v2.common.snapshot_bus import SnapshotBus, Source, TickLoop
from v2.common.worker import Request
from v2.chk import params as P
from v2.chk import snapshot_fields as SF
from v2.chk.drivers.plc import PlcFastPoller
from v2.chk.sim.plc_sim import PlcSim
from v2.tests.test_plc_driver import CFG, A, Rig
from v2.tests.test_safety_engine import H


def _hb(r, t=0.0):
    """시뮬레이터가 받은 D00014 쓰기(FC6) 시각."""
    return [tt for tt, f in list(r.sim.frames) if tt >= t and f[1] == 6 and f[2:4] == bytes([0, A["heater_wd"]])]


def _busy(r, sec):
    """worker 가 sec 동안 다른 요청을 처리(v1 의 '다른 스레드가 잠금을 쥠')."""
    r.w.submit(Request("write", lambda s: r.c.wait_until(r.c.monotonic() + sec), name="plc:부하 흉내",
                       deadline=r.c.monotonic() + 1.0))
    r.c.wait_until(r.c.monotonic() + 0.01)


def _ev(r, kind):
    return [e for e in r.events if e.kind == kind]


# ───────── 1·2 바쁜 버스 뒤 하트비트 ─────────
def test_1_heartbeat_waits_behind_busy_worker():
    r = Rig()
    r.second(2)
    t0 = r.c.monotonic()
    _busy(r, 0.3)
    r.d.on_tick(None)                                    # 건너뛰지 않고 줄 선다
    r.c.wait_until(t0 + 1.0)
    hb = _hb(r, t0)
    assert len(hb) == 1 and hb[0] - t0 >= 0.25
    assert r.d._wd_last_ok - hb[0] < 0.2                 # v1 heater_wd_age() < 0.2
    r.done()


def test_2_heartbeat_after_long_busy_or_next_tick():
    r = Rig()
    r.second(2)
    t0 = r.c.monotonic()
    _busy(r, 1.5)                                        # 쓰기 마감(2 s) 안 — 끝난 뒤 바로 쓴다
    r.d.on_tick(None)
    r.c.wait_until(t0 + 1.0)
    assert _hb(r, t0) == []                              # 아직 바쁨
    r.c.wait_until(t0 + 2.0)
    hb = _hb(r, t0)
    assert len(hb) == 1 and hb[0] - t0 >= 1.5
    t1 = r.c.monotonic()
    _busy(r, 2.5)                                        # 마감을 넘김 → 그 하트비트는 만료, 다음 tick 것이 씀
    r.d.on_tick(None)
    r.c.wait_until(t1 + 1.0)
    r.d.on_tick(None)
    r.c.wait_until(t1 + 3.0)
    hb = _hb(r, t1)
    assert len(hb) == 1 and hb[0] - t1 >= 2.5
    assert r.c.monotonic() - r.d._wd_last_ok < 1.0
    r.done()


# ───────── 3 링크 다운 ─────────
def test_3_no_heartbeat_while_link_down():
    r = Rig()
    r.second(2)
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 60.0)
    r.second(3)
    assert _hb(r, t) == [] and "link_down" in r.kinds()
    r.done()


# ───────── 4 강제 하트비트 → 매 tick ─────────
def test_4_every_tick_increments_no_force_needed():
    assert "HEATER_WD_FORCE_SEC" in {d.key for d in P.DROPPED}
    r = Rig()
    r.second(1)
    v0, t = r.d._wd, r.c.monotonic()
    r.second(1)                                          # 1 s 뒤에도 쓴다(v1 은 FORCE_SEC 전이면 안 씀)
    r.c.wait_until(r.c.monotonic() + 0.5)
    assert r.d._wd == (v0 + 1) & 0x7FFF and r.sim.regs[A["heater_wd"]] == r.d._wd
    assert t < r.d._wd_last_ok < t + 0.2                 # 이번 tick 에 쓰고 성공(v1 heater_wd_age() < 0.2)
    r.d._wd = 0x7FFF                                     # 넘김
    r.second(1)
    r.c.wait_until(r.c.monotonic() + 0.5)
    assert r.d._wd == 0 and r.sim.regs[A["heater_wd"]] == 0
    r.done()


# ───────── 5 RF 램프업 부하 60 s ─────────
def test_5_heartbeat_gap_under_rf_load_60s():
    """v1 재현 조건(트랜잭션 40 ms, 매초 RF 쓰기 3 + 읽기 2, 200 ms 폴링)에 맞춰 PLC 스캔 지연을 늘리고,
    매초 RF 쓰기(enable·DAC·설정) + 250 ms 내부 폴링 + 1초 스냅샷 읽기를 함께 돌린다."""
    r = Rig(sim=PlcSim(scan_delay_s=0.035))
    bus = SnapshotBus(r.c, (SF.PLC_BLOCK, SF.HEATER_BLOCK, SF.RF_BLOCK),
                      [Source("plc", r.w, r.d.source_read, ("plc", "heater", "rf"), CFG["PLC_READ_DEADLINE_MS"])],
                      CFG["TICK_DEADLINE_MS"])
    fp = PlcFastPoller(r.c, r.d, CFG["PLC_FAST_POLL_MS"])

    def rf_load(tick):
        w = min(800.0, 20.0 * (tick.seq + 1))
        r.d.rf_set_power(w)
        r.d.rf_write_dac(int(w * 4))
        r.d.rf_set_power(w)
    loop = TickLoop(r.c, bus, [lambda row: None], tick_hooks=[r.d.on_tick, rf_load])
    t_start = r.c.monotonic()
    fp.start()
    loop.run(60)
    fp.stop()
    t_end = r.c.monotonic()
    times = [t_start] + [t for t in _hb(r, t_start) if t <= t_end] + [t_end]
    gap, n = max(b - a for a, b in zip(times, times[1:])), len(times) - 2
    assert n >= 20                                       # v1 기준(수정 후 39회) — v2 는 매 tick
    assert gap <= 3.0, f"최대 하트비트 간격 {gap:.2f} s"
    assert not _ev(r, "heater_wd_delay")
    r.done()


# ───────── 6·7·8 지연 진단 ─────────
def test_6_delay_warning_once_and_recovery_once():
    r = Rig()
    r.second(1)
    r.d._wd_last_ok = r.c.monotonic() - 6.2
    r.d.check_wd_delay()
    r.d.check_wd_delay()
    w = _ev(r, "heater_wd_delay")
    assert len(w) == 1 and w[0].detail.startswith("히터 워치독 하트비트 지연 6.")
    assert w[0].detail.endswith("s (래더 10 s 에 트립)") and w[0].reason == "HEATER_WD_DELAY"   # 기록 레벨 warn
    r.second(3)                                          # 하트비트 성공 → 회복 1회
    rec = _ev(r, "heater_wd_recovered")
    assert len(rec) == 1 and rec[0].detail.startswith("히터 워치독 하트비트 회복(지연 최대 6.") and rec[0].reason is None
    assert [k for k in r.kinds() if k.startswith("heater_wd")] == ["heater_wd_delay", "heater_wd_recovered"]
    r.done()


def test_7_delay_checked_while_worker_busy():
    r = Rig()
    r.second(1)
    t0 = r.c.monotonic()
    _busy(r, 3.0)
    r.d._wd_last_ok = r.c.monotonic() - 7.0
    r.d.on_tick(None)                                    # 하트비트는 줄 서 있지만 나이는 tick 에서 본다
    assert any("하트비트 지연 7." in e.detail for e in _ev(r, "heater_wd_delay"))
    assert _hb(r, t0) == []
    r.c.wait_until(t0 + 4.0)
    r.done()


def test_8_no_delay_warning_below_5s():
    r = Rig()
    r.second(1)
    r.d._wd_last_ok = r.c.monotonic() - 4.5
    r.d.check_wd_delay()
    assert not [k for k in r.kinds() if k.startswith("heater_wd")]
    r.done()


# ───────── 9 트립 진단 ─────────
def test_9_trip_cause_wd_and_age_in_delay_event():
    h = H(state="MAIN", uses_heater=True)
    h.feed("plc250", 0.0, {"heater.fault": True, "heater.wd_err": True})
    h.settle()
    note = [a for k, a in h.calls if k == "NOTIFY"][0]
    assert note["code"] == "HEATER_FAULT" and note["detail"] == "원인 WD" and h.e.run_reason == "HEATER_FAULT"
    # 하트비트 나이 — 래더 트립(10 s) 전에 지연 이벤트가 나이를 남긴다
    r = Rig()
    r.d.heater_set_sv(100.0)
    r.d.heater_run(True)
    r.second(3)
    t = r.c.monotonic()
    r.sim.add_fault("disconnect", t, t + 12.0)
    r.second(11)
    r.sim.advance_to(r.c.monotonic())
    assert r.sim.coil("heater_wd_err") and r.sim.coil("heater_fault")
    w = _ev(r, "heater_wd_delay")
    assert len(w) == 1 and "하트비트 지연 " in w[0].detail
    r.done()


# ───────── 10·11 히터 CSV → 스냅샷 ─────────
def test_10_11_snapshot_has_wd_counter_each_tick():
    keys = {d.key: d.reason for d in P.DROPPED}
    assert "1초 스냅샷" in keys["HEATER_LOG_ENABLED"] and "1초 스냅샷" in keys["HEATER_LOG_PERIOD_MS"]
    assert "wd_counter" in [f.name for f in SF.PLC_BLOCK.fields]
    r = Rig()
    vals = []
    for _ in range(4):
        r.second(1)
        vals.append(r.read().value["plc.wd_counter"])
    assert vals == sorted(vals) and len(set(vals)) == 4 and vals[-1] == r.d._wd
    r.done()
