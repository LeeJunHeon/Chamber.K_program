"""고장 조합 상설 시험(W-30 보완 H) — 같은 종류가 다시 나오지 않게.

원칙: 마지막 명령이 끄기면, 통신이 끊겼다 돌아와도 결국 꺼지고 다시 켜지지 않는다.

(가) test_fault      공정(dc·rf·rfp·ig·heat) × 단계 × 장비 × 고장 × 조작(없음·STOP·ALL STOP·공정 출력 끄기)
(나) test_moment     고장 없이 정지를 누르는 순간을 소수 초로 바꾼다. 파워·Filament 를 켠 직후 1 s 는 0.05 s 간격
(다) test_heater     히터 가스 준비 중·스텝이 바뀌는 순간의 ALL STOP·공정 출력 끄기·HEATER_OFF·레시피 정지

평소에는 대표 조합만 돈다. 전체는 환경변수 CHK_FULL_MATRIX=1:
    CHK_FULL_MATRIX=1 python -m pytest v2/tests/test_fault_matrix.py -n 4 --dist load
조합마다의 소수 초(고장이 시작하는 순간·누르는 순간·늦는 정도)는 시험 이름에서 만든 씨앗으로 정한다 — 이름이 같으면 늘 같은 장면이다.

판정은 프로그램이 아는 값이 아니라 시뮬레이터(장비)에 남은 값과 장비가 받은 명령으로 한다(Watch).
"""
import os
import random
import zlib

import pytest

from v2.chk.sim.plc_sim import A
from v2.tests.test_process_engine import R

FULL = os.environ.get("CHK_FULL_MATRIX") == "1"
pytestmark = [pytest.mark.ctrl_cfg,                                     # 히터 제어 방식은 설정 기본값(tc2) 그대로 — 실제 장비와 같게
              pytest.mark.filterwarnings("error::pytest.PytestUnhandledThreadExceptionWarning")]

B = lambda t, **p: {"type": t, "params": p}                             # noqa: E731
GAS = B("gas_intro", ar=True, ar_flow=20.0, o2=True, o2_flow=5.0, zero=False)
GUN = B("shutter", action="open", targets=["g1", "g2"])
DC_ON = B("power_on", dc_power=100.0)
MAIN = B("main", sec=8)
BLOCKS = {
    "dc": [GAS, GUN, DC_ON, MAIN],
    "rf": [GAS, GUN, B("power_on", rf_power=100.0), MAIN],
    "rfp": [GAS, GUN, B("power_on", rfp_power=100.0, rfp_freq_khz=20.0, rfp_duty=50), MAIN],
    "ig": [B("base_wait", target_torr=1e-5), GAS, GUN, DC_ON, MAIN],
    "heat": [GAS, B("heater_ramp", target_c=32.0, ramp_c_per_min=30.0), B("heater_wait"), GUN, DC_ON, MAIN],
}
STAGES = {
    "dc": ("GAS_INTRO", "POWER_WAIT", "MAIN", "STOPPING"),
    "rf": ("GAS_INTRO", "POWER_WAIT", "MAIN", "STOPPING"),
    "rfp": ("GAS_INTRO", "POWER_WAIT", "MAIN", "STOPPING"),
    "ig": ("BASE_WAIT", "GAS_INTRO", "POWER_WAIT", "MAIN", "STOPPING"),
    "heat": ("GAS_INTRO", "HEATER_RAMP", "POWER_WAIT", "MAIN", "STOPPING"),
}
# 시험 시간을 줄이려고 빠르게 — 순서·판정과는 관계없다. 모의 RF 는 보정 없이 DAC 4000 = 600 W, 반사 1 %
CFG = {"RFPULSE_ENABLED": True, "GAS_STABILIZE_SEC": 5.0, "DC_RAMP_STEP_A": 0.05, "RF_RAMP_STEP_W": 20.0,
       "RF_RAMP_DOWN_STEP_COUNTS": 400, "RF_REFP_ABORT_THRESHOLD": 10.0, "RF_CAL_GAIN": 1.0, "RF_CAL_OFFSET": 0.0,
       "HEATER_SOAK_TIME_SEC": 10}

DEVICES = ("plc", "mfc", "dc", "rfpulse", "ig")
FAULTS = tuple(("disconnect", s) for s in (1, 2, 5, 15, 40)) + tuple(("no_response", s) for s in (2, 5, 15)) + (("garbage", 5), ("delay", 5))
OPS = ("none", "stop", "all_stop", "output_off")

VALVES = ("ms", "s1", "s2", "ar_valve", "o2_valve")                     # 셔터·가스 밸브
PROC_COILS = VALVES + ("heater_run", "rf_dac_enable")
PUMPS = ("rotary", "turbo", "rv", "fv", "mv", "vent", "ion_remote_on")  # 공정 출력 끄기·STOP 이 건드리지 않는 것
PUMPS_ON = ("rotary", "turbo", "fv", "mv", "ion_remote_on")             # 시작할 때 켜 둔 것(진공 운전 중)
NAMES = {"ms": "Main 셔터", "s1": "Gun1 셔터", "s2": "Gun2 셔터", "ar_valve": "Ar 밸브", "o2_valve": "O₂ 밸브", "heater_run": "히터 RUN",
         "rf_dac_enable": "RF 출력 허용(M00200)", "rf_dac": "RF 출력(D00040)", "dc": "DC", "rfp": "RF Pulse", "flow": "MFC 유량",
         "filament": "Filament"}
ALL_STOP_KEEP_S = 30.0                                                  # ALL STOP 의 펌프·MV 끄기를 다시 보내는 한도(ALL_STOP_RESEND_SEC)
POWER_OFF_S = 1.5                                                       # 누른 뒤 파워가 꺼지기까지의 한도(그 장비가 고장이 아닐 때)
TAIL = 15                                                               # 다 꺼진 뒤 더 지켜보는 tick
LIMIT_S = 420.0


class Watch:
    """시뮬레이터가 요청을 받을 때마다 출력을 본다 — 바뀐 것을 (시각, 이름, 이전, 지금)으로 모두 남긴다."""

    def __init__(self, r):
        import threading
        self.r, self.log, self.lock = r, [], threading.Lock()
        self.lit = []                                                   # Ion Gauge 가 받은 A(켜기) 시각
        self.rise = {}                                                  # 이름 → 처음 켜지는 순간 한 번 부를 것
        self.plc_ok = []                                                # PLC 가 요청을 실제로 처리한 시각
        self.last = self.now()
        self.ever = {k for k, v in self.last.items() if v}
        for name, sim in r.rig.sims.items():
            self._wrap(name, sim)

    def now(self):
        c, g, s = self.r.plc.coils, self.r.plc.regs, self.r.rig.sims
        out = {k: bool(c[A[k]]) for k in PROC_COILS + PUMPS}
        out.update(rf_dac=int(g[A["rf_dac"]]), dc=bool(s["dc"].out), rfp=bool(s["rfpulse"].out), flow=any(s["mfc"].on),
                   filament=bool(s["ig"].filament))
        return out

    def _wrap(self, name, sim):
        orig = sim.respond

        def respond(data, now):
            got = orig(data, now)
            if name == "ig" and data == b"A" and not sim._active("no_response", now):
                self.lit.append(now)
                self._risen("filament")
            if name == "plc" and not sim._active("no_response", now):
                self.plc_ok.append(now)
            self.sample(now)
            return got
        sim.respond = respond

    def sample(self, now):
        with self.lock:
            cur = self.now()
            for k, v in cur.items():
                if v != self.last[k]:
                    self.log.append((now, k, self.last[k], v))
                    if v:
                        self.ever.add(k)
                        if k != "filament":                             # Filament 는 켜기 명령을 받은 때(위)로 본다
                            self._risen(k)
            self.last = cur

    def _risen(self, k):
        fn = self.rise.pop(k, None)
        if fn is not None:
            fn()

    def on(self):
        """지금 켜져 있는 공정 출력(펌프·밸브 제외)."""
        return [NAMES[k] for k, v in self.now().items() if v and k not in PUMPS]

    def raised(self, after):
        """after 뒤에 켜지거나 올라간 공정 출력 — Filament 는 켜기 명령을 받은 시각으로(점등은 몇 초 뒤에 나타난다)."""
        up = [(round(t - after, 3), NAMES[k], a, b) for t, k, a, b in self.log
              if t > after and k not in PUMPS and k != "filament" and b > a]
        return up + [(round(t - after, 3), "Filament 켜기 명령", 0, 1) for t in self.lit if t > after]

    def pump_changes(self):
        return [(round(t, 2), k, a, b) for t, k, a, b in self.log if k in PUMPS]


class Scene(R):
    """장면 하나 — 정해 둔 순간에 고장을 넣고 정지를 누른 뒤, 다 꺼지고 TAIL 이 지날 때까지 돌린다."""

    def __init__(self, tmp_path, name, cfg=None):
        super().__init__(tmp_path, dict(CFG, **(cfg or {})))
        self.rng = random.Random(zlib.crc32(name.encode()))
        self.plc.coils[A["ion_remote_on"]] = True
        self.watch = Watch(self)
        self.pressed = self.stopping = None                             # 정지를 누른 시각 · 공정이 STOPPING 이 된 시각
        self.fault_end = 0.0
        self.waiting = 0                                                # 아직 누르지 않은 정지
        self.op = "none"
        self.result = None
        self.hooks = []                                                 # [상태, fn] — 그 상태가 되는 순간 한 번
        p = self.rig.process
        orig = p.on_event

        def on_event(e):
            if e.kind == "state":
                now = self.c.monotonic()
                if e.data["to"] == "STOPPING" and self.stopping is None:
                    self.stopping = now
                for h in [h for h in self.hooks if h[0] == e.data["to"]]:
                    self.hooks.remove(h)
                    h[1]()
            orig(e)
        p.on_event = on_event

    # ───────── 장면 만들기 ─────────
    def start(self, name, at=3):
        self.on(at, self.cmd("PROCESS_START", {"blocks": BLOCKS[name]}))
        self.started = True

    def when_state(self, state, fn):
        self.hooks.append([state, fn])

    def fault(self, dev, kind, sec, delay=0.0):
        t0 = self.c.monotonic() + delay
        extra = self.rng.choice((0.2, 0.4, 1.2)) if kind == "delay" else 0.0      # 제한 안에 옴 · 다음 요청과 겹침 · 한참 뒤
        self.rig.sims[dev].add_fault(kind, t0, t0 + sec, extra)
        self.fault_end, self.fault_dev = max(self.fault_end, t0 + sec), dev
        self.scene = f"{dev} {kind} {sec} s @{t0:.3f}" + (f" +{extra} s" if extra else "")

    def press(self, op, delay=0.0):
        """delay 뒤에 누른다 — 웹 서버·버튼처럼 다른 스레드에서."""
        self.op = op
        if op == "none":
            return
        t = self.c.monotonic() + max(0.0, delay)
        self.waiting += 1

        def run():
            self.c.wait_until(t)
            self.pressed = self.c.monotonic()
            try:
                self.result = self.do(op)
                if op == "heater_off" and self.result.reason == "HEATER_RECIPE_RUNNING":
                    self.press("heater_stop", 1.0)                      # 준비가 끝나 레시피가 시작됨 — 화면이 알려 주는 대로 [히터 정지]를
            finally:
                self.waiting -= 1
        self.c.start_thread(run, f"press-{op}")

    def do(self, op):
        if op == "output_off":
            return self.rig.safety.output_off("고장 조합 시험")
        return self.rig.core.command({"stop": "PROCESS_STOP", "all_stop": "ALL_STOP", "heater_off": "HEATER_OFF",
                                      "heater_stop": "HEATER_STOP", "recipe_stop": "HEATER_RECIPE_STOP"}[op], {})

    # ───────── 돌리기 ─────────
    def links_back(self):
        return all(w.ready for k, w in self.rig.workers.items() if self.rig.enabled[k])

    def calm(self):
        g, h = self.rig, self.rig.heater
        return (not self.hooks and not self.watch.rise and not self.waiting and self.c.monotonic() >= self.fault_end
                and self.links_back() and g.process.state in ("IDLE", "LOADED") and g.safety.engine.stopping is None
                and not g.plc._off and h.pending is None and h.atm.state == "IDLE" and not h.recipe_running
                and not self.watch.on())

    def play(self):
        """다 꺼지고 조용해질 때까지 돌린 뒤 어긋난 것 목록."""
        assert self.rig.start()
        tail = 0
        try:
            self.rig.loop.run(6)
            while tail < TAIL and self.c.monotonic() < LIMIT_S:
                self.rig.loop.run(3)
                tail = tail + 3 if self.calm() else 0
            bad = self.judge(tail >= TAIL)
        finally:
            self._shutdown()
        return bad

    def _shutdown(self):
        """멈추라고 알린 뒤 가상 시각을 흘려 스레드가 스스로 끝나게 — rig.stop() 이 실제 5 s 를 기다리지 않게."""
        g = self.rig
        for k, w in g.workers.items():
            if g.enabled[k]:
                w.stop(join_s=0)
        ths = [w._thread for k, w in g.workers.items() if g.enabled[k]]
        self.c.wait_until(self.c.monotonic() + 30.0, lambda: not any(t.is_alive() for t in ths))
        g.stop()

    # ───────── 판정 ─────────
    def dead(self):
        g = self.rig
        ths = {f"worker-{k}": w._thread for k, w in g.workers.items() if g.enabled[k]}
        ths.update({"plc-fast": g.fast._thread, "tick-watch": g.watchdog._th, "recorder": g.recorder._writer})
        return [k for k, t in ths.items() if t is None or not t.is_alive()]

    def judge(self, calm):
        w, bad = self.watch, []
        on = w.on()
        if on:
            bad.append(f"꺼지지 않음: {', '.join(on)}")
        elif not calm:
            g = self.rig
            bad.append(f"{LIMIT_S:g} s 안에 조용해지지 않음 — 상태 {g.process.state}, 정지 표시 {g.safety.engine.stopping}, "
                       f"남은 끄기 {sorted(g.plc._off)}, 히터 가스 {g.heater.atm.state}·예약 {g.heater.pending}, "
                       f"연결 안 됨 {[k for k, x in g.workers.items() if g.enabled[k] and not x.ready]}")
        off0 = min([t for t in (self.pressed, self.stopping) if t is not None], default=None)
        if off0 is None:
            bad.append("정지 순서가 시작되지 않음")
        else:
            up = w.raised(off0)
            if up:
                bad.append(f"정지 뒤 다시 켜짐: {up[:4]}")
            bad += self._slow_off()
        bad += self._pumps()
        ends = self.ev("run_end")
        if len(ends) != len(self.ev("run_start")):
            bad.append(f"run_end {len(ends)}건 · run_start {len(self.ev('run_start'))}건")
        if getattr(self, "started", False) and len(ends) != 1:
            bad.append(f"run_end {len(ends)}건")
        if self.dead():
            bad.append(f"죽은 스레드: {self.dead()}")
        errs = [(m["data"]["code"], m["data"].get("text")) for m in self.rig.hub.recent if m["type"] == "event"
                and m["data"].get("code") in ("INTERNAL_ERROR", "THREAD_DIED", "LOOP_ERROR", "TICK_STALLED")]
        if errs:
            bad.append(f"내부 오류 사건: {errs[:3]}")
        return bad

    def _slow_off(self):
        """누른 순간 켜져 있던 파워는 POWER_OFF_S 안에 꺼진다 — 다른 장비가 고장이어도. STOP 의 RF 는 램프다운이 있어 뺀다."""
        bad = []
        if self.pressed is None or self.op not in ("stop", "all_stop", "output_off"):
            return bad
        for k, dev in (("dc", "dc"), ("rfp", "rfpulse"), ("rf_dac", "plc")):
            if dev == getattr(self, "fault_dev", None) or (k == "rf_dac" and self.op == "stop"):
                continue
            log = [(t, new) for t, name, _, new in self.watch.log if name == k]
            was = [bool(v) for t, v in log if t <= self.pressed]
            off = next((t for t, v in log if t > self.pressed and not v), None)
            if was and was[-1] and off is not None and off - self.pressed > POWER_OFF_S:
                bad.append(f"늦게 꺼짐: {NAMES[k]} 누른 뒤 {off - self.pressed:.2f} s")
        return bad

    def _pumps(self):
        """ALL STOP 은 30 s 안에 PLC 가 돌아오면 펌프·MV 까지, 넘으면 그대로. 그 밖의 조작은 펌프·MV 를 바꾸지 않는다."""
        w = self.watch
        ch = w.pump_changes()
        if self.op != "all_stop":
            return [f"펌프·밸브가 바뀜: {ch}"] if ch else []
        back = next((t for t in w.plc_ok if t >= self.pressed), None)
        if back is None:
            return ["ALL STOP 뒤 PLC 가 요청을 하나도 받지 않음"]
        late = back - self.pressed
        still = [k for k in PUMPS_ON if w.last[k]]
        if late <= ALL_STOP_KEEP_S - 2.0 and still:
            return [f"ALL STOP 뒤 {late:.1f} s 에 PLC 가 돌아왔는데 켜져 있음: {still}"]
        if late >= ALL_STOP_KEEP_S + 2.0 and ch:
            return [f"ALL STOP 뒤 {late:.1f} s 에 돌아왔는데 펌프·밸브가 바뀜: {ch}"]
        return []

    def story(self):
        """실패했을 때 읽을 시간표."""
        t = [(s[1], f"상태 {s[0]}") for s in self.states()]
        t += [(x[0], f"{NAMES.get(x[1], x[1])} {x[2]}→{x[3]}") for x in self.watch.log]
        t += [(x, "Filament 켜기 명령") for x in self.watch.lit]
        if self.pressed is not None:
            t.append((self.pressed, f"── 누름 {self.op} → {self.result}"))
        head = f"고장: {getattr(self, 'scene', '없음')} · 끝 {self.fault_end:.2f}\n"
        return head + "\n".join(f"{a:8.3f}  {b}" for a, b in sorted(t, key=lambda x: x[0]))


def check(scene):
    bad = scene.play()
    assert not bad, "\n".join(bad) + "\n" + scene.story()
    return scene


# ───────────────────────── (가) 공정 × 단계 × 장비 × 고장 × 조작 ─────────────────────────
MATRIX = [(p, st, dev, kind, sec, op) for p in BLOCKS for st in STAGES[p] for dev in DEVICES for kind, sec in FAULTS for op in OPS]


def _id(c):
    return "-".join(str(x) for x in c)


def _cover(cases, pairs, seed=30):
    """대표 조합 — pairs(값 두 개씩의 자리)에 나오는 짝이 모두 한 번은 들어가게 차례로 고른다(씨앗 고정)."""
    rng = random.Random(seed)
    left = {(a, b, c[a], c[b]) for c in cases for a, b in pairs}
    pool, out = list(cases), []
    rng.shuffle(pool)
    while left:
        best = max(pool, key=lambda c: sum((a, b, c[a], c[b]) in left for a, b in pairs))
        out.append(best)
        left -= {(a, b, best[a], best[b]) for a, b in pairs}
    return out


# 대표 조합: 장비×고장(시간까지는 full 에서), 장비×조작, 공정×단계, 공정×장비, 단계×조작
def _picked():
    if FULL:
        return MATRIX
    slim = [(p, st, dev, (kind, sec), op) for p, st, dev, kind, sec, op in MATRIX]
    got = _cover(slim, ((2, 3), (2, 4), (0, 1), (0, 2), (1, 4)))
    return [(p, st, dev, kind, sec, op) for p, st, dev, (kind, sec), op in got]


@pytest.mark.parametrize("case", _picked(), ids=_id)
def test_fault(tmp_path, case):
    proc, stage, dev, kind, sec, op = case
    s = Scene(tmp_path, _id(case))
    s.start(proc)
    lead = s.rng.uniform(0.0, 2.5)                                      # 단계가 시작하고 고장까지
    gap = s.rng.uniform(-0.6, min(sec, 4) + 0.5)                        # 고장부터 누를 때까지(조금 먼저 누르기도 한다)

    def go():
        s.fault(dev, kind, sec, lead)
        s.press(op, lead + gap)
    s.when_state(stage, go)
    check(s)


# ───────────────────────── (나) 고장 없이 정지를 누르는 순간 ─────────────────────────
STOPS = ("stop", "all_stop", "output_off")
RUN_S = {"dc": 34, "rf": 50, "rfp": 36, "ig": 74, "heat": 100}          # 공정 시작부터 살펴볼 시간(초) — 이 사이를 SLOTS 로 나눈다
SLOTS = 40
FINE = [round(0.05 * k, 2) for k in range(21)]                          # 켜기 직후 1 s — 0.05 s 간격
LAMP = {"dc": ("POWER_WAIT", "dc"), "rf": ("POWER_WAIT", "rf_dac_enable"), "rfp": ("POWER_WAIT", "rfp"),
        "ig": ("BASE_WAIT", "filament")}                                # 공정 → (켜기를 내는 상태, 켜지는 출력)
MOMENTS = [(p, op, "slot", k) for p in BLOCKS for op in STOPS for k in range(SLOTS)]
MOMENTS += [(p, op, how, d) for p in LAMP for op in STOPS for how in ("sent", "lit") for d in FINE]
MOMENTS += [("manual_ig", op, how, d) for op in ("all_stop", "output_off") for how in ("sent", "lit") for d in FINE]


def _one_each(cases, key, seed=30):
    """key 마다 하나씩(씨앗 고정) — 평소에 도는 대표."""
    rng, got = random.Random(seed), {}
    pool = list(cases)
    rng.shuffle(pool)
    for c in pool:
        got.setdefault(key(c), c)
    return [c for c in cases if got[key(c)] == c]


@pytest.mark.parametrize("case", MOMENTS if FULL else _one_each(MOMENTS, lambda c: c[:3]), ids=_id)
def test_moment(tmp_path, case):
    """slot = 공정 시간을 나눈 칸 안의 아무 순간, sent = 켜기를 낸 뒤 d 초, lit = 장비가 켜기를 받은 뒤 d 초."""
    proc, op, how, d = case
    s = Scene(tmp_path, _id(case))
    if proc == "manual_ig":                                             # 화면에서 켠 Filament
        s.on(3, lambda: (s.rig.core.command("IG_FILAMENT", {"on": True}), how == "sent" and s.press(op, d)))
        if how == "lit":
            s.watch.rise["filament"] = lambda: s.press(op, d)
        check(s)
        return
    s.start(proc)
    if how == "slot":
        step = RUN_S[proc] / SLOTS
        s.on(3, lambda: s.press(op, (d + s.rng.random()) * step))
    elif how == "sent":
        s.when_state(LAMP[proc][0], lambda: s.press(op, d))
    else:
        s.watch.rise[LAMP[proc][1]] = lambda: s.press(op, d)
    check(s)


# ───────────────────────── (다) 히터 — 가스 준비 중·스텝이 바뀌는 순간 ─────────────────────────
HEAT_GAS = {"use_ar": True, "ar_flow": 20.0, "wp_mtorr": 5.0}
HEAT_STEPS = [{"target_c": 30.0, "ramp_c_per_min": 30, "soak_min": 0.1}, {"target_c": 34.0, "ramp_c_per_min": 30, "soak_min": 5}]
PREP_S, PREP_SLOTS = 48.0, 32
EDGE = [round(-0.5 + 0.05 * k, 2) for k in range(31)]                   # 스텝이 바뀌는 순간 앞 0.5 s ~ 뒤 1 s
HEATER = [("prep", what, op, k) for what in ("manual", "recipe") for op in ("all_stop", "output_off", "heater_off", "heater_stop")
          for k in range(PREP_SLOTS)]
HEATER += [("step", mode, op, d) for mode in ("tc2", "cascade", "tc1") for op in ("heater_stop", "recipe_stop", "all_stop", "output_off")
           for d in EDGE]
_step_at = {}                                                           # 제어 방식 → 두 번째 스텝이 시작하는 가상 시각


def _heat_scene(tmp_path, name, mode="tc2", gas=False, manual=False):
    s = Scene(tmp_path, name, {"HEATER_CTRL_MODE": mode})
    if manual:
        s.on(3, s.cmd("HEATER_ON", dict(HEAT_GAS, value=40.0)))
    else:
        s.on(3, s.cmd("HEATER_RECIPE_RUN", {"name": "H", "steps": HEAT_STEPS, "gas": dict(HEAT_GAS) if gas else None}))
    return s


def _second_step(tmp_path, mode):
    """두 번째 스텝으로 바뀌는 가상 시각 — 같은 장면은 같은 시각이라 한 번 돌려 본다."""
    if mode not in _step_at:
        s = _heat_scene(tmp_path / "dry", "dry", mode)
        h, seen = s.rig.heater, []
        orig = h.on_event

        def on_event(e):
            if (e.data or {}).get("step") == 2:
                seen.append(s.c.monotonic())
            orig(e)
        h.on_event = on_event
        s.hooks.append(["IDLE", lambda: None])                          # calm() 이 먼저 끝나지 않게
        assert s.rig.start()
        try:
            while not seen and s.c.monotonic() < LIMIT_S:
                s.rig.loop.run(3)
        finally:
            s._shutdown()
        assert seen, "두 번째 스텝에 닿지 못함"
        _step_at[mode] = seen[0]
    return _step_at[mode]


@pytest.mark.parametrize("case", HEATER if FULL else _one_each(HEATER, lambda c: c[:3]), ids=_id)
def test_heater(tmp_path, case):
    """prep = 히터 가스 준비 중 아무 순간, step = 히터 레시피가 다음 스텝으로 바뀌는 순간에서 d 초."""
    kind, what, op, d = case
    if kind == "prep":
        s = _heat_scene(tmp_path, _id(case), gas=True, manual=what == "manual")
        s.on(3, lambda: s.press(op, (d + s.rng.random()) * PREP_S / PREP_SLOTS))
    else:
        t = _second_step(tmp_path, what)
        s = _heat_scene(tmp_path / "run", _id(case), what)
        s.on(3, lambda: s.press(op, t + d - s.c.monotonic()))
    check(s)
    assert s.results[0].reason is None, s.results[0]


# ───────────────────────── 감시가 실제로 보고 있는가 ─────────────────────────
SEEN = {"dc": {"dc"}, "rf": {"rf_dac", "rf_dac_enable"}, "rfp": {"rfp"}, "ig": {"filament", "dc"}, "heat": {"heater_run", "dc"}}


@pytest.mark.parametrize("proc", BLOCKS)
def test_watch_sees_every_output(tmp_path, proc):
    """고장도 조작도 없는 공정 — 판정하는 출력이 실제로 켜졌다가 꺼진다(꺼진 것만 보고 통과하지 않게)."""
    s = Scene(tmp_path, proc)
    s.start(proc)
    s.when_state("MAIN", lambda: None)
    check(s)
    assert s.watch.ever >= set(VALVES) | {"flow"} | SEEN[proc] | set(PUMPS_ON), s.watch.ever
    assert s.ev("run_end")[0].data["status"] == "done"


def test_judge_catches_power_back_on(tmp_path):
    """정지 뒤 누가 DC 를 다시 켜면 판정이 잡는다."""
    s = Scene(tmp_path, "sabotage")
    s.start("dc")

    def again():
        dc = s.rig.sims["dc"]
        s.press("stop")
        s.c.start_thread(lambda: (s.c.wait_until(s.c.monotonic() + 6.0), dc.respond(b"OUTP ON\n", s.c.monotonic())), "sabotage")
    s.when_state("MAIN", again)
    s.fault_end = 60.0
    bad = s.play()
    assert any("다시 켜짐" in b for b in bad), bad
