"""골든 합격 세트(01~05, 08, 17, 18, 23, 24, 26) + 확장 세트(작업 R, golden_v2.EXTRA) — v1 기록과 v2 시험대 결과를
단위별로 비교(golden_v2).

의도된 차이(INTENDED_DIFFS)는 근거와 함께 기대값을 바꾼다. 그 밖의 차이는 실패.
tests/golden 의 골든 파일은 모두 하니스(SET·EXTRA) 또는 EXCLUDED(이유) 중 정확히 하나에 든다.
시뮬레이터 변형(SIM_FAULTS): 결함 골든을 시뮬레이터의 실제 고장으로 다시 내고, v2 안전 규칙이 잡았는지도 확인한다.
"""
import pytest

from v2.tests import golden_v2 as G

NAMES = sorted(n for n in G.SCENARIOS if G.in_harness(n))
SIM_NAMES = sorted(G.SIM_SCENARIOS)
GOLDEN_FILES = sorted(p.stem for p in G.GOLDEN_DIR.glob("*.json"))


def test_every_v1_golden_in_harness_has_a_v2_script():
    files = sorted(n for n in GOLDEN_FILES if G.in_harness(n))
    assert files == NAMES
    assert sorted(G.SCENARIOS) == NAMES                 # 하니스 밖 이름의 시나리오가 없다


def test_every_golden_file_is_in_harness_or_excluded():
    ids = {G.golden_id(n) for n in GOLDEN_FILES}
    for n in GOLDEN_FILES:
        where = [w for w, yes in (("harness", G.in_harness(n)), ("excluded", G.golden_id(n) in G.EXCLUDED)) if yes]
        assert len(where) == 1, (n, where)
    for k, why in G.EXCLUDED.items():
        assert k in ids, k                              # 없는 골든 id 를 빼 두지 않는다
        assert isinstance(why, str) and why.strip(), k
    assert set(G.EXTRA) <= ids and not set(G.EXTRA) & set(G.EXCLUDED)
    assert all(G.golden_id(n)[:2] not in G.SET for n in G.EXTRA)


def test_intended_diffs_have_decisions_and_are_used():
    every = NAMES + SIM_NAMES
    for d in G.INTENDED_DIFFS:
        assert d.decision and d.why, d.id
        if d.golden:
            assert any(d.applies(n) for n in every), d.id
        else:                                   # 근거 기록용 — 어떤 시나리오의 기대값도 바꾸지 않는다
            assert not any(d.applies(n) for n in every), d.id
    ids = {d.id for d in G.INTENDED_DIFFS}
    assert not {"ALL_STOP_KEEP_PUMPS", "REMOTE_PLC_LOCK"} & ids                 # 사용자 결정 2026-10-20 — v1 과 같게


def test_sim_variants_cover_fault_goldens():
    assert sorted(G.SIM_FAULTS) == SIM_NAMES
    for name, f in G.SIM_FAULTS.items():
        assert f.golden in GOLDEN_FILES and G.golden_id(f.golden) == G.golden_id(name), name
        assert f.golden in G.SCENARIOS, name             # 주입 판(INJECTED_FAULTS)도 그대로 남아 있다
        assert any(d.applies(name) and d.id.startswith("SIM_") for d in G.INTENDED_DIFFS), name


@pytest.mark.parametrize("name", NAMES)
@pytest.mark.slow
def test_golden(name, tmp_path):
    r = G.run_scenario(name, tmp_path)
    assert r.status in ("pass", "intended"), "\n".join([f"{name}: {r.status} {r.intended}"] + r.diff)


@pytest.mark.parametrize("name", SIM_NAMES)
@pytest.mark.slow
def test_golden_sim_fault(name, tmp_path):
    f = G.SIM_FAULTS[name]
    r, h = G.run_sim_scenario(name, tmp_path)
    assert r.status in ("pass", "intended"), "\n".join([f"{name}: {r.status} {r.intended}"] + r.diff)
    assert "INJECTED_FAULTS" not in r.intended                                  # 하니스가 중단을 넣지 않았다
    if f.code is None:                          # 공정 중단 없이 규칙만 걸린다
        assert any(rule == f.rule for rule, _ in h.fired), (name, h.fired)
        assert not h.aborts, (name, h.aborts)
    else:
        assert (f.rule, f.code) in h.fired, (name, h.fired)
        assert h.aborts and h.aborts[0][1] == f.code, (name, h.aborts)         # 첫 중단 사유 = 그 규칙의 코드
