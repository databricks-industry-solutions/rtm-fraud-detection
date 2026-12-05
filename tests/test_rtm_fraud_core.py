"""Unit tests for the shared DIY core (no Spark session needed). Run: uv run --with pyspark --with pytest pytest tests"""
import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "diy" / "notebooks"))

from resources.rtm_fraud_core import (
    DECLINE_AT,
    MODEL_FEATURES,
    STEP_UP_AT,
    amount_z,
    model_features,
    rtm_latency,
    rule_decision,
    rule_points,
)


def test_model_features_shape_and_finite_for_edge_amounts():
    for a in (-50.0, 0.0, None, 0.99, 3.0, 9000.0):
        v = model_features(a, "wire", "transfer", "VN", "US", 4, -20.0, 10, 60.0, 20.0, True)
        assert len(v) == len(MODEL_FEATURES)
        assert all(math.isfinite(x) for x in v)


def test_cold_start_uses_default_baseline():
    assert amount_z(60.0, 0, None, None) == 0.0            # default mean 60 when < 5 payments of history
    assert amount_z(60.0, 10, 100.0, 10.0) < 0             # real profile once history exists


def test_account_takeover_declines_and_legit_spend_approves():
    ato, why, _ = rule_points(5000.0, "wire", "transfer", "NG", "US", 0, 50, 60.0, 20.0, True)
    assert rule_decision(ato) == "DECLINE" and any("high-risk" in r for r in why)
    ok, _, _ = rule_points(55.0, "card_present", "grocery", "US", "US", 1, 50, 60.0, 20.0, False)
    assert rule_decision(ok) == "APPROVE"


def test_card_testing_escalates_with_velocity():
    scores = [rule_points(1.5, "ecommerce", "digital_goods", "GB", "US", n, 50, 60.0, 20.0, False)[0]
              for n in (0, 3, 5, 10)]
    assert scores == sorted(scores) and scores[-1] >= DECLINE_AT and scores[1] >= STEP_UP_AT


def test_refund_is_not_a_micro_payment():
    _, why, _ = rule_points(-50.0, "ecommerce", "gaming", "US", "US", 3, 10, 60.0, 20.0, False)
    assert "micro-payment burst" not in why


def test_rtm_latency_finds_nested_blocks():
    p = {"batchId": 1, "sources": [{"metrics": {"e2eLatencyMs": {"P50": 7, "P99": 90}}}]}
    assert rtm_latency(p)["e2eLatencyMs"]["P99"] == 90
    assert rtm_latency(None) == {}
