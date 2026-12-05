"""Both tracks must agree on the payment event: contracts/payment_event.schema.json is the single source.

Checks the DIY core schema (Spark StructType + Stream JSON Schema), the DIY notebook generator's payload builder, and
the Feature Views track's EVENT_FIELDS / PAYLOAD_JSON_SCHEMA against the contract. The two apps check their own
generators in their vitest suites.

Run: uv run --with pyspark --with pytest pytest tests
"""
import ast
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTRACT = json.loads((ROOT / "contracts" / "payment_event.schema.json").read_text())
FIELDS = list(CONTRACT["properties"])
TYPES = {k: v["type"] for k, v in CONTRACT["properties"].items()}
SPARK_TO_JSON = {"StringType": "string", "DoubleType": "number"}

sys.path.insert(0, str(ROOT / "diy" / "notebooks"))
sys.path.insert(0, str(ROOT / "feature_views" / "notebooks" / "common"))


def test_contract_is_self_consistent():
    assert CONTRACT["required"] == FIELDS
    assert CONTRACT["additionalProperties"] is False


def test_diy_spark_schema_matches_contract():
    from resources.rtm_fraud_core import PAYMENT_FIELDS, PAYMENT_SCHEMA
    assert PAYMENT_FIELDS == FIELDS
    assert {f.name: SPARK_TO_JSON[type(f.dataType).__name__] for f in PAYMENT_SCHEMA.fields} == TYPES


def test_diy_stream_json_schema_matches_contract():
    from resources.rtm_fraud_core import PAYMENT_JSON_SCHEMA
    props = json.loads(PAYMENT_JSON_SCHEMA)["properties"]
    assert list(props) == FIELDS
    assert {k: v["type"] for k, v in props.items()} == TYPES


def test_diy_generator_payload_has_contract_fields():
    """The `_payment` dict in diy/notebooks/resources/00_datagenerator.py builds every produced payment."""
    tree = ast.parse((ROOT / "diy" / "notebooks" / "resources" / "00_datagenerator.py").read_text())
    fn = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == "_payment")
    ret = next(n for n in ast.walk(fn) if isinstance(n, ast.Return))
    assert isinstance(ret.value, ast.Dict)
    assert [k.value for k in ret.value.keys] == FIELDS


def test_feature_views_event_fields_match_contract():
    import feature_catalog as fc
    assert fc.EVENT_FIELDS == FIELDS
    props = json.loads(fc.PAYLOAD_JSON_SCHEMA)["properties"]
    assert list(props) == FIELDS
    assert {k: v["type"] for k, v in props.items()} == TYPES


def test_diy_reader_drops_every_non_payment_convention():
    """read_payments() (and the serverless variant) must drop every non-payment record the contract defines."""
    conv = CONTRACT["x-conventions"]["non_payment_records"]
    for path in ("diy/notebooks/resources/00_config.py", "diy/pipelines/serverless_rtm.py"):
        src = (ROOT / path).read_text()
        for prefix in conv["customer_id_prefixes"]:
            assert f'startswith("{prefix}")' in src, (path, prefix)
        for category in conv["merchant_category"]:
            assert f'"{category}"' in src and ".isin(" in src, (path, category)
