"""Schema contracts: a changed export must stop the run loudly (runbook drill 2)."""

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from kloudkart import sources


def test_each_layout_matches_its_contract():
    for contract in sources.CONTRACT_BY_KEY.values():
        found, diff = sources.match_contract(contract.source, contract.arrow)
        assert found.key == contract.key and diff == []


@pytest.mark.parametrize("change, expect", [
    (lambda s: s.set(s.get_field_index("discount_ghs"),
                     pa.field("discount", pa.decimal128(12, 2))),
     "missing column 'discount_ghs'"),
    (lambda s: s.set(s.get_field_index("unit_price_ghs"), pa.field("unit_price_ghs", pa.float64())),
     "column 'unit_price_ghs' is double"),
    (lambda s: s.append(pa.field("currency", pa.string())), "unexpected column 'currency'"),
])
def test_changed_export_stops_loudly(tmp_path, change, expect):
    d = tmp_path / "orders" / "export_date=2026-10-02"
    d.mkdir(parents=True)
    pq.write_table(change(sources.ORDERS_PLATFORM.arrow).empty_table(), d / "part-00000.parquet")
    with pytest.raises(sources.SchemaContractViolation, match=expect):
        sources.discover(tmp_path / "orders", "orders")


def test_file_outside_a_known_folder_is_refused(tmp_path):
    d = tmp_path / "orders" / "new_drop"
    d.mkdir(parents=True)
    pq.write_table(sources.ORDERS_PLATFORM.arrow.empty_table(), d / "x.parquet")
    with pytest.raises(sources.SchemaContractViolation, match="arrival folder"):
        sources.discover(tmp_path / "orders", "orders")


def test_good_files_are_listed_with_their_row_counts(tmp_path):
    d = tmp_path / "orders" / "export_date=2026-10-02"
    d.mkdir(parents=True)
    pq.write_table(sources.ORDERS_PLATFORM.arrow.empty_table(), d / "part-00000.parquet")
    [f] = sources.discover(tmp_path / "orders", "orders")
    assert (f.contract, f.partition, f.num_rows) == ("orders/platform", "2026-10-02", 0)
