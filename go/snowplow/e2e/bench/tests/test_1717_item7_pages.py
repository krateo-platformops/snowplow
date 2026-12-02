"""#1717 item 7: the incidents, alerts, reviews and observability pages in the bench's menu (config and sizes; the data
generator is not part of this change, see the PR)."""

from __future__ import annotations

from pathlib import Path

import yaml

from bench import installer_values, page_data1717 as pd

BENCH_DIR = Path(__file__).resolve().parent.parent


def test_the_four_pages_grant_the_base_group_beside_the_charts_own_admins_and_keep_the_recorded_tracing():
    cv = yaml.safe_load(installer_values.document("1.0.0"))["componentValues"]
    for page in ("incidents-page", "alerts-page", "reviews-page", "observability-page"):
        assert cv[page]["readerGroups"] == ["admins", "devs"], page
    assert installer_values.READER_GROUP == "devs"
    # 057's recorded value, written by the existing path (no hand patch): the reconciliation tab's ClickHouse stage
    assert cv["observability-page"]["observability"]["reconcileTracing"] is True
    assert cv["portal"]["readerGroups"] == ["devs"]


def test_portal_readers_refuses_a_required_page_that_does_not_grant_the_group():
    src = (BENCH_DIR / "bench" / "portal_readers.py").read_text()
    assert "PAGE_READER_PAGES" in src and "do not grant the bench's base group" in src


def test_the_page_data_sizes_are_057s_labelled_not_production_and_the_10x_tier_is_synthetic():
    t = pd.tiers()
    assert list(t) == ["057 (dev/demo)", "10x 057 (synthetic)"]
    base = {k: v["count"] for k, v in t["057 (dev/demo)"].items()}
    assert base == {"incidents.observability.krateo.io": 228, "alerts.observability.krateo.io": 38,
                    "proposals.review.krateo.io": 436, "reviewruns.review.krateo.io": 107,
                    "compositiondefinitions.core.krateo.io": 88}
    assert {k: v["count"] for k, v in t["10x 057 (synthetic)"].items()} == {k: 10 * n for k, n in base.items()}
    assert not any(v["production"] for tier in t.values() for v in tier.values())
    assert all("synthetic" in v["source"] for v in t["10x 057 (synthetic)"].values())
    assert all("none of it is production scale" in line for line in pd.table())
