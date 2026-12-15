# Copyright (c) 2024, RTE (https://www.rte-france.com)
#
# See AUTHORS.txt
#
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.
#
# SPDX-License-Identifier: MPL-2.0
#
# This file is part of the Antares project.

import pytest

from unittest.mock import MagicMock

import pandas as pd

from antares.craft import AdditionalConstraintOperator, AdditionalConstraintVariable
from antares.craft.model.st_storage import STStorage, STStorageMatrixName
from antares.datamanager.generator.generate_sts_clusters import generate_sts_clusters


class StorageForTest:
    def __init__(self):
        self.calls = {}
        self.constraints = {}
        self.constraint_terms = {}

    def _record(self, name, df):
        self.calls[name] = df

    def set_storage_inflows(self, df):
        self._record("inflows", df)

    def set_lower_rule_curve(self, df):
        self._record("lower_curve", df)

    def set_pmax_injection(self, df):
        self._record("Pmax_injection", df)

    def set_pmax_withdrawal(self, df):
        self._record("Pmax_soutirage", df)

    def set_upper_rule_curve(self, df):
        self._record("upper_curve", df)

    def set_cost_level(self, df):
        self._record("cost_level", df)

    def set_cost_injection(self, df):
        self._record("cost_injection", df)

    def set_cost_withdrawal(self, df):
        self._record("cost_withdrawal", df)

    def set_cost_variation_injection(self, df):
        self._record("cost_variation_injection", df)

    def set_cost_variation_withdrawal(self, df):
        self._record("cost_variation_withdrawal", df)

    def create_constraints(self, constraints):
        for constraint in constraints:
            self.constraints[constraint.name] = constraint

    def set_constraint_term(self, constraint_id, matrix):
        self.constraint_terms[constraint_id] = matrix


ALL_COST_CALLS = {
    "cost_level",
    "cost_injection",
    "cost_withdrawal",
    "cost_variation_injection",
    "cost_variation_withdrawal",
}

DEFAULT_COST_VALUES = {
    "cost_level": -0.000001,
    "cost_injection": 0.0,
    "cost_withdrawal": 0.0,
    "cost_variation_injection": 0.0,
    "cost_variation_withdrawal": 0.0,
}


def assert_default_costs(calls, names=ALL_COST_CALLS):
    for name in names:
        assert calls[name].shape == (8760, 1)
        assert (calls[name].to_numpy() == DEFAULT_COST_VALUES[name]).all()


@pytest.fixture
def storage_for_test():
    return StorageForTest()


class AreaForTest:
    def __init__(self, storage_factory):
        self.created = []
        self.last_storage = None
        self.storage_factory = storage_factory

    def create_st_storage(self, name, properties):
        self.last_storage = self.storage_factory()
        self.created.append((name, properties))
        return self.last_storage


@pytest.fixture
def area():
    return AreaForTest(lambda: StorageForTest())


def test_generate_sts_clusters_basic(area):
    sts_data = {
        "cluster1": {
            "properties": {
                "enabled": True,
                "group": "battery",
                "reservoir_capacity": 100,
            },
            "series": [],
        }
    }

    generate_sts_clusters(area, sts_data)

    assert len(area.created) == 1
    name, props = area.created[0]
    assert name == "cluster1"
    assert props.enabled is True
    assert props.group == "battery"
    assert props.reservoir_capacity == 100


def test_generate_sts_clusters_empty_series_gets_default_matrices(area):
    generate_sts_clusters(area, {"cluster1": {"properties": {}, "series": []}})

    calls = area.last_storage.calls
    expected_values = {
        "Pmax_injection": 1.0,
        "Pmax_soutirage": 1.0,
        "lower_curve": 0.0,
        "upper_curve": 1.0,
        "inflows": 0.0,
        "cost_level": -0.000001,
        "cost_injection": 0.0,
        "cost_withdrawal": 0.0,
        "cost_variation_injection": 0.0,
        "cost_variation_withdrawal": 0.0,
    }

    assert set(calls) == set(expected_values)
    for matrix_name, value in expected_values.items():
        assert calls[matrix_name].shape == (8760, 1)
        assert (calls[matrix_name].to_numpy() == value).all()


def test_generate_sts_clusters_matrices(tmp_path, monkeypatch, area):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )

    # Simulate realistic data with 8760 rows and 2 columns (N for inflows)
    df = pd.DataFrame(
        {"time": range(8760), "TS1": [float(i) for i in range(8760)], "TS2": [float(-i) for i in range(8760)]}
    )

    filenames = [
        "inflows.xlsx.uuid1.arrow",
        "lower_curve.xlsx.uuid2.arrow",
        "Pmax_injection.xlsx.uuid3.arrow",
        "Pmax_soutirage.xlsx.uuid4.arrow",
        "upper_curve.xlsx.uuid5.arrow",
        "unknown.xlsx.uuid6.arrow",
    ]

    for name in filenames:
        df.to_feather(tmp_path / name)

    sts_data = {"cluster1": {"properties": {}, "series": filenames}}

    generate_sts_clusters(area, sts_data)

    storage = area.last_storage
    expected_df = df.iloc[:, [1]]

    assert storage.calls["inflows"].shape == (8760, 2)
    assert storage.calls["inflows"].equals(df.iloc[:, 1:])
    assert storage.calls["lower_curve"].equals(expected_df)
    assert storage.calls["Pmax_injection"].equals(expected_df)
    assert storage.calls["Pmax_soutirage"].equals(expected_df)
    assert storage.calls["upper_curve"].equals(expected_df)

    # unknown prefix ignored
    assert (
        set(storage.calls)
        == {"inflows", "lower_curve", "Pmax_injection", "Pmax_soutirage", "upper_curve"} | ALL_COST_CALLS
    )
    assert_default_costs(storage.calls)


def test_generate_sts_clusters_does_not_replace_provided_matrix_with_defaults(tmp_path, monkeypatch, area):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    matrix = pd.DataFrame({"date": [0, 1], "TS": [22.0, 23.0]})
    matrix.to_feather(tmp_path / "Pmax_injection.xlsx.uuid.arrow")

    generate_sts_clusters(
        area,
        {"cluster1": {"properties": {}, "series": ["Pmax_injection.xlsx.uuid.arrow"]}},
    )

    assert set(area.last_storage.calls) == {"Pmax_injection"} | ALL_COST_CALLS
    assert area.last_storage.calls["Pmax_injection"].equals(matrix[["TS"]])
    assert_default_costs(area.last_storage.calls)


def test_generate_sts_clusters_supports_nested_series_payload(tmp_path, monkeypatch, area):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )

    df = pd.DataFrame({"time": range(2), "TS1": [10.0, 20.0]})
    df.to_feather(tmp_path / "inflows.xlsx.uuid.arrow")

    sts_data = {
        "cluster1": {
            "properties": {},
            "series": {"series": ["inflows.xlsx.uuid.arrow"]},
        }
    }

    generate_sts_clusters(area, sts_data)

    storage = area.last_storage
    assert storage.calls["inflows"].equals(df.iloc[:, [1]])


def test_generate_sts_clusters_invalid_series_payload_raises(area):
    sts_data = {
        "cluster1": {
            "properties": {},
            "series": "inflows.xlsx.uuid.arrow",
        }
    }

    with pytest.raises(ValueError) as exc:
        generate_sts_clusters(area, sts_data)

    assert "Invalid STS series payload" in str(exc.value)
    assert "cluster1" in str(exc.value)


def test_generate_sts_clusters_creates_additional_constraints_from_rhs_series(tmp_path, monkeypatch, area):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )

    rhs_v1g = pd.DataFrame({"time": [0, 1], "TS1": [12.0, 13.0]})
    rhs_v2g = pd.DataFrame({"time": [0, 1], "TS1": [22.0, 23.0]})
    rhs_v1g.to_feather(tmp_path / "daily_min_v1g_fr.csv.uuid.arrow")
    rhs_v2g.to_feather(tmp_path / "daily_min_v2g_fr.csv.uuid.arrow")

    sts_data = {
        "cluster1": {
            "properties": {},
            "series": [],
            "constraintParameters": {
                "daily_min_v1g_fr": {
                    "variable": "injection",
                    "operator": "greater",
                    "enabled": "true",
                    "hours": [[1, 2, 3], [4, 5, 6]],
                },
                "daily_min_v2g_fr": {
                    "variable": "withdrawal",
                    "operator": "less",
                    "enabled": False,
                    "hours": [[7, 8, 9]],
                },
            },
            # Intentionally inverted order to validate name-based matching.
            "stsConstraintsSeriesList": [
                "daily_min_v2g_fr.csv.uuid.arrow",
                "daily_min_v1g_fr.csv.uuid.arrow",
            ],
        }
    }

    generate_sts_clusters(area, sts_data)

    storage = area.last_storage
    assert set(storage.constraints.keys()) == {"daily_min_v1g_fr", "daily_min_v2g_fr"}
    assert storage.constraints["daily_min_v1g_fr"].variable == AdditionalConstraintVariable.INJECTION
    assert storage.constraints["daily_min_v1g_fr"].operator == AdditionalConstraintOperator.GREATER
    assert storage.constraints["daily_min_v1g_fr"].enabled is True
    assert storage.constraints["daily_min_v1g_fr"].occurrences[0].hours == [1, 2, 3]

    assert storage.constraints["daily_min_v2g_fr"].variable == AdditionalConstraintVariable.WITHDRAWAL
    assert storage.constraints["daily_min_v2g_fr"].operator == AdditionalConstraintOperator.LESS
    assert storage.constraints["daily_min_v2g_fr"].enabled is False
    assert storage.constraint_terms["daily_min_v1g_fr"].equals(rhs_v1g.iloc[:, [1]])
    assert storage.constraint_terms["daily_min_v2g_fr"].equals(rhs_v2g.iloc[:, [1]])


def test_generate_sts_clusters_missing_constraint_rhs_file_raises(tmp_path, monkeypatch, area):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )

    sts_data = {
        "cluster1": {
            "properties": {},
            "series": [],
            "constraintParameters": {
                "daily_min_v1g_fr": {
                    "variable": "injection",
                    "operator": "greater",
                    "enabled": "true",
                    "hours": [[1, 2, 3]],
                }
            },
            "stsConstraintsSeriesList": [],
        }
    }

    with pytest.raises(FileNotFoundError) as exc:
        generate_sts_clusters(area, sts_data)

    assert "No RHS series found" in str(exc.value)


def test_generate_sts_clusters_missing_file_raises(tmp_path, monkeypatch, area):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )

    sts_data = {
        "cluster1": {
            "properties": {},
            "series": ["inflows.xlsx.uuid1.arrow"],
        }
    }

    with pytest.raises(FileNotFoundError) as exc:
        generate_sts_clusters(area, sts_data)

    assert "STS matrix file not found" in str(exc.value)
    assert "cluster1" in str(exc.value)


def test_generate_sts_clusters_cost_matrices(tmp_path, monkeypatch, area):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    level = pd.DataFrame({"date": [0.0, 1.0], "TS": [11.0, 12.0]})
    cost = pd.DataFrame({"destockage": [21.0, 22.0], "date": [0.0, 1.0], "stockage": [31.0, 32.0]})
    variation = pd.DataFrame({"date": [0.0, 1.0], "stockage": [41.0, 42.0], "destockage": [51.0, 52.0]})
    files = {
        "level_cost.xlsx.level.arrow": level,
        "cost.xlsx.cost.arrow": cost,
        "variation_cost.xlsx.variation.arrow": variation,
    }
    for filename, df in files.items():
        df.to_feather(tmp_path / filename)

    used_files = set()
    generate_sts_clusters(
        area,
        {"cluster1": {"properties": {}, "series": {"series": list(files)}}},
        used_files,
    )

    assert area.last_storage.calls["cost_level"].equals(level[["TS"]])
    assert area.last_storage.calls["cost_injection"].equals(cost[["stockage"]])
    assert area.last_storage.calls["cost_withdrawal"].equals(cost[["destockage"]])
    assert area.last_storage.calls["cost_variation_injection"].equals(variation[["stockage"]])
    assert area.last_storage.calls["cost_variation_withdrawal"].equals(variation[["destockage"]])
    assert used_files == {(tmp_path / filename).resolve() for filename in files}


@pytest.mark.parametrize("prefix", ["cost", "variation_cost"])
@pytest.mark.parametrize(
    "columns, missing",
    [
        ({"date": [0]}, "stockage, destockage"),
        ({"stockage": [1]}, "destockage"),
        ({"destockage": [1]}, "stockage"),
    ],
)
def test_generate_sts_clusters_missing_cost_columns_raises(tmp_path, monkeypatch, area, prefix, columns, missing):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    filename = f"{prefix}.xlsx.uuid.arrow"
    pd.DataFrame(columns).to_feather(tmp_path / filename)

    with pytest.raises(ValueError) as exc:
        generate_sts_clusters(area, {"cluster1": {"properties": {}, "series": [filename]}})

    assert "cluster1" in str(exc.value)
    assert filename in str(exc.value)
    assert missing in str(exc.value)
    assert area.last_storage.calls == {}


@pytest.mark.parametrize(
    "prefix, columns, expected",
    [
        ("level_cost", {"date": [0], "TS": [1]}, {"cost_level"}),
        ("cost", {"stockage": [1], "destockage": [2]}, {"cost_injection", "cost_withdrawal"}),
        (
            "variation_cost",
            {"stockage": [1], "destockage": [2]},
            {"cost_variation_injection", "cost_variation_withdrawal"},
        ),
    ],
)
def test_generate_sts_clusters_accepts_individual_cost_series(tmp_path, monkeypatch, area, prefix, columns, expected):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    filename = f"{prefix}.xlsx.uuid.arrow"
    pd.DataFrame(columns).to_feather(tmp_path / filename)

    generate_sts_clusters(area, {"cluster1": {"properties": {}, "series": [filename]}})

    calls = area.last_storage.calls
    assert expected <= set(calls)
    assert set(calls) == ALL_COST_CALLS
    assert_default_costs(calls, ALL_COST_CALLS - expected)
    df = pd.DataFrame(columns)
    if prefix == "level_cost":
        assert calls["cost_level"].equals(df[["TS"]])
    else:
        injection, withdrawal = (
            ("cost_injection", "cost_withdrawal")
            if prefix == "cost"
            else ("cost_variation_injection", "cost_variation_withdrawal")
        )
        assert calls[injection].equals(df[["stockage"]])
        assert calls[withdrawal].equals(df[["destockage"]])


def test_generate_sts_clusters_fills_default_costs_when_other_cluster_has_costs(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    storages = {}

    class MultiArea:
        def create_st_storage(self, name, properties):
            storages[name] = StorageForTest()
            return storages[name]

    cost = pd.DataFrame({"stockage": [1.0] * 8760, "destockage": [2.0] * 8760})
    cost.to_feather(tmp_path / "cost.xlsx.a.arrow")
    cost.to_feather(tmp_path / "variation_cost.xlsx.b.arrow")
    pd.DataFrame({"date": [0.0] * 8760, "TS": [3.0] * 8760}).to_feather(tmp_path / "level_cost.xlsx.c.arrow")

    generate_sts_clusters(
        MultiArea(),
        {
            "with_costs": {
                "properties": {},
                "series": ["cost.xlsx.a.arrow", "variation_cost.xlsx.b.arrow", "level_cost.xlsx.c.arrow"],
            },
            "without_costs": {"properties": {}, "series": []},
        },
    )

    assert storages["with_costs"].calls["cost_injection"].iloc[0, 0] == 1.0
    calls = storages["without_costs"].calls
    assert set(calls) == {
        "Pmax_injection",
        "Pmax_soutirage",
        "lower_curve",
        "upper_curve",
        "inflows",
        "cost_level",
        "cost_injection",
        "cost_withdrawal",
        "cost_variation_injection",
        "cost_variation_withdrawal",
    }
    for key in ("cost_injection", "cost_withdrawal", "cost_variation_injection", "cost_variation_withdrawal"):
        assert calls[key].shape == (8760, 1)
        assert (calls[key].to_numpy() == 0.0).all()
    assert calls["cost_level"].shape == (8760, 1)
    assert (calls["cost_level"].to_numpy() == -0.000001).all()


def test_generate_sts_clusters_defaults_costs_for_each_cluster_with_other_series(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    storages = {}

    class MultiArea:
        def create_st_storage(self, name, properties):
            storages[name] = StorageForTest()
            return storages[name]

    matrix = pd.DataFrame({"date": [0, 1], "TS": [2.0, 3.0]})
    filename = "inflows.xlsx.uuid.arrow"
    matrix.to_feather(tmp_path / filename)
    used_files = set()

    generate_sts_clusters(
        MultiArea(),
        {
            "with_series": {"properties": {}, "series": [filename]},
            "without_series": {"properties": {}, "series": []},
        },
        used_files,
    )

    assert set(storages["with_series"].calls) == {"inflows"} | ALL_COST_CALLS
    assert storages["with_series"].calls["inflows"].equals(matrix[["TS"]])
    for storage in storages.values():
        assert_default_costs(storage.calls)
    assert used_files == {(tmp_path / filename).resolve()}


@pytest.mark.parametrize(
    "prefix, columns",
    [
        ("cost", {"stockage": [], "destockage": []}),
        ("variation_cost", {"stockage": [], "destockage": []}),
        ("level_cost", {"date": [], "TS": []}),
    ],
)
def test_generate_sts_clusters_empty_cost_file_gets_default_matrix(tmp_path, monkeypatch, area, prefix, columns):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    filename = f"{prefix}.xlsx.uuid.arrow"
    pd.DataFrame(columns).to_feather(tmp_path / filename)

    generate_sts_clusters(area, {"cluster1": {"properties": {}, "series": [filename]}})

    calls = area.last_storage.calls
    assert set(calls) == ALL_COST_CALLS
    assert_default_costs(calls)


def test_generate_sts_clusters_skips_empty_file_but_sets_others(tmp_path, monkeypatch, area):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    pd.DataFrame({"date": [0.0, 1.0], "TS": [1.0, 2.0]}).to_feather(tmp_path / "inflows.xlsx.a.arrow")
    pd.DataFrame({"date": [], "TS": []}).to_feather(tmp_path / "upper_curve.xlsx.b.arrow")

    used_files = set()
    generate_sts_clusters(
        area,
        {"cluster1": {"properties": {}, "series": ["inflows.xlsx.a.arrow", "upper_curve.xlsx.b.arrow"]}},
        used_files,
    )

    assert set(area.last_storage.calls) == {"inflows"} | ALL_COST_CALLS
    assert_default_costs(area.last_storage.calls)
    assert (tmp_path / "upper_curve.xlsx.b.arrow").resolve() in used_files


def test_generate_sts_clusters_skips_empty_constraint_rhs(tmp_path, monkeypatch, area):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    pd.DataFrame({"time": [], "TS1": []}).to_feather(tmp_path / "daily_min.csv.uuid.arrow")

    generate_sts_clusters(
        area,
        {
            "cluster1": {
                "properties": {},
                "series": [],
                "constraintParameters": {
                    "daily_min": {
                        "variable": "injection",
                        "operator": "greater",
                        "enabled": True,
                        "hours": [[1, 2, 3]],
                    }
                },
                "stsConstraintsSeriesList": ["daily_min.csv.uuid.arrow"],
            }
        },
    )

    assert set(area.last_storage.constraints) == {"daily_min"}
    assert area.last_storage.constraint_terms == {}


@pytest.mark.parametrize(
    "filename", ["cost.xlsx.uuid.arrow", "level_cost.xlsx.uuid.arrow", "variation_cost.xlsx.uuid.arrow"]
)
def test_generate_sts_clusters_missing_cost_file_raises(tmp_path, monkeypatch, area, filename):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )

    with pytest.raises(FileNotFoundError, match="STS matrix file not found"):
        generate_sts_clusters(area, {"cluster1": {"properties": {}, "series": [filename]}})


def test_generate_sts_clusters_rejects_unsafe_cost_path(tmp_path, monkeypatch, area):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    with pytest.raises(ValueError, match="Unsafe matrix filename"):
        generate_sts_clusters(area, {"cluster1": {"properties": {}, "series": ["cost.xlsx/../cost.arrow"]}})


def test_generate_sts_clusters_cost_matrices_use_craft_matrix_names(tmp_path, monkeypatch):
    monkeypatch.setattr(
        "antares.datamanager.generator.generate_sts_clusters.settings",
        type("S", (), {"sts_ts_directory": tmp_path}),
    )
    files = {
        "level_cost.xlsx.uuid.arrow": pd.DataFrame({"date": [0], "TS": [1.0]}),
        "cost.xlsx.uuid.arrow": pd.DataFrame({"date": [0], "stockage": [2.0], "destockage": [3.0]}),
        "variation_cost.xlsx.uuid.arrow": pd.DataFrame({"date": [0], "stockage": [4.0], "destockage": [5.0]}),
    }
    for filename, df in files.items():
        df.to_feather(tmp_path / filename)
    service = MagicMock()
    storage = STStorage(service, "area", "cluster1")
    area = MagicMock()
    area.create_st_storage.return_value = storage

    generate_sts_clusters(area, {"cluster1": {"properties": {}, "series": list(files)}})

    actual = {call.args[1]: call.args[2] for call in service.set_storage_matrix.call_args_list}
    expected = {
        STStorageMatrixName.COST_LEVEL: ("level_cost.xlsx.uuid.arrow", "TS"),
        STStorageMatrixName.COST_INJECTION: ("cost.xlsx.uuid.arrow", "stockage"),
        STStorageMatrixName.COST_WITHDRAWAL: ("cost.xlsx.uuid.arrow", "destockage"),
        STStorageMatrixName.COST_VARIATION_INJECTION: ("variation_cost.xlsx.uuid.arrow", "stockage"),
        STStorageMatrixName.COST_VARIATION_WITHDRAWAL: ("variation_cost.xlsx.uuid.arrow", "destockage"),
    }
    assert set(actual) == set(expected)
    for name, (filename, column) in expected.items():
        assert actual[name].equals(files[filename][[column]])
