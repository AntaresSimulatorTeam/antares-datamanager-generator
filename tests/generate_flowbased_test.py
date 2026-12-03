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

from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

from antares.craft import (
    BindingConstraintFrequency,
    BindingConstraintOperator,
    Month,
    TransmissionCapacities,
    create_study_local,
    read_study_local,
)
from antares.craft.exceptions.exceptions import ReferencedObjectDeletionNotAllowed
from antares.craft.model.area import Area
from antares.craft.model.binding_constraint import BindingConstraint
from antares.craft.model.renewable import RenewableCluster
from antares.datamanager.exceptions.exceptions import FlowbasedGenerationError
from antares.datamanager.generator.generate_flowbased import (
    BINDING_CONSTRAINT_HOURLY_ROWS,
    SECOND_MEMBER_FILENAME,
    SUMMER_MODEL_FILENAME,
    TS_FILENAME,
    WEIGHT_FILENAME,
    WINTER_MODEL_FILENAME,
    FlowbasedFileReader,
    _build_constraint_terms,
    _delete_direct_links,
    _pad_to_binding_constraint_hourly_rows,
    _read_combined_res_series,
    _zscore_pooled,
    build_rhs_matrix,
    compute_flowbased_allocation,
    compute_id_day_types,
    create_flowbased_areas_and_links,
    generate_flowbased_binding_constraints,
    generate_restriction_ahc_constraints,
)
from antares.datamanager.models.study_data_json_model import StudyData
from antares.datamanager.utils.random_forest_reader import load_forest_model

EXPECTED_HOURS = 8760
HUB_AREAS = ("at", "be", "de", "fr", "nl")
SPLIT_FIELD = "fr_load_normalized"
# Pooled z-score of two constants centers on 0 - the fake model's split threshold is the
# z-scored midpoint, not the raw midpoint (see _single_split_pmml docstring).
SPLIT_THRESHOLD = 0.0


def test_build_rhs_matrix_maps_sparse_day_type_ids_and_preserves_labels():
    id_day_types = pd.DataFrame(
        {"climate_b": [42, 7, 42], "climate_a": [7, 42, 7]},
        index=[10, 20, 30],
    )

    rhs = build_rhs_matrix(id_day_types, {"FB001": {7: 100.0, 42: 250.0}}, "FB001")

    expected = pd.DataFrame(
        {"climate_b": [250.0, 100.0, 250.0], "climate_a": [100.0, 250.0, 100.0]},
        index=[10, 20, 30],
    )
    pd.testing.assert_frame_equal(rhs, expected)


def test_build_rhs_matrix_raises_for_missing_constraint_or_day_type():
    id_day_types = pd.DataFrame({"climate": [7, 42]})

    with pytest.raises(FlowbasedGenerationError, match="No second_member rows"):
        build_rhs_matrix(id_day_types, {}, "FB001")

    with pytest.raises(FlowbasedGenerationError, match="no matching vect_b"):
        build_rhs_matrix(id_day_types, {"FB001": {7: 100.0}}, "FB001")


def _single_split_pmml(class_low: str, class_high: str) -> str:
    """A one-tree, one-feature forest: votes `class_low` if fr_load_normalized <= 0 (z-scored), else `class_high`."""
    return f"""<?xml version="1.0"?>
<PMML version="4.4.1" xmlns="http://www.dmg.org/PMML-4_4">
 <Header copyright="Copyright (c) 1970 Placeholder" description="Fabricated sample model for flowbased tests">
  <Application name="Fake PMML Generator" version="0.0.0"/>
  <Timestamp>1970-01-01 00:00:00</Timestamp>
 </Header>
 <DataDictionary numberOfFields="2">
  <DataField name="category" optype="categorical" dataType="string">
   <Value value="{class_low}"/>
   <Value value="{class_high}"/>
  </DataField>
  <DataField name="{SPLIT_FIELD}" optype="continuous" dataType="double"/>
 </DataDictionary>
 <MiningModel modelName="sample_forest" algorithmName="randomForest" functionName="classification">
  <MiningSchema>
   <MiningField name="category" usageType="predicted" invalidValueTreatment="returnInvalid"/>
   <MiningField name="{SPLIT_FIELD}" usageType="active" invalidValueTreatment="returnInvalid"/>
  </MiningSchema>
  <Segmentation multipleModelMethod="majorityVote">
   <Segment id="1">
    <True/>
    <TreeModel modelName="sample_forest" functionName="classification" algorithmName="randomForest" splitCharacteristic="binarySplit">
     <MiningSchema>
      <MiningField name="category" usageType="predicted" invalidValueTreatment="asIs"/>
      <MiningField name="{SPLIT_FIELD}" usageType="active" invalidValueTreatment="asIs"/>
     </MiningSchema>
     <Node id="1">
      <True/>
      <Node id="2" score="{class_low}">
       <SimplePredicate field="{SPLIT_FIELD}" operator="lessOrEqual" value="{SPLIT_THRESHOLD}"/>
      </Node>
      <Node id="3" score="{class_high}">
       <SimplePredicate field="{SPLIT_FIELD}" operator="greaterThan" value="{SPLIT_THRESHOLD}"/>
      </Node>
     </Node>
    </TreeModel>
   </Segment>
  </Segmentation>
 </MiningModel>
</PMML>
"""


def _two_column_series(low_value: float, high_value: float) -> pd.DataFrame:
    """Column 0 is always `low_value`, column 1 is always `high_value`, over 8760 rows."""
    return pd.DataFrame({0: [low_value] * EXPECTED_HOURS, 1: [high_value] * EXPECTED_HOURS})


def _make_renewable_cluster(group: str, factor_df: pd.DataFrame, enabled_capacity: float) -> MagicMock:
    cluster = MagicMock(spec=RenewableCluster)
    cluster.get_timeseries.return_value = factor_df
    cluster.properties = MagicMock(group=group, enabled_capacity=enabled_capacity)
    return cluster


def _make_area(area_id: str, load_df: pd.DataFrame, renewables: list[MagicMock], ror_df: pd.DataFrame) -> MagicMock:
    area = MagicMock(spec=Area)
    area.id = area_id
    area.get_load_matrix.return_value = load_df
    area.get_renewables.return_value = {f"cluster{i}": cluster for i, cluster in enumerate(renewables)}
    area.hydro.get_ror_series.return_value = ror_df
    return area


@pytest.fixture
def flowbased_fixture(tmp_path: Path) -> dict:
    flowbased_root = tmp_path / "flowbased"
    trajectory_dir = flowbased_root / "model_2024"
    trajectory_dir.mkdir(parents=True)

    areas: dict[str, MagicMock] = {
        "ch": MagicMock(),
        "itn": MagicMock(),
    }
    for area in HUB_AREAS:
        load_low, load_high = (10.0, 90.0) if area == "fr" else (1.0, 1.5)
        load_df = _two_column_series(load_low, load_high)
        wind_cluster = _make_renewable_cluster("Wind Onshore", _two_column_series(0.3, 0.35), enabled_capacity=100.0)
        solar_cluster = _make_renewable_cluster("Solar PV", _two_column_series(0.4, 0.45), enabled_capacity=100.0)
        ror_df = _two_column_series(5.0, 6.0)
        areas[area] = _make_area(area, load_df, [wind_cluster, solar_cluster], ror_df)

    study = MagicMock()
    study.get_areas.return_value = areas
    constraints = {}
    for name in ("FB001", "FB002"):
        constraint = MagicMock(spec=BindingConstraint)
        constraint.name = name
        constraints[name.lower()] = constraint
    study.get_binding_constraints.return_value = constraints

    (trajectory_dir / SUMMER_MODEL_FILENAME).write_text(_single_split_pmml("summer1", "summer2"))
    (trajectory_dir / WINTER_MODEL_FILENAME).write_text(_single_split_pmml("winter1", "winter2"))
    (trajectory_dir / WEIGHT_FILENAME).write_text("Name fr.zz_flowbased ch.fr\nFB001 -1.0 1.0\nFB002 0.5 -0.5\n")
    (trajectory_dir / SECOND_MEMBER_FILENAME).write_text(
        "Id_Day Id_Hour Name vect_b\n"
        # Wrong values at other Id_hour values: if the
        # code ever stops filtering on Id_hour == 16, these would fail
        "1 1 FB001 -999.0\n"
        "2 1 FB001 -999.0\n"
        "3 1 FB001 -999.0\n"
        "4 1 FB001 -999.0\n"
        "1 16 FB001 10.0\n"
        "2 16 FB001 20.0\n"
        "3 16 FB001 30.0\n"
        "4 16 FB001 40.0\n"
        "1 16 FB002 100.0\n"
        "2 16 FB002 200.0\n"
        "3 16 FB002 300.0\n"
        "4 16 FB002 400.0\n"
    )

    # 1 en-tête + 8760 lignes de données
    header = "Date 1 2\n"
    rows = "\n".join(f"{i} 3 4" for i in range(1, 8761))
    (trajectory_dir / TS_FILENAME).write_text(header + rows + "\n")

    study_data = StudyData(name="test-study")
    flowbased_data = {
        "recalculate_ts": True,
        "ts_path": "flowbased/model_2024",  # real payloads carry this "flowbased/" prefix, must be stripped
        "type_days": [
            {"clustering": "winter1", "id_type_day": 1, "class_day": "winterWd"},
            {"clustering": "winter2", "id_type_day": 2, "class_day": "winterWd"},
            {"clustering": "summer1", "id_type_day": 3, "class_day": "summerWd"},
            {"clustering": "summer2", "id_type_day": 4, "class_day": "summerWd"},
        ],
        "virtual_nodes": ["zz_flowbased"],
    }

    return {
        "study": study,
        "study_data": study_data,
        "flowbased_data": flowbased_data,
        "flowbased_root": flowbased_root,
    }


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_flowbased_binding_constraints_builds_expected_rhs(mock_settings, flowbased_fixture):
    mock_settings.flowbased_directory = flowbased_fixture["flowbased_root"]

    study = flowbased_fixture["study"]
    used_files: set[Path] = set()

    allocation = generate_flowbased_binding_constraints(
        study,
        flowbased_fixture["flowbased_data"],
        Month.JULY,
        1,
        used_files,
    )

    assert allocation is not None
    assert allocation.clusters.shape == (EXPECTED_HOURS, 2)
    assert allocation.clusters.iloc[0].tolist() == ["summer1", "summer2"]
    assert allocation.clusters.iloc[3000].tolist() == ["winter1", "winter2"]
    assert allocation.id_day_types.iloc[0].tolist() == [3, 4]
    assert allocation.id_day_types.iloc[3000].tolist() == [1, 2]

    study.create_binding_constraint.assert_not_called()
    study.create_multiple_binding_constraints.assert_called_once()
    calls_by_name = study.create_multiple_binding_constraints.call_args.args[0]
    assert set(calls_by_name) == {"FB001", "FB002"}

    properties, terms = calls_by_name["FB001"]
    assert properties.time_step == BindingConstraintFrequency.HOURLY
    assert properties.operator == BindingConstraintOperator.LESS
    assert properties.group == "flowbased-fb2"

    terms_by_link = {(t.data.area1, t.data.area2): t.weight for t in terms}
    assert terms_by_link == {("fr", "zz_flowbased"): -1.0, ("ch", "fr"): 1.0}

    rhs = study.get_binding_constraints.return_value["fb001"].set_less_term.call_args.args[0]
    # Winter day (hour 0, day 1): column 0 -> idDayType 3 -> vect_b 30, column 1 -> idDayType 4 -> vect_b 40
    assert rhs.iloc[0, 0] == 30.0
    assert rhs.iloc[0, 1] == 40.0
    # Summer day (hour 3000, day ~126): column 0 -> idDayType 3 -> vect_b 30, column 1 -> idDayType 4 -> vect_b 40
    assert rhs.iloc[3000, 0] == 10.0
    assert rhs.iloc[3000, 1] == 20.0
    # Winter day again (hour 8759, day 365)
    assert rhs.iloc[8759, 0] == 30.0
    assert rhs.iloc[8759, 1] == 40.0
    # BC matrix is always 8784 rows hourly, extra rows are 0
    assert rhs.shape == (BINDING_CONSTRAINT_HOURLY_ROWS, 2)
    assert (rhs.iloc[EXPECTED_HOURS:BINDING_CONSTRAINT_HOURLY_ROWS] == 0.0).all(axis=None)

    fb002_rhs = study.get_binding_constraints.return_value["fb002"].set_less_term.call_args.args[0]
    assert fb002_rhs.iloc[0, 0] == 300.0
    assert fb002_rhs.iloc[3000, 1] == 200.0
    assert fb002_rhs.shape == (BINDING_CONSTRAINT_HOURLY_ROWS, 2)


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_flowbased_read_binding_constraints_builds_expected_rhs(mock_settings, flowbased_fixture):
    mock_settings.flowbased_directory = flowbased_fixture["flowbased_root"]

    study = flowbased_fixture["study"]
    used_files: set[Path] = set()

    flowbased_data = {
        "recalculate_ts": False,
        "ts_path": "flowbased/model_2024",
        "virtual_nodes": ["zz_flowbased"],
    }

    generate_flowbased_binding_constraints(
        study,
        flowbased_data,
        Month.JULY,
        1,
        used_files,
    )

    study.create_binding_constraint.assert_not_called()
    study.create_multiple_binding_constraints.assert_called_once()
    calls_by_name = study.create_multiple_binding_constraints.call_args.args[0]
    assert set(calls_by_name) == {"FB001", "FB002"}

    properties, terms = calls_by_name["FB001"]
    assert properties.time_step == BindingConstraintFrequency.HOURLY
    assert properties.operator == BindingConstraintOperator.LESS
    assert properties.group == "flowbased-fb2"

    terms_by_link = {(t.data.area1, t.data.area2): t.weight for t in terms}
    assert terms_by_link == {("fr", "zz_flowbased"): -1.0, ("ch", "fr"): 1.0}

    rhs = study.get_binding_constraints.return_value["fb001"].set_less_term.call_args.args[0]
    assert rhs.iloc[0, 0] == 30.0
    assert rhs.iloc[0, 1] == 40.0
    assert rhs.iloc[1, 0] == 30.0
    assert rhs.iloc[1, 1] == 40.0

    fb002_rhs = study.get_binding_constraints.return_value["fb002"].set_less_term.call_args.args[0]
    assert fb002_rhs.iloc[0, 0] == 300.0
    assert fb002_rhs.iloc[1, 1] == 400.0


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_flowbased_read_persists_100_constraints_in_one_batch(mock_settings, flowbased_fixture, tmp_path):
    mock_settings.flowbased_directory = flowbased_fixture["flowbased_root"]
    trajectory_dir = flowbased_fixture["flowbased_root"] / "model_2024"
    names = [f"FB{i:03d}" for i in range(1, 101)]
    (trajectory_dir / WEIGHT_FILENAME).write_text(
        "Name FR.zz_FlowBased CH.FR\n" + "".join(f"{name} -1.0 1.0\n" for name in names)
    )
    (trajectory_dir / SECOND_MEMBER_FILENAME).write_text(
        "Id_Day Id_Hour Name vect_b\n"
        + "".join(f"{day} 16 {name} {number * day}.0\n" for number, name in enumerate(names, 1) for day in (3, 4))
    )
    study = create_study_local("flowbased-batch", "9.2", tmp_path)
    for name in ("FR", "CH", "ZZ_FLOWBASED"):
        study.create_area(area_name=name)
    study.create_link(area_from="fr", area_to="zz_flowbased")
    study.create_link(area_from="ch", area_to="fr")

    with (
        patch.object(
            study, "create_multiple_binding_constraints", wraps=study.create_multiple_binding_constraints
        ) as bulk,
        patch.object(study, "create_binding_constraint", wraps=study.create_binding_constraint) as single,
    ):
        generate_flowbased_binding_constraints(
            study,
            {"recalculate_ts": False, "ts_path": "flowbased/model_2024", "virtual_nodes": ["ZZ_FLOWBASED"]},
            Month.JULY,
            1,
            set(),
        )
        bulk.assert_called_once()
        assert len(bulk.call_args.args[0]) == 100
        single.assert_not_called()

    reloaded = read_study_local(tmp_path / "flowbased-batch")
    constraints = {constraint.name: constraint for constraint in reloaded.get_binding_constraints().values()}
    assert set(constraints) == set(names)
    for number, name in enumerate(names, 1):
        constraint = constraints[name]
        assert constraint.properties.group == "flowbased-fb2"
        assert constraint.properties.operator == BindingConstraintOperator.LESS
        assert {(term.data.area1, term.data.area2): term.weight for term in constraint.get_terms().values()} == {
            ("fr", "zz_flowbased"): -1.0,
            ("ch", "fr"): 1.0,
        }
        rhs = constraint.get_less_term_matrix()
        assert rhs.shape == (BINDING_CONSTRAINT_HOURLY_ROWS, 2)
        assert (rhs.iloc[:EXPECTED_HOURS, 0] == number * 3).all()
        assert (rhs.iloc[:EXPECTED_HOURS, 1] == number * 4).all()
        assert (rhs.iloc[EXPECTED_HOURS:] == 0).all(axis=None)


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_flowbased_batch_failure_does_not_write_rhs_or_scenarios(mock_settings, flowbased_fixture):
    mock_settings.flowbased_directory = flowbased_fixture["flowbased_root"]
    study = flowbased_fixture["study"]
    study.create_multiple_binding_constraints.side_effect = RuntimeError("Batch creation failed")

    with pytest.raises(RuntimeError, match="Batch creation failed"):
        generate_flowbased_binding_constraints(study, flowbased_fixture["flowbased_data"], Month.JULY, 1, set())

    study.get_binding_constraints.assert_not_called()
    study.get_scenario_builder.assert_not_called()
    study.set_scenario_builder.assert_not_called()


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_flowbased_binding_constraints_wires_scenario_builder(mock_settings, flowbased_fixture):
    mock_settings.flowbased_directory = flowbased_fixture["flowbased_root"]

    study = flowbased_fixture["study"]
    used_files: set[Path] = set()

    generate_flowbased_binding_constraints(
        study,
        flowbased_fixture["flowbased_data"],
        Month.JULY,
        5,
        used_files,
    )

    group_matrix = study.get_scenario_builder.return_value.binding_constraint.get_group.return_value
    study.get_scenario_builder.return_value.binding_constraint.get_group.assert_called_once_with("flowbased-fb2")
    # nb_years=5, n_columns=2 -> [(0 % 2) + 1, (1 % 2) + 1, (2 % 2) + 1, (3 % 2) + 1, (4 % 2) + 1]
    group_matrix.set_new_scenario.assert_called_once_with([1, 2, 1, 2, 1])
    study.set_scenario_builder.assert_called_once_with(study.get_scenario_builder.return_value)


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_flowbased_binding_constraints_tracks_used_files(mock_settings, flowbased_fixture):
    mock_settings.flowbased_directory = flowbased_fixture["flowbased_root"]

    study = flowbased_fixture["study"]
    used_files: set[Path] = set()
    restriction_series = flowbased_fixture["flowbased_root"] / "restriction_ahc" / "ts" / "ts10GW.txt"
    restriction_series.parent.mkdir(parents=True)
    restriction_series.write_text("10000\n" * EXPECTED_HOURS)
    flowbased_data = dict(flowbased_fixture["flowbased_data"])
    flowbased_data["restriction_ahc_constraints"] = [
        {
            "name": "restriction_ahc",
            "enabled": True,
            "type": "hourly",
            "operator": "less",
            "links": [{"name": "ch-fr", "weight": 1}, {"name": "fr-itn", "weight": -1}],
            "series": "/restriction_ahc/ts/ts10GW.txt",
        }
    ]
    study_areas = dict(study.get_areas.return_value)
    study_areas["ch"].name = "CH"
    study_areas["fr"].name = "FR"
    study_areas["itn"].name = "ITN"
    study.get_areas.return_value = study_areas

    generate_flowbased_binding_constraints(
        study,
        flowbased_data,
        Month.JULY,
        1,
        used_files,
    )

    trajectory_dir = flowbased_fixture["flowbased_root"] / "model_2024"
    assert trajectory_dir / SUMMER_MODEL_FILENAME in used_files
    assert trajectory_dir / WINTER_MODEL_FILENAME in used_files
    assert trajectory_dir / WEIGHT_FILENAME in used_files
    assert trajectory_dir / SECOND_MEMBER_FILENAME in used_files
    assert restriction_series in used_files
    binding_constraint_names = {call.kwargs["name"] for call in study.create_binding_constraint.call_args_list}
    assert binding_constraint_names == {"restriction_ahc"}
    assert set(study.create_multiple_binding_constraints.call_args.args[0]) == {"FB001", "FB002"}


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_restriction_ahc_constraints_uses_series_and_json_weights(mock_settings, tmp_path: Path):
    mock_settings.flowbased_directory = tmp_path
    series_path = tmp_path / "Porygon_CNEC_interne_2027" / "2027" / "restriction_ahc" / "ts" / "ts10GW.txt"
    series_path.parent.mkdir(parents=True)
    series_path.write_text("10000\n" * EXPECTED_HOURS)
    study = MagicMock()
    study.get_areas.return_value = {
        "ch": MagicMock(),
        "fr": MagicMock(),
        "itn": MagicMock(),
        "zz_flowbased": MagicMock(),
    }
    study.get_areas.return_value["ch"].name = "CH"
    study.get_areas.return_value["fr"].name = "FR"
    study.get_areas.return_value["itn"].name = "ITN"
    study.get_areas.return_value["zz_flowbased"].name = "zz_flowbased"
    used_files: set[Path] = set()
    flowbased_data = {
        "restriction_ahc_constraints": [
            {
                "name": "restriction_ahc",
                "enabled": True,
                "type": "hourly",
                "operator": "less",
                "links": [
                    {"name": "ch-fr", "weight": 1},
                    {"name": "fr-itn", "weight": -1},
                    {"name": "fr-zz_flowbased", "weight": 1},
                ],
                "series": "/Porygon_CNEC_interne_2027/2027/restriction_ahc/ts/ts10GW.txt",
            }
        ]
    }

    generate_restriction_ahc_constraints(study, flowbased_data, 3, used_files)

    kwargs = study.create_binding_constraint.call_args.kwargs
    assert kwargs["name"] == "restriction_ahc"
    assert kwargs["properties"].enabled is True
    assert kwargs["properties"].time_step == BindingConstraintFrequency.HOURLY
    assert kwargs["properties"].operator == BindingConstraintOperator.LESS
    assert kwargs["properties"].group == "flowbased-restriction_ahc"
    assert [(term.data.area1, term.data.area2, term.weight) for term in kwargs["terms"]] == [
        ("ch", "fr", 1.0),
        ("fr", "itn", -1.0),
        ("fr", "zz_flowbased", 1.0),
    ]
    rhs = kwargs["less_term_matrix"]
    assert rhs.shape == (BINDING_CONSTRAINT_HOURLY_ROWS, 1)
    assert (rhs.iloc[:EXPECTED_HOURS, 0] == 10000).all()
    assert (rhs.iloc[EXPECTED_HOURS:, 0] == 0).all()
    scenario_group = study.get_scenario_builder.return_value.binding_constraint.get_group.return_value
    scenario_group.set_new_scenario.assert_called_once_with([1, 1, 1])
    assert series_path in used_files


@patch("antares.datamanager.generator.generate_flowbased.settings")
@pytest.mark.parametrize("weight", [-2.5, 0, 3])
def test_generate_restriction_ahc_constraints_accepts_links_without_fr(mock_settings, tmp_path: Path, weight):
    mock_settings.flowbased_directory = tmp_path
    series_path = tmp_path / "rhs.txt"
    series_path.write_text("10000\n" * EXPECTED_HOURS)
    flowbased_data = {
        "restriction_ahc_constraints": [
            {
                "name": "restriction_ahc",
                "enabled": True,
                "type": "hourly",
                "operator": "less",
                "links": [{"name": "de-nl", "weight": weight}],
                "series": "rhs.txt",
            }
        ]
    }
    study = MagicMock()
    study.get_areas.return_value = {"de": MagicMock(), "nl": MagicMock()}
    study.get_areas.return_value["de"].name = "DE"
    study.get_areas.return_value["nl"].name = "NL"

    generate_restriction_ahc_constraints(study, flowbased_data, 1, set())

    term = study.create_binding_constraint.call_args.kwargs["terms"][0]
    assert (term.data.area1, term.data.area2, term.weight) == ("de", "nl", weight)


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_restriction_ahc_constraints_persists_area_ids(mock_settings, tmp_path):
    mock_settings.flowbased_directory = tmp_path
    pd.DataFrame([10000.0] * EXPECTED_HOURS).to_csv(tmp_path / "rhs.txt", header=False, index=False)
    study = create_study_local("restriction-ids", "9.2", tmp_path)
    study.create_area(area_name="FR!West")
    study.create_area(area_name="CH")
    study.create_link(area_from="CH", area_to="FR!West")
    data = {
        "restriction_ahc_constraints": [
            {
                "name": "restriction_ahc",
                "enabled": True,
                "type": "hourly",
                "operator": "less",
                "links": [{"name": "CH-Fr!West", "weight": -2.5}],
                "series": "rhs.txt",
            }
        ]
    }

    generate_restriction_ahc_constraints(study, data, 1, set())

    reloaded = read_study_local(tmp_path / "restriction-ids")
    constraint = next(iter(reloaded.get_binding_constraints().values()))
    assert constraint.name == "restriction_ahc"
    term = next(iter(constraint.get_terms().values()))
    assert (term.data.area1, term.data.area2, term.weight) == ("ch", "fr west", -2.5)
    assert constraint.properties.group == "flowbased-restriction_ahc"
    rhs = constraint.get_less_term_matrix()
    assert rhs.shape == (BINDING_CONSTRAINT_HOURLY_ROWS, 1)
    assert (rhs.iloc[:EXPECTED_HOURS, 0] == 10000).all()
    assert (rhs.iloc[EXPECTED_HOURS:, 0] == 0).all()


@pytest.mark.parametrize("operator", list(BindingConstraintOperator))
@pytest.mark.parametrize(
    ("frequency", "rows", "output_rows"),
    [
        ("hourly", 8760, 8784),
        ("hourly", 8784, 8784),
        ("daily", 366, 366),
        ("weekly", 366, 366),
    ],
)
@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_restriction_ahc_constraints_respects_frequency(
    mock_settings, tmp_path: Path, frequency, rows, output_rows, operator
):
    mock_settings.flowbased_directory = tmp_path
    series_path = tmp_path / "rhs.txt"
    expected = pd.DataFrame({0: range(1, rows + 1)})
    expected.to_csv(series_path, header=False, index=False)
    study = MagicMock()
    study.get_areas.return_value = {"fr": MagicMock(), "ch": MagicMock()}
    study.get_areas.return_value["fr"].name = "FR"
    study.get_areas.return_value["ch"].name = "CH"
    used_files: set[Path] = set()
    flowbased_data = {
        "restriction_ahc_constraints": [
            {
                "name": "restriction_ahc",
                "enabled": True,
                "type": frequency,
                "operator": operator.value,
                "links": [{"name": "fr-ch", "weight": -1}],
                "series": "rhs.txt",
            }
        ]
    }

    generate_restriction_ahc_constraints(study, flowbased_data, 2, used_files)

    study.create_binding_constraint.assert_called_once()
    kwargs = study.create_binding_constraint.call_args.kwargs
    assert kwargs["properties"].time_step == BindingConstraintFrequency(frequency)
    assert kwargs["properties"].operator == operator
    matrix_keys = {
        BindingConstraintOperator.LESS: {"less_term_matrix"},
        BindingConstraintOperator.GREATER: {"greater_term_matrix"},
        BindingConstraintOperator.EQUAL: {"equal_term_matrix"},
        BindingConstraintOperator.BOTH: {"less_term_matrix", "greater_term_matrix"},
    }[operator]
    assert {key for key in kwargs if key.endswith("_matrix")} == matrix_keys
    for key in matrix_keys:
        rhs = kwargs[key]
        assert rhs.shape == (output_rows, 1)
        pd.testing.assert_frame_equal(rhs.iloc[:rows], expected, check_dtype=False)
        assert (rhs.iloc[rows:] == 0).all(axis=None)
    assert used_files == {series_path}
    scenario_group = study.get_scenario_builder.return_value.binding_constraint.get_group.return_value
    scenario_group.set_new_scenario.assert_called_once_with([1, 1])


@pytest.mark.parametrize(
    ("frequency", "rows", "expected_rows"),
    [("hourly", 366, "8760 or 8784")]
    + [(frequency, rows, "366") for frequency in ("daily", "weekly") for rows in (365, 367, 8760, 8784)],
)
@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_restriction_ahc_constraints_rejects_invalid_rhs_rows(
    mock_settings, tmp_path: Path, frequency, rows, expected_rows
):
    mock_settings.flowbased_directory = tmp_path
    (tmp_path / "rhs.txt").write_text("10000\n" * rows)
    study = MagicMock()
    study.get_areas.return_value = {"fr": MagicMock(), "ch": MagicMock()}
    study.get_areas.return_value["fr"].name = "FR"
    study.get_areas.return_value["ch"].name = "CH"
    flowbased_data = {
        "restriction_ahc_constraints": [
            {
                "name": "restriction_ahc",
                "enabled": True,
                "type": frequency,
                "operator": "equal",
                "links": [{"name": "fr-ch", "weight": 1}],
                "series": "rhs.txt",
            }
        ]
    }

    with pytest.raises(
        FlowbasedGenerationError,
        match=f"Expected {expected_rows} RHS rows for {frequency} restriction constraint 'restriction_ahc', got {rows}",
    ):
        generate_restriction_ahc_constraints(study, flowbased_data, 1, set())

    study.create_binding_constraint.assert_not_called()
    study.set_scenario_builder.assert_not_called()


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_restriction_ahc_constraints_daily_equal_roundtrip(mock_settings, tmp_path: Path):
    mock_settings.flowbased_directory = tmp_path
    expected = pd.DataFrame({0: [float(value) for value in range(1, 367)]})
    expected.to_csv(tmp_path / "ts10Gdaily.txt", header=False, index=False)
    study = create_study_local("daily-restriction", "9.2", tmp_path)
    for name in ("fr", "ch"):
        study.create_area(area_name=name)
    study.create_link(area_from="fr", area_to="ch")
    flowbased_data = {
        "restriction_ahc_constraints": [
            {
                "name": "restriction_ahc",
                "enabled": True,
                "type": "daily",
                "operator": "equal",
                "links": [{"name": "fr-ch", "weight": 1}],
                "series": "ts10Gdaily.txt",
            }
        ]
    }

    generate_restriction_ahc_constraints(study, flowbased_data, 1, set())

    reloaded = read_study_local(tmp_path / "daily-restriction")
    constraint = next(iter(reloaded.get_binding_constraints().values()))
    assert constraint.name == "restriction_ahc"
    assert constraint.properties.time_step == BindingConstraintFrequency.DAILY
    assert constraint.properties.operator == BindingConstraintOperator.EQUAL
    pd.testing.assert_frame_equal(constraint.get_equal_term_matrix(), expected)


@pytest.mark.parametrize(
    "link",
    [
        "ch-fr",
        {"name": "ch-fr"},
        {"weight": 1},
        {"name": "ch-fr", "weight": None},
        {"name": "ch-fr", "weight": True},
        {"name": "ch-fr", "weight": "1"},
        {"name": "ch-fr", "weight": float("nan")},
        {"name": "ch-fr", "weight": float("inf")},
        {"name": None, "weight": 1},
        {"name": "ch", "weight": 1},
    ],
)
def test_generate_restriction_ahc_constraints_rejects_invalid_link_weights(link):
    study = MagicMock()
    study.get_areas.return_value = {}
    flowbased_data = {
        "restriction_ahc_constraints": [
            {
                "name": "restriction_ahc",
                "enabled": True,
                "type": "hourly",
                "operator": "less",
                "links": [link],
                "series": "rhs.txt",
            }
        ]
    }

    with pytest.raises(FlowbasedGenerationError):
        generate_restriction_ahc_constraints(study, flowbased_data, 1, set())
    study.create_binding_constraint.assert_not_called()


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_restriction_ahc_constraints_updates_scenario_builder_once(mock_settings, tmp_path: Path):
    mock_settings.flowbased_directory = tmp_path
    series_path = tmp_path / "restriction_ahc" / "ts" / "ts10GW.txt"
    series_path.parent.mkdir(parents=True)
    series_path.write_text("10000\n" * EXPECTED_HOURS)
    study = MagicMock()
    study.get_areas.return_value = {"fr": MagicMock(name="FR"), "ch": MagicMock(name="CH")}
    study.get_areas.return_value["fr"].name = "FR"
    study.get_areas.return_value["ch"].name = "CH"
    entry_template = {
        "enabled": True,
        "type": "hourly",
        "operator": "less",
        "links": [{"name": "fr-ch", "weight": 1}],
        "series": "restriction_ahc/ts/ts10GW.txt",
    }
    flowbased_data = {
        "restriction_ahc_constraints": [
            {**entry_template, "name": "restriction_ahc"},
            {**entry_template, "name": "restriction_ahc_winter"},
        ]
    }

    generate_restriction_ahc_constraints(study, flowbased_data, 2, set())

    scenario_builder = study.get_scenario_builder.return_value
    study.get_scenario_builder.assert_called_once_with()
    study.set_scenario_builder.assert_called_once_with(scenario_builder)
    assert scenario_builder.binding_constraint.get_group.call_count == 2
    for group_name in ("flowbased-restriction_ahc", "flowbased-restriction_ahc_winter"):
        scenario_builder.binding_constraint.get_group.assert_any_call(group_name)
    for group_call in scenario_builder.binding_constraint.get_group.return_value.set_new_scenario.call_args_list:
        assert group_call.args == ([1, 1],)


@patch("antares.datamanager.generator.generate_flowbased.settings")
def test_generate_flowbased_binding_constraints_raises_when_ts_path_missing(mock_settings, flowbased_fixture):
    mock_settings.flowbased_directory = flowbased_fixture["flowbased_root"]

    flowbased_data = dict(flowbased_fixture["flowbased_data"])
    flowbased_data.pop("ts_path")

    with pytest.raises(FlowbasedGenerationError):
        generate_flowbased_binding_constraints(
            flowbased_fixture["study"],
            flowbased_data,
            Month.JULY,
            1,
            set(),
        )


# --- _read_combined_res_series ---


def test_read_combined_res_series_weights_by_enabled_capacity():
    onshore = _make_renewable_cluster("Wind Onshore", _two_column_series(0.5, 0.6), enabled_capacity=100.0)
    offshore = _make_renewable_cluster("Wind Offshore", _two_column_series(0.2, 0.3), enabled_capacity=50.0)
    area = _make_area("fr", _two_column_series(1.0, 1.0), [onshore, offshore], _two_column_series(1.0, 1.0))

    combined = _read_combined_res_series(area, {"Wind Onshore", "Wind Offshore"})

    # 0.5*100 + 0.2*50 = 60.0 ; 0.6*100 + 0.3*50 = 75.0
    assert combined.iloc[0, 0] == 60.0
    assert combined.iloc[0, 1] == 75.0


def test_read_combined_res_series_disabled_cluster_contributes_zero():
    onshore = _make_renewable_cluster("Wind Onshore", _two_column_series(0.5, 0.6), enabled_capacity=100.0)
    disabled_offshore = _make_renewable_cluster("Wind Offshore", _two_column_series(0.9, 0.9), enabled_capacity=0.0)
    area = _make_area("fr", _two_column_series(1.0, 1.0), [onshore, disabled_offshore], _two_column_series(1.0, 1.0))

    combined = _read_combined_res_series(area, {"Wind Onshore", "Wind Offshore"})

    assert combined.iloc[0, 0] == 50.0
    assert combined.iloc[0, 1] == 60.0


def test_read_combined_res_series_raises_when_no_matching_cluster():
    area = _make_area("fr", _two_column_series(1.0, 1.0), [], _two_column_series(1.0, 1.0))

    with pytest.raises(FlowbasedGenerationError):
        _read_combined_res_series(area, {"Wind Onshore", "Wind Offshore"})


# --- _zscore_pooled / compute_id_day_types ---


def test_zscore_pooled_matches_manual_computation():
    hourly = pd.DataFrame({0: [1.0, 2.0, 3.0], 1: [4.0, 5.0, 6.0]})

    result = _zscore_pooled(hourly)

    values = hourly.to_numpy().ravel()
    expected = (hourly - values.mean()) / values.std(ddof=1)
    pd.testing.assert_frame_equal(result, expected)


def test_zscore_pooled_returns_zeros_for_constant_series():
    hourly = pd.DataFrame({0: [5.0, 5.0], 1: [5.0, 5.0]})

    result = _zscore_pooled(hourly)

    assert (result == 0.0).all(axis=None)
    assert result.shape == hourly.shape


def test_compute_id_day_types_predicts_independently_per_hour(tmp_path):
    """
    The model must be called once per hour, not once per day with the result broadcast.
    """
    pmml_path = tmp_path / "model.pmml"
    pmml_path.write_text(_single_split_pmml("low", "high"))
    model = load_forest_model(pmml_path)

    fr_load_values = ([10.0] * 12 + [90.0] * 12) * 365
    filler_values = [1.0, 1.5] * (EXPECTED_HOURS // 2)
    hub_features = {
        area: {
            variable: pd.DataFrame({0: fr_load_values if (area == "fr" and variable == "load") else filler_values})
            for variable in ("load", "wind", "solar", "h_ror")
        }
        for area in HUB_AREAS
    }
    type_days = [
        {"clustering": "low", "id_type_day": 1, "class_day": "winterWd"},
        {"clustering": "high", "id_type_day": 2, "class_day": "winterWd"},
    ]

    id_day_types = compute_id_day_types(model, model, hub_features, type_days, Month.JANUARY)
    allocation = compute_flowbased_allocation(model, model, hub_features, type_days, Month.JANUARY)

    assert id_day_types.iloc[0, 0] != id_day_types.iloc[12, 0]
    assert id_day_types.shape == (EXPECTED_HOURS, 1)
    pd.testing.assert_frame_equal(allocation.id_day_types, id_day_types)
    assert allocation.clusters.iloc[0, 0] == "low"
    assert allocation.clusters.iloc[12, 0] == "high"


def test_pad_to_binding_constraint_hourly_rows_appends_zeros():
    matrix = pd.DataFrame({0: [1.0] * EXPECTED_HOURS, 1: [2.0] * EXPECTED_HOURS})

    padded = _pad_to_binding_constraint_hourly_rows(matrix)

    assert padded.shape == (BINDING_CONSTRAINT_HOURLY_ROWS, 2)
    # Original rows are preserved unchanged
    assert (padded.iloc[0:EXPECTED_HOURS, 0] == 1.0).all()
    assert (padded.iloc[0:EXPECTED_HOURS, 1] == 2.0).all()
    # Extra rows (the "366th day") are zero
    assert (padded.iloc[EXPECTED_HOURS:BINDING_CONSTRAINT_HOURLY_ROWS] == 0.0).all(axis=None)


def test_allocation_keeps_distinct_labels_sharing_an_id():
    features = {
        area: {variable: _two_column_series(1.0, 2.0) for variable in ("load", "wind", "solar", "h_ror")}
        for area in HUB_AREAS
    }
    labels = ["low", "high"] * (EXPECTED_HOURS // 2)
    mapping = [{"clustering": label, "id_type_day": 7} for label in ("low", "high")]
    with patch(
        "antares.datamanager.generator.generate_flowbased._predict_column_clusters", return_value=labels
    ) as predict:
        allocation = compute_flowbased_allocation(None, None, features, mapping, Month.JANUARY)

    assert predict.call_count == 2
    assert allocation.clusters.iloc[:2, 0].tolist() == ["low", "high"]
    assert (allocation.id_day_types == 7).all(axis=None)
    pd.testing.assert_index_equal(allocation.clusters.index, allocation.id_day_types.index)
    pd.testing.assert_index_equal(allocation.clusters.columns, allocation.id_day_types.columns)


def test_allocation_rejects_unmapped_cluster():
    features = {"at": {"load": _two_column_series(1.0, 2.0)}}
    with (
        patch("antares.datamanager.generator.generate_flowbased._predict_column_clusters", return_value=["unknown"]),
        pytest.raises(FlowbasedGenerationError, match="no entry"),
    ):
        compute_flowbased_allocation(None, None, features, [], Month.JANUARY)


def test_pad_to_binding_constraint_hourly_rows_raises_on_unexpected_row_count():
    matrix = pd.DataFrame({0: [1.0] * 100})

    with pytest.raises(FlowbasedGenerationError):
        _pad_to_binding_constraint_hourly_rows(matrix)


# --- create_flowbased_areas_and_links ---

ALEGRO_CAPACITY_MW = {
    "winter_HP_direct_MW": 1000,
    "summer_HP_direct_MW": 1000,
    "winter_HP_indirect_MW": 1000,
    "summer_HP_indirect_MW": 1000,
    "winter_HC_direct_MW": 1000,
    "winter_HC_indirect_MW": 1000,
    "summer_HC_direct_MW": 1000,
    "summer_HC_indirect_MW": 1000,
}


def _hub_link_entries() -> list[dict]:
    return [
        {"transmission_capacities": "INFINITE", "name": f"{area} - zz_flowbased"}
        for area in ("at", "be", "de", "fr", "nl")
    ]


def _alegro_link_entries() -> list[dict]:
    return [
        {**ALEGRO_CAPACITY_MW, "name": name, "transmission_capacities": "ENABLED"}
        for name in ("alegro1 - alegro2", "alegro2 - alegro3", "alegro3 - alegro1")
    ]


def _structural_flowbased_data() -> dict:
    return {
        "virtual_nodes": ["alegro1", "alegro2", "alegro3", "model_description_fb", "zz_flowbased"],
        "links": _hub_link_entries() + _alegro_link_entries(),
    }


def test_create_flowbased_areas_and_links_creates_virtual_areas():
    study = MagicMock()

    create_flowbased_areas_and_links(study, _structural_flowbased_data(), Month.JANUARY)

    created_areas = {call.kwargs["area_name"] for call in study.create_area.call_args_list}
    assert created_areas == {"alegro1", "alegro2", "alegro3", "model_description_fb", "zz_flowbased"}


def test_create_flowbased_areas_and_links_creates_hub_links_as_infinite():
    study = MagicMock()

    create_flowbased_areas_and_links(study, _structural_flowbased_data(), Month.JANUARY)

    hub_calls = {
        call.kwargs["area_from"]: call.kwargs["properties"]
        for call in study.create_link.call_args_list
        if call.kwargs.get("area_to") == "zz_flowbased"
    }
    assert set(hub_calls) == {"at", "be", "de", "fr", "nl"}
    for properties in hub_calls.values():
        assert properties.transmission_capacities == TransmissionCapacities.INFINITE


def test_create_flowbased_areas_and_links_transmission_capacities_is_case_insensitive():
    study = MagicMock()
    flowbased_data = _structural_flowbased_data()
    flowbased_data["links"] = [
        {"transmission_capacities": "infinite" if area == "fr" else "INFINITE", "name": f"{area} - zz_flowbased"}
        for area in ("at", "be", "de", "fr", "nl")
    ] + _alegro_link_entries()

    create_flowbased_areas_and_links(study, flowbased_data, Month.JANUARY)

    fr_call = next(call for call in study.create_link.call_args_list if call.kwargs.get("area_from") == "fr")
    assert fr_call.kwargs["properties"].transmission_capacities == TransmissionCapacities.INFINITE


def test_create_flowbased_areas_and_links_creates_alegro_links_with_capacity_matrices():
    study = MagicMock()

    create_flowbased_areas_and_links(study, _structural_flowbased_data(), Month.JANUARY)

    alegro_pairs = {
        (call.kwargs["area_from"], call.kwargs["area_to"])
        for call in study.create_link.call_args_list
        if call.kwargs.get("area_to") != "zz_flowbased"
    }
    assert alegro_pairs == {("alegro1", "alegro2"), ("alegro2", "alegro3"), ("alegro3", "alegro1")}
    assert study.create_link.return_value.set_capacity_direct.call_count == 3
    assert study.create_link.return_value.set_capacity_indirect.call_count == 3


def test_create_flowbased_areas_and_links_allows_alegro_links_with_different_capacities():
    study = MagicMock()
    flowbased_data = _structural_flowbased_data()
    flowbased_data["links"][-1] = {**flowbased_data["links"][-1], "winter_HP_direct_MW": 500}

    create_flowbased_areas_and_links(study, flowbased_data, Month.JANUARY)

    assert study.create_link.call_count == len(flowbased_data["links"])


def test_create_flowbased_areas_and_links_raises_on_unknown_transmission_capacities_value():
    study = MagicMock()
    flowbased_data = _structural_flowbased_data()
    for entry in flowbased_data["links"]:
        if entry["name"] == "fr - zz_flowbased":
            entry["transmission_capacities"] = "NOT_A_REAL_VALUE"

    with pytest.raises(FlowbasedGenerationError):
        create_flowbased_areas_and_links(study, flowbased_data, Month.JANUARY)


def test_create_flowbased_areas_and_links_raises_on_malformed_link_name():
    study = MagicMock()
    flowbased_data = _structural_flowbased_data()
    flowbased_data["links"].append({"transmission_capacities": "INFINITE", "name": "not_a_pair"})

    with pytest.raises(FlowbasedGenerationError):
        create_flowbased_areas_and_links(study, flowbased_data, Month.JANUARY)


def _fake_link(link_id: str) -> MagicMock:
    link = MagicMock()
    link.id = link_id
    return link


def test_create_flowbased_areas_and_links_deletes_hub_pairs_and_skips_the_rest():
    # be-fr is a flowbased pair and exists -> deleted
    # fr-itn is not flowbased -> not deleted

    fr_be_link = _fake_link("be / fr")
    fr_itn_link = _fake_link("fr / itn")
    study = MagicMock()
    study.get_links.return_value = {"be / fr": fr_be_link, "fr / itn": fr_itn_link}

    create_flowbased_areas_and_links(study, _structural_flowbased_data(), Month.JANUARY)

    study.delete_link.assert_called_once_with(fr_be_link)


@pytest.mark.parametrize("country1,country2", [("de", "nos"), ("nos", "de")])
def test_create_flowbased_areas_and_links_copies_hvdc_pair_capacity_to_virtual_connector(country1, country2):
    direct_capacity = pd.DataFrame({"year1": [100.0], "year2": [90.0]})
    indirect_capacity = pd.DataFrame({"year1": [80.0], "year2": [70.0]})
    source_link = _fake_link("de / nos")
    source_link.area_from_id = "de"
    source_link.area_to_id = "nos"
    source_link.get_capacity_direct.return_value = direct_capacity
    source_link.get_capacity_indirect.return_value = indirect_capacity
    connector = MagicMock()
    study = MagicMock()
    study.get_links.return_value = {"de / nos": source_link}
    study.create_link.return_value = connector
    flowbased_data = {
        "virtual_nodes": [f"z_{country1}_{country2}"],
        "links": [{"name": f"{country1} - z_{country1}_{country2}", "transmission_capacities": "INFINITE"}],
    }
    create_flowbased_areas_and_links(study, flowbased_data, Month.JANUARY)

    created_properties = study.create_link.call_args.kwargs["properties"]
    assert created_properties.transmission_capacities == TransmissionCapacities.ENABLED
    connector.set_capacity_direct.assert_called_once()
    connector.set_capacity_indirect.assert_called_once()
    copied_direct = connector.set_capacity_direct.call_args.args[0]
    copied_indirect = connector.set_capacity_indirect.call_args.args[0]
    expected_direct, expected_indirect = (
        (direct_capacity, indirect_capacity) if country1 == "de" else (indirect_capacity, direct_capacity)
    )
    pd.testing.assert_frame_equal(copied_direct, expected_direct)
    pd.testing.assert_frame_equal(copied_indirect, expected_indirect)
    assert copied_direct is not expected_direct
    assert copied_indirect is not expected_indirect
    study.delete_link.assert_called_once_with(source_link)


def test_create_flowbased_areas_and_links_requires_generated_source_link_for_virtual_connector():
    study = MagicMock()
    study.get_links.return_value = {}
    flowbased_data = {
        "virtual_nodes": ["z_nos_de"],
        "links": [{"name": "nos - z_nos_de", "transmission_capacities": "INFINITE"}],
    }

    with pytest.raises(FlowbasedGenerationError, match="Generated source link nos/de.*was not found"):
        create_flowbased_areas_and_links(study, flowbased_data, Month.JANUARY)


@pytest.mark.parametrize("missing_mode", ["direct", "indirect"])
def test_create_flowbased_areas_and_links_requires_generated_capacity_matrices(missing_mode):
    study = MagicMock()
    source_link = _fake_link("de / nos")
    source_link.get_capacity_direct.return_value = pd.DataFrame({0: [100.0]})
    source_link.get_capacity_indirect.return_value = pd.DataFrame({0: [90.0]})
    getattr(source_link, f"get_capacity_{missing_mode}").return_value = pd.DataFrame()
    study.get_links.return_value = {"de / nos": source_link}
    flowbased_data = {
        "virtual_nodes": ["z_nos_de"],
        "links": [{"name": "nos - z_nos_de", "transmission_capacities": "INFINITE"}],
    }

    with pytest.raises(FlowbasedGenerationError, match=f"no generated {missing_mode} capacity matrix"):
        create_flowbased_areas_and_links(study, flowbased_data, Month.JANUARY)
    study.create_link.assert_not_called()
    study.delete_link.assert_not_called()


def test_delete_direct_links_wraps_referenced_object_error():
    fr_be_link = _fake_link("be / fr")
    study = MagicMock()
    study.get_links.return_value = {"be / fr": fr_be_link}
    study.delete_link.side_effect = ReferencedObjectDeletionNotAllowed("be / fr", ["some_bc"], object_type="Link")

    with pytest.raises(FlowbasedGenerationError):
        _delete_direct_links(study, ("be", "fr"))


# --- Restriction AHC is not part of flowbased generation ---


def test_create_flowbased_areas_and_links_does_not_create_restriction_ahc():
    study = MagicMock()
    model_description_fb_area = MagicMock()
    study.get_areas.return_value = {"model_description_fb": model_description_fb_area}
    flowbased_data = _structural_flowbased_data()
    assert "model_description_fb" in flowbased_data["virtual_nodes"]
    create_flowbased_areas_and_links(study, flowbased_data, Month.JANUARY)

    model_description_fb_area.create_thermal_cluster.assert_not_called()
    binding_constraint_names = [call.kwargs["name"] for call in study.create_binding_constraint.call_args_list]
    assert "restriction_ahc" not in binding_constraint_names


# --- _build_constraint_terms ---


def test_build_constraint_terms_filters_out_unknown_nodes():
    weight_row = pd.Series({"fr.zz_flowbased": -1.0, "ch.fr": 1.0, "unknown.area": 0.5})
    flowbased_data = {"virtual_nodes": ["zz_flowbased"]}
    areas = {"fr": MagicMock(), "ch": MagicMock()}

    terms = _build_constraint_terms(weight_row, flowbased_data, areas)

    terms_by_link = {(t.data.area1, t.data.area2): t.weight for t in terms}
    assert terms_by_link == {("fr", "zz_flowbased"): -1.0, ("ch", "fr"): 1.0}


def test_build_constraint_terms_normalizes_nodes_and_preserves_zero_weights():
    terms = _build_constraint_terms(
        pd.Series({"Fr!West.ZZ_FLOWBASED": 0.0, "CH.FR!West": -2.5, "UNKNOWN.FR!West": 1.0}),
        {"virtual_nodes": ["zz_flowbased"]},
        {"fr west": MagicMock(), "ch": MagicMock()},
    )

    assert [(term.data.area1, term.data.area2, term.weight) for term in terms] == [
        ("fr west", "zz_flowbased", 0.0),
        ("ch", "fr west", -2.5),
    ]


def test_build_constraint_terms_raises_on_malformed_column_name():
    weight_row = pd.Series({"fr": 1.0})
    flowbased_data = {"virtual_nodes": ["fr"]}
    areas = {}

    with pytest.raises(FlowbasedGenerationError):
        _build_constraint_terms(weight_row, flowbased_data, areas)


# --- FlowbasedFileReader ---

SAMPLE_WEIGHT_FILE = """Name fr.zz_flowbased ch.fr alegro1.alegro2
FB001 -1.0 1.0 0.0
FB002 0.5 -0.5 0.2
"""

SAMPLE_SECOND_MEMBER_FILE = """Id_Day Id_Hour Name vect_b
1 0 FB001 100.0
1 1 FB001 100.0
2 0 FB001 250.5
1 0 FB002 42.0
"""


@pytest.fixture
def sample_weight_path(tmp_path: Path) -> Path:
    weight_path = tmp_path / "weight.txt"
    weight_path.write_text(SAMPLE_WEIGHT_FILE)
    return weight_path


@pytest.fixture
def sample_second_member_path(tmp_path: Path) -> Path:
    second_member_path = tmp_path / "second_member.txt"
    second_member_path.write_text(SAMPLE_SECOND_MEMBER_FILE)
    return second_member_path


@pytest.fixture
def sample_ts_path(tmp_path: Path) -> Path:
    ts_path = tmp_path / "ts.txt"
    header = "Date 1 2\n"
    rows = "\n".join(f"{i} 3 4" for i in range(1, 8761))
    ts_path.write_text(header + rows + "\n")
    return ts_path


def test_should_read_weight_file_indexed_by_constraint_name(sample_weight_path):
    weight_df = FlowbasedFileReader.read_weight_file(sample_weight_path)

    assert list(weight_df.index) == ["FB001", "FB002"]
    assert list(weight_df.columns) == ["fr.zz_flowbased", "ch.fr", "alegro1.alegro2"]
    assert weight_df.loc["FB001", "fr.zz_flowbased"] == -1.0
    assert weight_df.loc["FB002", "ch.fr"] == -0.5


def test_should_raise_flowbased_generation_error_when_weight_file_missing_name_column(tmp_path):
    weight_path = tmp_path / "weight.txt"
    weight_path.write_text("fr.zz_flowbased ch.fr\n-1.0 1.0\n")

    with pytest.raises(FlowbasedGenerationError):
        FlowbasedFileReader.read_weight_file(weight_path)


def test_should_raise_flowbased_generation_error_when_weight_file_is_missing():
    with pytest.raises(FlowbasedGenerationError):
        FlowbasedFileReader.read_weight_file(Path("/nonexistent/weight.txt"))


def test_should_read_second_member_file_with_lowercase_columns(sample_second_member_path):
    second_member_df = FlowbasedFileReader.read_second_member_file(sample_second_member_path)

    assert list(second_member_df.columns) == ["id_day", "id_hour", "name", "vect_b"]
    assert len(second_member_df) == 4
    fb001_day1 = second_member_df[(second_member_df["name"] == "FB001") & (second_member_df["id_day"] == 1)]
    assert set(fb001_day1["vect_b"]) == {100.0}


def test_should_raise_flowbased_generation_error_when_second_member_file_missing_column(tmp_path):
    second_member_path = tmp_path / "second_member.txt"
    second_member_path.write_text("Id_Day Id_Hour Name\n1 0 FB001\n")

    with pytest.raises(FlowbasedGenerationError):
        FlowbasedFileReader.read_second_member_file(second_member_path)


def test_should_raise_flowbased_generation_error_when_second_member_file_is_missing():
    with pytest.raises(FlowbasedGenerationError):
        FlowbasedFileReader.read_second_member_file(Path("/nonexistent/second_member.txt"))


def test_should_read_ts_file_hourly_format(sample_ts_path):
    ts_df = FlowbasedFileReader.read_ts_file(sample_ts_path)

    assert list(ts_df.columns) == [0, 1]
    assert len(ts_df) == EXPECTED_HOURS
    assert ts_df[0].tolist() == [3] * EXPECTED_HOURS
    assert ts_df[1].tolist() == [4] * EXPECTED_HOURS


def test_should_read_ts_file_daily_format(tmp_path):
    ts_path = tmp_path / "ts_daily.txt"
    header = "Date 1 2\n"
    rows = "\n".join(f"{i} 3 4" for i in range(1, 366))
    ts_path.write_text(header + rows + "\n")

    ts_df = FlowbasedFileReader.read_ts_file(ts_path)

    assert list(ts_df.columns) == [0, 1]
    assert len(ts_df) == EXPECTED_HOURS
    assert ts_df[0].tolist() == [3] * EXPECTED_HOURS
    assert ts_df[1].tolist() == [4] * EXPECTED_HOURS


def test_should_raise_flowbased_generation_error_when_ts_file_is_missing():
    with pytest.raises(FlowbasedGenerationError):
        FlowbasedFileReader.read_ts_file(Path("/nonexistent/ts.txt"))
