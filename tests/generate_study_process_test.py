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

import json
import os

from pathlib import Path
from unittest.mock import MagicMock, call, mock_open, patch

from antares.craft import APIconf, PlaylistParameters
from antares.craft.model.settings.adequacy_patch import PriceTakingOrder
from antares.craft.service.local_services.factory import create_study_local, read_study_local
from antares.datamanager.core.dependencies import get_study_factory
from antares.datamanager.core.settings import GenerationMode
from antares.datamanager.exceptions.exceptions import APIGenerationError, AreaGenerationError, MiscGenerationError
from antares.datamanager.generator.build_study_settings import build_study_settings
from antares.datamanager.generator.generate_study_process import (
    _has_thermals_me,
    _package_and_upload_local_study,
    add_areas_to_study,
    add_links_to_study,
    generate_study,
    read_study_data_from_json,
)
from antares.datamanager.generator.study_adapters import APIStudyFactory, LocalStudyFactory
from antares.datamanager.main import create_study


@pytest.fixture
def mock_json_data():
    return {
        "test_study": {
            "areas": {
                "area1": {
                    "hydro": {
                        "every matrices name inside HydroMatrixName enum": "matrix hash",
                        "properties": "HydroProperties as JSON",
                    },
                    "thermals": {
                        "thermal_name": {
                            "properties": "ThermalProperties class as JSON",
                            "series": "matrix hash",
                            "fuel_cost": "matrix hash",
                            "c02_cpst": "matrix hash",
                            "data": "matrix hash",
                            "modulation": "matrix hash",
                        }
                    },
                    "ui": "AreaUI class as JSON",
                    "properties": {"energy_cost_unsupplied": "4000.0", "energy_cost_spilled": "200.0"},
                    "loads": ["load_area1_2030-2031.txt.1b39a7db-53be-496d-aef0-1ab4692010a3.arrow"],
                    "misc": {
                        "waste": {
                            "properties": {"capacity": 12.0, "group": "waste"},
                            "series": ["area1_waste.test.arrow"],
                        }
                    },
                },
                "area2": {
                    "hydro": {
                        "every matrices name inside HydroMatrixName enum": "matrix hash",
                        "properties": "HydroProperties as JSON",
                    },
                    "thermals": {
                        "thermal_name": {
                            "properties": "ThermalProperties class as JSON",
                            "series": "matrix hash",
                            "fuel_cost": "matrix hash",
                            "c02_cpst": "matrix hash",
                            "data": "matrix hash",
                            "modulation": "matrix hash",
                        }
                    },
                    "ui": "AreaUI class as JSON",
                    "properties": {"energy_cost_unsupplied": "4000.0", "energy_cost_spilled": "1500.0"},
                    "loads": ["load_area2_2030-2031.txt.1b39a7db-53be-496d-aef0-1ab4692010a3.arrow"],
                },
            },
            "links": {"area1/area2": {}},
        }
    }


@patch("builtins.open", new_callable=mock_open)
@patch("antares.datamanager.generator.generate_study_process.settings")
def test_read_study_data_from_json(mock_settings, mock_open_file, mock_json_data):
    mock_settings.study_json_directory = Path("/mock/path")

    mock_open_file.return_value.__enter__.return_value.read.return_value = json.dumps(mock_json_data)

    study_data = read_study_data_from_json("test_study")

    assert study_data.name == "test_study"
    assert sorted(list(study_data.areas.keys())) == ["area1", "area2"]
    assert study_data.areas["area1"]["properties"]["energy_cost_unsupplied"] == "4000.0"
    assert study_data.areas["area1"]["properties"]["energy_cost_spilled"] == "200.0"
    assert study_data.area_loads == {
        "area1": ["load_area1_2030-2031.txt.1b39a7db-53be-496d-aef0-1ab4692010a3.arrow"],
        "area2": ["load_area2_2030-2031.txt.1b39a7db-53be-496d-aef0-1ab4692010a3.arrow"],
    }
    assert "waste" in study_data.area_misc["area1"]
    assert "area1/area2" in study_data.links


@patch("builtins.open", new_callable=mock_open)
@patch("antares.datamanager.generator.generate_study_process.settings")
def test_read_study_data_from_json_parses_nuclear_clusters_and_binding_constraints(
    mock_settings, mock_open_file, mock_json_data
):
    mock_settings.study_json_directory = Path("/mock/path")

    mock_json_data["test_study"]["areas"]["area1"]["nuclear"] = {
        "clusters": {"FR_Nuclear_epr": {"properties": "ThermalProperties class as JSON"}}
    }
    mock_json_data["test_study"]["binding_constraints"] = {
        "nuclear_modulation": {"group": "scenarised200", "constraints": []},
        "nuclear_talon": {"group": "scenarised200", "frStandardClusters": ["fr_nuclear_epr"], "series": "t.arrow"},
    }
    mock_open_file.return_value.__enter__.return_value.read.return_value = json.dumps(mock_json_data)

    study_data = read_study_data_from_json("test_study")

    assert "FR_Nuclear_epr" in study_data.area_nuclear["area1"]["clusters"]
    assert "area2" not in study_data.area_nuclear
    assert study_data.nuclear_modulation_binding_constraints == {"group": "scenarised200", "constraints": []}
    assert study_data.nuclear_talon_binding_constraint == {
        "group": "scenarised200",
        "frStandardClusters": ["fr_nuclear_epr"],
        "series": "t.arrow",
    }


@patch("builtins.open", new_callable=mock_open)
@patch("antares.datamanager.generator.generate_study_process.settings")
def test_read_study_data_from_json_nuclear_binding_constraints_absent_by_default(
    mock_settings, mock_open_file, mock_json_data
):
    mock_settings.study_json_directory = Path("/mock/path")
    mock_open_file.return_value.__enter__.return_value.read.return_value = json.dumps(mock_json_data)

    study_data = read_study_data_from_json("test_study")

    assert study_data.nuclear_modulation_binding_constraints is None
    assert study_data.nuclear_talon_binding_constraint is None
    assert study_data.area_nuclear == {}


@patch("builtins.open", new_callable=mock_open)
@patch("antares.datamanager.generator.generate_study_process.settings")
def test_read_study_data_from_json_nuclear_talon_only(mock_settings, mock_open_file, mock_json_data):
    """A study with only a talon trajectory linked must not require a modulation trajectory."""
    mock_settings.study_json_directory = Path("/mock/path")
    mock_json_data["test_study"]["binding_constraints"] = {
        "nuclear_talon": {"group": "scenarised60", "frStandardClusters": ["fr_nuclear_epr"], "series": "t.arrow"},
    }
    mock_open_file.return_value.__enter__.return_value.read.return_value = json.dumps(mock_json_data)

    study_data = read_study_data_from_json("test_study")

    assert study_data.nuclear_modulation_binding_constraints is None
    assert study_data.nuclear_talon_binding_constraint == {
        "group": "scenarised60",
        "frStandardClusters": ["fr_nuclear_epr"],
        "series": "t.arrow",
    }


@patch("builtins.open", new_callable=mock_open)
@patch("antares.datamanager.generator.generate_study_process.settings")
def test_read_study_data_from_json_p2g(mock_settings, mock_open_file, mock_json_data):
    mock_settings.study_json_directory = Path("/mock/path")
    mock_json_data["test_study"]["p2g"] = {"base": {"properties": {"nominal_capacity": 4000}}}
    mock_open_file.return_value.__enter__.return_value.read.return_value = json.dumps(mock_json_data)

    study_data = read_study_data_from_json("test_study")

    assert study_data.p2g == {"base": {"properties": {"nominal_capacity": 4000}}}


@patch("builtins.open", new_callable=mock_open)
@patch("antares.datamanager.generator.generate_study_process.settings")
def test_read_study_data_from_json_me(mock_settings, mock_open_file, mock_json_data):
    mock_settings.study_json_directory = Path("/mock/path")
    mock_json_data["test_study"]["ME"] = {
        "area_me": {
            "V_ME_H2_LONG_FR": {
                "properties": {
                    "energy_cost_unsupplied": 5376,
                    "energy_cost_spilled": 0,
                    "adequacy_patch_mode": "inside",
                },
                "ui": "AreaUI class as JSON",
            }
        },
        "links_me": {
            "FR/z_p2g_long_fr": {"directMw": 6280, "indirectMw": 0, "hurdleCostDirect": 0, "hurdleCostIndirect": 0}
        },
    }
    mock_open_file.return_value.__enter__.return_value.read.return_value = json.dumps(mock_json_data)

    study_data = read_study_data_from_json("test_study")

    assert study_data.me == mock_json_data["test_study"]["ME"]


@pytest.fixture
def playlist_generation(tmp_path, monkeypatch):
    from antares.datamanager.generator import generate_study_process

    mock_settings = MagicMock()
    mock_settings.study_json_directory = tmp_path
    mock_settings.generation_mode = GenerationMode.API
    monkeypatch.setattr(generate_study_process, "settings", mock_settings)
    monkeypatch.setattr(generate_study_process, "generate_scenario_builder", MagicMock())

    def write_study(study_settings):
        (tmp_path / "study_id.json").write_text(
            json.dumps({"test_study": {"settings": study_settings}}), encoding="utf-8"
        )

    return write_study


def test_generate_study_applies_playlist_from_json(playlist_generation):
    playlist_generation({"general_parameters": {"nb_years": 42}, "playlist_parameters": {"1": 1, "35": 27, "42": 23}})
    study = MagicMock()
    study.path = ""
    factory = MagicMock()
    factory.create_study.return_value = study

    generate_study("study_id", factory)

    study.set_playlist.assert_called_once_with(
        {
            1: PlaylistParameters(status=True, weight=1),
            35: PlaylistParameters(status=True, weight=27),
            42: PlaylistParameters(status=True, weight=23),
        }
    )
    method_names = [mock_call[0] for mock_call in study.mock_calls]
    assert method_names.index("update_settings") < method_names.index("set_playlist")


@pytest.mark.parametrize("study_settings", [{}, {"playlist_parameters": {}}])
def test_generate_study_skips_absent_or_empty_playlist(playlist_generation, study_settings):
    playlist_generation(study_settings)
    study = MagicMock()
    study.path = ""
    factory = MagicMock()
    factory.create_study.return_value = study

    generate_study("study_id", factory)

    study.set_playlist.assert_not_called()


@pytest.mark.parametrize(
    ("playlist", "error"),
    [
        (None, "must be an object"),
        ([], "must be an object"),
        ({"bad": 1}, "Invalid playlist year"),
        ({"1": "27"}, "Invalid playlist weight"),
        ({"1": True}, "Invalid playlist weight"),
        ({"1": None}, "Invalid playlist weight"),
        ({"1": float("nan")}, "Invalid playlist weight"),
        ({"1": 1, "01": 2}, "Duplicate playlist year"),
    ],
)
def test_generate_study_rejects_invalid_playlist(playlist_generation, playlist, error):
    playlist_generation({"playlist_parameters": playlist})
    study = MagicMock()
    study.path = ""
    factory = MagicMock()
    factory.create_study.return_value = study

    with pytest.raises(ValueError, match=error):
        generate_study("study_id", factory)

    study.set_playlist.assert_not_called()
    study.delete.assert_called_once()


def test_generate_study_persists_playlist_locally(playlist_generation, tmp_path):
    playlist_generation({"general_parameters": {"nb_years": 3}, "playlist_parameters": {"1": 1, "2": 3, "3": 5}})
    factory = MagicMock()
    factory.create_study.side_effect = lambda name: create_study_local(name, "9.2", tmp_path)

    generate_study("study_id", factory)

    study = read_study_local(tmp_path / "test_study")
    assert study.get_settings().playlist_parameters == {
        1: PlaylistParameters(status=True, weight=1),
        2: PlaylistParameters(status=True, weight=3),
        3: PlaylistParameters(status=True, weight=5),
    }


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
def test_add_areas_to_study_with_fixed_seed(mock_load_dir):
    mock_load_dir.return_value = Path("/mock/load/dir")
    mock_study = MagicMock()
    used_files = set()

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test", areas={"area1": {}, "area2": {}})

    add_areas_to_study(mock_study, study_data, used_files)
    assert mock_study.create_area.call_count == 2


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
@patch("antares.datamanager.generator.generate_study_process.pd.read_feather")
@patch("antares.datamanager.generator.generate_study_process.generate_misc_timeseries")
def test_add_areas_to_study_calls_create_area_and_set_load(
    mock_generate_misc_timeseries, mock_read_feather, mock_generator_load_directory
):
    mock_study = MagicMock()
    mock_area_obj = MagicMock()
    mock_study.create_area.return_value = mock_area_obj
    mock_generator_load_directory.return_value = "/fake/path"
    mock_read_feather.return_value = "fake_df"
    used_files = set()

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={"A": {}, "B": {}},
        area_loads={"A": ["loadA.feather"], "B": ["loadB.feather", "loadB2.feather"]},
    )

    add_areas_to_study(mock_study, study_data, used_files)

    assert mock_study.create_area.call_count == 2
    assert mock_area_obj.set_load.call_count == 3
    mock_read_feather.assert_any_call(Path("/fake/path/loadA.feather"))
    mock_read_feather.assert_any_call(Path("/fake/path/loadB.feather"))
    mock_read_feather.assert_any_call(Path("/fake/path/loadB2.feather"))
    assert mock_generate_misc_timeseries.call_count == 2
    assert used_files == {
        Path("/fake/path/loadA.feather"),
        Path("/fake/path/loadB.feather"),
        Path("/fake/path/loadB2.feather"),
    }


def test_add_links_to_study_calls_create_link():
    mock_study = MagicMock()
    mock_link = MagicMock()
    mock_study.create_link.return_value = mock_link

    links = {
        "FR/CH": {
            "winterHcIndirectMw": 1300,
            "winterHpDirectMw": 1200,
            "summerHcDirectMw": 1100,
            "winterHpIndirectMw": 1300,
            "ui": "LinkUi class as JSON",
            "summerHcIndirectMw": 1000,
            "capacity_direct": "matrix hash",
            "winterHcDirectMw": 1200,
            "summerHpDirectMw": 1300,
            "summerHpIndirectMw": 1200,
            "parameters": "matrix hash",
            "properties": "LinkProperties as JSON",
            "capacity_indirect": "matrix hash",
            "hurdleCost": None,
        },
        "FR/IT": {
            "winterHcIndirectMw": 1200,
            "winterHpDirectMw": 1200,
            "summerHcDirectMw": 1200,
            "winterHpIndirectMw": 1200,
            "ui": "LinkUi class as JSON",
            "summerHcIndirectMw": 1200,
            "capacity_direct": "matrix hash",
            "winterHcDirectMw": 1200,
            "summerHpDirectMw": 1200,
            "summerHpIndirectMw": 1200,
            "parameters": "matrix hash",
            "properties": "LinkProperties as JSON",
            "capacity_indirect": "matrix hash",
            "hurdleCost": None,
        },
    }

    # Patch the capacity generation functions to avoid randomness
    with patch(
        "antares.datamanager.generator.generate_study_process.generate_link_capacity_df", return_value="mock_df"
    ):
        # When
        add_links_to_study(mock_study, links)

    # Then
    assert mock_study.create_link.call_count == 2
    assert mock_link.set_capacity_direct.call_count == 2
    assert mock_link.set_capacity_indirect.call_count == 2


def test_add_links_to_study_with_hurdle_cost():
    """
    Ensure that when hurdleCost is provided, we set link parameters and update properties.
    """
    mock_study = MagicMock()
    mock_link = MagicMock()
    mock_study.create_link.return_value = mock_link

    hurdle_value = 0.1
    links = {
        "A/B": {
            # minimal keys required by generate_link_capacity_df for both modes
            "winterHcDirectMw": 1,
            "winterHpDirectMw": 1,
            "summerHcDirectMw": 1,
            "summerHpDirectMw": 1,
            "winterHcIndirectMw": 1,
            "winterHpIndirectMw": 1,
            "summerHcIndirectMw": 1,
            "summerHpIndirectMw": 1,
            "hurdleCost": 0.1,
        }
    }

    with patch(
        "antares.datamanager.generator.generate_study_process.generate_link_capacity_df", return_value="mock_df"
    ):
        add_links_to_study(mock_study, links)

    # Property update method should be called once
    assert mock_link.update_properties.call_count == 1

    # set_parameters should be called with a DataFrame of shape (8760, 6)
    assert mock_link.set_parameters.call_count == 1
    df_passed = mock_link.set_parameters.call_args[0][0]
    # Lazy import pandas to avoid hard dependency at import time
    import pandas as pd

    assert isinstance(df_passed, pd.DataFrame)
    assert df_passed.shape == (8760, 6)
    # The first two columns should contain the hurdle value
    assert float(df_passed.iloc[0, 0]) == float(hurdle_value)
    assert float(df_passed.iloc[100, 1]) == float(hurdle_value)
    # The last four columns should be zeros
    assert float(df_passed.iloc[0, 2]) == 0.0
    assert float(df_passed.iloc[8759, 5]) == 0.0
    mock_study = MagicMock()
    mock_link = MagicMock()
    mock_study.create_link.return_value = mock_link

    links = {
        "FR/CH": {
            "winterHcIndirectMw": 1300,
            "winterHpDirectMw": 1200,
            "summerHcDirectMw": 1100,
            "winterHpIndirectMw": 1300,
            "hurdleCost": 0.1,
            "ui": "LinkUi class as JSON",
            "summerHcIndirectMw": 1000,
            "capacity_direct": "matrix hash",
            "winterHcDirectMw": 1200,
            "summerHpDirectMw": 1300,
            "summerHpIndirectMw": 1200,
            "parameters": "matrix hash",
            "properties": "LinkProperties as JSON",
            "capacity_indirect": "matrix hash",
        },
        "FR/IT": {
            "winterHcIndirectMw": 1200,
            "winterHpDirectMw": 1200,
            "summerHcDirectMw": 1200,
            "winterHpIndirectMw": 1200,
            "hurdleCost": 0.1,
            "ui": "LinkUi class as JSON",
            "summerHcIndirectMw": 1200,
            "capacity_direct": "matrix hash",
            "winterHcDirectMw": 1200,
            "summerHpDirectMw": 1200,
            "summerHpIndirectMw": 1200,
            "parameters": "matrix hash",
            "properties": "LinkProperties as JSON",
            "capacity_indirect": "matrix hash",
        },
    }

    # Patch the capacity generation functions to avoid randomness
    with patch(
        "antares.datamanager.generator.generate_study_process.generate_link_capacity_df", return_value="mock_df"
    ):
        # When
        add_links_to_study(mock_study, links)

    # Then
    assert mock_study.create_link.call_count == 2
    assert mock_link.set_capacity_direct.call_count == 2
    assert mock_link.set_capacity_indirect.call_count == 2


@patch("antares.datamanager.generator.generate_study_process.read_study_data_from_json")
@patch("antares.datamanager.generator.generate_study_process.add_areas_to_study")
@patch("antares.datamanager.generator.generate_study_process.add_links_to_study")
def test_generate_study_calls_all_functions(mock_add_links, mock_add_areas, mock_read_study_data_from_json):
    mock_study = MagicMock()
    mock_study.service.study_id = "dummy_id"
    mock_study.path = ""
    used_files = set()
    mock_factory = MagicMock()
    mock_factory.create_study.return_value = mock_study

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="study_name",
        areas={"area1": {}, "area2": {}},
        links={"area1/area2": {}},
        area_loads={"area1": ["load1"], "area2": ["load2"]},
        area_thermals={"area1": {}, "area2": {}},
        enable_random_ts=True,
    )
    mock_read_study_data_from_json.return_value = study_data

    result = generate_study("dummy_id", mock_factory)

    mock_read_study_data_from_json.assert_called_once_with("dummy_id")
    mock_factory.create_study.assert_called_once_with("study_name")
    args, _ = mock_study.update_settings.call_args
    mock_add_areas.assert_called_once_with(mock_study, study_data, used_files, "dummy_id")
    mock_add_links.assert_called_once_with(mock_study, study_data.links, study_data.seed_tsgen_link, "dummy_id")
    assert result == {"message": "Study study_name successfully generated", "study_id": "dummy_id", "study_path": ""}


@patch("antares.datamanager.generator.generate_study_process.read_study_data_from_json")
@patch("antares.datamanager.generator.generate_study_process.add_areas_to_study")
@patch("antares.datamanager.generator.generate_study_process.add_links_to_study")
@patch("antares.datamanager.generator.generate_study_process.generate_nuclear_talon_binding_constraint")
@patch("antares.datamanager.generator.generate_study_process.generate_nuclear_modulation_binding_constraints")
def test_generate_study_calls_both_nuclear_binding_constraints_when_present(
    mock_generate_modulation, mock_generate_talon, mock_add_links, mock_add_areas, mock_read_study_data_from_json
):
    mock_study = MagicMock()
    mock_study.service.study_id = "dummy_id"
    mock_study.path = ""
    mock_factory = MagicMock()
    mock_factory.create_study.return_value = mock_study

    from antares.datamanager.models.study_data_json_model import StudyData

    nuclear_modulation_binding_constraints = {"group": "scenarised200", "constraints": []}
    nuclear_talon_binding_constraint = {"group": "scenarised200", "frStandardClusters": [], "series": "t.arrow"}
    study_data = StudyData(
        name="study_name",
        areas={"fr": {}},
        nuclear_modulation_binding_constraints=nuclear_modulation_binding_constraints,
        nuclear_talon_binding_constraint=nuclear_talon_binding_constraint,
    )
    mock_read_study_data_from_json.return_value = study_data

    generate_study("dummy_id", mock_factory)

    mock_generate_modulation.assert_called_once_with(mock_study, nuclear_modulation_binding_constraints, set())
    mock_generate_talon.assert_called_once_with(mock_study, nuclear_talon_binding_constraint, set())


@patch("antares.datamanager.generator.generate_study_process.read_study_data_from_json")
@patch("antares.datamanager.generator.generate_study_process.add_areas_to_study")
@patch("antares.datamanager.generator.generate_study_process.add_links_to_study")
@patch("antares.datamanager.generator.generate_study_process.generate_nuclear_talon_binding_constraint")
@patch("antares.datamanager.generator.generate_study_process.generate_nuclear_modulation_binding_constraints")
def test_generate_study_calls_only_talon_when_only_talon_present(
    mock_generate_modulation, mock_generate_talon, mock_add_links, mock_add_areas, mock_read_study_data_from_json
):
    """A study with only a talon trajectory linked must not touch the modulation part."""
    mock_study = MagicMock()
    mock_study.service.study_id = "dummy_id"
    mock_study.path = ""
    mock_factory = MagicMock()
    mock_factory.create_study.return_value = mock_study

    from antares.datamanager.models.study_data_json_model import StudyData

    nuclear_talon_binding_constraint = {"group": "scenarised60", "frStandardClusters": [], "series": "t.arrow"}
    study_data = StudyData(
        name="study_name",
        areas={"fr": {}},
        nuclear_talon_binding_constraint=nuclear_talon_binding_constraint,
    )
    mock_read_study_data_from_json.return_value = study_data

    generate_study("dummy_id", mock_factory)

    mock_generate_modulation.assert_not_called()
    mock_generate_talon.assert_called_once_with(mock_study, nuclear_talon_binding_constraint, set())


@patch("antares.datamanager.generator.generate_study_process.read_study_data_from_json")
@patch("antares.datamanager.generator.generate_study_process.add_areas_to_study")
@patch("antares.datamanager.generator.generate_study_process.add_links_to_study")
@patch("antares.datamanager.generator.generate_study_process.generate_nuclear_talon_binding_constraint")
@patch("antares.datamanager.generator.generate_study_process.generate_nuclear_modulation_binding_constraints")
def test_generate_study_skips_nuclear_binding_constraints_when_absent(
    mock_generate_modulation, mock_generate_talon, mock_add_links, mock_add_areas, mock_read_study_data_from_json
):
    mock_study = MagicMock()
    mock_study.service.study_id = "dummy_id"
    mock_study.path = ""
    mock_factory = MagicMock()
    mock_factory.create_study.return_value = mock_study

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="study_name", areas={"fr": {}})
    mock_read_study_data_from_json.return_value = study_data

    generate_study("dummy_id", mock_factory)

    mock_generate_modulation.assert_not_called()
    mock_generate_talon.assert_not_called()


@patch("antares.datamanager.generator.generate_study_process.read_study_data_from_json")
@patch("antares.datamanager.generator.generate_study_process.add_areas_to_study")
@patch("antares.datamanager.generator.generate_study_process.add_links_to_study")
@patch("antares.datamanager.generator.generate_study_process.generate_p2g")
def test_generate_study_calls_p2g_when_present(
    mock_generate_p2g, mock_add_links, mock_add_areas, mock_read_study_data_from_json
):
    mock_study = MagicMock()
    mock_study.service.study_id = "dummy_id"
    mock_study.path = ""
    mock_study.get_settings.return_value.general_parameters.nb_timeseries_thermal = 5
    mock_factory = MagicMock()
    mock_factory.create_study.return_value = mock_study

    from antares.datamanager.models.study_data_json_model import StudyData

    p2g_data = {"base": {"properties": {"nominal_capacity": 4000}}}
    study_data = StudyData(
        name="study_name",
        areas={"fr": {}},
        p2g=p2g_data,
        enable_random_ts=True,
    )
    mock_read_study_data_from_json.return_value = study_data

    generate_study("dummy_id", mock_factory)

    mock_generate_p2g.assert_called_once_with(mock_study, p2g_data, set())
    mock_study.generate_thermal_timeseries.assert_called_once_with(5)


@patch("antares.datamanager.generator.generate_study_process.read_study_data_from_json")
@patch("antares.datamanager.generator.generate_study_process.add_areas_to_study")
@patch("antares.datamanager.generator.generate_study_process.add_links_to_study")
@patch("antares.datamanager.generator.generate_study_process.generate_p2g")
def test_generate_study_skips_p2g_when_absent(
    mock_generate_p2g, mock_add_links, mock_add_areas, mock_read_study_data_from_json
):
    mock_study = MagicMock()
    mock_study.service.study_id = "dummy_id"
    mock_study.path = ""
    mock_factory = MagicMock()
    mock_factory.create_study.return_value = mock_study

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="study_name",
        areas={"fr": {}},
        p2g={},
    )
    mock_read_study_data_from_json.return_value = study_data

    generate_study("dummy_id", mock_factory)

    mock_generate_p2g.assert_not_called()


@patch("antares.datamanager.generator.generate_study_process.read_study_data_from_json")
@patch("antares.datamanager.generator.generate_study_process.add_areas_to_study")
@patch("antares.datamanager.generator.generate_study_process.add_links_to_study")
@patch("antares.datamanager.generator.generate_study_process.generate_me")
def test_generate_study_calls_me_when_present(
    mock_generate_me, mock_add_links, mock_add_areas, mock_read_study_data_from_json
):
    mock_study = MagicMock()
    mock_study.service.study_id = "dummy_id"
    mock_study.path = ""
    mock_factory = MagicMock()
    mock_factory.create_study.return_value = mock_study

    from antares.datamanager.models.study_data_json_model import StudyData

    me_data = {"area_me": {"V_ME_H2_LONG_FR": {}}, "links_me": {}}
    study_data = StudyData(
        name="study_name",
        areas={"fr": {}},
        me=me_data,
    )
    mock_read_study_data_from_json.return_value = study_data

    generate_study("dummy_id", mock_factory)

    mock_generate_me.assert_called_once_with(mock_study, me_data, set())


@patch("antares.datamanager.generator.generate_study_process.read_study_data_from_json")
@patch("antares.datamanager.generator.generate_study_process.add_areas_to_study")
@patch("antares.datamanager.generator.generate_study_process.add_links_to_study")
@patch("antares.datamanager.generator.generate_study_process.generate_me")
def test_generate_study_skips_me_when_absent(
    mock_generate_me, mock_add_links, mock_add_areas, mock_read_study_data_from_json
):
    mock_study = MagicMock()
    mock_study.service.study_id = "dummy_id"
    mock_study.path = ""
    mock_factory = MagicMock()
    mock_factory.create_study.return_value = mock_study

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="study_name", areas={"fr": {}})
    mock_read_study_data_from_json.return_value = study_data

    generate_study("dummy_id", mock_factory)

    mock_generate_me.assert_not_called()


@patch("antares.datamanager.generator.generate_study_process.read_study_data_from_json")
@patch("antares.datamanager.generator.generate_study_process.add_areas_to_study")
@patch("antares.datamanager.generator.generate_study_process.add_links_to_study")
@patch("antares.datamanager.generator.generate_study_process.generate_me")
def test_generate_study_calls_thermal_timeseries_when_me_thermals_present(
    mock_generate_me, mock_add_links, mock_add_areas, mock_read_study_data_from_json
):
    mock_study = MagicMock()
    mock_study.service.study_id = "dummy_id"
    mock_study.path = ""
    mock_study.get_settings.return_value.general_parameters.nb_timeseries_thermal = 3
    mock_factory = MagicMock()
    mock_factory.create_study.return_value = mock_study

    from antares.datamanager.models.study_data_json_model import StudyData

    me_data = {
        "area_me": {
            "V_ME_H2_LONG_EUEST": {
                "thermals_me": {
                    "V_ME_H2_LONG_EUEST_IMPORTS_CANALISATION": {
                        "properties": {"enabled": True, "nominal_capacity": 10200.0}
                    }
                }
            },
            "V_ME_H2_LONG_FR": {"thermals_me": {}},
        }
    }
    study_data = StudyData(
        name="study_name",
        areas={"fr": {}},
        me=me_data,
        enable_random_ts=True,
    )
    mock_read_study_data_from_json.return_value = study_data

    generate_study("dummy_id", mock_factory)

    mock_study.generate_thermal_timeseries.assert_called_once_with(3)


@patch("antares.datamanager.generator.generate_study_process.read_study_data_from_json")
@patch("antares.datamanager.generator.generate_study_process.add_areas_to_study")
@patch("antares.datamanager.generator.generate_study_process.add_links_to_study")
@patch("antares.datamanager.generator.generate_study_process.generate_me")
def test_generate_study_skips_thermal_timeseries_when_me_thermals_empty(
    mock_generate_me, mock_add_links, mock_add_areas, mock_read_study_data_from_json
):
    mock_study = MagicMock()
    mock_study.service.study_id = "dummy_id"
    mock_study.path = ""
    mock_study.get_settings.return_value.general_parameters.nb_years = 3
    mock_factory = MagicMock()
    mock_factory.create_study.return_value = mock_study

    from antares.datamanager.models.study_data_json_model import StudyData

    me_data = {
        "area_me": {
            "V_ME_H2_LONG_FR": {"thermals_me": {}},
        }
    }
    study_data = StudyData(
        name="study_name",
        areas={"fr": {}},
        me=me_data,
        enable_random_ts=True,
    )
    mock_read_study_data_from_json.return_value = study_data

    generate_study("dummy_id", mock_factory)

    mock_study.generate_thermal_timeseries.assert_not_called()


def test_has_thermals_me():
    from antares.datamanager.models.study_data_json_model import StudyData

    assert not _has_thermals_me(StudyData(name="test", me=None))
    assert not _has_thermals_me(StudyData(name="test", me={}))
    assert not _has_thermals_me(StudyData(name="test", me={"area_me": {}}))
    assert not _has_thermals_me(
        StudyData(
            name="test",
            me={"area_me": {"area1": {"thermals_me": {}}, "area2": {"thermals_me": {}}}},
        )
    )
    assert _has_thermals_me(
        StudyData(
            name="test",
            me={
                "area_me": {
                    "area1": {"thermals_me": {}},
                    "area2": {"thermals_me": {"cluster1": {"properties": {}}}},
                }
            },
        )
    )


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
def test_add_areas_to_study_creates_thermal_clusters(mock_generator_load_directory):
    mock_study = MagicMock()
    mock_area_obj = MagicMock()
    mock_study.create_area.return_value = mock_area_obj
    mock_generator_load_directory.return_value = "/fake/path"

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={"A": {}},
        area_loads={"A": []},
        area_thermals={
            "A": {
                "cluster1": {"properties": {"enabled": True, "nominal_capacity": 2.0}},
                "cluster2": {"properties": {"must_run": True}},
            }
        },
    )

    with (
        patch(
            "antares.datamanager.generator.generate_thermal_clusters.ThermalClusterProperties",
            side_effect=lambda **kwargs: kwargs,  # input as dictionary
        ),
        patch(
            "antares.datamanager.generator.generate_sts_clusters.STStorageProperties",
            side_effect=lambda **kwargs: kwargs,
        ),
    ):
        add_areas_to_study(mock_study, study_data, used_files=set())

        assert mock_area_obj.create_thermal_cluster.call_count == 2
        mock_area_obj.create_thermal_cluster.assert_any_call("cluster1", {"enabled": True, "nominal_capacity": 2.0})
        mock_area_obj.create_thermal_cluster.assert_any_call("cluster2", {"must_run": True})


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
def test_add_areas_to_study_creates_nuclear_clusters_with_second_call(mock_generator_load_directory):
    mock_study = MagicMock()
    mock_area_obj = MagicMock()
    mock_study.create_area.return_value = mock_area_obj
    mock_generator_load_directory.return_value = "/fake/path"

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={"fr": {}},
        area_loads={"fr": []},
        area_thermals={"fr": {"FR_Gas_ccgt": {"properties": {"enabled": True}}}},
        area_nuclear={"fr": {"clusters": {"FR_Nuclear_epr": {"properties": {"enabled": True}}}}},
    )

    with patch(
        "antares.datamanager.generator.generate_thermal_clusters.ThermalClusterProperties",
        side_effect=lambda **kwargs: kwargs,
    ):
        add_areas_to_study(mock_study, study_data, used_files=set())

        assert mock_area_obj.create_thermal_cluster.call_count == 2
        mock_area_obj.create_thermal_cluster.assert_any_call("FR_Gas_ccgt", {"enabled": True})
        mock_area_obj.create_thermal_cluster.assert_any_call("FR_Nuclear_epr", {"enabled": True})


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
def test_add_areas_to_study_y_nuc_modulation_uses_hardcoded_psp_misc(mock_generator_load_directory):
    mock_study = MagicMock()
    mock_area_obj = MagicMock()
    mock_study.create_area.return_value = mock_area_obj
    mock_generator_load_directory.return_value = "/fake/path"

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={"y_nuc_modulation": {}},
        area_loads={"y_nuc_modulation": []},
        area_nuclear={"y_nuc_modulation": {"clusters": {"y_nuc_modulation_nuclear_epr": {"properties": {}}}}},
    )

    with patch(
        "antares.datamanager.generator.generate_thermal_clusters.ThermalClusterProperties",
        side_effect=lambda **kwargs: kwargs,
    ):
        add_areas_to_study(mock_study, study_data, used_files=set())

    mock_area_obj.set_misc_gen.assert_called_once()
    matrix = mock_area_obj.set_misc_gen.call_args[0][0]
    assert (matrix["PSP"] == -999999).all()


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
def test_add_areas_to_study_creates_sts_clusters(mock_generator_load_directory):
    mock_study = MagicMock()
    mock_area_obj = MagicMock()
    mock_study.create_area.return_value = mock_area_obj
    mock_generator_load_directory.return_value = "/fake/path"

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={"A": {}},
        area_loads={"A": []},
        area_sts={
            "A": {
                "sts1": {"properties": {"enabled": True, "group": "battery"}},
            }
        },
    )

    with patch(
        "antares.datamanager.generator.generate_sts_clusters.STStorageProperties",
        side_effect=lambda **kwargs: kwargs,
    ):
        add_areas_to_study(mock_study, study_data, used_files=set())

        assert mock_area_obj.create_st_storage.call_count == 1
        mock_area_obj.create_st_storage.assert_any_call("sts1", {"enabled": True, "group": "battery"})


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
def test_add_areas_to_study_with_unit_count_and_data_sets_prepro(mock_load_dir):
    mock_load_dir.return_value = Path("/mock/load/dir")
    mock_study = MagicMock()
    mock_area_obj = MagicMock()
    mock_cluster_obj = MagicMock()
    mock_study.create_area.return_value = mock_area_obj
    mock_area_obj.create_thermal_cluster.return_value = mock_cluster_obj

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={"A": {}},
        area_loads={"A": []},
        area_thermals={
            "A": {
                "clusterX": {
                    "properties": {"enabled": True, "unit_count": 3, "min_stable_power": 100},
                    "data": {
                        "fo_duration": 1,
                        "po_duration": 2,
                        "fo_monthly_rate": [10] * 12,
                        "po_monthly_rate": [20] * 12,
                        "npo_max_winter": 5,
                        "npo_max_summer": 10,
                        "nb_unit": 1,
                    },
                }
            }
        },
    )

    class DummyProps:
        def __init__(self, **kwargs):
            for k, v in kwargs.items():
                setattr(self, k, v)

    sentinel_matrix = "PREPRO_MATRIX"

    with (
        patch(
            "antares.datamanager.generator.generate_thermal_clusters.ThermalClusterProperties",
            side_effect=lambda **kwargs: DummyProps(**kwargs),
        ),
        patch(
            "antares.datamanager.generator.generate_thermal_clusters.create_prepro_data_matrix",
            return_value=sentinel_matrix,
        ) as mock_create_matrix,
    ):
        add_areas_to_study(mock_study, study_data, used_files=set())

        # create_thermal_cluster called once with DummyProps instance
        assert mock_area_obj.create_thermal_cluster.call_count == 1
        # Ensure prepro matrix was computed with provided data and unit_count
        mock_create_matrix.assert_called_once()
        # And set on the cluster object
        mock_cluster_obj.set_prepro_data.assert_called_once_with(sentinel_matrix)


@patch("antares.datamanager.generator.generate_study_process.import_study_api")
@patch("antares.datamanager.generator.generate_study_process.shutil")
@patch("antares.datamanager.generator.generate_study_process.os")
@patch("antares.datamanager.generator.generate_study_process.settings")
def test_package_and_upload_local_study_success(mock_settings, mock_os, mock_shutil, mock_import_api):
    mock_settings.nas_path = Path("/mock/nas")
    mock_settings.api_host = "http://mock-api"
    mock_settings.api_token = "mock-token"
    mock_settings.verify_ssl = False

    study_name = "test_study_123"
    study_id = "request-id"
    expected_study_path = Path("/mock/nas") / study_name
    mock_shutil.make_archive.return_value = "/mock/nas/test_study_123.zip"
    mock_os.path.exists.return_value = True

    with patch("pathlib.Path.exists", return_value=True):
        _package_and_upload_local_study(study_name, study_id)

    # assert
    mock_shutil.make_archive.assert_called_once_with(
        str(Path("/mock/nas") / study_id), "zip", root_dir=expected_study_path
    )
    assert mock_import_api.call_count == 1
    args, _ = mock_import_api.call_args
    assert isinstance(args[0], APIconf)
    assert args[0].api_host == "http://mock-api"
    assert args[0].token == "mock-token"
    assert args[1] == Path("/mock/nas/test_study_123.zip")

    mock_os.remove.assert_called_once_with("/mock/nas/test_study_123.zip")
    mock_shutil.rmtree.assert_called_once_with(expected_study_path)


@patch("antares.datamanager.generator.generate_study_process.import_study_api")
@patch("antares.datamanager.generator.generate_study_process.shutil")
@patch("antares.datamanager.generator.generate_study_process.os")
@patch("antares.datamanager.generator.generate_study_process.settings")
def test_package_and_upload_local_study_failure_and_cleanup_errors(
    mock_settings, mock_os, mock_shutil, mock_import_api
):
    mock_settings.nas_path = Path("/mock/nas")
    mock_settings.api_host = "http://mock-api"
    mock_settings.api_token = "mock-token"
    mock_settings.verify_ssl = False

    study_name = "test_study_123"
    study_id = "request-id"
    mock_shutil.make_archive.return_value = "/mock/nas/test_study_123.zip"
    mock_import_api.side_effect = Exception("API Error")

    mock_os.path.exists.return_value = True
    mock_os.remove.side_effect = OSError("Permission denied")
    mock_shutil.rmtree.side_effect = OSError("Directory locked")

    with pytest.raises(APIGenerationError):
        with patch("pathlib.Path.exists", return_value=True):
            _package_and_upload_local_study(study_name, study_id)

    mock_os.remove.assert_called_once_with("/mock/nas/test_study_123.zip")
    mock_shutil.rmtree.assert_called_once_with(Path("/mock/nas") / study_name)


class TestInfrastructure:
    """
    Tests for main, adapters, config
    """

    @patch.dict(
        os.environ,
        {
            "GENERATION_MODE": "LOCAL",
            "NAS_PATH": "/env/nas",
            "PEGASE_LOAD_OUTPUT_DIRECTORY": "load_dir",
            "PEGASE_STUDY_JSON_OUTPUT_DIRECTORY": "json_dir",
            "PEGASE_PARAM_MODULATION_OUTPUT_DIRECTORY": "mod_dir",
            "PEGASE_THERMAL_ME_DIRECTORY": "thermal_me_dir",
            "PEGASE_THERMAL_ME_MODULATION_OUTPUT_DIRECTORY": "thermal_me_mod_dir",
            "PEGASE_TRAJECTORY_FILE_PATH": "/env/nas/traj",
        },
    )
    def test_settings_initialization(self):
        from antares.datamanager.core.settings import settings

        assert settings.generation_mode == GenerationMode.LOCAL
        assert settings.nas_path == Path("/env/nas")
        assert settings.load_output_directory == Path("/env/nas/load_dir")
        assert settings.thermal_me_modulation_output_directory == Path("/env/nas/thermal_me_mod_dir")

    @patch("antares.datamanager.core.dependencies.settings")
    def test_get_study_factory_selection(self, mock_settings):
        mock_settings.generation_mode = GenerationMode.LOCAL
        mock_settings.nas_path = Path("/tmp/nas")

        factory = get_study_factory()
        assert isinstance(factory, LocalStudyFactory)

        mock_settings.generation_mode = GenerationMode.API
        mock_settings.api_host = "http://localhost"
        mock_settings.api_token = "token"

        factory = get_study_factory()
        assert isinstance(factory, APIStudyFactory)

    @patch("antares.datamanager.generator.study_adapters.shutil.rmtree")
    @patch("antares.datamanager.generator.study_adapters.Path.exists")
    @patch("antares.datamanager.generator.study_adapters.create_study_local")
    def test_local_adapter_deletes_existing_directory(self, mock_create_local, mock_exists, mock_rmtree):
        factory = LocalStudyFactory(Path("/root"))

        # Case 1: Directory exists
        mock_exists.return_value = True
        factory.create_study("StudyName", "8.8")
        mock_rmtree.assert_called_once_with(Path("/root/StudyName"))
        mock_create_local.assert_called_with("StudyName", "8.8", Path("/root"))

        # Case 2: Directory does not exist
        mock_rmtree.reset_mock()
        mock_exists.return_value = False
        factory.create_study("StudyName", "8.8")
        mock_rmtree.assert_not_called()

    @patch("antares.datamanager.generator.study_adapters.Path.exists")
    @patch("antares.datamanager.generator.study_adapters.create_study_local")
    def test_local_adapter_calls_service(self, mock_create_local, mock_exists):
        mock_exists.return_value = False
        factory = LocalStudyFactory(Path("/root"))
        factory.create_study("StudyName", "8.8")
        mock_create_local.assert_called_once_with("StudyName", "8.8", Path("/root"))

    @patch("antares.datamanager.generator.study_adapters.create_study_api")
    def test_api_adapter_calls_service(self, mock_create_api):
        mock_conf = MagicMock()
        factory = APIStudyFactory(mock_conf)
        factory.create_study("StudyName", "8.8")
        mock_create_api.assert_called_once_with("StudyName", "8.8", mock_conf)

    @patch("antares.datamanager.main.generate_study")
    def test_main_create_study_function_direct(self, mock_generate_study):
        mock_factory = MagicMock()
        mock_generate_study.return_value = {"message": "success"}

        response = create_study("my_study_id", factory=mock_factory)

        assert response == {"message": "success"}
        mock_generate_study.assert_called_once_with("my_study_id", mock_factory)


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
def test_add_areas_to_study_uses_ui_and_properties_from_json(mock_load_dir):
    mock_load_dir.return_value = Path("/mock/load/dir")
    mock_study = MagicMock()
    used_files = set()

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={
            "AreaJson": {
                "ui": {"x": 10, "y": 20, "color_rgb": [1, 2, 3]},
                "properties": {"energy_cost_unsupplied": "4000.0", "energy_cost_spilled": "200.5"},
            }
        },
    )

    class DummyUI:
        def __init__(self, **kwargs):
            self.x = kwargs.get("x")
            self.y = kwargs.get("y")
            self.color_rgb = kwargs.get("color_rgb")

    with patch("antares.datamanager.generator.generate_study_process.AreaUi", side_effect=lambda **kw: DummyUI(**kw)):
        add_areas_to_study(mock_study, study_data, used_files)

    # Verify create_area called once with matching UI and parsed properties
    assert mock_study.create_area.call_count == 1
    _, kwargs = mock_study.create_area.call_args
    ui_passed = kwargs.get("ui")
    props_passed = kwargs.get("properties")
    assert isinstance(ui_passed, DummyUI)
    assert ui_passed.x == 10 and ui_passed.y == 20 and ui_passed.color_rgb == [1, 2, 3]
    # Properties should be an object exposing attributes with float values
    assert hasattr(props_passed, "energy_cost_unsupplied")
    assert hasattr(props_passed, "energy_cost_spilled")
    assert float(getattr(props_passed, "energy_cost_unsupplied")) == 4000.0
    assert float(getattr(props_passed, "energy_cost_spilled")) == 200.5


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
@patch("antares.datamanager.generator.generate_study_process.generate_random_color", return_value=[9, 9, 9])
@patch("antares.datamanager.generator.generate_study_process.generate_random_coordinate", return_value=(7, 8))
def test_add_areas_to_study_invalid_ui_falls_back_to_random(mock_coord, mock_color, mock_load_dir):
    mock_load_dir.return_value = Path("/mock/load/dir")
    mock_study = MagicMock()
    used_files = set()

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={"X": {"ui": {"unknown": 1}}},
    )

    class DummyUI:
        def __init__(self, **kwargs):
            self.x = kwargs.get("x")
            self.y = kwargs.get("y")
            self.color_rgb = kwargs.get("color_rgb")

    # The first call (from invalid dict) should raise, the second call (fallback with x,y,color_rgb) should succeed
    def area_ui_constructor(**kwargs):
        if "unknown" in kwargs:
            raise TypeError("invalid field")
        return DummyUI(**kwargs)

    with patch("antares.datamanager.generator.generate_study_process.AreaUi", side_effect=area_ui_constructor):
        add_areas_to_study(mock_study, study_data, used_files)

    assert mock_study.create_area.call_count == 1
    _, kwargs = mock_study.create_area.call_args
    ui_passed = kwargs.get("ui")
    assert isinstance(ui_passed, DummyUI)
    assert ui_passed.x == 7 and ui_passed.y == 8 and ui_passed.color_rgb == [9, 9, 9]
    mock_coord.assert_called_once()
    mock_color.assert_called_once()


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
def test_add_areas_to_study_maps_api_error_to_area_error(mock_load_dir):
    mock_load_dir.return_value = Path("/mock/load/dir")
    mock_study = MagicMock()
    # Simulate API error when creating the area
    mock_study.create_area.side_effect = APIGenerationError("backend failed")
    used_files = set()

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={"ERR": {}},
    )

    with pytest.raises(AreaGenerationError) as exc:
        add_areas_to_study(mock_study, study_data, used_files)

    assert "ERR" in str(exc.value)
    assert "backend failed" in str(exc.value)


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
@patch("antares.datamanager.generator.generate_study_process.generate_misc_timeseries")
def test_add_areas_to_study_maps_misc_error_to_area_error(mock_generate_misc, mock_load_dir):
    mock_load_dir.return_value = Path("/mock/load/dir")
    mock_study = MagicMock()
    mock_study.create_area.return_value = MagicMock()
    mock_generate_misc.side_effect = MiscGenerationError("invalid misc data")
    used_files = set()
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test", areas={"ERR": {}}, area_misc={"ERR": {"waste": {}}})

    with pytest.raises(AreaGenerationError) as exc:
        add_areas_to_study(mock_study, study_data, used_files)

    assert "ERR" in str(exc.value)
    assert "invalid misc data" in str(exc.value)


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
@patch("antares.datamanager.generator.generate_study_process.generate_res_clusters")
@patch("antares.datamanager.generator.generate_study_process.settings")
def test_add_areas_to_study_calls_res_generator_with_area_payload(
    mock_settings, mock_generate_res_clusters, mock_load_dir
):
    mock_load_dir.return_value = Path("/mock/load/dir")
    mock_settings.res_ts_directory = Path("/mock/res/dir")

    mock_study = MagicMock()
    mock_area_obj = MagicMock()
    mock_study.create_area.return_value = mock_area_obj
    used_files = set()

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={"FR": {}},
        area_res={
            "FR": {
                "wind_offshore": {
                    "properties": {"group": "wind_offshore", "capacity": 1200},
                    "series": [],
                    "fr_aggregation": {
                        "zone_weights": {"FR01": 1.0},
                        "tech_weights_by_zone": {"FR01": {"offshore_tech1": 1.0}},
                        "series_by_zone_and_tech": {"FR01": {"offshore_tech1": "fr01.arrow"}},
                    },
                }
            }
        },
    )

    add_areas_to_study(mock_study, study_data, used_files)

    mock_generate_res_clusters.assert_called_once_with(mock_area_obj, "FR", study_data.area_res["FR"], used_files)


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
@patch("antares.datamanager.generator.generate_study_process.generate_hydro")
def test_add_areas_to_study_hydro_only_does_not_create_virtual_psp_area(mock_generate_hydro, mock_load_dir):
    mock_load_dir.return_value = Path("/mock/load/dir")
    mock_study = MagicMock()
    mock_area_obj = MagicMock()
    mock_study.create_area.return_value = mock_area_obj
    used_files = set()

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test",
        areas={"AT": {}},
        area_hydro={"AT": {"properties": {"follow_load": True}, "series": [], "allocation": {"AT": 1.0}}},
    )

    add_areas_to_study(mock_study, study_data, used_files)

    # Only the real area is created, no virtual PSP area
    assert mock_study.create_area.call_count == 1
    mock_generate_hydro.assert_called_once_with(
        mock_area_obj,
        {"properties": {"follow_load": True}, "series": [], "allocation": {"AT": 1.0}},
        used_files,
        area_name="AT",
    )


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
@patch("antares.datamanager.generator.generate_study_process.generate_hydro")
def test_add_areas_to_study_psp_creates_virtual_area_and_leaves_real_area_untouched(mock_generate_hydro, mock_load_dir):
    mock_load_dir.return_value = Path("/mock/load/dir")
    mock_study = MagicMock()
    mock_real_area_obj = MagicMock(name="real_area")
    mock_virtual_area_obj = MagicMock(name="virtual_area")
    mock_study.create_area.side_effect = [mock_real_area_obj, mock_virtual_area_obj]
    used_files = set()

    from antares.datamanager.models.study_data_json_model import StudyData

    psp_block = {
        "properties": {"reservoir": True},
        "series": ["AT_psp_mod.arrow"],
        "allocation": {"AT": 1.0, "FR": 2.0},
    }
    study_data = StudyData(
        name="test",
        areas={"AT": {}},
        area_hydro={"AT": {"psp": psp_block}},
    )

    add_areas_to_study(mock_study, study_data, used_files)

    # The real area is created, then the virtual PSP area
    assert mock_study.create_area.call_count == 2
    real_call, virtual_call = mock_study.create_area.call_args_list
    assert real_call.kwargs["area_name"] == "AT"
    assert virtual_call == call(area_name="w_hydro_open_at")

    assert mock_generate_hydro.call_count == 2
    mock_generate_hydro.assert_any_call(mock_real_area_obj, {}, used_files, area_name="AT")
    mock_generate_hydro.assert_any_call(mock_virtual_area_obj, psp_block, used_files, area_name="AT", is_psp=True)


@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
@patch("antares.datamanager.generator.generate_study_process.generate_hydro")
def test_add_areas_to_study_hydro_and_psp_coexist(mock_generate_hydro, mock_load_dir):
    mock_load_dir.return_value = Path("/mock/load/dir")
    mock_study = MagicMock()
    mock_real_area_obj = MagicMock(name="real_area")
    mock_virtual_area_obj = MagicMock(name="virtual_area")
    mock_study.create_area.side_effect = [mock_real_area_obj, mock_virtual_area_obj]
    used_files = set()

    from antares.datamanager.models.study_data_json_model import StudyData

    hydro_block = {"properties": {"follow_load": True}, "series": ["AT_mod.arrow"], "allocation": {"AT": 1.0}}
    psp_block = {"properties": {"reservoir": True}, "series": ["AT_psp_mod.arrow"], "allocation": {"AT": 1.0}}
    study_data = StudyData(
        name="test",
        areas={"AT": {}},
        area_hydro={"AT": {**hydro_block, "psp": psp_block}},
    )

    add_areas_to_study(mock_study, study_data, used_files)

    assert mock_study.create_area.call_count == 2
    mock_generate_hydro.assert_any_call(mock_real_area_obj, hydro_block, used_files, area_name="AT")
    mock_generate_hydro.assert_any_call(mock_virtual_area_obj, psp_block, used_files, area_name="AT", is_psp=True)


# Tests for build_study_settings function
def test_build_study_settings_empty_settings_dict():
    from antares.craft import Month
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test_study",
    )

    settings_update = build_study_settings({}, study_data)

    assert settings_update.general_parameters is not None
    assert settings_update.general_parameters.nb_years == 1
    assert settings_update.general_parameters.first_month_in_year == Month.JULY
    assert settings_update.adequacy_patch_parameters is None
    assert settings_update.optimization_parameters is None
    assert settings_update.advanced_parameters is None
    assert settings_update.seed_parameters is None


def test_build_study_settings_with_general_parameters_only():
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test_study",
    )

    settings_dict = {
        "general_parameters": {
            "mode": "economy",
            "horizon": "2028-2029",
            "simulation_start": 1,
            "simulation_end": 365,
            "year_by_year": True,
        }
    }

    settings_update = build_study_settings(settings_dict, study_data)

    assert settings_update.general_parameters is not None
    assert settings_update.general_parameters.mode == "economy"
    assert settings_update.general_parameters.horizon == "2028-2029"
    assert settings_update.general_parameters.year_by_year is True
    assert settings_update.adequacy_patch_parameters is None
    assert settings_update.optimization_parameters is None
    assert settings_update.advanced_parameters is None
    assert settings_update.seed_parameters is None


def test_build_study_settings_with_adequacy_parameters_only():
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(
        name="test_study",
    )

    settings_dict = {
        "adequacy": {
            "include_adq_patch": True,
            "price_taking_order": "DENS",
            "include_hurdle_cost_csr": False,
            "check_csr_cost_function": False,
            "threshold_initiate_curtailment_sharing_rule": 1,
            "threshold_display_local_matching_rule_violations": 0,
            "threshold_csr_variable_bounds_relaxation": 7,
            "set_to_null_ntc_from_physical_out_to_physical_in_for_first_step": True,
        }
    }

    settings_update = build_study_settings(settings_dict, study_data)

    assert settings_update.adequacy_patch_parameters is not None
    assert settings_update.adequacy_patch_parameters.include_adq_patch is True
    assert settings_update.adequacy_patch_parameters.price_taking_order == PriceTakingOrder.DENS
    assert settings_update.adequacy_patch_parameters.include_hurdle_cost_csr is False
    assert settings_update.adequacy_patch_parameters.check_csr_cost_function is False
    assert settings_update.adequacy_patch_parameters.threshold_initiate_curtailment_sharing_rule == 1
    assert settings_update.adequacy_patch_parameters.threshold_display_local_matching_rule_violations == 0
    assert settings_update.adequacy_patch_parameters.threshold_csr_variable_bounds_relaxation == 7
    assert (
        settings_update.adequacy_patch_parameters.set_to_null_ntc_from_physical_out_to_physical_in_for_first_step
        is True
    )
    assert settings_update.optimization_parameters is None
    assert settings_update.advanced_parameters is None
    assert settings_update.seed_parameters is None


def test_build_study_settings_with_optimization_parameters():
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test_study")

    settings_dict = {
        "optimization_parameters": {
            "simplex_range": "week",
            "transmission_capacities": "local-values",
            "include_constraints": True,
            "include_hurdlecosts": False,
            "include_tc_minstablepower": True,
        }
    }

    settings_update = build_study_settings(settings_dict, study_data)

    assert settings_update.general_parameters is not None
    assert settings_update.optimization_parameters is not None
    assert settings_update.optimization_parameters.simplex_range == "week"
    assert settings_update.optimization_parameters.transmission_capacities == "local-values"
    assert settings_update.optimization_parameters.include_constraints is True
    assert settings_update.optimization_parameters.include_hurdlecosts is False


def test_build_study_settings_with_advanced_parameters():
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test_study")

    settings_dict = {
        "advanced_parameters": {
            "hydro_heuristic_policy": "accomodate rule curves",
            "hydro_pricing_mode": "fast",
            "power_fluctuations": "free modulations",
            "shedding_policy": "shave peaks",
            "unit_commitment_mode": "fast",
        }
    }

    settings_update = build_study_settings(settings_dict, study_data)

    assert settings_update.advanced_parameters is not None
    assert settings_update.advanced_parameters.hydro_heuristic_policy == "accomodate rule curves"
    assert settings_update.advanced_parameters.hydro_pricing_mode == "fast"
    assert settings_update.advanced_parameters.shedding_policy == "shave peaks"


def test_build_study_settings_with_seed_parameters():
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test_study")

    settings_dict = {
        "seeds_parameters": {
            "seed_tsgen_thermal": 3005489,
            "seed_tsnumbers": 5005489,
            "seed_unsupplied_energy_costs": 6005489,
            "seed_spilled_energy_costs": 7005489,
            "seed_thermal_costs": 8005489,
            "seed_hydro_costs": 9005489,
            "seed_initial_reservoir_levels": 10005489,
        }
    }

    settings_update = build_study_settings(settings_dict, study_data)

    assert settings_update.seed_parameters is not None
    assert settings_update.seed_parameters.seed_tsgen_thermal == 3005489
    assert settings_update.seed_parameters.seed_tsnumbers == 5005489
    assert settings_update.seed_parameters.seed_hydro_costs == 9005489


def test_build_study_settings_with_all_parameters():
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test_study")

    settings_dict = {
        "general_parameters": {
            "mode": "economy",
            "leap_year": True,
        },
        "optimization_parameters": {
            "simplex_range": "week",
            "include_constraints": True,
        },
        "advanced_parameters": {
            "hydro_pricing_mode": "fast",
            "unit_commitment_mode": "fast",
        },
        "seeds_parameters": {
            "seed_tsgen_thermal": 1000,
            "seed_tsnumbers": 2000,
        },
    }

    settings_update = build_study_settings(settings_dict, study_data)

    assert settings_update.general_parameters is not None
    assert settings_update.general_parameters.mode == "economy"
    assert settings_update.general_parameters.leap_year is True
    assert settings_update.optimization_parameters is not None
    assert settings_update.optimization_parameters.simplex_range == "week"
    assert settings_update.advanced_parameters is not None
    assert settings_update.advanced_parameters.hydro_pricing_mode == "fast"
    assert settings_update.seed_parameters is not None
    assert settings_update.seed_parameters.seed_tsgen_thermal == 1000


def test_build_study_settings_filters_none_values():
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test_study")

    settings_dict = {
        "general_parameters": {
            "mode": "economy",
            "leap_year": None,  # None value should be filtered
            "horizon": "2028-2029",
        },
        "optimization_parameters": {
            "simplex_range": "week",
            "include_constraints": None,  # None value should be filtered
        },
    }

    settings_update = build_study_settings(settings_dict, study_data)

    assert settings_update.general_parameters is not None
    assert settings_update.general_parameters.mode == "economy"
    assert settings_update.general_parameters.horizon == "2028-2029"
    # leap_year should not be in the object (should use Pydantic default)
    assert settings_update.optimization_parameters is not None
    assert settings_update.optimization_parameters.simplex_range == "week"


def test_build_study_settings_general_parameters_override_study_data_values():
    from antares.craft import Month
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test_study")

    settings_dict = {
        "general_parameters": {
            "nb_years": 5,  # Override study_data value
            "first_month_in_year": Month.FEBRUARY,  # Override study_data value
            "mode": "economy",
        }
    }

    settings_update = build_study_settings(settings_dict, study_data)

    assert settings_update.general_parameters is not None
    assert settings_update.general_parameters.nb_years == 5
    assert settings_update.general_parameters.first_month_in_year == Month.FEBRUARY
    assert settings_update.general_parameters.mode == "economy"


def test_build_study_settings_empty_parameter_sections():
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test_study")

    settings_dict = {
        "general_parameters": {},
        "optimization_parameters": {},
        "advanced_parameters": {},
        "seeds_parameters": {},
    }

    settings_update = build_study_settings(settings_dict, study_data)

    # Empty parameter sections should result in None (no Pydantic objects created)
    assert settings_update.general_parameters is not None  # But general has defaults
    assert settings_update.optimization_parameters is None
    assert settings_update.advanced_parameters is None
    assert settings_update.seed_parameters is None


def test_build_study_settings_mixed_none_and_valid_values():
    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test_study")

    settings_dict = {
        "general_parameters": {
            "mode": "economy",
            "leap_year": None,
            "year_by_year": True,
            "simulation_synthesis": None,
        },
        "seeds_parameters": {
            "seed_tsgen_thermal": None,
            "seed_tsnumbers": 5000,
            "seed_hydro_costs": None,
        },
    }

    settings_update = build_study_settings(settings_dict, study_data)

    assert settings_update.general_parameters is not None
    assert settings_update.general_parameters.mode == "economy"
    assert settings_update.general_parameters.year_by_year is True
    assert settings_update.seed_parameters is not None
    assert settings_update.seed_parameters.seed_tsnumbers == 5000


@patch("antares.datamanager.generator.generate_study_process.load_virtual_areas_ui_config")
@patch("antares.datamanager.generator.generate_study_process.generator_load_directory")
def test_add_areas_enriches_virtual_areas_with_config(mock_generator_load_directory, mock_load_config):
    """Test that virtual areas are enriched with UI config when present"""
    mock_generator_load_directory.return_value = Path("/mock/load/dir")
    mock_load_config.return_value = {
        "w_hydro_open_at": {
            "x": 300,
            "y": 30,
            "color_r": 86,
            "color_g": 201,
            "color_b": 239,
        }
    }

    mock_study = MagicMock()
    mock_area_obj = MagicMock()
    mock_study.create_area.return_value = mock_area_obj

    from antares.datamanager.models.study_data_json_model import StudyData

    study_data = StudyData(name="test", areas={"W_HYDRO_OPEN_AT": {}, "regular_area": {}})

    add_areas_to_study(mock_study, study_data, set())

    # Verify create_area was called for both areas (without enrichment here)
    assert mock_study.create_area.call_count == 2


@patch("antares.datamanager.generator.generate_study_process.load_virtual_areas_ui_config")
def test_enrich_virtual_areas_ui_with_config(mock_load_config):
    """Test that virtual areas UI is enriched with configuration"""
    from antares.datamanager.generator.generate_study_process import enrich_virtual_areas_ui

    mock_load_config.return_value = {
        "w_hydro_open_at": {
            "x": 300,
            "y": 30,
            "color_r": 86,
            "color_g": 201,
            "color_b": 239,
        }
    }

    mock_study = MagicMock()
    mock_area = MagicMock()
    mock_area.name = "W_HYDRO_OPEN_AT"
    mock_area.ui.x = 100
    mock_area.ui.y = 100
    mock_area.ui.color_rgb = [200, 200, 200]
    mock_study.get_areas.return_value = {"W_HYDRO_OPEN_AT": mock_area}

    enrich_virtual_areas_ui(mock_study, "test_study")

    # Verify area.update_ui was called with correct AreaUiUpdate
    mock_area.update_ui.assert_called_once()
    call_args = mock_area.update_ui.call_args[0][0]  # Get the AreaUiUpdate object
    assert call_args.x == 300
    assert call_args.y == 30
    assert call_args.color_rgb == [86, 201, 239]
    mock_load_config.assert_called_once()
    mock_study.get_areas.assert_called_once()


@patch("antares.datamanager.generator.generate_study_process.load_virtual_areas_ui_config")
def test_enrich_virtual_areas_ui_with_no_config(mock_load_config):
    """Test that enrichment is skipped when config is empty"""
    from antares.datamanager.generator.generate_study_process import enrich_virtual_areas_ui

    mock_load_config.return_value = {}  # No config loaded

    mock_study = MagicMock()
    mock_area = MagicMock()
    mock_area.name = "regular_area"
    original_x = 100
    original_y = 100
    mock_area.ui.x = original_x
    mock_area.ui.y = original_y
    mock_study.get_areas.return_value = {"regular_area": mock_area}

    enrich_virtual_areas_ui(mock_study, "test_study")

    # Verify no enrichment occurred (function returned early with empty config)
    # get_areas should NOT be called since we return early
    mock_load_config.assert_called_once()
    mock_study.get_areas.assert_not_called()
