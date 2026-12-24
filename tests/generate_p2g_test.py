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

from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd

from antares.craft import (
    AdequacyPatchMode,
    AreaProperties,
    BindingConstraintFrequency,
    BindingConstraintOperator,
    LinkData,
    LinkProperties,
    Study,
    create_study_local,
    read_study_local,
)
from antares.craft.exceptions.exceptions import BindingConstraintCreationError
from antares.craft.model.renewable import RenewableCluster
from antares.datamanager.exceptions.exceptions import P2GGenerationError
from antares.datamanager.generator.generate_p2g import (
    AREA_PREFIX,
    BINDING_CONSTRAINT_HOURLY_ROWS,
    EXPECTED_HOURS,
    HURDLE_COSTS_DIRECT,
    HURDLE_COSTS_INDIRECT,
    P2G_FATAL_BAND_PREFIX,
    P2G_TYPES,
    _extract_hourly_series,
    _generate_link_series,
    _resolve_and_validate_arrow_path,
    build_area_properties,
    build_binding_constraint,
    compute_total_links_capacity,
    create_p2g_asservi_links,
    create_p2g_links,
    generate_h2_profile_time_series,
    generate_modulation_matrix,
    generate_p2g,
    generate_profile_hydro,
    get_mean_load_factor,
    p2g_market_modulation_output_directory,
)


def _make_mock_res_cluster(time_series: pd.DataFrame | None, name: str = "cluster") -> MagicMock:
    cluster = MagicMock(spec=RenewableCluster)
    cluster.name = name
    cluster.properties = {}
    cluster.get_timeseries.return_value = time_series
    return cluster


# ---------------------------------------------------------------------------
# Tests: build_area_properties
# ---------------------------------------------------------------------------


def test_build_area_properties():
    assert build_area_properties(None) is None
    assert build_area_properties("not_a_dict") is None

    empty_props = build_area_properties({})
    assert isinstance(empty_props, AreaProperties)

    props_dict = {
        "energy_cost_unsupplied": 3000.0,
        "energy_cost_spilled": 0.0,
        "adequacy_patch_mode": AdequacyPatchMode.VIRTUAL,
        "nominal_capacity": 4000,
        "cost": 78.0,
    }
    props = build_area_properties(props_dict)
    assert isinstance(props, AreaProperties)
    assert props.energy_cost_unsupplied == 3000.0
    assert props.energy_cost_spilled == 0.0
    assert props.adequacy_patch_mode == AdequacyPatchMode.VIRTUAL


# ---------------------------------------------------------------------------
# Tests: get_mean_load_factor
# ---------------------------------------------------------------------------


def test_get_mean_load_factor_none_or_empty():
    assert get_mean_load_factor(None) == 0.0

    cluster_none = _make_mock_res_cluster(None)
    assert get_mean_load_factor(cluster_none) == 0.0

    cluster_empty = _make_mock_res_cluster(pd.DataFrame())
    assert get_mean_load_factor(cluster_empty) == 0.0


def test_get_mean_load_factor_valid():
    df = pd.DataFrame({"col1": [0.2, 0.4], "col2": [0.6, 0.8]})
    cluster = _make_mock_res_cluster(df)
    assert pytest.approx(get_mean_load_factor(cluster)) == 0.5


# ---------------------------------------------------------------------------
# Tests: _generate_link_series
# ---------------------------------------------------------------------------


def test_generate_link_series():
    df = _generate_link_series()
    assert isinstance(df, pd.DataFrame)
    assert df.shape == (EXPECTED_HOURS, 6)
    assert np.all(df.iloc[:, 0].to_numpy() == HURDLE_COSTS_DIRECT)
    assert np.all(df.iloc[:, 1].to_numpy() == HURDLE_COSTS_INDIRECT)
    for col_idx in range(2, 6):
        assert np.all(df.iloc[:, col_idx].to_numpy() == 0.0)


# ---------------------------------------------------------------------------
# Tests: generate_h2_profile_time_series
# ---------------------------------------------------------------------------


def test_generate_h2_profile_time_series_missing_ts():
    cluster_pv_valid = _make_mock_res_cluster(pd.DataFrame(np.ones((EXPECTED_HOURS, 1))))
    cluster_wind_valid = _make_mock_res_cluster(pd.DataFrame(np.ones((EXPECTED_HOURS, 1))))

    with pytest.raises(P2GGenerationError, match="manquantes"):
        generate_h2_profile_time_series(None, cluster_wind_valid, 100.0, 100.0, 50.0)

    with pytest.raises(P2GGenerationError, match="manquantes"):
        generate_h2_profile_time_series(cluster_pv_valid, None, 100.0, 100.0, 50.0)

    cluster_pv = _make_mock_res_cluster(None)
    cluster_wind = _make_mock_res_cluster(pd.DataFrame(np.ones((EXPECTED_HOURS, 1))))

    with pytest.raises(P2GGenerationError, match="manquantes"):
        generate_h2_profile_time_series(cluster_pv, cluster_wind, 100.0, 100.0, 50.0)

    cluster_wind_none = _make_mock_res_cluster(None)

    with pytest.raises(P2GGenerationError, match="manquantes"):
        generate_h2_profile_time_series(cluster_pv_valid, cluster_wind_none, 100.0, 100.0, 50.0)


def test_generate_h2_profile_time_series_invalid_hours():
    df_short = pd.DataFrame(np.ones((100, 1)))
    cluster_pv = _make_mock_res_cluster(df_short)
    cluster_wind = _make_mock_res_cluster(df_short)

    with pytest.raises(P2GGenerationError, match=f"doivent comporter {EXPECTED_HOURS} lignes"):
        generate_h2_profile_time_series(cluster_pv, cluster_wind, 100.0, 100.0, 50.0)


def test_generate_h2_profile_time_series_shape_mismatch():
    df_pv = pd.DataFrame(np.ones((EXPECTED_HOURS, 1)))
    df_wind = pd.DataFrame(np.ones((EXPECTED_HOURS, 2)))
    cluster_pv = _make_mock_res_cluster(df_pv)
    cluster_wind = _make_mock_res_cluster(df_wind)

    with pytest.raises(P2GGenerationError, match="Incohérence du nombre de colonnes/scénarios"):
        generate_h2_profile_time_series(cluster_pv, cluster_wind, 100.0, 100.0, 50.0)


def test_generate_h2_profile_time_series_success():
    # PV: 0.5, Wind: 0.5, Cap PV: 100, Cap Wind: 200 -> Prod = 50 + 100 = 150
    # Capacity P2G = 120 -> Plafonnement à 120
    df_pv = pd.DataFrame({"sc_1": [0.5] * EXPECTED_HOURS, "sc_2": [0.1] * EXPECTED_HOURS})
    df_wind = pd.DataFrame({"sc_1": [0.5] * EXPECTED_HOURS, "sc_2": [0.2] * EXPECTED_HOURS})
    cluster_pv = _make_mock_res_cluster(df_pv)
    cluster_wind = _make_mock_res_cluster(df_wind)

    result = generate_h2_profile_time_series(
        cluster_solar_pv=cluster_pv,
        cluster_wind_onshore=cluster_wind,
        capacity_pv_virtual=100.0,
        capacity_onshore_virtual=200.0,
        capacity_p2g=120.0,
    )

    assert result.shape == (EXPECTED_HOURS, 2)
    assert list(result.columns) == ["sc_1", "sc_2"]
    # sc_1: min(0.5*100 + 0.5*200, 120) = min(150, 120) = 120
    assert np.allclose(result["sc_1"].to_numpy(), 120.0)
    # sc_2: min(0.1*100 + 0.2*200, 120) = min(50, 120) = 50
    assert np.allclose(result["sc_2"].to_numpy(), 50.0)


# ---------------------------------------------------------------------------
# Tests: p2g_market_modulation_output_directory
# ---------------------------------------------------------------------------


def test_p2g_market_modulation_output_directory(tmp_path):
    with patch("antares.datamanager.generator.generate_p2g.settings") as mock_settings:
        mock_settings.p2g_market_modulation_output_directory = tmp_path
        assert p2g_market_modulation_output_directory() == tmp_path


# ---------------------------------------------------------------------------
# Tests: _resolve_and_validate_arrow_path
# ---------------------------------------------------------------------------


def test_resolve_and_validate_arrow_path_invalid_filename(tmp_path):
    with pytest.raises(P2GGenerationError, match="P2G series filename must be a non-empty string"):
        _resolve_and_validate_arrow_path(tmp_path, "")

    with pytest.raises(P2GGenerationError, match="P2G series filename must be a non-empty string"):
        _resolve_and_validate_arrow_path(tmp_path, None)  # type: ignore[arg-type]


def test_resolve_and_validate_arrow_path_invalid_extension(tmp_path):
    with pytest.raises(P2GGenerationError, match="Unexpected P2G file extension for 'file.csv', expected .arrow"):
        _resolve_and_validate_arrow_path(tmp_path, "file.csv")


def test_resolve_and_validate_arrow_path_outside_allowed_directory(tmp_path):
    with pytest.raises(P2GGenerationError, match="P2G series path outside allowed directory"):
        _resolve_and_validate_arrow_path(tmp_path, "../outside.arrow")


def test_resolve_and_validate_arrow_path_file_not_found(tmp_path):
    with pytest.raises(FileNotFoundError, match="P2G series file not found"):
        _resolve_and_validate_arrow_path(tmp_path, "missing.arrow")


def test_resolve_and_validate_arrow_path_success(tmp_path):
    arrow_file = tmp_path / "valid.arrow"
    arrow_file.touch()

    resolved_path = _resolve_and_validate_arrow_path(tmp_path, "valid.arrow")
    assert resolved_path == arrow_file.resolve()

    resolved_path_str = _resolve_and_validate_arrow_path(str(tmp_path), "valid.arrow")
    assert resolved_path_str == arrow_file.resolve()

    used_files = set()
    resolved_path_used = _resolve_and_validate_arrow_path(tmp_path, "valid.arrow", used_files=used_files)
    assert resolved_path_used == arrow_file.resolve()
    assert arrow_file.resolve() in used_files


# ---------------------------------------------------------------------------
# Tests: _extract_hourly_series
# ---------------------------------------------------------------------------


def test_extract_hourly_series_empty_df():
    with pytest.raises(P2GGenerationError, match="P2G .arrow file has no time series column"):
        _extract_hourly_series(pd.DataFrame(), "test.arrow", "H2")


def test_extract_hourly_series_invalid_rows():
    df = pd.DataFrame({"H2": [1.0] * 100})
    with pytest.raises(P2GGenerationError, match=f"P2G .arrow file must contain {EXPECTED_HOURS} rows"):
        _extract_hourly_series(df, "test.arrow", "H2")


def test_extract_hourly_series_missing_column():
    df = pd.DataFrame({"Gas": [1.0] * EXPECTED_HOURS})
    with pytest.raises(KeyError):
        _extract_hourly_series(df, "test.arrow", "H2")


def test_extract_hourly_series_invalid_values():
    df = pd.DataFrame({"H2": ["invalid"] * EXPECTED_HOURS})
    with pytest.raises(P2GGenerationError, match="P2G .arrow file contains invalid values"):
        _extract_hourly_series(df, "test.arrow", "H2")


def test_extract_hourly_series_success():
    df = pd.DataFrame({"H2": [1.5] * EXPECTED_HOURS, "Gas": [2.0] * EXPECTED_HOURS})
    series = _extract_hourly_series(df, "test.arrow", "H2")
    assert len(series) == EXPECTED_HOURS
    assert np.allclose(series.to_numpy(), 1.5)


# ---------------------------------------------------------------------------
# Tests: generate_modulation_matrix
# ---------------------------------------------------------------------------


def test_generate_modulation_matrix_base_dir_not_found(tmp_path):
    non_existent_dir = tmp_path / "non_existent"
    with patch("antares.datamanager.generator.generate_p2g.p2g_market_modulation_output_directory") as mock_dir:
        mock_dir.return_value = non_existent_dir
        with pytest.raises(FileNotFoundError, match="Fichier de modulation introuvable"):
            generate_modulation_matrix("mod.arrow", "H2")


def test_generate_modulation_matrix_contains_nan(tmp_path):
    arrow_file = tmp_path / "mod.arrow"
    values = [1.0] * EXPECTED_HOURS
    values[10] = np.nan
    pd.DataFrame({"H2": values}).to_feather(arrow_file)

    with patch("antares.datamanager.generator.generate_p2g.p2g_market_modulation_output_directory") as mock_dir:
        mock_dir.return_value = tmp_path
        with pytest.raises(ValueError, match="contient des valeurs non numériques ou manquantes"):
            generate_modulation_matrix("mod.arrow", "H2")


def test_generate_modulation_matrix_invalid_rows(tmp_path):
    arrow_file = tmp_path / "mod.arrow"
    pd.DataFrame({"H2": [1.0] * 100}).to_feather(arrow_file)

    with patch("antares.datamanager.generator.generate_p2g.p2g_market_modulation_output_directory") as mock_dir:
        mock_dir.return_value = tmp_path
        with pytest.raises(P2GGenerationError, match=f"P2G .arrow file must contain {EXPECTED_HOURS} rows"):
            generate_modulation_matrix("mod.arrow", "H2")


def test_generate_modulation_matrix_success(tmp_path):
    arrow_file = tmp_path / "mod.arrow"
    expected_values = np.array([float(i % 10) for i in range(EXPECTED_HOURS)])
    pd.DataFrame({"H2": expected_values, "Gas": [0.5] * EXPECTED_HOURS}).to_feather(arrow_file)

    used_files = set()
    with patch("antares.datamanager.generator.generate_p2g.p2g_market_modulation_output_directory") as mock_dir:
        mock_dir.return_value = tmp_path
        df = generate_modulation_matrix("mod.arrow", "H2", used_files=used_files)

        assert df.shape == (EXPECTED_HOURS, 4)
        # Column 0: values, Column 1: values, Column 2: 1s, Column 3: 0s
        assert np.allclose(df.iloc[:, 0].to_numpy(), expected_values)
        assert np.allclose(df.iloc[:, 1].to_numpy(), expected_values)
        assert np.all(df.iloc[:, 2].to_numpy() == 1)
        assert np.all(df.iloc[:, 3].to_numpy() == 0)
        assert arrow_file.resolve() in used_files


# ---------------------------------------------------------------------------
# Tests: generate_profile_hydro
# ---------------------------------------------------------------------------


def test_generate_profile_H2_with_zero_load_factors():
    df_zeros = pd.DataFrame(np.zeros((EXPECTED_HOURS, 1)))
    cluster_pv = _make_mock_res_cluster(df_zeros, name="solar_pv")
    cluster_wind = _make_mock_res_cluster(df_zeros, name="wind_onshore")

    res_clusters = {"solar_pv": cluster_pv, "wind_onshore": cluster_wind}
    area_link = {"capacity": 100.0, "part_pv_mix": 0.4}
    parameters = {
        "FC_electrolyseur": 0.6,
        "Facteur_surdimension_ENR": 1.2,
    }

    result = generate_profile_hydro(res_clusters, area_link, parameters)
    assert result.shape == (EXPECTED_HOURS, 1)
    assert np.all(result.to_numpy() == 0.0)


def test_generate_profile_H2_nominal():
    # PV average = 0.2, Wind average = 0.4
    df_pv = pd.DataFrame({"s1": [0.2] * EXPECTED_HOURS})
    df_wind = pd.DataFrame({"s1": [0.4] * EXPECTED_HOURS})
    cluster_pv = _make_mock_res_cluster(df_pv, name="solar_pv")
    cluster_wind = _make_mock_res_cluster(df_wind, name="wind_onshore")

    res_clusters = {"solar_pv": cluster_pv, "wind_onshore": cluster_wind}
    area_link = {"capacity": 1000.0, "part_pv_mix": 0.5}
    parameters = {
        "FC_electrolyseur": 0.5,
        "Facteur_surdimension_ENR": 1.0,
    }

    result = generate_profile_hydro(res_clusters, area_link, parameters)
    assert result.shape == (EXPECTED_HOURS, 1)
    assert not result.empty
    assert (result.to_numpy() <= 1000.0).all()


def test_generate_profile_h2_default_parameters():
    df_pv = pd.DataFrame({"s1": [0.2] * EXPECTED_HOURS})
    df_wind = pd.DataFrame({"s1": [0.4] * EXPECTED_HOURS})
    cluster_pv = _make_mock_res_cluster(df_pv, name="solar_pv")
    cluster_wind = _make_mock_res_cluster(df_wind, name="wind_onshore")

    res_clusters = {"solar_pv": cluster_pv, "wind_onshore": cluster_wind}
    area_link = {"capacity": 500.0, "part_pv_mix": 0.5}

    # Parameters with missing or non-float values use default values (fc_elec=0.0 -> profile is 0)
    parameters_missing = {
        "Facteur_surdimension_ENR": 1.2,
    }
    result = generate_profile_hydro(res_clusters, area_link, parameters_missing)
    assert result.shape == (EXPECTED_HOURS, 1)
    assert np.all(result.to_numpy() == 0.0)

    parameters_invalid = {
        "FC_electrolyseur": "not_a_number",
        "Facteur_surdimension_ENR": "invalid",
    }
    area_link_invalid = {"capacity": 500.0, "part_pv_mix": "invalid"}
    result_invalid = generate_profile_hydro(res_clusters, area_link_invalid, parameters_invalid)
    assert result_invalid.shape == (EXPECTED_HOURS, 1)
    assert np.all(result_invalid.to_numpy() == 0.0)


def test_generate_profile_h2_cluster_discovery_by_group():
    df_pv = pd.DataFrame({"s1": [0.2] * EXPECTED_HOURS})
    df_wind = pd.DataFrame({"s1": [0.4] * EXPECTED_HOURS})

    cluster_pv = MagicMock()
    cluster_pv.name = "fr_pv_cluster_1"
    mock_prop_pv = MagicMock()
    mock_prop_pv.group = "Solar PV"
    cluster_pv.properties = mock_prop_pv
    cluster_pv.get_timeseries.return_value = df_pv

    cluster_wind = MagicMock()
    cluster_wind.name = "fr_wind_cluster_1"
    mock_prop_wind = MagicMock()
    mock_prop_wind.group = "Wind Onshore"
    cluster_wind.properties = mock_prop_wind
    cluster_wind.get_timeseries.return_value = df_wind

    res_clusters = {"solar_pv": cluster_pv, "wind_onshore": cluster_wind}
    area_link = {"capacity": 1000.0, "part_pv_mix": 0.5}
    parameters = {
        "FC_electrolyseur": 0.5,
        "Facteur_surdimension_ENR": 1.0,
    }

    result = generate_profile_hydro(res_clusters, area_link, parameters)
    assert result.shape == (EXPECTED_HOURS, 1)
    assert not result.empty


@pytest.mark.parametrize(
    ("used_group", "part_pv_mix"),
    [("wind_onshore", 0.0), ("solar_pv", 1.0)],
)
def test_generate_profile_h2_should_use_only_technology_with_whole_share(used_group, part_pv_mix):
    res_clusters = {used_group: _make_mock_res_cluster(pd.DataFrame({"s1": [0.5] * EXPECTED_HOURS}))}
    area_link = {"capacity": 1000.0, "part_pv_mix": part_pv_mix}
    parameters = {"FC_electrolyseur": 0.5, "Facteur_surdimension_ENR": 1.0}

    result = generate_profile_hydro(res_clusters, area_link, parameters)

    # Whole supply on one technology: virtual capacity 1000 MW, profile = 0.5 * 1000
    assert result.shape == (EXPECTED_HOURS, 1)
    assert np.allclose(result.to_numpy(), 500.0)


# ---------------------------------------------------------------------------
# Tests: compute_total_links_capacity
# ---------------------------------------------------------------------------


def test_compute_total_links_capacity_none_or_invalid():
    assert compute_total_links_capacity(None) == 0.0
    assert compute_total_links_capacity("invalid") == 0.0
    assert compute_total_links_capacity([]) == 0.0


def test_compute_total_links_capacity_valid_and_mixed():
    links_data = {
        "FR": {"capacity": 1500},
        "BE": {"capacity": "3456"},
        "DE": {"capacity": "not_a_number"},
        "NL": {"invalid_key": 100},
        "ES": "not_a_dict",
    }
    assert compute_total_links_capacity(links_data) == 4956.0


# ---------------------------------------------------------------------------
# Tests: build_binding_constraint
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("area_name", "area_id"), [("FR", "fr"), ("fr", "fr"), ("Fr!West", "fr west")])
def test_build_binding_constraint(area_name, area_id):
    study = MagicMock(spec=Study)
    build_binding_constraint(study, area_name, 300.0)

    study.create_binding_constraint.assert_called_once()
    call_kwargs = study.create_binding_constraint.call_args.kwargs

    assert call_kwargs["name"] == f"{P2G_FATAL_BAND_PREFIX}{area_name}"
    assert call_kwargs["properties"].enabled is True
    assert call_kwargs["properties"].time_step == BindingConstraintFrequency.HOURLY
    assert call_kwargs["properties"].operator == BindingConstraintOperator.GREATER

    terms = call_kwargs["terms"]
    assert len(terms) == 1
    assert terms[0].weight == 1
    assert terms[0].data == LinkData(area1=area_id, area2="z_p2g_base")

    rhs = call_kwargs["greater_term_matrix"]
    assert rhs.shape == (BINDING_CONSTRAINT_HOURLY_ROWS, 1)
    assert np.all(rhs.to_numpy() == 300.0)


def test_create_p2g_links_persists_constraint_with_area_ids(tmp_path):
    study = create_study_local("p2g-ids", "9.2", tmp_path)
    study.create_area(area_name="FR")
    study.create_area(area_name="z_P2G_base")

    create_p2g_links(study, "z_P2G_base", "base", {"links": {"FR": {"capacity": 1000, "fatal_band": 300}}})

    reloaded = read_study_local(tmp_path / "p2g-ids")
    constraint = next(iter(reloaded.get_binding_constraints().values()))
    assert constraint.name == "P2G_fatalband_FR"
    term = next(iter(constraint.get_terms().values()))
    assert term.data == LinkData(area1="fr", area2="z_p2g_base")
    assert term.weight == 1
    rhs = constraint.get_greater_term_matrix()
    assert rhs.shape == (BINDING_CONSTRAINT_HOURLY_ROWS, 1)
    assert (rhs == 300).all(axis=None)


@pytest.mark.xfail(
    reason="antares.craft does not validate link existence before creating binding constraint. "
           "This is a limitation in the antares-craft library, not in this code."
)
def test_build_binding_constraint_rejects_missing_link(tmp_path):
    study = create_study_local("p2g-missing", "9.2", tmp_path)
    study.create_area(area_name="FR")
    study.create_area(area_name="z_P2G_base")

    with pytest.raises(BindingConstraintCreationError, match="Link 'fr / z_p2g_base' does not exist"):
        build_binding_constraint(study, "FR", 300)


# ---------------------------------------------------------------------------
# Tests: create_p2g_links
# ---------------------------------------------------------------------------


def test_create_p2g_links_empty():
    study = MagicMock(spec=Study)
    assert create_p2g_links(study, f"{AREA_PREFIX}base", "base", {}) is None
    study.create_link.assert_not_called()


def test_create_p2g_links_base():
    study = MagicMock(spec=Study)
    mock_link = MagicMock()
    study.create_link.return_value = mock_link

    type_data = {
        "links": {
            "FR": {"capacity": 1500, "fatal_band": 300},
            "BE": {"capacity": 3456, "fatal_band": 200},
        }
    }

    create_p2g_links(study, f"{AREA_PREFIX}base", "base", type_data)

    assert study.create_link.call_count == 2
    study.create_link.assert_any_call(
        area_from="FR", area_to=f"{AREA_PREFIX}base", properties=LinkProperties(hurdles_cost=True)
    )
    study.create_link.assert_any_call(
        area_from="BE", area_to=f"{AREA_PREFIX}base", properties=LinkProperties(hurdles_cost=True)
    )
    assert study.create_binding_constraint.call_count == 2
    assert mock_link.set_capacity_direct.call_count == 2
    assert mock_link.set_parameters.call_count == 2


def test_create_p2g_links_base_zero_and_missing_fatal_band():
    study = MagicMock(spec=Study)
    study.create_link.return_value = MagicMock()

    type_data = {
        "links": {
            "AT": {"capacity": 16.68, "fatal_band": 6},
            "BE": {"capacity": 8.5},
            "DEKF": {"capacity": 10, "fatal_band": 0},
            "ES": {"capacity": 12, "fatal_band": None},
        }
    }

    create_p2g_links(study, f"{AREA_PREFIX}base", "base", type_data)

    constraint_calls = study.create_binding_constraint.call_args_list
    assert [call.kwargs["name"] for call in constraint_calls] == [
        f"{P2G_FATAL_BAND_PREFIX}AT",
        f"{P2G_FATAL_BAND_PREFIX}DEKF",
    ]
    assert np.all(constraint_calls[0].kwargs["greater_term_matrix"].to_numpy() == 6)
    assert np.all(constraint_calls[1].kwargs["greater_term_matrix"].to_numpy() == 0)


def test_create_p2g_links_non_base():
    study = MagicMock(spec=Study)
    mock_link = MagicMock()
    study.create_link.return_value = mock_link

    type_data = {
        "links": {
            "FR": {"capacity": 250},
        }
    }

    create_p2g_links(study, f"{AREA_PREFIX}marg", "marg", type_data)

    study.create_link.assert_called_once_with(
        area_from="FR", area_to=f"{AREA_PREFIX}marg", properties=LinkProperties(hurdles_cost=True)
    )
    mock_link.set_capacity_direct.assert_called_once()
    mock_link.set_parameters.assert_called_once()
    study.create_binding_constraint.assert_not_called()


# ---------------------------------------------------------------------------
# Tests: create_p2g_asservi_links
# ---------------------------------------------------------------------------


def test_create_p2g_asservi_links_empty():
    study = MagicMock(spec=Study)
    assert create_p2g_asservi_links(study, f"{AREA_PREFIX}asservi", {}) is None


def test_create_p2g_asservi_links_success():
    study = MagicMock(spec=Study)
    mock_link = MagicMock()
    study.create_link.return_value = mock_link

    # Area mock
    area_fr = MagicMock()
    area_be = MagicMock()

    df_pv = pd.DataFrame({"s1": [0.2] * EXPECTED_HOURS})
    df_wind = pd.DataFrame({"s1": [0.4] * EXPECTED_HOURS})
    cluster_pv = _make_mock_res_cluster(df_pv, "solar_pv")
    cluster_wind = _make_mock_res_cluster(df_wind, "wind_onshore")

    area_fr.get_renewables.return_value = {"solar_pv": cluster_pv, "wind_onshore": cluster_wind}
    area_be.get_renewables.return_value = {"solar_pv": cluster_pv, "wind_onshore": cluster_wind}

    study.get_areas.return_value = {"fr": area_fr, "be": area_be}

    type_data = {
        "links": {
            "FR": {"capacity": 140, "part_pv_mix": 0.5},
            "BE": {"capacity": 300, "part_pv_mix": 0.5},
        },
        "parameters": {
            "FC_electrolyseur": 0.5,
            "Facteur_surdimension_ENR": 1.2,
        },
    }

    total_profile = create_p2g_asservi_links(study, f"{AREA_PREFIX}asservi", type_data)

    assert study.create_link.call_count == 2
    study.create_link.assert_any_call(
        area_from="FR", area_to=f"{AREA_PREFIX}asservi", properties=LinkProperties(hurdles_cost=True)
    )
    study.create_link.assert_any_call(
        area_from="BE", area_to=f"{AREA_PREFIX}asservi", properties=LinkProperties(hurdles_cost=True)
    )
    assert mock_link.set_capacity_direct.call_count == 2
    assert mock_link.set_parameters.call_count == 2
    assert total_profile is not None
    assert total_profile.shape == (EXPECTED_HOURS, 1)


@patch("antares.datamanager.generator.generate_p2g.generate_profile_hydro")
def test_create_p2g_asservi_links_sets_zero_indirect_capacity_for_each_profile(mock_generate_profile):
    study = MagicMock(spec=Study)
    links = [MagicMock(), MagicMock()]
    study.create_link.side_effect = links
    area = MagicMock()
    area.get_renewables.return_value = {"solar_pv": MagicMock()}
    study.get_areas.return_value = {"fr": area, "be": area}
    profiles = [
        pd.DataFrame({"first": [1.0, 2.0], "second": [3.0, 4.0]}, index=[10, 20]),
        pd.DataFrame({"first": [5.0, 6.0], "second": [7.0, 8.0]}, index=[10, 20]),
    ]
    mock_generate_profile.side_effect = profiles

    total_profile = create_p2g_asservi_links(
        study, f"{AREA_PREFIX}asservi", {"links": {"FR": {"capacity": 1}, "BE": {"capacity": 2}}}
    )

    for link, profile in zip(links, profiles):
        link.set_capacity_direct.assert_called_once()
        pd.testing.assert_frame_equal(link.set_capacity_direct.call_args.args[0], profile)
        link.set_capacity_indirect.assert_called_once()
        indirect = link.set_capacity_indirect.call_args.args[0]
        pd.testing.assert_frame_equal(indirect, pd.DataFrame(0.0, index=profile.index, columns=profile.columns))
    pd.testing.assert_frame_equal(total_profile, profiles[0] + profiles[1])


@patch("antares.datamanager.generator.generate_p2g.generate_profile_hydro")
def test_create_p2g_asservi_links_persists_zero_indirect_capacity(mock_generate_profile, tmp_path):
    real_study = create_study_local("p2g-asservi", "9.2", tmp_path)
    real_study.create_area(area_name="FR")
    real_study.create_area(area_name="z_P2G_asservi")
    study = MagicMock(spec=Study)
    study.create_link.side_effect = real_study.create_link
    area = MagicMock()
    area.get_renewables.return_value = {"solar_pv": MagicMock()}
    study.get_areas.return_value = {"fr": area}
    profile = pd.DataFrame({"first": np.full(EXPECTED_HOURS, 10.0), "second": np.full(EXPECTED_HOURS, 20.0)})
    mock_generate_profile.return_value = profile

    total_profile = create_p2g_asservi_links(study, f"{AREA_PREFIX}asservi", {"links": {"FR": {"capacity": 20}}})

    pd.testing.assert_frame_equal(total_profile, profile)
    reloaded = read_study_local(tmp_path / "p2g-asservi")
    link = next(iter(reloaded.get_links().values()))
    direct = link.get_capacity_direct()
    indirect = link.get_capacity_indirect()
    assert direct.shape == indirect.shape == profile.shape
    np.testing.assert_array_equal(direct.to_numpy(), profile.to_numpy())
    np.testing.assert_array_equal(indirect.to_numpy(), np.zeros(profile.shape))


def test_create_p2g_asservi_links_case_insensitive_areas():
    study = MagicMock(spec=Study)
    mock_link = MagicMock()
    study.create_link.return_value = mock_link

    area_fr = MagicMock()
    df_pv = pd.DataFrame({"s1": [0.2] * EXPECTED_HOURS})
    df_wind = pd.DataFrame({"s1": [0.4] * EXPECTED_HOURS})
    cluster_pv = _make_mock_res_cluster(df_pv, "solar_pv")
    cluster_wind = _make_mock_res_cluster(df_wind, "wind_onshore")
    area_fr.get_renewables.return_value = {"solar_pv": cluster_pv, "wind_onshore": cluster_wind}

    # Study get_areas() returns dict keyed by lowercase area names
    study.get_areas.return_value = {"fr": area_fr}

    type_data = {
        "links": {
            "FR": {"capacity": 140, "part_pv_mix": 0.5},
        },
        "parameters": {
            "FC_electrolyseur": 0.5,
            "Facteur_surdimension_ENR": 1.2,
        },
    }

    total_profile = create_p2g_asservi_links(study, f"{AREA_PREFIX}asservi", type_data)
    assert study.create_link.call_count == 1
    study.create_link.assert_called_once_with(
        area_from="FR", area_to=f"{AREA_PREFIX}asservi", properties=LinkProperties(hurdles_cost=True)
    )
    assert mock_link.set_capacity_direct.call_count == 1
    assert mock_link.set_parameters.call_count == 1
    assert total_profile is not None


def test_create_p2g_asservi_links_missing_area_or_renewables():
    study = MagicMock(spec=Study)
    area_be = MagicMock()
    area_be.get_renewables.return_value = {}  # Empty renewables
    study.get_areas.return_value = {"fr": None, "be": area_be}

    type_data = {
        "links": {
            "FR": {"capacity": 140, "part_pv_mix": 0.5},  # FR is None in study areas
            "BE": {"capacity": 300, "part_pv_mix": 0.5},  # BE has empty renewables
        },
        "parameters": {
            "FC_electrolyseur": 0.5,
            "Facteur_surdimension_ENR": 1.2,
        },
    }

    total_profile = create_p2g_asservi_links(study, f"{AREA_PREFIX}asservi", type_data)
    assert total_profile is None
    study.create_link.assert_not_called()


# ---------------------------------------------------------------------------
# Tests: generate_p2g full workflow
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("base_capacity", [1500, 0])
@patch("antares.datamanager.generator.generate_p2g.generate_modulation_matrix")
def test_generate_p2g_complete(mock_gen_modulation, base_capacity):
    mock_gen_modulation.return_value = pd.DataFrame(np.ones((EXPECTED_HOURS, 4)))

    study = MagicMock(spec=Study)
    mock_area = MagicMock()
    mock_thermal_cluster = MagicMock()
    mock_area.create_thermal_cluster.return_value = mock_thermal_cluster
    study.create_area.return_value = mock_area

    # Renewables for asservi
    area_fr = MagicMock()
    df_pv = pd.DataFrame({"s1": [0.2] * EXPECTED_HOURS})
    df_wind = pd.DataFrame({"s1": [0.4] * EXPECTED_HOURS})
    cluster_pv = _make_mock_res_cluster(df_pv, "solar_pv")
    cluster_wind = _make_mock_res_cluster(df_wind, "wind_onshore")
    area_fr.get_renewables.return_value = {"solar_pv": cluster_pv, "wind_onshore": cluster_wind}
    study.get_areas.return_value = {"fr": area_fr}

    data_p2g = {
        "market_modulation": "modulation.arrow",
        "base": {
            "properties": {
                "adequacy_patch_mode": AdequacyPatchMode.VIRTUAL,
                "nominal_capacity": 4000,
                "cost": 78.0,
            },
            "modulation": "H2",
            "links": {"FR": {"capacity": base_capacity, "fatal_band": 300}},
        },
        "marg": {
            "properties": {
                "adequacy_patch_mode": AdequacyPatchMode.VIRTUAL,
                "nominal_capacity": 5000,
                "cost": 78.0,
            },
            "modulation": "Gas",
            "links": {"FR": {"capacity": 250}},
        },
        "methanation": {
            "properties": {
                "adequacy_patch_mode": AdequacyPatchMode.VIRTUAL,
                "nominal_capacity": 3890,
                "cost": 78.0,
            },
            "links": {"FR": {"capacity": 300}},
        },
        "asservi": {
            "properties": {
                "adequacy_patch_mode": AdequacyPatchMode.OUTSIDE,
                "nominal_capacity": 2500,
                "cost": 78.0,
            },
            "modulation": "H2",
            "links": {"FR": {"capacity": 140, "part_pv_mix": 0.9}},
            "parameters": {
                "FC_electrolyseur": 0.5,
                "Facteur_surdimension_ENR": 1.2,
            },
        },
    }

    used_files = set()
    generate_p2g(study=study, data_p2g=data_p2g, used_files=used_files)

    expected_types = P2G_TYPES if base_capacity != 0 else P2G_TYPES - {"base"}
    assert study.create_area.call_count == len(expected_types)
    # Verify properties passed to create_area
    created_area_names = [call.kwargs.get("area_name") for call in study.create_area.call_args_list]
    assert set(created_area_names) == {f"{AREA_PREFIX}{p2g_type}" for p2g_type in expected_types}

    # Check thermal clusters
    assert mock_area.create_thermal_cluster.call_count == len(expected_types)
    # Check set_load called for each virtual area
    assert mock_area.set_load.call_count == len(expected_types)
    expected_modulations = 3 if base_capacity != 0 else 2
    assert mock_gen_modulation.call_count == expected_modulations
    mock_gen_modulation.assert_any_call(
        modulation_file_name="modulation.arrow", modulation_name="H2", used_files=used_files
    )
    mock_gen_modulation.assert_any_call(
        modulation_file_name="modulation.arrow", modulation_name="Gas", used_files=used_files
    )
    assert mock_thermal_cluster.set_prepro_modulation.call_count == expected_modulations
    assert study.create_link.call_count == len(expected_types)
    assert study.create_binding_constraint.call_count == (1 if base_capacity != 0 else 0)


def test_generate_p2g_without_market_modulation():
    study = MagicMock(spec=Study)
    mock_area = MagicMock()
    mock_thermal_cluster = MagicMock()
    mock_area.create_thermal_cluster.return_value = mock_thermal_cluster
    study.create_area.return_value = mock_area

    data_p2g = {
        "base": {
            "properties": {
                "adequacy_patch_mode": AdequacyPatchMode.VIRTUAL,
                "nominal_capacity": 4000,
                "cost": 78.0,
            },
            "modulation": "H2",
            "links": {"FR": {"capacity": 1500, "fatal_band": 300}},
        },
        "marg": {
            "properties": {
                "adequacy_patch_mode": AdequacyPatchMode.VIRTUAL,
                "nominal_capacity": 5000,
                "cost": 78.0,
            },
            "modulation": "Gas",
            "links": {"FR": {"capacity": 250}},
        },
    }

    generate_p2g(study=study, data_p2g=data_p2g)

    assert study.create_area.call_count == 2
    mock_thermal_cluster.set_prepro_modulation.assert_not_called()


@pytest.mark.parametrize(
    "links",
    [
        None,
        {},
        {"AT": {"capacity": 0}, "BE": {"capacity": 0.0}},
        {"AT": {}, "BE": {}},
        {"AT": {"capacity": 0}, "BE": {}},
        {"AT": {"fatal_band": 6}, "BE": {"capacity": 0, "fatal_band": 72}},
    ],
)
@patch("antares.datamanager.generator.generate_p2g.generate_modulation_matrix")
def test_generate_p2g_skips_base_without_nonzero_capacity(mock_gen_modulation, links):
    study = MagicMock(spec=Study)
    data_p2g = {
        "market_modulation": "modulation.arrow",
        "base": {
            "properties": {"nominal_capacity": 4000, "cost": 78.0},
            "modulation": "H2",
        },
    }
    if links is not None:
        data_p2g["base"]["links"] = links
    used_files = set()

    generate_p2g(study, data_p2g, used_files)

    study.create_area.assert_not_called()
    study.create_link.assert_not_called()
    study.create_binding_constraint.assert_not_called()
    study.create_area.return_value.set_load.assert_not_called()
    study.create_area.return_value.create_thermal_cluster.assert_not_called()
    mock_gen_modulation.assert_not_called()
    assert used_files == set()


@pytest.mark.parametrize("capacity", [16.68, 0.1])
def test_generate_p2g_creates_base_with_mixed_link_capacities(capacity):
    study = MagicMock(spec=Study)
    data_p2g = {
        "base": {
            "properties": {"nominal_capacity": 4000, "cost": 78.0},
            "links": {
                "AT": {"capacity": capacity, "fatal_band": 6},
                "BE": {"capacity": 0, "fatal_band": 0},
                "ES": {},
            },
        },
    }

    generate_p2g(study, data_p2g)

    study.create_area.assert_called_once()
    assert study.create_area.call_args.kwargs["area_name"] == f"{AREA_PREFIX}base"
    assert {call.kwargs["area_from"] for call in study.create_link.call_args_list} == {"AT", "BE", "ES"}
    assert all(call.kwargs["area_to"] == f"{AREA_PREFIX}base" for call in study.create_link.call_args_list)
    assert study.create_link.call_count == 3
    assert study.create_binding_constraint.call_count == 2
    area = study.create_area.return_value
    area.create_thermal_cluster.assert_called_once()
    assert area.create_thermal_cluster.call_args.kwargs["thermal_name"] == "z_p2g_base_base"
    area.set_load.assert_called_once()
    pd.testing.assert_frame_equal(
        area.set_load.call_args.args[0],
        pd.DataFrame(np.full((EXPECTED_HOURS, 1), round(capacity, 0), dtype=np.float64)),
    )


def test_generate_p2g_creates_base_with_nonzero_capacities_summing_to_zero():
    study = MagicMock(spec=Study)
    data_p2g = {"base": {"links": {"AT": {"capacity": 100}, "BE": {"capacity": -100}}}}

    generate_p2g(study, data_p2g)

    study.create_area.assert_called_once()
    assert study.create_link.call_count == 2
    pd.testing.assert_frame_equal(
        study.create_area.return_value.set_load.call_args.args[0],
        pd.DataFrame(np.zeros((EXPECTED_HOURS, 1), dtype=np.float64)),
    )
