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

import json
import math
import os
import shutil
import time

from contextlib import nullcontext
from pathlib import Path
from typing import Any, Set

import pandas as pd

from antares.craft import (
    APIconf,
    LinkPropertiesUpdate,
    PlaylistParameters,
)
from antares.craft.model.area import Area, AreaProperties, AreaUi, AreaUiUpdate
from antares.craft.model.study import Study, import_study_api
from antares.datamanager.core.settings import GenerationMode, settings
from antares.datamanager.core.theme_tags import ExecutionContext, get_theme_for_logging, set_study_id, track_theme
from antares.datamanager.exceptions.exceptions import (
    APIGenerationError,
    AreaGenerationError,
    LinkGenerationError,
    MiscGenerationError,
)
from antares.datamanager.generator.build_study_settings import build_study_settings
from antares.datamanager.generator.flowbased_results import publish_flowbased_results
from antares.datamanager.generator.generate_dsr_clusters import generate_dsr_clusters
from antares.datamanager.generator.generate_flowbased import (
    create_flowbased_areas_and_links,
    generate_flowbased_binding_constraints,
)
from antares.datamanager.generator.generate_hydro import generate_hydro
from antares.datamanager.generator.generate_link_matrices import (
    generate_link_capacity_df,
    generate_link_parameters_df,
)
from antares.datamanager.generator.generate_me import generate_me
from antares.datamanager.generator.generate_misc_timeseries import generate_misc_timeseries
from antares.datamanager.generator.generate_nuclear import (
    Y_NUC_MODULATION_AREA_NAME,
    generate_nuclear_availability,
    generate_nuclear_modulation_binding_constraints,
    generate_nuclear_talon_binding_constraint,
    generate_y_nuc_modulation_misc,
)
from antares.datamanager.generator.generate_p2g import generate_p2g
from antares.datamanager.generator.generate_psp_link import create_psp_link
from antares.datamanager.generator.generate_res_clusters import generate_res_clusters
from antares.datamanager.generator.generate_scenario_builder import generate_scenario_builder
from antares.datamanager.generator.generate_sts_clusters import generate_sts_clusters
from antares.datamanager.generator.generate_thermal_clusters import generate_thermal_clusters
from antares.datamanager.generator.study_adapters import StudyFactory
from antares.datamanager.logs.logging_setup import configure_ecs_logger, get_logger
from antares.datamanager.models.study_data_json_model import StudyData
from antares.datamanager.utils.area_ui_utils import generate_random_color, generate_random_coordinate
from antares.datamanager.utils.virtual_areas_ui_config import load_virtual_areas_ui_config

configure_ecs_logger()
logger = get_logger(__name__)

# PSP areas get their data placed in a virtual
# area instead of the real area named w_hydro_open_<area>
PSP_VIRTUAL_AREA_PREFIX = "w_hydro_open_"


@track_theme(ExecutionContext.SETTINGS)
def generate_study(study_id: str, factory: StudyFactory) -> dict[str, str]:
    set_study_id(study_id)
    used_files: Set[Path] = set()
    study = None
    allocation = None
    start_time = time.time()
    try:
        study_data = read_study_data_from_json(study_id)
        study = factory.create_study(study_data.name)
        study_settings = build_study_settings(study_data.settings, study_data)
        study.update_settings(study_settings)
        playlist = _build_playlist(study_data.settings)
        if playlist:
            study.set_playlist(playlist)

        add_areas_to_study(study, study_data, used_files, study_id)
        if study_data.p2g:
            generate_p2g(study, study_data.p2g, used_files)
        if study_data.nuclear_modulation_binding_constraints:
            generate_nuclear_modulation_binding_constraints(
                study, study_data.nuclear_modulation_binding_constraints, used_files
            )
        if study_data.nuclear_talon_binding_constraint:
            generate_nuclear_talon_binding_constraint(study, study_data.nuclear_talon_binding_constraint, used_files)
        add_links_to_study(study, study_data.links, study_data.seed_tsgen_link, study_id)

        if study_data.me:
            generate_me(study, study_data.me, used_files)

        generate_scenario_builder(study, study_data, used_files)

        if study_data.flowbased:
            create_flowbased_areas_and_links(
                study,
                study_data.flowbased,
                study.get_settings().general_parameters.first_month_in_year,
            )
            allocation = generate_flowbased_binding_constraints(
                study,
                study_data.flowbased,
                study.get_settings().general_parameters.first_month_in_year,
                study.get_settings().general_parameters.nb_years,
                used_files,
            )

        if (
            study_data.area_thermals or study_data.area_dsr or study_data.p2g or _has_thermals_me(study_data)
        ) and study_data.enable_random_ts:
            extra = get_theme_for_logging() or {}
            extra.update({"studyId": study_id, "methodName": "generate_study"})
            logger.info(
                f"Generating timeseries for {study.get_settings().general_parameters.nb_timeseries_thermal} years",
                extra=extra,
            )
            study.generate_thermal_timeseries(study.get_settings().general_parameters.nb_timeseries_thermal)

        export = (
            publish_flowbased_results(allocation, study_data.name)
            if allocation is not None and study_data.flowbased is not None
            else nullcontext(None)
        )

        # Enrich virtual areas UI with predefined coordinates and colors
        # This must be done after all generation is complete
        enrich_virtual_areas_ui(study, study_id)

        with export as results_path:
            if settings.generation_mode == GenerationMode.LOCAL:
                _package_and_upload_local_study(study_data.name, study_id)

            execution_time_s = time.time() - start_time
            result = {
                "message": f"Study {study_data.name} successfully generated",
                "study_id": study_id,
                "study_path": str(study.path) if study.path else "",
            }
            if results_path is not None:
                result["flowbased_results_path"] = str(results_path)
            extra = get_theme_for_logging() or {}
            extra.update(
                {
                    "studyId": study_id,
                    "executionTime": str(round(execution_time_s, 3)),
                    "methodName": "generate_study",
                }
            )
            logger.info(
                f"Study {study_data.name} generation completed successfully",
                extra=extra,
            )
            return result
    except Exception:
        if study:
            try:
                if settings.generation_mode == GenerationMode.LOCAL and study.path and Path(study.path).exists():
                    extra = get_theme_for_logging() or {}
                    extra.update({"studyId": study_id, "methodName": "generate_study"})
                    logger.info(
                        f"Removing failed local study: {study.path}",
                        extra=extra,
                    )
                    shutil.rmtree(study.path)
                elif settings.generation_mode == GenerationMode.API:
                    # In API mode, we should delete the study from the API
                    # The craft Study object has a delete method
                    extra = get_theme_for_logging() or {}
                    extra.update({"studyId": study_id, "methodName": "generate_study"})
                    logger.info(
                        f"Removing failed API study: {study_id}",
                        extra=extra,
                    )
                    study.delete()
            except Exception as e:
                extra = get_theme_for_logging() or {}
                extra.update({"studyId": study_id, "methodName": "generate_study"})
                logger.error(f"Failed to cleanup failed study: {e}", extra=extra)
        raise
    finally:
        _cleanup_arrow_files(used_files)


def _build_playlist(settings_dict: dict[str, Any]) -> dict[int, PlaylistParameters]:
    if "playlist_parameters" not in settings_dict:
        return {}
    raw_playlist = settings_dict["playlist_parameters"]
    if not isinstance(raw_playlist, dict):
        raise ValueError("settings.playlist_parameters must be an object")

    playlist: dict[int, PlaylistParameters] = {}
    for key, weight in raw_playlist.items():
        try:
            year = int(key)
        except (TypeError, ValueError) as e:
            raise ValueError(f"Invalid playlist year: {key!r}") from e
        if year in playlist:
            raise ValueError(f"Duplicate playlist year after conversion: {year}")
        if (
            isinstance(weight, bool)
            or not isinstance(weight, (int, float))
            or (isinstance(weight, float) and not math.isfinite(weight))
        ):
            raise ValueError(f"Invalid playlist weight for year {key!r}: {weight!r}")
        playlist[year] = PlaylistParameters(status=True, weight=weight)
    return playlist


def _has_thermals_me(study_data: StudyData) -> bool:
    if not study_data.me or not isinstance(study_data.me, dict):
        return False
    area_me = study_data.me.get("area_me", {})
    if not isinstance(area_me, dict):
        return False
    return any(bool(area_def.get("thermals_me")) for area_def in area_me.values() if isinstance(area_def, dict))


def _cleanup_arrow_files(used_files: Set[Path]) -> None:
    """
    Remove used .arrow files from the output directories after the study generation process.
    """
    extra = get_theme_for_logging() or {}
    extra.update({"methodName": "_cleanup_arrow_files"})
    logger.info(f"Cleaning up {len(used_files)} used .arrow files", extra=extra)
    for file in used_files:
        if file.exists() and file.name.endswith(".arrow"):
            try:
                file.unlink()
            except Exception as e:
                extra = get_theme_for_logging() or {}
                extra.update({"methodName": "_cleanup_arrow_files"})
                logger.error(f"Failed to remove arrow file {file}: {e}", extra=extra)
    extra = get_theme_for_logging() or {}
    extra.update({"methodName": "_cleanup_arrow_files"})
    logger.info("Cleanup of used .arrow files completed", extra=extra)


@track_theme(ExecutionContext.SETTINGS)
def read_study_data_from_json(study_id: str) -> StudyData:
    start_time = time.time()
    json_dir = settings.study_json_directory
    joined_path = json_dir / f"{study_id}.json"

    extra = get_theme_for_logging() or {}
    extra.update({"studyId": study_id, "methodName": "read_study_data_from_json"})
    logger.info(
        f"Path to JSON with data for generation : {joined_path}",
        extra=extra,
    )

    try:
        with open(joined_path, "r", encoding="utf-8") as file:
            data = json.load(file)
    except FileNotFoundError as e:
        extra = get_theme_for_logging() or {}
        extra.update({"studyId": study_id, "methodName": "read_study_data_from_json"})
        logger.error(
            f"File does not exist: {joined_path}",
            extra=extra,
        )
        raise FileNotFoundError(f"File does not exist: {joined_path}") from e

    study_name = list(data.keys())[0]
    raw_study_data = data.get(study_name, {})

    # Handle adequacy patch settings
    settings_val = raw_study_data.get("settings", {})
    if not isinstance(settings_val, dict):
        settings_val = {}
    adequacy_patch = settings_val.get("adequacy", {})
    if not isinstance(adequacy_patch, dict):
        adequacy_patch = {}

    binding_constraints = raw_study_data.get("binding_constraints", {})
    study_settings = raw_study_data.get("settings", {})
    scenario_builder_config = study_settings.get("scenariobuilder", {})

    study_data = StudyData(
        name=study_name,
        areas=raw_study_data.get("areas", {}),
        links=raw_study_data.get("links", {}),
        enable_random_ts=raw_study_data.get("enable_random_ts", True),
        seed_tsgen_link=raw_study_data.get("global_seed", 0),
        adequacy_patch=adequacy_patch,
        nuclear_modulation_binding_constraints=binding_constraints.get("nuclear_modulation"),
        nuclear_talon_binding_constraint=binding_constraints.get("nuclear_talon"),
        flowbased=raw_study_data.get("flowbased"),
        settings=study_settings,
        scenario_builder_config=scenario_builder_config,
        p2g=raw_study_data.get("p2g", {}),
        me=raw_study_data.get("ME"),
    )

    for area, area_info in study_data.areas.items():
        # Loads
        loads = area_info.get("loads", [])
        study_data.area_loads[area] = loads if isinstance(loads, list) else []

        # Thermals
        thermals = area_info.get("thermals", {})
        if thermals:
            study_data.area_thermals[area] = thermals

        # Nuclear
        nuclear = area_info.get("nuclear", {})
        if nuclear:
            study_data.area_nuclear[area] = nuclear

        # STS
        sts = area_info.get("sts", {})
        if sts:
            study_data.area_sts[area] = sts

        # DSR
        sts = area_info.get("dsr", {})
        if sts:
            study_data.area_dsr[area] = sts

        # MISC
        misc = area_info.get("misc", {})
        if misc:
            study_data.area_misc[area] = misc

        # RES
        res = area_info.get("res", {})
        if res:
            study_data.area_res[area] = res

        # HYDRO
        hydro = area_info.get("hydro", {})
        if hydro:
            study_data.area_hydro[area] = hydro

    extra = get_theme_for_logging() or {}
    extra.update(
        {
            "studyId": study_id,
            "executionTime": str(round(time.time() - start_time, 3)),
            "methodName": "read_study_data_from_json",
        }
    )
    logger.info(
        f"Study data loaded successfully for {study_name}",
        extra=extra,
    )
    return study_data


@track_theme(ExecutionContext.LOAD)
def generator_load_directory() -> Path:
    return settings.load_output_directory


def _build_area_ui(area_def: dict[str, Any]) -> AreaUi:
    # UI from JSON if provided, otherwise random
    ui_json = area_def.get("ui")
    if isinstance(ui_json, dict):
        try:
            return AreaUi(**ui_json)
        except Exception:
            pass

    x, y = generate_random_coordinate()
    color_rgb = generate_random_color()
    return AreaUi(x=x, y=y, color_rgb=color_rgb)


def _build_area_properties(area_def: dict[str, Any]) -> AreaProperties | None:
    properties_json = area_def.get("properties")
    if not isinstance(properties_json, dict):
        return None

    props = {}
    for key in ["energy_cost_unsupplied", "energy_cost_spilled", "adequacy_patch_mode"]:
        val = properties_json.get(key)
        if val is not None:
            props[key] = val

    return AreaProperties(**props)


def _set_area_loads(
    area_obj: Area, loads: list[str], path_to_load_directory: Path | str, used_files: Set[Path]
) -> None:
    load_directory = Path(path_to_load_directory)
    for load_file in loads:
        load_path = load_directory / load_file
        df = pd.read_feather(load_path)
        area_obj.set_load(df)
        used_files.add(load_path)


def _psp_virtual_area_name(real_area_name: str) -> str:
    return f"{PSP_VIRTUAL_AREA_PREFIX}{real_area_name.lower()}"


def _generate_area_hydro(
    study: Study, area_obj: Area, area_name: str, hydro: dict[str, Any], used_files: Set[Path]
) -> None:
    psp_data: dict[str, Any] | None = hydro.get("psp") if isinstance(hydro, dict) else None
    hydro_data = {key: value for key, value in hydro.items() if key != "psp"} if hydro else {}

    generate_hydro(area_obj, hydro_data, used_files, area_name=area_name)

    if not psp_data:
        return

    virtual_area_name = _psp_virtual_area_name(area_name)
    virtual_area_obj = study.create_area(area_name=virtual_area_name)
    generate_hydro(virtual_area_obj, psp_data, used_files, area_name=area_name, is_psp=True)

    # Create link between real area and virtual PSP area with maxpower capacities and hurdle costs
    create_psp_link(study, area_name, virtual_area_name, used_files)


@track_theme(ExecutionContext.AREA)
def add_areas_to_study(study: Study, study_data: StudyData, used_files: Set[Path], study_id: str | None = None) -> None:
    start_time = time.time()
    path_to_load_directory = generator_load_directory()
    extra = get_theme_for_logging() or {}
    extra.update({"studyId": study_id or "", "methodName": "add_areas_to_study"})
    logger.info(
        f"Adding areas to study: {list(study_data.areas.keys())}",
        extra=extra,
    )
    for area_name, area_def in study_data.areas.items():
        area_ui = _build_area_ui(area_def)

        area_properties = _build_area_properties(area_def)

        loads = study_data.area_loads.get(area_name, [])
        thermals = study_data.area_thermals.get(area_name, {})
        nuclear = study_data.area_nuclear.get(area_name, {})
        nuclear_clusters = nuclear.get("clusters", {})
        sts = study_data.area_sts.get(area_name, {})
        dsr = study_data.area_dsr.get(area_name, {})
        misc = study_data.area_misc.get(area_name, {})
        res = study_data.area_res.get(area_name, {})
        hydro = study_data.area_hydro.get(area_name, {})

        try:
            area_obj = study.create_area(area_name=area_name, properties=area_properties, ui=area_ui)
            _set_area_loads(area_obj, loads, path_to_load_directory, used_files)

            if area_name.lower() == Y_NUC_MODULATION_AREA_NAME:
                generate_y_nuc_modulation_misc(area_obj)
            else:
                generate_misc_timeseries(area_obj, area_name, misc, used_files)

            generate_thermal_clusters(
                area_obj,
                thermals,
                first_month=study.get_settings().general_parameters.first_month_in_year,
                used_files=used_files,
            )
            if nuclear_clusters:
                generate_thermal_clusters(
                    area_obj,
                    nuclear_clusters,
                    first_month=study.get_settings().general_parameters.first_month_in_year,
                    used_files=used_files,
                )
                generate_nuclear_availability(area_obj, nuclear_clusters, used_files=used_files)
            generate_sts_clusters(area_obj, sts, used_files)
            generate_dsr_clusters(
                study,
                area_obj,
                dsr,
                first_month=study.get_settings().general_parameters.first_month_in_year,
                used_files=used_files,
            )
            generate_res_clusters(area_obj, area_name, res, used_files)

            _generate_area_hydro(study, area_obj, area_name, hydro, used_files)

            extra = get_theme_for_logging() or {}
            extra.update({"studyId": study_id or "", "methodName": "add_areas_to_study"})
            logger.info(
                f"Successfully created area for {area_name}",
                extra=extra,
            )
        except (APIGenerationError, MiscGenerationError) as e:
            raise AreaGenerationError(area_name, e.message) from e

    execution_time_s = time.time() - start_time
    extra = get_theme_for_logging() or {}
    extra.update(
        {
            "studyId": study_id or "",
            "executionTime": str(round(execution_time_s, 3)),
            "methodName": "add_areas_to_study",
        }
    )
    logger.info(
        "All areas added to study",
        extra=extra,
    )


@track_theme(ExecutionContext.LINK)
def add_links_to_study(
    study: Study, links: dict[str, dict[str, int]], global_seed: int = 0, study_id: str | None = None
) -> None:
    start_time = time.time()
    extra = get_theme_for_logging() or {}
    extra.update({"studyId": study_id or "", "methodName": "add_links_to_study"})
    logger.info("Adding links to study", extra=extra)
    for key, link_data in links.items():
        area_from, area_to = key.lower().split("/")

        # Make link_data case-insensitive by creating a lowercase copy
        link_data_lower = {k.lower(): v for k, v in link_data.items()}

        df_capacity_direct = generate_link_capacity_df(
            link_data,
            "direct",
            seed_tsgen_link=global_seed,
            link_name=f"{area_from}-{area_to}",
            first_month=study.get_settings().general_parameters.first_month_in_year,
        )
        df_capacity_indirect = generate_link_capacity_df(
            link_data,
            "indirect",
            seed_tsgen_link=global_seed,
            link_name=f"{area_from}-{area_to}",
            first_month=study.get_settings().general_parameters.first_month_in_year,
        )

        try:
            link = study.create_link(area_from=area_from, area_to=area_to)
            link.set_capacity_direct(df_capacity_direct)
            link.set_capacity_indirect(df_capacity_indirect)

            hurdle_cost = link_data_lower.get("hurdlecost")
            if hurdle_cost is not None:
                df_parameters = generate_link_parameters_df(hurdle_cost)
                link.update_properties(LinkPropertiesUpdate(hurdles_cost=True))
                link.set_parameters(df_parameters)
            extra = get_theme_for_logging() or {}
            extra.update({"studyId": study_id or "", "methodName": "add_links_to_study"})
            logger.info(
                f"Called create_link for: {area_from} and {area_to}",
                extra=extra,
            )
        except APIGenerationError as e:
            raise LinkGenerationError(area_from, area_to, f"Link from {area_from} to {area_to} not created") from e

    execution_time_s = time.time() - start_time
    extra = get_theme_for_logging() or {}
    extra.update(
        {
            "studyId": study_id or "",
            "executionTime": str(round(execution_time_s, 3)),
            "methodName": "add_links_to_study",
        }
    )
    logger.info(
        "All links added to study",
        extra=extra,
    )


@track_theme(ExecutionContext.AREA)
def enrich_virtual_areas_ui(study: Study, study_id: str | None = None) -> None:
    """
    Enrich virtual areas UI with predefined coordinates and colors.

    This should be called after all study generation is complete, just before
    packaging/exporting the study. It updates the UI properties (x, y, color)
    for virtual areas that have been configured.

    Args:
        study: The Study object with generated areas
        study_id: Optional study ID for logging
    """
    virtual_ui_config = load_virtual_areas_ui_config()

    if not virtual_ui_config:
        return

    extra = get_theme_for_logging() or {}
    extra.update({"studyId": study_id or "", "methodName": "enrich_virtual_areas_ui"})

    try:
        all_areas = study.get_areas()
        enriched_count = 0

        for area_name, area in all_areas.items():
            area_name_lower = area_name.lower()
            if area_name_lower in virtual_ui_config:
                ui_config = virtual_ui_config[area_name_lower]

                # Build color_rgb if all color components are present
                color_rgb = None
                if all(c in ui_config for c in ["color_r", "color_g", "color_b"]):
                    color_rgb = [ui_config["color_r"], ui_config["color_g"], ui_config["color_b"]]

                # Update area UI using AreaUiUpdate (only provided values are updated)
                area.update_ui(AreaUiUpdate(x=ui_config.get("x"), y=ui_config.get("y"), color_rgb=color_rgb))
                enriched_count += 1

                extra_debug = get_theme_for_logging() or {}
                extra_debug.update({"methodName": "enrich_virtual_areas_ui"})
                logger.debug(
                    f"Enriched virtual area '{area}' with UI config: "
                    f"x={ui_config.get('x')}, y={ui_config.get('y')}, color_rgb={color_rgb}",
                    extra=extra_debug,
                )

        logger.info(
            f"Virtual areas UI enrichment completed for {enriched_count} areas",
            extra=extra,
        )
    except Exception as e:
        extra.update({"error": str(e)})
        logger.error(
            f"Error enriching virtual areas UI: {e}",
            extra=extra,
        )


def _package_and_upload_local_study(study_id_name: str, study_id: str) -> None:
    start_time = time.time()
    study_path = settings.nas_path / study_id_name
    if not study_path.exists():
        extra = get_theme_for_logging() or {}
        extra.update({"methodName": "_package_and_upload_local_study"})
        logger.info(f"Study directory not found at {study_path}", extra=extra)
        return

    # archive
    archive_path: str = ""
    try:
        extra = get_theme_for_logging() or {}
        extra.update({"methodName": "_package_and_upload_local_study"})
        logger.info("Starting compression and upload of local study...", extra=extra)

        zip_base_name = str(settings.nas_path / study_id)  # <study_id>.zip to avoid max char limits on linux
        archive_path = shutil.make_archive(zip_base_name, "zip", root_dir=study_path)
        execution_compression_time_s = time.time() - start_time
        extra = get_theme_for_logging() or {}
        extra.update(
            {
                "studyId": study_id,
                "executionTime": str(round(execution_compression_time_s, 3)),
                "methodName": "_package_and_upload_local_study",
            }
        )
        logger.info(
            f"Study compressed to: {archive_path}",
            extra=extra,
        )

        # upload
        api_conf = APIconf(api_host=settings.api_host, token=settings.api_token, verify=settings.verify_ssl)

        import_study_api(api_conf, Path(archive_path))
        execution_upload_time_s = time.time() - start_time
        extra = get_theme_for_logging() or {}
        extra.update(
            {
                "studyId": study_id,
                "executionTime": str(round(execution_upload_time_s, 3)),
                "methodName": "_package_and_upload_local_study",
            }
        )
        logger.info(
            "Study uploaded to Antares Web.",
            extra=extra,
        )

    except Exception as e:
        raise APIGenerationError(f"Failed to archive or upload local study {study_id_name}: {str(e)}") from e

    finally:
        if archive_path and os.path.exists(archive_path):
            try:
                os.remove(archive_path)
            except OSError as e:
                extra = get_theme_for_logging() or {}
                extra.update({"methodName": "_package_and_upload_local_study"})
                logger.error(
                    f"Failed to remove archive file {archive_path}: {e}",
                    extra=extra,
                )

        if study_path.exists():
            try:
                shutil.rmtree(study_path)
            except OSError as e:
                extra = get_theme_for_logging() or {}
                extra.update({"methodName": "_package_and_upload_local_study"})
                logger.error(
                    f"Failed to remove study directory {study_path}: {e}",
                    extra=extra,
                )
