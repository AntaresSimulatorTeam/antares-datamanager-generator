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
from pathlib import Path
from typing import Any, Dict

from antares.datamanager.logs.logging_setup import get_logger

logger = get_logger(__name__)


def load_virtual_areas_ui_config() -> Dict[str, Dict[str, Any]]:
    """
    Load virtual areas UI configuration from JSON file.
    
    Reads config/virtual_areas_ui.json and returns a mapping of area names
    (lowercase) to their UI configuration (x, y, color_r, color_g, color_b).
    
    Returns:
        Dictionary mapping area_name (lowercase) to ui_config dict with keys:
        x, y, color_r, color_g, color_b. Returns empty dict if file not found.
        
    Example:
        {
            "w_hydro_open_at": {
                "x": 300,
                "y": 30,
                "color_r": 86,
                "color_g": 201,
                "color_b": 239
            },
            ...
        }
    """
    config_path = Path(__file__).resolve().parent.parent.parent.parent.parent / "config" / "virtual_areas_ui.json"
    
    if not config_path.exists():
        logger.debug(f"Virtual areas UI config not found at {config_path}, no enrichment will be applied")
        return {}
    
    try:
        with open(config_path, encoding="utf-8") as f:
            data = json.load(f)
        
        result = {}
        for entry in data.get("virtual_areas", []):
            area_name = entry.get("area_name", "").lower().strip()
            ui = entry.get("ui", {})
            
            if area_name and ui:
                # Validate UI config has required fields
                required_keys = {"x", "y", "color_r", "color_g", "color_b"}
                if required_keys.issubset(set(ui.keys())):
                    result[area_name] = ui
                else:
                    logger.warning(
                        f"Virtual area '{area_name}' config missing required UI fields. "
                        f"Required: {required_keys}, got: {set(ui.keys())}"
                    )
        
        logger.info(f"Loaded UI config for {len(result)} virtual areas")
        return result
        
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON in virtual_areas_ui.json: {e}")
        return {}
    except IOError as e:
        logger.error(f"Error reading virtual_areas_ui.json: {e}")
        return {}
    except Exception as e:
        logger.error(f"Unexpected error loading virtual_areas_ui.json: {e}")
        return {}
