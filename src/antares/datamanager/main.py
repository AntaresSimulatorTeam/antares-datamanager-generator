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

# python
import logging

from typing import Annotated

import uvicorn

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from antares.datamanager.core.app_info import AppInfoModel, get_app_info
from antares.datamanager.core.dependencies import get_study_factory
from antares.datamanager.core.error_context import handle_error
from antares.datamanager.core.middleware import setup_cors_middleware
from antares.datamanager.core.theme_tags import ExecutionContext, get_theme_for_logging, track_theme
from antares.datamanager.exceptions.exceptions import APIGenerationError, AreaGenerationError, LinkGenerationError
from antares.datamanager.generator.generate_study_process import generate_study
from antares.datamanager.generator.study_adapters import StudyFactory

# Logger basic configuration for ecs
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("antares.datamanager")

app = FastAPI(
    title="datamanager-datamanager-generator", description="API to launch datamanager study generation", version="0.0.1"
)

# Configure CORS middleware
setup_cors_middleware(app)


@app.get("/app-info", response_model=AppInfoModel, tags=["Application"])
@track_theme(ExecutionContext.SETTINGS)
def get_app_information() -> AppInfoModel:
    """
    Get detailed application information including version, branch, and commit details.

    Returns:
        AppInfoModel: Application information
    """
    return get_app_info()


@app.post("/generate_study/")
@track_theme(ExecutionContext.SETTINGS)
def create_study(study_id: str, factory: Annotated[StudyFactory, Depends(get_study_factory)]) -> dict[str, str]:
    try:
        return generate_study(study_id, factory)
    except FileNotFoundError as e:
        enriched = handle_error(e)
        extra = get_theme_for_logging() or {}
        extra.update({"study_id": study_id, **enriched.get_enriched_logs_data()})
        logger.exception(
            "File not found while generating study",
            exc_info=True,
            extra=extra,
        )
        raise HTTPException(status_code=404, detail=enriched.get_user_message())
    except (APIGenerationError, AreaGenerationError, LinkGenerationError) as e:
        enriched = handle_error(e)
        extra = get_theme_for_logging() or {}
        extra.update({"study_id": study_id, **enriched.get_enriched_logs_data()})
        logger.exception(
            "Generation error",
            exc_info=True,
            extra=extra,
        )
        raise HTTPException(status_code=500, detail=enriched.get_user_message())
    except Exception as e:
        enriched = handle_error(e)
        extra = get_theme_for_logging() or {}
        extra.update({"study_id": study_id, **enriched.get_enriched_logs_data()})
        logger.exception(
            "Internal error while generating study",
            exc_info=True,
            extra=extra,
        )
        raise HTTPException(status_code=500, detail=enriched.get_user_message())


# Global handler to log all exceptions no intercepted
@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    enriched = handle_error(exc)
    extra = get_theme_for_logging() or {}
    extra.update({"method": request.method, "path": str(request.url), **enriched.get_enriched_logs_data()})
    logger.exception(
        "Unhandled exception on request",
        exc_info=True,
        extra=extra,
    )
    return JSONResponse(status_code=500, content={"detail": enriched.get_user_message()})


if __name__ == "__main__":
    uvicorn.run("main:app", host="0.0.0.0", port=8094, reload=True)
