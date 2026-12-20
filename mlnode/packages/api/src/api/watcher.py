from fastapi import FastAPI
from typing import List

from api.events import EventBus, state_event_type
from api.routes import build_state, current_service_state
from common.manager import IManager

import asyncio
import sys
import os

from common.logger import create_logger

logger = create_logger(__name__)

MAX_UNHEALTHY_COUNT = 3


async def watch_managers(
    app: FastAPI,
    managers: List[IManager],
    interval: int = 2
):
    unhealthy_counts = {manager: 0 for manager in managers}
    
    while True:
        await asyncio.sleep(interval)
        for manager in managers:
            if not await asyncio.to_thread(manager.is_healthy):
                unhealthy_counts[manager] += 1
                logger.error(f"Manager {manager.__class__.__name__} is unhealthy (count: {unhealthy_counts[manager]}/{MAX_UNHEALTHY_COUNT})")
                
                if unhealthy_counts[manager] >= MAX_UNHEALTHY_COUNT:
                    logger.critical(f"Manager {manager.__class__.__name__} has been unhealthy {MAX_UNHEALTHY_COUNT} times in a row. Shutting down the application.")
                    # Use the proper stop() interface for all managers
                    manager.stop()
                    os._exit(1)
            else:
                if unhealthy_counts[manager] > 0:
                    logger.info(f"Manager {manager.__class__.__name__} is healthy again, resetting unhealthy count")
                    unhealthy_counts[manager] = 0


async def watch_state_changes(app: FastAPI, bus: EventBus, interval: float = 2):
    """Publishes a `state` or `pow` event whenever the /state snapshot changes; reads the state without stopping anything."""
    previous = None
    while True:
        try:
            current = (await build_state(app, current_service_state(app))).model_dump(mode="json")
        except Exception:
            logger.exception("Reading the state for the event stream failed")
        else:
            if previous is not None and current != previous:
                bus.publish(state_event_type(previous, current), current)
            previous = current
        await asyncio.sleep(interval)
