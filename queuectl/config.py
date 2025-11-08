from typing import Dict
from .storage import get_config_all, set_config as _set_config


def get_config() -> Dict[str, str]:
    return get_config_all()


def set_config(key: str, value: str) -> None:
    _set_config(key, value)


