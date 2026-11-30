from __future__ import annotations

import os
from typing import Literal

from .base import SourceAdapter
from .fixture import FixtureAdapter
from .huggingface import HuggingFaceAdapter
from .modelscope import ModelScopeAdapter


def get_adapter(source: Literal["huggingface", "modelscope"]) -> SourceAdapter:
    fixture = os.environ.get("MODELSHIP_ADAPTER_FIXTURE")
    if fixture:
        return FixtureAdapter(source, fixture)
    if source == "huggingface":
        return HuggingFaceAdapter()
    return ModelScopeAdapter()


__all__ = ["SourceAdapter", "get_adapter"]
