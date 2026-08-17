"""In-process registration of fake storage backends for tests.

``StoragePluginRegistry`` is a singleton whose ``plugins`` dict can be written
directly, and ``register_plugin`` accepts any module object. That lets a test
register a backend without installing a package, hitting the network, or
needing credentials — and lets several backends with *different clocks* coexist
in one DAG, which is the case a compute-side timestamp fix cannot cover.
"""

from contextlib import contextmanager
from dataclasses import dataclass
import sys
import types

from snakemake_interface_storage_plugins.registry import StoragePluginRegistry
from snakemake_interface_storage_plugins.settings import StorageProviderSettingsBase

from tests.fakestorage.plugin import (
    CHECKSUM,
    NATIVE,
    NONE,
    FakeStorageObject,
    FakeStorageProvider,
    FakeStorageSettings,
)

__all__ = [
    "CHECKSUM",
    "NATIVE",
    "NONE",
    "FakeStorageSettings",
    "fake_storage",
    "register_fake_storage",
    "unregister_fake_storage",
]

MODULE_PREFIX = "snakemake_storage_plugin_"


def _plugin_module(name: str) -> types.ModuleType:
    """Build a module that looks to the registry like an installed plugin.

    ``StorageProviderBase.get_storage_object_cls`` resolves the storage object
    via ``sys.modules[provider_cls.__module__].StorageObject``, so the classes
    must carry the synthetic module name *and* the module must be in
    ``sys.modules``.
    """
    module_name = f"{MODULE_PREFIX}{name.replace('-', '_')}"

    settings_cls = dataclass(
        type("StorageProviderSettings", (FakeStorageSettings,), {})
    )
    object_cls = type("StorageObject", (FakeStorageObject,), {})
    provider_cls = type("StorageProvider", (FakeStorageProvider,), {})

    module = types.ModuleType(module_name)
    for cls in (settings_cls, object_cls, provider_cls):
        cls.__module__ = module_name
    module.StorageProviderSettings = settings_cls
    module.StorageObject = object_cls
    module.StorageProvider = provider_cls

    sys.modules[module_name] = module
    return module


def register_fake_storage(name: str) -> str:
    """Register a fake backend and return the name Snakemake knows it by."""
    module = _plugin_module(name)
    registry = StoragePluginRegistry()
    plugin_name = module.__name__.removeprefix(MODULE_PREFIX).replace("_", "-")
    # register_plugin is a no-op if the name is already taken, so drop any
    # leftover from an earlier test first.
    registry.plugins.pop(plugin_name, None)
    registry.register_plugin(module.__name__, module)
    return plugin_name


def unregister_fake_storage(plugin_name: str) -> None:
    StoragePluginRegistry().plugins.pop(plugin_name, None)
    sys.modules.pop(f"{MODULE_PREFIX}{plugin_name.replace('-', '_')}", None)


@contextmanager
def fake_storage(name: str):
    """Register a fake backend for the duration of the block.

    The registry is a process-wide singleton, so unregistering on the way out
    keeps tests from leaking into each other.
    """
    plugin_name = register_fake_storage(name)
    try:
        yield plugin_name
    finally:
        unregister_fake_storage(plugin_name)


def settings_for(
    *,
    clock_offset: float = 0.0,
    identity_mode: str = NATIVE,
    mtime_jitter: float = 0.0,
) -> FakeStorageSettings:
    return FakeStorageSettings(
        clock_offset=clock_offset,
        identity_mode=identity_mode,
        mtime_jitter=mtime_jitter,
    )
