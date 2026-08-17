"""A fake storage backend importable by name.

The in-process registration used elsewhere cannot reach jobs that Snakemake
spawns as separate processes, which is exactly what cluster execution does. This
package exists so those processes can import the backend like any installed
plugin; its clock offset and identity mode come from the environment, via the
settings' env_var support (SNAKEMAKE_SKEWFS_CLOCK_OFFSET and friends).

The classes are subclassed rather than re-exported so that they carry this
module's name: the interface resolves a provider's storage object class by
looking it up on the module the provider was defined in.
"""

from dataclasses import dataclass

from tests.fakestorage.plugin import (
    FakeStorageObject,
    FakeStorageProvider,
    FakeStorageSettings,
)


@dataclass
class StorageProviderSettings(FakeStorageSettings):
    pass


class StorageObject(FakeStorageObject):
    pass


class StorageProvider(FakeStorageProvider):
    pass
