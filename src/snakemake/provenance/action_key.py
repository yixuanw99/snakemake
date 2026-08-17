"""The key that decides whether a job is out of date.

A job's action key is a hash of everything that determines what its outputs
should contain: the code that runs, the parameters it runs with, the software
it runs in, and the *identity* of every input it consumes. Recompute the key and
compare it against the one recorded when the outputs were last produced -- if
they match, the outputs are what this job would produce anyway.

Nothing in the key is a timestamp, so nothing about it depends on the clocks of
the machines involved.
"""

from __future__ import annotations

__authors__ = "Johannes Köster, Sven Nahnsen"
__copyright__ = "Copyright 2022, Johannes Köster, Sven Nahnsen"
__email__ = "johannes.koester@uni-due.de"
__license__ = "MIT"

import asyncio
import hashlib
import json
from typing import TYPE_CHECKING, Optional

from snakemake import script, wrapper
from snakemake.settings.types import DeploymentMethod, RerunTrigger

from snakemake.provenance.resolver import identity_key

if TYPE_CHECKING:
    from snakemake.jobs import Job
    from snakemake.provenance.resolver import IdentityResolver

# Bump whenever the composition of the key changes, so that keys recorded by an
# older Snakemake never compare equal to newly computed ones.
ACTION_KEY_VERSION = "1"

#: Stands in for a parameter value that cannot be serialized. Recording the fact
#: that a value was unrepresentable is better than refusing to build the key:
#: staleness detection has to produce an answer for every job.
UNREPRESENTABLE = "<unrepresentable>"


def action_source(job: "Job") -> str:
    """The code the job runs, as text.

    Using the source rather than a path or an mtime means editing a script is
    what triggers a rerun, and merely touching one is not.
    """
    rule = job.rule
    workflow = job.dag.workflow

    if job.is_shell:
        # The raw shell command, not the formatted one: the formatted version
        # embeds threads, resources and filenames, none of which should decide
        # whether the output is still valid.
        return rule.shellcmd or ""
    if job.is_script or job.is_notebook:
        path = rule.script if job.is_script else rule.notebook
        _, source, *_ = script.get_source(
            path,
            workflow.sourcecache,
            basedir=rule.basedir,
            wildcards=job.wildcards,
            params=job.params,
        )
        return source
    if job.is_wrapper:
        _, source, *_ = script.get_source(
            wrapper.get_script(
                rule.wrapper,
                sourcecache=workflow.sourcecache,
                prefix=workflow.workflow_settings.wrapper_prefix,
            ),
            workflow.sourcecache,
            basedir=rule.basedir,
            wildcards=job.wildcards,
            params=job.params,
        )
        return source
    return rule.run_func_src or ""


def _serialize_param(value) -> str:
    try:
        return json.dumps(value, sort_keys=True)
    except TypeError:
        # Unlike the between-workflow cache, staleness detection cannot refuse
        # to answer for a job whose params are not JSON serializable.
        return UNREPRESENTABLE


def _software_stack(job: "Job") -> list[str]:
    workflow = job.dag.workflow
    methods = workflow.deployment_settings.deployment_method
    parts: list[str] = []
    if DeploymentMethod.CONDA in methods and job.conda_env:
        if job.conda_env.container_img_url:
            parts.append(job.conda_env.container_img_url)
        parts.append(job.conda_env.content.decode(errors="replace"))
    if DeploymentMethod.APPTAINER in methods and job.container_img_url:
        parts.append(job.container_img_url)
    if DeploymentMethod.ENV_MODULES in methods and job.env_modules:
        parts.append(job.env_modules.hash)
    return parts


class ActionKeyMap:
    """Computes and memoizes action keys for the jobs of one DAG."""

    def __init__(self, resolver: "IdentityResolver", rerun_triggers=None) -> None:
        self.resolver = resolver
        self.rerun_triggers = (
            RerunTrigger.all() if rerun_triggers is None else rerun_triggers
        )
        self._keys: dict = {}

    def _uses(self, trigger: RerunTrigger) -> bool:
        """Whether changes to this component should make a job out of date.

        --rerun-triggers selects which components enter the key, so dropping one
        means changes to it stop mattering -- the same meaning it had when the
        components were checked separately.
        """
        return trigger in self.rerun_triggers

    async def input_identities(self, job: "Job") -> dict[str, str]:
        """Identity of every input, keyed by path, for recording and comparison."""
        files = [f for f in job.input if not f.is_ancient]
        identities = await asyncio.gather(*(self.resolver.identity(f) for f in files))
        return {
            identity_key(f): identity.serialize()
            for f, identity in zip(files, identities)
            if identity.is_known
        }

    async def get(self, job: "Job") -> str:
        cached = self._keys.get(job)
        if cached is not None:
            return cached

        h = hashlib.sha256()
        h.update(ACTION_KEY_VERSION.encode())

        if self._uses(RerunTrigger.CODE):
            h.update(action_source(job).encode())

        if self._uses(RerunTrigger.PARAMS):
            for key, value in sorted(
                job.params._allitems(), key=lambda item: (item[0] or "",)
            ):
                if key is not None:
                    h.update(key.encode())
                h.update(_serialize_param(value).encode())

        if self._uses(RerunTrigger.SOFTWARE_ENV):
            for part in _software_stack(job):
                h.update(part.encode())

        if self._uses(RerunTrigger.INPUT):
            identities = await self.input_identities(job)
            # An input we cannot identify must not silently look unchanged.
            unknown = sum(
                1
                for f in job.input
                if not f.is_ancient and identity_key(f) not in identities
            )
            h.update(f"unknown:{unknown}".encode())
            for path in sorted(identities):
                h.update(path.encode())
                h.update(identities[path].encode())

        # Output names, so two jobs of the same rule that differ only in where
        # they write do not share a key.
        for path in sorted(str(f) for f in job.output):
            h.update(path.encode())

        key = h.hexdigest()
        self._keys[job] = key
        return key

    def recorded(self, workflow, output_file) -> Optional[str]:
        record = workflow.persistence.metadata(output_file)
        return None if record is None else getattr(record, "action_key", None)

    def clear(self) -> None:
        self._keys.clear()
