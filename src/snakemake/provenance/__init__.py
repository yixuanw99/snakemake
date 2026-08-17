"""Provenance-based staleness detection.

Snakemake historically decided whether a job was out of date by comparing the
modification times of its outputs against those of its inputs. That requires a
total order over wall-clock timestamps, which a distributed system cannot
provide: compute nodes, shared filesystems and object stores each keep their
own clock, and any disagreement between them shows up as either a spurious
rerun or an aborted workflow (snakemake/snakemake#3261).

This package replaces that ordering with identity. Every file gets a token
standing for its content state, every job gets a key derived from its action
and the identities of its inputs, and "is this job out of date?" becomes a
comparison of the recorded key against the recomputed one. Equality needs no
shared clock, so the answer is the same on a laptop, on SLURM, on Kubernetes,
and across any number of storage backends.
"""

from snakemake.provenance.identity import (
    IDENTITY_SCHEME_VERSION,
    UNKNOWN,
    FileIdentity,
    IdentityCache,
    IdentityKind,
    compute_local_identity,
    content_identity,
    derived_identity,
    sampled_identity,
    storage_identity,
    weak_identity,
)

__all__ = [
    "IDENTITY_SCHEME_VERSION",
    "UNKNOWN",
    "FileIdentity",
    "IdentityCache",
    "IdentityKind",
    "compute_local_identity",
    "content_identity",
    "derived_identity",
    "sampled_identity",
    "storage_identity",
    "weak_identity",
]
