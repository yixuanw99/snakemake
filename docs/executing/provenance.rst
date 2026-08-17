.. _provenance:

==========
Provenance
==========

.. _staleness:

How Snakemake decides what to rerun
-----------------------------------

When a job finishes, Snakemake records what produced its outputs: the code that
ran, the parameters it ran with, the software environment, and an *identity* for
every input it consumed. On the next invocation it recomputes those and compares
them against the record. A job reruns when they differ, when an output is
missing, when it is forced, or when a job it depends on reruns.

An identity is a token standing for what a file contains. For small files it is
a hash of the whole file; for large ones it is a hash of a fixed number of blocks
spread across the file plus its size, so identifying a file costs the same
whether it is a megabyte or a terabyte. Files held in storage are identified by
whatever the backend already offers -- an ETag, a generation number, a version
id -- which needs no transfer at all.

Identities are only ever compared for equality. Snakemake does not ask which of
two files is newer, so it does not matter whether the clocks of your compute
nodes, your shared filesystem and your object storage agree with each other.
This has some practical consequences:

* ``touch``-ing a file, checking it out from git, rsyncing it, or restoring it
  from backup does not trigger a rerun, because none of those change what the
  file contains.
* Editing a file *does* trigger a rerun even if its modification time ends up
  older than the output built from it.
* Clock skew between machines is reported as a warning, but does not fail the
  workflow or cause spurious reruns.

Because identifying a large file samples it rather than reading all of it, an
edit that changes neither the file's size nor any sampled block can go
unnoticed. Pass ``--full-file-identity`` to hash inputs in full if your workflow
cannot tolerate that.

``--rerun-triggers`` selects which of the recorded components count. Changed
input content always counts; ``code``, ``params`` and ``software-env`` can be
switched off. The ``mtime`` value is accepted for compatibility but has no
effect.

Metadata storage
----------------

By default, snakemake stores provenance information / metadata in the ``.snakemake/metadata`` directory.
However, for workflows with large numbers of inputs/outputs, this can lead to issues with the underlying filesystem,
especially when using networked filesystems or filesystems with limitations on the number of files in a directory.

To address this, an experimental DB based provenance system can be enabled using

.. code-block:: console

    $ snakemake --persistence-backend db [--persistence-backend-db-url URL]

By default, this will store provenance information in a SQLite database located at ``.snakemake/metadata.db``.
However, users can specify a different database URL using the ``--persistence-backend-db-url`` option, which supports any database backend supported by SQLAlchemy;
note that the database backend must support JSON columns (e.g. PostgreSQL, MySQL, SQLite 3).

If using an SQLite database on networked filesystems:
Note that this can sometimes experience lock contention and latency issues during highly parallel cluster execution.
By default, snakemake automatically detects if the database is located on a network filesystem and applies specific SQLite3 optimizations (see `sqlite docs <https://sqlite.org/pragma.html>`__):

* ``PRAGMA journal_mode=PERSIST``: Overwrites the journal header with zeros instead of deleting the file.
* ``PRAGMA synchronous=OFF``: Hands data off to the OS immediately without waiting for disk syncs.
* ``PRAGMA temp_store=MEMORY``: Prevents the creation of temporary lock files over the network.
* ``PRAGMA cache_size=-64000``: Allocates up to ~64MB of RAM for the page cache to minimize network reads.

If a non-network filesystem is detected, snakemake uses: ``PRAGMA synchronous=NORMAL`` and ``PRAGMA journal_mode=TRUNCATE``.

By default, we configure a ``PRAGMA busy_timeout={max(10s, latency_wait)}`` (so 10 seconds by default, or the value of ``latency_wait`` if it is higher) to mitigate locking issues with SQLite.

This may or may not be a problem depending on your specific infrastructure.
If you encounter issues with sqlite, consider using a dedicated database server (like PostgreSQL or MySQL) instead.
Since this backend is experimental, finding the optimal setup for your cluster might require some experimentation. Use at your own risk.