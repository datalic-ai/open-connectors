"""Why Snowflake fuses above the driver instead of hybrid-searching in it.

Every other engine in this repo that claims a native hybrid has one primitive
that takes a query, a vector, and a table, and ranks them together. Snowflake
looks like it has one — Cortex Search — and it does not, in a way that only
becomes obvious when you try to compose a *governed* read with it. This module
exists to hold that reasoning next to the code rather than in a commit message,
because the next person to read the feature matrix will have the same idea.

WHAT CORTEX SEARCH ACTUALLY IS
==============================
Not a function over a table. A **service object**: something created ahead of
time, with a name of its own, over a query fixed at creation time, with its own
warehouse, its own refresh lag, and its own indexed copy of the data. It is
queried by naming the service, never by naming a table — so there is no form of
it that this driver could point at an arbitrary object the caller has a policy
for.

Five consequences, each of which on its own is enough:

**It cannot be pointed at a policy-scoped table.** The governed read this
package composes for every other search — the masked projection, the row
filters, the object the policy names — has nowhere to go. The service's own
query decided all of that when somebody created it, and the driver has no way to
know whether the service over ``ORDERS`` selects the columns this caller's
policy allows or a different set entirely.

**This driver could not create one even if it wanted to.** Creating a service is
a write, an ongoing storage cost, and a refresh schedule. A read-only connector
that quietly created a materialised index because someone ran a search would be
a much worse surprise than a missing feature.

**The column governance cannot be expressed.** The searchable column and the
returned attributes are fixed at creation. :func:`resolve_search_scope` exists to
say "these columns and not those" per caller, per query; the service has one
answer for everyone. A service indexing a column this caller's policy masks
would still match against it, and nothing in the query could stop that — which
is exactly the leak the masked-column rule exists to prevent.

**The row filter cannot always go inside.** The service's filter clause works on
columns declared as attributes when it was created. A policy row filter over any
other column has nowhere to go, leaving post-filtering of the top k — which
silently returns fewer rows than asked for, sometimes none, with no error to
explain it. A hybrid path that is correct only when the service happens to have
been created with the right attributes is not a governed path.

**It will not take the caller's vector.** The port arrives with a query vector,
produced by the embedding model the connection is configured for. Cortex Search
embeds the query text itself, with its own model, and has no parameter for a
supplied vector. Embeddings from two models are not comparable — the distances
come out arithmetically fine and semantically meaningless — so a search routed
through it would ignore the resolved embedding column entirely and return a
confident ranking against a different vector space.

WHAT THIS CONNECTION DOES INSTEAD
=================================
It declares :data:`HYBRID_FUSED` and implements no ``search_hybrid``. The caller
runs the two searches this driver *can* govern — the scan and the
``VECTOR_COSINE_SIMILARITY`` ranking — and fuses the two lists by rank above the
driver. That is honest about one more thing worth saying out loud: the lexical
half here is an unranked scan, so it contributes membership rather than order,
and the fused result leans on the vector half for its ordering. The lexical
result says ``ranked = False``, so a surface that reads it can say so.

Nothing here is a placeholder. A search service somebody has already built,
against a table they name, is a **sidecar** in this platform's vocabulary — a
searchable copy of the data, with its own build time, that a result must
disclose — and that is a different port with a different honesty rule, not this
one.
"""

from __future__ import annotations

from datalic_db_core import HYBRID_FUSED


class SnowflakeHybridSearchMixin:
    """Declares that hybrid ranking for Snowflake happens above the driver."""

    # A plain string, not a property: this is a fact about the engine's shape,
    # not about one account. An account that has a Cortex Search service does
    # not change the answer — see the module docstring for why a service is not
    # a governed read over a policy-scoped table.
    HYBRID_SEARCH_MODE = HYBRID_FUSED


__all__ = ["SnowflakeHybridSearchMixin"]
