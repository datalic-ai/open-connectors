"""CouchDB feature capabilities."""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,  # POST /{db}/_explain for Mango requests
    indexes=True,  # GET /{db}/_index
    table_stats=True,  # GET /{db} (doc_count, sizes)
    database_stats=True,
    sample=True,
    paging=True,  # skip/limit, plus Mango bookmarks as next_cursor
    aggregation=True,  # design-document views with reduce
    write=False,  # read-only connector
)
