"""The crypto archive: the reference store's history, one table per data type, on a research share.

`galata-history export` builds it from the reference store and nothing else: it never
downloads, never calls a venue, never writes to the store. **Nothing in
`galata_history` imports this package**, as nothing imports `fetch`, so
`import galata_history` stays read-only and this stays off the network.

    crypto/<table>/year=<y>/[month=<m>/]<file>.parquet   the tables (`_tables`)
    crypto/_catalog/{exports,ingested,coverage,datasets}.parquet
    crypto/views.sql                                     one DuckDB view per table
"""
