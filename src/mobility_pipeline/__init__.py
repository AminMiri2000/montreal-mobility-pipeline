"""Near-real-time pipeline on Montréal mobility data.

Layers, from the outside in (each depends only on the layers below it):

    cli            command-line entry point; wires settings to use cases
    ingest         use cases: poll a source once and hand events to a sink
    sources        one sub-package per upstream (HTTP client + normaliser)
    sinks          where events go: the Parquet landing zone, later a broker
    events, config, errors   shared domain types with no I/O
"""

__version__ = "0.1.0"
