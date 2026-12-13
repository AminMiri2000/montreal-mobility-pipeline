"""Exception hierarchy.

A single base class lets entry points catch every expected pipeline failure in
one place, while genuine bugs still surface as ordinary exceptions with full
tracebacks.
"""


class PipelineError(Exception):
    """Base class for all expected pipeline failures."""


class ConfigError(PipelineError):
    """Invalid configuration value."""


class SourceError(PipelineError):
    """The upstream source is unreachable or returned an unusable response."""


class SinkError(PipelineError):
    """Events could not be written to their destination."""
