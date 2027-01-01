"""PatternStudio v2 runtime: runs the engine over a partitioned event log.

The Kafka adapters live in :mod:`patternstudio.runtime.kafka` (not imported here; they need
the optional ``kafka`` extra only when instantiated)."""

from patternstudio.runtime.clock import Clock, ManualClock, SystemClock
from patternstudio.runtime.contracts import (
    CommitFailedError,
    FatalSinkError,
    RebalanceCallback,
    Record,
    RuleFeed,
    RuleUpdate,
    Sink,
    Source,
    SourceError,
    TopicPartition,
    TransientSinkError,
)
from patternstudio.runtime.deadletter import DeadLetterSink, MemoryDeadLetter
from patternstudio.runtime.decode import DecodeError, decode_record
from patternstudio.runtime.dedup import AlertDedup, Readback
from patternstudio.runtime.markers import MarkerDone, MarkerWriter
from patternstudio.runtime.memory import (
    MemoryBroker,
    MemoryMarkerWriter,
    MemoryRuleFeed,
    MemorySink,
    MemorySource,
    partition_for_key,
)
from patternstudio.runtime.metrics import Metrics
from patternstudio.runtime.partition import PartitionRuntime
from patternstudio.runtime.serialize import match_to_dict, match_to_json
from patternstudio.runtime.sinks import DedupSink
from patternstudio.runtime.snapshot import FileSnapshotStore, MemorySnapshotStore, SnapshotStore
from patternstudio.runtime.watermark import (
    EventTimeWatermark,
    ProcessingTimeWatermark,
    WatermarkPolicy,
)
from patternstudio.runtime.worker import Worker, WorkerConfig

__all__ = [
    "AlertDedup",
    "Clock",
    "CommitFailedError",
    "DeadLetterSink",
    "DecodeError",
    "DedupSink",
    "EventTimeWatermark",
    "FatalSinkError",
    "FileSnapshotStore",
    "ManualClock",
    "MarkerDone",
    "MarkerWriter",
    "MemoryBroker",
    "MemoryDeadLetter",
    "MemoryMarkerWriter",
    "MemoryRuleFeed",
    "MemorySink",
    "MemorySnapshotStore",
    "MemorySource",
    "Metrics",
    "PartitionRuntime",
    "ProcessingTimeWatermark",
    "Readback",
    "RebalanceCallback",
    "Record",
    "RuleFeed",
    "RuleUpdate",
    "Sink",
    "SnapshotStore",
    "Source",
    "SourceError",
    "SystemClock",
    "TopicPartition",
    "TransientSinkError",
    "WatermarkPolicy",
    "Worker",
    "WorkerConfig",
    "decode_record",
    "match_to_dict",
    "match_to_json",
    "partition_for_key",
]
