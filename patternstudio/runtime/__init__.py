"""PatternStudio v2 runtime: runs the engine over a partitioned event log."""

from patternstudio.runtime.clock import Clock, ManualClock, SystemClock
from patternstudio.runtime.contracts import (
    CommitFailedError,
    RebalanceCallback,
    Record,
    RuleFeed,
    RuleUpdate,
    Sink,
    Source,
    TopicPartition,
)
from patternstudio.runtime.deadletter import DeadLetterSink, MemoryDeadLetter
from patternstudio.runtime.decode import DecodeError, decode_record
from patternstudio.runtime.memory import (
    MemoryBroker,
    MemoryRuleFeed,
    MemorySink,
    MemorySource,
    partition_for_key,
)
from patternstudio.runtime.metrics import Metrics
from patternstudio.runtime.partition import PartitionRuntime
from patternstudio.runtime.sinks import DedupSink
from patternstudio.runtime.snapshot import FileSnapshotStore, MemorySnapshotStore, SnapshotStore
from patternstudio.runtime.watermark import (
    EventTimeWatermark,
    ProcessingTimeWatermark,
    WatermarkPolicy,
)
from patternstudio.runtime.worker import Worker, WorkerConfig

__all__ = [
    "Clock",
    "CommitFailedError",
    "DeadLetterSink",
    "DecodeError",
    "DedupSink",
    "EventTimeWatermark",
    "FileSnapshotStore",
    "ManualClock",
    "MemoryBroker",
    "MemoryDeadLetter",
    "MemoryRuleFeed",
    "MemorySink",
    "MemorySnapshotStore",
    "MemorySource",
    "Metrics",
    "PartitionRuntime",
    "ProcessingTimeWatermark",
    "RebalanceCallback",
    "Record",
    "RuleFeed",
    "RuleUpdate",
    "Sink",
    "SnapshotStore",
    "Source",
    "SystemClock",
    "TopicPartition",
    "WatermarkPolicy",
    "Worker",
    "WorkerConfig",
    "decode_record",
    "partition_for_key",
]
