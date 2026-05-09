"""
Quorum Configuration and Logic.

Classic Dynamo-style quorum:
  N = replication factor (total copies)
  W = write quorum  (minimum successful writes)
  R = read quorum   (minimum successful reads)

Consistency guarantee: R + W > N ensures at least one node in any
read set overlaps with any write set  →  always sees the latest write.

Default: N=3, W=2, R=2  (strong consistency, tolerates 1 failure)
"""

from dataclasses import dataclass
import logging

logger = logging.getLogger(__name__)


@dataclass
class QuorumConfig:
    N: int = 3   # replication factor
    W: int = 2   # write quorum
    R: int = 2   # read quorum

    def __post_init__(self):
        if self.R + self.W <= self.N:
            raise ValueError(
                f"Quorum violation: R({self.R}) + W({self.W}) must be > N({self.N})"
            )
        if self.W > self.N or self.R > self.N:
            raise ValueError("R and W must be <= N")

    @property
    def write_quorum_met(self):
        return lambda successes: successes >= self.W

    @property
    def read_quorum_met(self):
        return lambda successes: successes >= self.R

    def __str__(self):
        return f"QuorumConfig(N={self.N}, W={self.W}, R={self.R})"


def resolve_read(responses: list[dict]) -> dict | None:
    """
    Pick the most up-to-date value from a list of read responses.
    Uses vector-clock-style 'version' field (monotonic counter).

    responses: list of {"value": ..., "version": int, "node": str}
    Returns the response with the highest version, or None.
    """
    valid = [r for r in responses if r.get("found")]
    if not valid:
        return None
    best = max(valid, key=lambda r: r.get("version", 0))
    logger.debug("Read resolved: version=%d from node=%s", best.get("version", 0), best.get("node"))
    return best


# Pre-built common configurations
STRONG   = QuorumConfig(N=3, W=2, R=2)   # default — tolerates 1 failure
EVENTUAL = QuorumConfig(N=3, W=1, R=1)   # fast but weak consistency
ALL      = QuorumConfig(N=3, W=3, R=3)   # all nodes must agree