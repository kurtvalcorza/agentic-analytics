"""Default resource limits shared by Settings and the execution backends.

Settings is the configuration surface; the backends and DiskLimits default to the same
values so a backend built directly (tests, embedders) cannot silently drift from what the
server would configure. Settings' cross-field validation still applies only to Settings.
"""

from __future__ import annotations

MIB = 1024 * 1024

DOCKER_MEMORY = "1g"
DOCKER_CPUS = 1.0
DOCKER_PIDS_LIMIT = 128
# Size of each run's tmpfs at /workspace/outputs (SEC-01).
DOCKER_OUTPUT_QUOTA_BYTES = 256 * MIB
# The container's other tmpfs mounts. Their pages are charged to container memory like the
# outputs quota, so Settings budgets all three against DOCKER_TMPFS_MEMORY_SHARE of memory.
DOCKER_TMP_TMPFS_MIB = 128
DOCKER_SHM_MIB = 64
DOCKER_TMPFS_MEMORY_SHARE = 0.8
# A run has exhausted its outputs quota once free space falls to this floor or to
# 1/QUOTA_EXHAUSTED_FREE_DIVISOR of the quota, whichever is larger.
QUOTA_EXHAUSTED_MIN_FREE_BYTES = 64 * 1024
QUOTA_EXHAUSTED_FREE_DIVISOR = 100

MAX_OUTPUT_CHARS = 65536

# Open file descriptors allowed to one data-plane worker (RLIMIT_NOFILE).
DATA_PLANE_MAX_OPEN_FILES = 256

# Budget for bytes/files one execution may add to its writable workspace, plus a host
# free-space reserve.
MAX_EXECUTION_OUTPUT_BYTES = 512 * MIB
MAX_EXECUTION_OUTPUT_FILES = 10_000
MIN_FREE_DISK_BYTES = 256 * MIB
