"""
Binary Min-Heap implementation from scratch.
Supports insert, extract_min, and decrease_key (for priority boosting / aging).
FIFO ordering preserved for equal-priority items via a monotonic counter.
"""

from dataclasses import dataclass, field
from typing import Any, Optional, List
import time


@dataclass(order=True)
class HeapItem:
    priority: int          # 0=CRITICAL, 1=HIGH, 2=NORMAL
    seq: int               # monotonic counter — ensures FIFO within same priority
    timestamp: float       # insertion time — used for aging
    client_id: str = field(compare=False)
    tenant_id: str = field(compare=False)
    data: Any = field(compare=False, default=None)


class MinHeap:
    """
    Binary min-heap backed by a dynamic array.
    Time:  insert → O(log n), extract_min → O(log n), decrease_key → O(log n)
    Space: O(n)
    """

    def __init__(self):
        self._heap: List[HeapItem] = []
        self._seq: int = 0  # monotonic counter for FIFO ordering

    # ------------------------------------------------------------------ #
    #  Public API                                                          #
    # ------------------------------------------------------------------ #

    def insert(self, client_id: str, tenant_id: str, priority: int, data: Any = None) -> int:
        """
        Add a new item. Returns the heap index (for later decrease_key calls).
        O(log n)
        """
        item = HeapItem(
            priority=priority,
            seq=self._seq,
            timestamp=time.time(),
            client_id=client_id,
            tenant_id=tenant_id,
            data=data,
        )
        self._seq += 1
        self._heap.append(item)
        self._sift_up(len(self._heap) - 1)
        return len(self._heap) - 1  # approximate index (may shift after sifts)

    def extract_min(self) -> Optional[HeapItem]:
        """
        Remove and return the highest-priority (lowest value) item.
        O(log n)
        """
        if not self._heap:
            return None
        self._swap(0, len(self._heap) - 1)
        item = self._heap.pop()
        if self._heap:
            self._sift_down(0)
        return item

    def decrease_key(self, index: int, new_priority: int) -> bool:
        """
        Boost the priority of an existing item (new_priority must be lower value).
        O(log n)
        Returns False if index is out of range or priority wouldn't decrease.
        """
        if index < 0 or index >= len(self._heap):
            return False
        if new_priority >= self._heap[index].priority:
            return False  # not a decrease
        self._heap[index].priority = new_priority
        self._sift_up(index)
        return True

    def boost_aged_items(self, max_wait_seconds: float = 5.0, target_priority: int = 1):
        """
        Scan entire heap for NORMAL (2) items that have waited too long
        and boost them to target_priority (HIGH=1 by default).
        Called periodically by background task.
        O(n) scan + O(k log n) for k boosts.
        """
        now = time.time()
        for i, item in enumerate(self._heap):
            if item.priority > target_priority and (now - item.timestamp) > max_wait_seconds:
                self._heap[i].priority = target_priority
                self._sift_up(i)

    def peek(self) -> Optional[HeapItem]:
        return self._heap[0] if self._heap else None

    def size(self) -> int:
        return len(self._heap)

    def items_for_tenant(self, tenant_id: str) -> List[HeapItem]:
        return [item for item in self._heap if item.tenant_id == tenant_id]

    # ------------------------------------------------------------------ #
    #  Internal helpers                                                    #
    # ------------------------------------------------------------------ #

    def _parent(self, i: int) -> int:
        return (i - 1) // 2

    def _left(self, i: int) -> int:
        return 2 * i + 1

    def _right(self, i: int) -> int:
        return 2 * i + 2

    def _swap(self, i: int, j: int):
        self._heap[i], self._heap[j] = self._heap[j], self._heap[i]

    def _sift_up(self, i: int):
        """Bubble item at index i upward until heap property is restored."""
        while i > 0:
            parent = self._parent(i)
            if self._heap[i] < self._heap[parent]:
                self._swap(i, parent)
                i = parent
            else:
                break

    def _sift_down(self, i: int):
        """Push item at index i downward until heap property is restored."""
        n = len(self._heap)
        while True:
            smallest = i
            left = self._left(i)
            right = self._right(i)

            if left < n and self._heap[left] < self._heap[smallest]:
                smallest = left
            if right < n and self._heap[right] < self._heap[smallest]:
                smallest = right

            if smallest != i:
                self._swap(i, smallest)
                i = smallest
            else:
                break