"""Host-only deterministic event queue reference, not a production runtime."""
import heapq
import unittest


class EventQueue:
    def __init__(self, max_events=65536):
        if type(max_events) is not int or max_events < 0:
            raise ValueError('invalid admission limit')
        self.now = 0
        self._next = 0
        self._limit = max_events
        self._queue = []

    def admit(self, tick):
        if type(tick) is not int or tick < self.now:
            raise ValueError('invalid tick')
        if self._next >= self._limit:
            raise OverflowError('admission limit exhausted')
        event = (tick, self._next)
        heapq.heappush(self._queue, event)
        self._next += 1
        return event

    def dispatch(self):
        if not self._queue:
            return None
        event = heapq.heappop(self._queue)
        self.now = event[0]
        return event


def run(actions, max_events=65536):
    queue = EventQueue(max_events)
    trace = []
    for action, tick in actions:
        if action == 'admit':
            trace.append(queue.admit(tick))
        elif action == 'dispatch' and tick is None:
            trace.append(queue.dispatch())
        else:
            raise ValueError('invalid action')
    return tuple(trace), queue.now


def verify_replay(actions, expected, max_events=65536):
    if run(actions, max_events) != expected:
        raise ValueError('replay mismatch')


class Tests(unittest.TestCase):
    def test_order(self):
        q = EventQueue()
        for t in (2, 1, 1, 0):
            q.admit(t)
        self.assertEqual([q.dispatch() for _ in range(5)], [(0, 3), (1, 1), (1, 2), (2, 0), None])
        self.assertEqual(q.now, 2)

    def test_reject(self):
        q = EventQueue(1)
        q.admit(2)
        q.dispatch()
        for tick in (-1, 1, True, 2.0):
            with self.assertRaises(ValueError):
                q.admit(tick)
        with self.assertRaises(OverflowError):
            q.admit(2)
        self.assertIsNone(q.dispatch())
        self.assertEqual(q.now, 2)

    def test_replay(self):
        actions = [('admit', 1), ('admit', 0), ('dispatch', None), ('dispatch', None)]
        receipt = (((1, 0), (0, 1), (0, 1), (1, 0)), 1)
        self.assertEqual(run(actions), receipt)
        verify_replay(actions, receipt)
        with self.assertRaises(ValueError):
            verify_replay(actions, (receipt[0], 2))
        with self.assertRaises(ValueError):
            verify_replay(list(reversed(actions)), receipt)

    def test_empty_and_same_tick(self):
        q = EventQueue()
        self.assertIsNone(q.dispatch())
        q.admit(3)
        q.admit(3)
        self.assertEqual(q.dispatch(), (3, 0))
        q.admit(3)
        self.assertEqual(q.dispatch(), (3, 1))
        self.assertEqual(q.dispatch(), (3, 2))
        self.assertIsNone(q.dispatch())


if __name__ == '__main__':
    unittest.main()
