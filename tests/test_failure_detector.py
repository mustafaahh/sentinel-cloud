import sys
from pathlib import Path

# Add services/controller to Python path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "services" / "controller"))

from detector import failure_detector, evaluate_step


class TestFailureDetector:
    def test_starting_to_healthy_when_ready(self):
        """starting becomes healthy when ready is true."""
        assert failure_detector("starting", consecutive_failures=0, ready=True) == "healthy"
        state, fails = evaluate_step("starting", consecutive_failures=0, success=True, ready=True)
        assert state == "healthy"
        assert fails == 0

    def test_starting_stays_starting_when_not_ready(self):
        """starting stays starting when ready is false."""
        assert failure_detector("starting", consecutive_failures=0, ready=False) == "starting"
        state, fails = evaluate_step("starting", consecutive_failures=0, success=True, ready=False)
        assert state == "starting"
        assert fails == 0

    def test_one_missed_check_never_fails(self):
        """One missed check must never mark a node failed."""
        assert failure_detector("healthy", consecutive_failures=1) == "healthy"
        state, fails = evaluate_step("healthy", consecutive_failures=0, success=False)
        assert state == "healthy"
        assert fails == 1

    def test_healthy_to_suspect_after_two_missed_checks(self):
        """healthy becomes suspect after 2 missed checks in a row."""
        assert failure_detector("healthy", consecutive_failures=2) == "suspect"
        # From healthy with 1 failure, another failure makes it suspect
        state, fails = evaluate_step("healthy", consecutive_failures=1, success=False)
        assert state == "suspect"
        assert fails == 2

    def test_suspect_to_healthy_on_success(self):
        """one success returns suspect to healthy."""
        assert failure_detector("suspect", consecutive_failures=0) == "healthy"
        state, fails = evaluate_step("suspect", consecutive_failures=2, success=True)
        assert state == "healthy"
        assert fails == 0

    def test_suspect_to_failed_after_three(self):
        """suspect becomes failed after 3."""
        assert failure_detector("suspect", consecutive_failures=3) == "failed"
        state, fails = evaluate_step("suspect", consecutive_failures=2, success=False)
        assert state == "failed"
        assert fails == 3

    def test_full_failure_sequence(self):
        """Simulate healthy -> 1 miss (healthy) -> 2 misses (suspect) -> 3 misses (failed)."""
        state = "healthy"
        fails = 0

        # Check 1 missed
        state, fails = evaluate_step(state, fails, success=False)
        assert state == "healthy"
        assert fails == 1

        # Check 2 missed
        state, fails = evaluate_step(state, fails, success=False)
        assert state == "suspect"
        assert fails == 2

        # Check 3 missed
        state, fails = evaluate_step(state, fails, success=False)
        assert state == "failed"
        assert fails == 3

    def test_recovery_from_one_missed_check(self):
        """Simulate healthy -> 1 miss (healthy) -> success (healthy, failures reset)."""
        state, fails = evaluate_step("healthy", consecutive_failures=0, success=False)
        assert state == "healthy"
        assert fails == 1

        state, fails = evaluate_step(state, fails, success=True)
        assert state == "healthy"
        assert fails == 0

    def test_recovery_from_suspect(self):
        """Simulate healthy -> 2 misses (suspect) -> 1 success (healthy)."""
        state, fails = evaluate_step("healthy", consecutive_failures=1, success=False)
        assert state == "suspect"
        assert fails == 2

        state, fails = evaluate_step(state, fails, success=True)
        assert state == "healthy"
        assert fails == 0
