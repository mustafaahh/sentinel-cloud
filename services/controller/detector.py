"""
Sentinel Cloud - Failure Detector State Machine.

Pure functions for node health evaluation and state transitions.
States:
- 'starting': Initial state when a container is launched. Transitions to 'healthy' when ready is True.
- 'healthy': Fully operational. Transitions to 'suspect' after 2 consecutive missed checks.
- 'suspect': Under observation. One successful check returns it to 'healthy'. Transitions to 'failed' after 3 consecutive missed checks.
- 'failed': Terminal failed state triggering replacement.
"""


def failure_detector(current_state: str, consecutive_failures: int, ready: bool = False) -> str:
    """
    Pure failure detector transition function based on current state, consecutive failures, and readiness.

    Rules:
    - starting becomes healthy when ready is true
    - healthy becomes suspect after 2 missed checks in a row
    - suspect becomes failed after 3
    - one success returns suspect to healthy
    - one missed check must never mark a node failed
    """
    if current_state == "starting":
        if ready and consecutive_failures == 0:
            return "healthy"
        return "starting"

    if current_state == "healthy":
        if consecutive_failures >= 2:
            return "suspect"
        return "healthy"

    if current_state == "suspect":
        if consecutive_failures == 0:
            return "healthy"
        if consecutive_failures >= 3:
            return "failed"
        return "suspect"

    if current_state == "failed":
        if consecutive_failures == 0 and ready:
            return "healthy"
        return "failed"

    return current_state


def evaluate_step(current_state: str, consecutive_failures: int, success: bool, ready: bool = False) -> tuple[str, int]:
    """
    Evaluates a single check step, updating consecutive failures and returning (next_state, new_consecutive_failures).
    """
    if success:
        new_failures = 0
        if current_state == "starting":
            next_state = "healthy" if ready else "starting"
        elif current_state in ("healthy", "suspect"):
            next_state = "healthy"
        elif current_state == "failed":
            next_state = "healthy" if ready else "failed"
        else:
            next_state = current_state
        return next_state, new_failures
    else:
        new_failures = consecutive_failures + 1
        if current_state == "healthy":
            next_state = "suspect" if new_failures >= 2 else "healthy"
        elif current_state == "suspect":
            next_state = "failed" if new_failures >= 3 else "suspect"
        else:
            next_state = current_state
        return next_state, new_failures
