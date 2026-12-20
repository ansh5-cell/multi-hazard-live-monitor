"""Two kinds of "we will not store this event", kept separate on purpose."""


class SkipEvent(Exception):
    """A valid event we choose not to keep (for example a quarry blast). Counted, not an error."""


class InvalidEvent(Exception):
    """A broken event (missing or bad fields). Sent to the dead-letter topic with the reason."""
