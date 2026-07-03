"""Framework exceptions."""


class ActorError(Exception):
    """Base exception for kurokoio actor framework errors."""



class NoReplyError(ActorError):
    """Actor handled a sync request but did not call reply()."""

