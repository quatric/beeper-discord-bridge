"""Drop everything to or from blocked contacts. Terms live in blocklist.txt (not in git)."""

import functools
import inspect
import logging
import re
from pathlib import Path

PATH = Path(__file__).resolve().parent.parent / "blocklist.txt"
IDENTITY = (
    "chat_id",
    "chat_guid",
    "chat_name",
    "chat_title",
    "sender_name",
    "sender_id",
    "sender_jid",
    "sender",
    "sender_addr",
    "room_jid",
    "room_id",
    "matrix_room_id",
    "sender_screen_name",
    "screen_name",
    "subject",
)
log = logging.getLogger(__name__)


def _norm(text):
    return re.sub(r"[\W_]", "", text.casefold())


def is_blocked(*values, path=None):
    try:
        lines = Path(path or PATH).read_text().splitlines()
    except FileNotFoundError:
        return False
    terms = [t for t in map(_norm, lines) if t]
    return any(t in _norm(v) for v in values if isinstance(v, str) for t in terms)


def drop_blocked(handler):
    signature = inspect.signature(handler)

    @functools.wraps(handler)
    async def wrapper(*args, **kwargs):
        given = signature.bind(*args, **kwargs).arguments
        values = [given.get(name) for name in IDENTITY]
        values.append(getattr(given.get("event"), "sender", None))
        if is_blocked(*values):
            log.debug("Dropped an event from a blocked contact")
            return None
        return await handler(*args, **kwargs)

    return wrapper
