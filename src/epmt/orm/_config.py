"""Database configuration helpers shared by the ORM and its backend."""

import epmt.epmt_settings as settings


def orm_in_memory():
    """Return whether the configured database is in memory."""
    return 'memory' in settings.db_params.get('url', settings.db_params.get('provider'))
