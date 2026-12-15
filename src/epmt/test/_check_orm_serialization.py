"""Check ORM serialization in a fresh interpreter with an isolated SQLite database."""

import sys

from epmt import epmt_settings as settings


def main():
    """Serialize a job without importing the query API or post-processing it."""
    settings.db_params = {'url': 'sqlite:///:memory:'}
    from epmt.orm import Job, Session, orm_to_dict, setup_db  # pylint: disable=import-outside-toplevel

    if not setup_db(settings):
        raise RuntimeError('Could not initialize the SQLite test database')
    job = Job(jobid='serialization-test', info_dict={})
    Session.add(job)
    Session.flush()
    orm_to_dict(job, trigger_post_process=False)
    assert not job.is_post_processed
    assert 'epmt.epmt_query' not in sys.modules


if __name__ == '__main__':
    main()
