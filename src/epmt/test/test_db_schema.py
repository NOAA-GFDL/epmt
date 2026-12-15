'''
tests for epmt database schema
'''


import builtins
import unittest
from importlib.util import resolve_name
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from sqlalchemy import create_engine, inspect, text

from epmt import epmt_settings as settings
from epmt.orm import setup_db, orm_db_provider, db_session
from epmt.epmtlib import timing, capture
from epmt.orm.sqlalchemy.models import Job, Process
from epmt.orm.sqlalchemy.general import orm_dump_schema, orm_get, orm_to_dict, Session
import epmt.orm.sqlalchemy.general as orm_general

@timing
def setUpModule():
    setup_db(settings)


class EPMTDBSchema(unittest.TestCase):
    """Verify that the database schema has the expected tables and column types."""

    def test_postgresql_driver(self):
        db_params = {'url': 'postgresql://localhost/epmt'}
        with patch.object(orm_general, 'engine', None), \
                patch.object(orm_general.thr_data, 'engine', None, create=True), \
                patch.object(settings, 'db_params', db_params):
            engine = orm_general._connect_engine()
            try:
                self.assertEqual(engine.dialect.driver, 'psycopg2')
                self.assertEqual(db_params['url'], 'postgresql://localhost/epmt')
            finally:
                engine.dispose()

    def test_mapper_lookup(self):
        mapper = orm_general.get_mapper(inspect(Process).local_table)
        self.assertIs(mapper.class_, Process)

    @db_session
    def test_job_serialization_does_not_import_query(self):
        """Serializing an unprocessed job uses the ORM without loading the query API."""
        original_import = builtins.__import__

        def guarded_import(name, global_vars=None, local_vars=None, fromlist=(), level=0):
            qualified_name = resolve_name('.' * level + name, global_vars['__package__']) if level else name
            if (qualified_name == 'epmt.epmt_query'
                    or (qualified_name == 'epmt' and 'epmt_query' in (fromlist or ()))):
                self.fail('ORM serialization must not import epmt_query')
            return original_import(name, global_vars, local_vars, fromlist, level)

        job = Job(jobid='serialization-import-test', info_dict={})
        Session.add(job)
        Session.flush()
        try:
            with patch.object(builtins, '__import__', guarded_import):
                orm_to_dict(job, trigger_post_process=False)
            self.assertFalse(job.is_post_processed)
        finally:
            Session.delete(job)

    def test_drop_extra_tables_commits(self):
        with TemporaryDirectory(prefix='epmt-schema-') as tmp:
            engine = create_engine('sqlite:///' + str(Path(tmp) / 'schema.sqlite'))
            try:
                with engine.begin() as connection:
                    connection.execute(text('CREATE TABLE processes_staging (id INTEGER)'))
                    connection.execute(text('CREATE TABLE alembic_version (version_num TEXT)'))
                with patch.object(orm_general, 'engine', engine), \
                        patch.object(orm_general, 'db_setup_complete', False), \
                        patch.object(orm_general, 'Session'), \
                        patch.object(orm_general, 'generate_schema_from_models', return_value=True), \
                        patch.object(settings, 'db_params', {'url': 'sqlite:///:memory:'}):
                    self.assertTrue(setup_db(settings, drop=True))
                with engine.connect() as connection:
                    self.assertEqual(inspect(connection).get_table_names(), [])
            finally:
                engine.dispose()

    def test_schema(self):
        with capture() as (out, _err):
            orm_dump_schema()
        # print('schema: ', out.getvalue())
        s = out.getvalue()
        # self.assertNotIn('alembic', s)
        self.assertTrue(s.count('TABLE') >= 6)
        # check_output("alembic upgrade head", shell=True)

    # Pony has a bug and only uses 32-bit integers for the PK
    # SQLite doesn't support the ALTER bigint migration. So
    # this test only works for SQLA+PostgreSQL
    @unittest.skipUnless( (settings.orm == 'sqlalchemy') and (orm_db_provider() == 'postgres'),
                          'only works with SQLAlchemy+PostgreSQL')
    @db_session
    def test_process_pk_bigint(self):
        pk_id = 4000000000
        # If the database already has a process with this ID, then we have
        # already passed the test, and we don't need to do anything.
        # Otherwise, we create a Process with the large ID, and save it
        # to the database. Then we retrieve it, and finally delete it.
        if orm_get(Process, id=pk_id) is None:
            p = Process(id=pk_id)
            Session.add(p)
            Session.commit()
            p = Process[pk_id]
            # now clean the just-added record
            Session.delete(p)
            Session.commit()
            with self.assertRaises(KeyError):
                Process[pk_id]


if __name__ == '__main__':
    unittest.main()
