"""
init file for epmt.orm
houses API calls below that have the same implementation on all ORMs considered. 
"""

from logging import getLogger

from os import environ
import epmt.epmt_settings as settings
from .op import Operation

if settings.orm == 'sqlalchemy':
    from .sqlalchemy import (
        Base,
        CommonMeta,
        Host,
        Job,
        MetaData,
        Process,
        Query,
        ReferenceModel,
        Session,
        UnprocessedJob,
        User,
        alembic_dump_schema,
        ancestor_descendant_associations_table,
        chdir,
        chdir_for_alembic_and_restore_cwd,
        check_and_apply_migrations,
        db_session,
        db_setup_complete,
        declarative_base,
        desc,
        engine,
        engine_from_config,
        general,
        generate_schema_from_models,
        get_db_schema_version,
        get_mapper,
        getcwd,
        host_job_associations_table,
        inspect,
        make_url,
        migrate_db,
        models,
        orm_add_to_collection,
        orm_commit,
        orm_create,
        orm_delete,
        orm_delete_jobs,
        orm_delete_refmodels,
        orm_dump_schema,
        orm_findall,
        orm_get,
        orm_get_jobs,
        orm_get_procs,
        orm_get_refmodels,
        orm_is_query,
        orm_jobs_col,
        orm_procs_col,
        orm_raw_sql,
        orm_sum_attribute,
        orm_to_dict,
        refmodel_job_associations_table,
        scoped_session,
        sessionmaker,
        set_sql_debug,
        setup_db,
        sqla_sql,
        sqlalchemy_db_url,
        text,
        thr_data,
        threading,
        wraps,
    )

logger = getLogger(__name__)

def orm_get_or_create(model, **kwargs):
    """Look up a matching model instance or create one; this is not atomic."""
    # Note, this function is not ATOMIC- There is a potential for a race condition here. TODO
    return orm_get(model, **kwargs) or orm_create(model, **kwargs)


def orm_db_provider():
    """Identify the database provider from the configured connection."""
    if 'postgres' in settings.db_params.get('url', settings.db_params.get('provider')):
        return 'postgres'
    if 'sqlite' in settings.db_params.get('url', settings.db_params.get('provider')):
        return 'sqlite'
    return settings.db_params.get('provider', 'unknown')


def orm_in_memory():
    """Return whether the configured database is in memory."""
    return 'memory' in settings.db_params.get('url', settings.db_params.get('provider'))


def orm_drop_db():
    """Drop the configured database schema through the ORM setup path."""
    return setup_db(settings, drop=True)


def orm_sql(sql):
    """Execute a raw SQL statement using the current backend."""
    return orm_raw_sql(sql)


def orm_col_len(c):
    '''
    return the length of a collection
    For most collections, the len function suffices. However,
    for ORM queries under SQLA, we need to use the count method.
    '''
    try:
        return len(c)
    except BaseException:
        return c.count()


def orm_db_size(findwhat=None, usejson=True, usebytes=True):
    """
    Print size of database,tables,index,tablespace storage and row count

    findwhat: List of entities to find the size of, default is [database, index, table, tablespace]
    usejson: Printed in JSON, default.
    usebytes: All data reported in bytes, default.
    """
    if findwhat is None:
        findwhat = ['database', 'table', 'index', 'tablespace']
    #from orm import orm_db_provider, orm_dump_schema, orm_sql, setup_db
    from sys import exc_info
    from datetime import datetime
    from json import dumps

    # Test if provider is supported
    provider = orm_db_provider()
    if provider != 'postgres':
        logger.warning("%s not supported for dbsize", provider)
        return False

    if not setup_db(settings):
        logger.error("Could not connect to db")
        return False

    struct = {}
    for arg in findwhat:
        if arg == 'database':
            database_data = {}
            try:
                cmd = 'SELECT pg_database.datname, pg_database_size(pg_database.datname) AS size FROM pg_database'
                sizes = orm_sql(cmd)
                for name, size in sizes:
                    database_data[name] = int(size)
                    logger.debug("database[%s]=%d", name, int(size))
                struct[arg] = database_data
            except BaseException:
                e = exc_info()[0]
                logger.warning("DB size query failed: %s", e)

        if arg == 'table':
            tabled = {}
            #            try:
            for table in orm_dump_schema(show_attributes=False):
                cmd = "SELECT pg_total_relation_size(\'" + table + "\')"
                size = orm_sql(cmd)[0][0]
                cmd = "SELECT count(*) from \"" + table + "\""
                count = orm_sql(cmd)[0][0]
                tabled[table] = [int(size), int(count)]
                logger.debug("table[%s]=[%d,%d]", table, int(size), int(count))
                struct[arg] = tabled
            #            except:
            #                e = exc_info()[0]
            #                logger.warning("Table size query failed: %s" % e )

        if arg == 'index':
            indexd = {}
            try:
                for table in orm_dump_schema(show_attributes=False):
                    cmd = "SELECT pg_indexes_size(\'" + table + "\')"
                    size = orm_sql(cmd)[0][0]
                    indexd[table] = int(size)
                    logger.debug("index[%s]=%d", table, int(size))
                struct[arg] = indexd
            except BaseException:
                e = exc_info()[0]
                logger.warning("Index size query failed: %s", e)

        if arg == 'tablespace':
            tablespaced = {}
            try:
                tablespaces = orm_sql("SELECT spcname FROM pg_tablespace")
                for tablespace in tablespaces:
                    tablespace = tablespace[0]
                    cmd = "SELECT pg_tablespace_size(\'" + str(tablespace) + "\')"
                    size = orm_sql(cmd)[0][0]
                    tablespaced[tablespace] = int(size)
                    logger.debug("tablespace[%s]=%d", tablespace, int(size))
                struct[arg] = tablespaced
            except BaseException:
                e = exc_info()[0]
                logger.warning("Tablespace size query failed: %s", e)

    current_time = datetime.utcnow().isoformat() + "Z"

    printsettings = {}
    printsettings["orm"] = settings.orm
    printsettings.update(settings.db_params)

    struct["timestamp"] = current_time
    struct["settings"] = printsettings

    if not usejson:
        print(struct)
    else:
        print(dumps(struct, indent=4))

    return True
