"""
Data models for defining an ORM
WARNING be careful when editing things in this file directly if you've already set up your DB.
if you have to edit this after setting up the DB, you'll need to manage a migration via alembic
see the migrations guide for more information. long story short, you'll need to write a
migration script and then run 'alembic upgrade head'
"""

from datetime import datetime

from six import with_metaclass
from sqlalchemy import Table, Column, String, Integer, ForeignKey, Boolean, DateTime, Float, JSON
from sqlalchemy.orm import backref, relationship, DeclarativeMeta

import epmt.epmt_settings as settings
from ._session import Base, orm_get

# required for flexibility to use both sqlite3 and postgres
if 'postgres' in settings.db_params.get('url', ''):
    from sqlalchemy.dialects.postgresql import JSONB as JSON # pylint: disable=ungrouped-imports,shadowed-import

# Control what gets exported when using "from .models import *"
__all__ = [
    'CommonMeta',
    'User',
    'Host',
    'ReferenceModel',
    'Job',
    'UnprocessedJob',
    'Process',
    'refmodel_job_associations_table',
    'host_job_associations_table',
    'ancestor_descendant_associations_table',
]


class CommonMeta(DeclarativeMeta):
    """Allow ORM models to look up instances by primary key using indexing."""
    def __getitem__(cls, index):
        obj = orm_get(cls, index)
        if obj is None:
            raise KeyError(f'{cls.__name__}[{index}] could not be found')
        return obj


refmodel_job_associations_table = Table( 'refmodel_job_associations', Base.metadata,
                                         Column( 'jobid', String,
                                                 ForeignKey('jobs.jobid'),
                                                 primary_key=True ),
                                         Column( 'refmodel_id', Integer,
                                                 ForeignKey('refmodels.id'),
                                                 primary_key=True ) )

host_job_associations_table = Table( 'host_job_associations', Base.metadata,
                                     Column( 'jobid', String,
                                             ForeignKey( 'jobs.jobid',
                                                         ondelete="CASCADE" ),
                                             primary_key=True ),
                                     Column( 'hostname', String,
                                             ForeignKey('hosts.name'),
                                             primary_key=True ) )

ancestor_descendant_associations_table = Table( 'ancestor_descendant_associations', Base.metadata,
                                                Column( 'ancestor', Integer,
                                                        ForeignKey( 'processes.id',
                                                                    ondelete="CASCADE" ),
                                                        primary_key=True ),
                                                Column( 'descendant', Integer,
                                                        ForeignKey( 'processes.id',
                                                                    ondelete="CASCADE" ),
                                                        primary_key=True ) )


class User(with_metaclass(CommonMeta, Base)):
    """A user associated with monitored jobs and processes."""
    __tablename__ = 'users'

    # columns
    created_at = Column(DateTime,
                        default=datetime.now)
    updated_at = Column(DateTime,
                        onupdate=datetime.now)
    name = Column(String,
                  primary_key=True)
    id = Column(Integer,
                unique=True)
    info_dict = Column(JSON)

    # relationships
    jobs = relationship('Job',
                        back_populates='user')
    processes = relationship('Process',
                             back_populates='user')

    # representation
    def __repr__(self):
        try:
            return f"User['{self.name}']"
        except:
            return "User[<detached>]"


class Host(with_metaclass(CommonMeta, Base)):
    """A host that ran monitored jobs or processes."""
    __tablename__ = 'hosts'

    # columns
    created_at = Column(DateTime,
                        default=datetime.now)
    updated_at = Column(DateTime,
                        onupdate=datetime.now)
    name = Column(String,
                  primary_key=True)
    info_dict = Column(JSON)

    # relationships
    processes = relationship('Process',
                             back_populates='host')
    jobs = relationship('Job',
                        back_populates='hosts',
                        secondary=host_job_associations_table)

    # representation
    def __repr__(self):
        try:
            return f"Host['{self.name}']"
        except:
            return "Host[<detached>]"


class ReferenceModel(with_metaclass(CommonMeta, Base)):
    """A trained model and its job, tag, and metric metadata."""
    __tablename__ = 'refmodels'

    # columns
    created_at = Column(DateTime,
                        default=datetime.now)
    updated_at = Column(DateTime,
                        onupdate=datetime.now)
    id = Column(Integer,
                primary_key=True)
    tags = Column(JSON,
                  index=True)
    op_tags = Column(JSON,
                     index=True)
    computed = Column(JSON)
    enabled = Column(Boolean,
                     default=True)
    info_dict = Column(JSON)
    name = Column(String,
                  index=True,
                  unique=True)

    # relationships
    jobs = relationship('Job',
                        back_populates='ref_models',
                        secondary=refmodel_job_associations_table)

    # representation
    def __repr__(self):
        try:
            return f"ReferenceModel['{self.id}']"
        except:
            return "ReferenceModel[<detached>]"


class Job(with_metaclass(CommonMeta, Base)):
    """A monitored job, including its metadata and aggregate metrics."""
    __tablename__ = 'jobs'

    # columns
    created_at = Column(DateTime,
                        default=datetime.now,
                        index=True)
    updated_at = Column(DateTime,
                        onupdate=datetime.now)
    info_dict = Column(JSON,
                       default={})
    annotations = Column(JSON,
                         default={},
                         index=True)
    analyses = Column(JSON,
                      default={},
                      index=True)
    start = Column(DateTime,
                   default=datetime.now,
                   index=True)
    end = Column(DateTime,
                 default=datetime.now)
    duration = Column(Float,
                      default=0)
    proc_sums = Column(JSON)  # aggregates across processes of job
    env_dict = Column(JSON)
    env_changes_dict = Column(JSON)
    submit = Column(DateTime)
    jobid = Column(String,
                   primary_key=True,
                   index=True)
    jobname = Column(String)
    exitcode = Column(Integer)
    user_id = Column(String,
                     ForeignKey('users.name'))
    tags = Column(JSON,
                  index=True)
    cpu_time = Column(Float) # exclusive cpu time

    # relationships
    user = relationship('User',
                        back_populates="jobs")
    processes = relationship('Process',
                             cascade="all",
                             back_populates="job")
    hosts = relationship('Host',
                         back_populates='jobs',
                         secondary=host_job_associations_table)
    ref_models = relationship('ReferenceModel',
                              back_populates="jobs",
                              secondary=refmodel_job_associations_table)

    @property
    def is_post_processed(self):
        """Return whether the job has completed post-processing."""
        return (self.info_dict or {}).get('post_processed', 0) > 0

    # representation
    def __repr__(self):
        try:
            return f"Job['{self.jobid}']"
        except:
            return "Job[<detached>]"


class UnprocessedJob(with_metaclass(CommonMeta, Base)):
    """A job awaiting post-processing."""
    __tablename__ = 'unprocessed_jobs'

    # columns
    created_at = Column(DateTime,
                        default=datetime.now)
    info_dict = Column(JSON,
                       default={})
    jobid = Column(String,
                   ForeignKey('jobs.jobid',
                              ondelete="CASCADE"),
                   primary_key=True)

    # relationships
    job = relationship('Job')

    # representation
    def __repr__(self):
        try:
            return f"UnprocessedJob['{self.jobid}']"
        except:
            return "UnprocessedJob[<detached>]"


class Process(with_metaclass(CommonMeta, Base)):
    """An observed process and its metrics, thread data, and tree relationships."""
    __tablename__ = 'processes'

    # columns
    created_at = Column(DateTime,
                        default=datetime.now)
    updated_at = Column(DateTime,
                        onupdate=datetime.now)
    info_dict = Column(JSON)
    id = Column(Integer,
                primary_key=True)
    user_id = Column(String,
                     ForeignKey('users.name'))
    user = relationship('User',
                        back_populates="processes")
    jobid = Column(String,
                   ForeignKey('jobs.jobid',
                              ondelete="CASCADE"),
                   index=True)
    job = relationship('Job',
                       back_populates='processes')
    start = Column(DateTime,
                   default=datetime.now,
                   index=True)
    end = Column(DateTime,
                 default=datetime.now)
    duration = Column(Float,
                      default=0)
    tags = Column(JSON,
                  index=True)
    host_id = Column(String,
                     ForeignKey('hosts.name'))
    threads_df = Column(JSON)
    threads_sums = Column(JSON)
    numtids = Column(Integer,
                     default=1)
    cpu_time = Column(Float) # exclusive cpu time
    inclusive_cpu_time = Column(Float) # sum of cpu times of all descendants + process_cpu_time
    exename = Column(String)
    path = Column(String)
    args = Column(String)
    pid = Column(Integer)
    ppid = Column(Integer)
    pgid = Column(Integer)
    sid = Column(Integer)
    gen = Column(Integer)
    exitcode = Column(Integer)
    # for creating process graph, a child process is included in descendants, while parent is included in ancestors
    parent_id = Column(Integer,
                       ForeignKey('processes.id'),
                       index=True)
    depth = Column(Integer) # depth in process tree, root process has depth 0

    # relationships
    host = relationship('Host', back_populates="processes")
    children = relationship('Process', backref=backref('parent', remote_side=[id]))
    #ancestors = relationship('ProcessAssociation',backref='descendants',
    #                         primaryjoin=id==ProcessAssociation.fk_ancestor)
    #descendants = relationship('ProcessAssociation',backref='ancestors',
    #                           primaryjoin=id==ProcessAssociation.fk_descendant )
    ancestors = relationship('Process',
                             backref='descendants',
                             secondary=ancestor_descendant_associations_table,
                             primaryjoin=id == ancestor_descendant_associations_table.c.descendant,
                             secondaryjoin=id == ancestor_descendant_associations_table.c.ancestor)

    # representation
    def __repr__(self):
        try:
            return f"Process[{self.id}]"
        except:
            return "Process[<detached>]"
