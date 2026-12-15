"""Job query construction shared by the backend and operations."""

from sqlalchemy.orm.query import Query

from ._session import Session


def orm_is_query(obj):
    """Return whether the object is a SQLAlchemy ORM query."""
    return isinstance(obj, Query)


def orm_jobs_col(jobs):
    """
    This is an internal function that returns a Job Query object.
    The input can be collection of jobs specified as a string, a list
    of strings, list of dicts, a dataframe or a list of Job objects.
    """
    from pandas import DataFrame
    from epmt.epmtlib import isString
    from .models import Job

    if orm_is_query(jobs):
        return jobs

    if not (isinstance(jobs, DataFrame) or jobs):
        return Session.query(Job)

    if isinstance(jobs, DataFrame):
        jobs = list(jobs['jobid'])

    if isString(jobs):
        if ',' in jobs:
            # jobs a string of comma-separated job ids
            jobs = [j.strip() for j in jobs.split(",")]
        else:
            # job is a single jobid
            jobs = Session.query(Job).filter_by(jobid=jobs)

    if isinstance(jobs, Job):
        # is it a singular job?
        return Session.query(Job).filter(Job.jobid == jobs.jobid)

    if type(jobs) in [list, set]:
        # jobs is a list of Job objects or a list of jobids or a list of dicts
        # so first convert the dict list to a jobid list
        jobs = [j['jobid'] if isinstance(j, dict) else j for j in jobs]
        jobs = [j.jobid if isinstance(j, Job) else j for j in jobs]
        # and now convert to a Query object so the user can chain
        jobs = Session.query(Job).filter(Job.jobid.in_(jobs))

    return jobs
