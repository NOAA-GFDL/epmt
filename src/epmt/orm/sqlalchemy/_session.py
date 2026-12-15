"""Shared SQLAlchemy model registry and session."""

from sqlalchemy.orm import declarative_base, scoped_session, sessionmaker

Base = declarative_base()
Session = scoped_session(sessionmaker(future=True))


def orm_get(model, pk=None, **kwargs):
    """Look up one model instance by primary key or by field values."""
    if pk is not None:
        return Session.get(model, pk)
    return Session.query(model).filter_by(**kwargs).one_or_none()
