# Database Migrations

Migrations are supported for SQLAlchemy at present. We use
alembic for migrations.

## Requirements

- SQLAlchemy ORM
- A persistent PostgreSQL or file-backed SQLite database.
  For SQLite operations not supported by `ALTER TABLE`, use Alembic's
  `batch_alter_table` context manager, as in the example below.
- An isolated test database for developing and validating migrations.
  In-memory SQLite does not run the persistent migration chain.

## Initial DB setup

We have used alembic's auto-generate feature to create a baseline
migration using the model definitions in `src/epmt/orm/sqlalchemy/models.py`.

To achieve the automigration, we had to set `target_metadata` in
`src/epmt/epmt_migrations/env.py`, and then run from the `src/epmt/` directory:

```bash
alembic revision --autogenerate -m "baseline"
```

This created `src/epmt/epmt_migrations/versions/392efb1132ae_baseline.py`.

`setup_db` checks and applies this baseline migration if the database
is empty.

Once the database is setup, you can apply migrations as explained below.

## Creating a migration

Let's follow an example that shows how to add a column
to the users table. We will use an SQLite local-file database.

```bash
# from the repository root, use the appropriate settings template
$ cp preset_settings/settings_sqlite_localfile_sqlalchemy.py src/epmt/settings.py
$ cd src/epmt

# now create a migration file
$ alembic revision -m "add admin column to users table"
Generating
  epmt_migrations/versions/b1cf8c168491_add_admin_column_to_users_table.py ... done

# Now edit the file, and add the following lines to upgrade and downgrade
# functions in the generated file.
def upgrade():
    with op.batch_alter_table('users', schema=None) as batch_op:
        batch_op.add_column(sa.Column('is_admin', sa.Boolean(), nullable=True))


def downgrade():
    with op.batch_alter_table('users', schema=None) as batch_op:
        batch_op.drop_column('is_admin')
```

After the migration file has been updated, we can run the migration.

```bash
$ alembic upgrade head
INFO  [alembic.runtime.migration] Using sqlite:///db.sqlite
INFO  [alembic.runtime.migration] Context impl SQLiteImpl.
INFO  [alembic.runtime.migration] Will assume non-transactional DDL.
INFO  [alembic.runtime.migration] Running upgrade  -> b1cf8c168491, add admin column to users table
```

You can verify the column has been added to the database:

```bash
$ echo ".schema users" | sqlite3 db.sqlite
CREATE TABLE "users" (
        created_at DATETIME, 
        updated_at DATETIME, 
        name VARCHAR NOT NULL, 
        id INTEGER, 
        info_dict JSON, 
        is_admin BOOLEAN, 
        PRIMARY KEY (name), 
        CHECK (is_admin IN (0, 1)), 
        CHECK (is_admin IN (0, 1)), 
        UNIQUE (id)
);
```

This only adds the column to the database. If you want to the column to be
accessible in the object model, you WILL need to manually update the model
definition in `src/epmt/orm/sqlalchemy/models.py`, and add something like:

```python
from sqlalchemy import Boolean, Column

# Add this column inside the existing User class:
is_admin = Column(Boolean, default=False)
```

### To remove a migration

To remove the latest migration, simply do:

```bash
$ alembic downgrade -1
INFO  [alembic.runtime.migration] Using sqlite:///db.sqlite
INFO  [alembic.runtime.migration] Context impl SQLiteImpl.
INFO  [alembic.runtime.migration] Will assume non-transactional DDL.
INFO  [alembic.runtime.migration] Running downgrade b1cf8c168491 -> , add admin column to users table
```

You can verify the column has been removed:

```bash
$ echo ".schema users" | sqlite3 db.sqlite
CREATE TABLE "users" (
        created_at DATETIME, 
        updated_at DATETIME, 
        name VARCHAR NOT NULL, 
        id INTEGER, 
        info_dict JSON, 
        PRIMARY KEY (name), 
        UNIQUE (id)
);
```

To remove all migrations, do:

```bash
alembic downgrade base
```

### References

- <https://medium.com/the-andela-way/alembic-how-to-add-a-non-nullable-field-to-a-populated-table-998554003134>
- <https://alembic.sqlalchemy.org/en/latest/batch.html>
