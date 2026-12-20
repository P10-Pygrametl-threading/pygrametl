.. _database:

Database
========
Database access in pygrametl is done through a :PEP:`249` connection.
pygrametl provides multiple abstractions on top of these connections and direct
usage of these to manipulate the database should generally not be necessary. As
an abstraction for database rows Python's :class:`.dict` type is used, where the
keys are the names of the columns in the table and the values are the data stored
in that row.


Connection Wrappers
-------------------
Multiple connection wrappers are provided by the pygrametl framework to allow
:PEP:`249` connections to be used uniformly, and to allow multiple threads and
processes to use the connection safely. In addition, the connection wrappers
automatically convert from the pyformat parameter style used by pygrametl to any
of the other parameter styles defined in :PEP:`249#paramstyle`. To simplify the
use of database connections, the first connection wrapper created is set as the
default. The default connection wrapper can be used by abstractions such as
:class:`.tables.FactTable` and :class:`.tables.Dimension` without the user having
to pass the connection wrapper to them explicitly. If another database
connection should be used, for example, if data is read from one database and
written to another, a specific connection can be explicitly passed as an
argument to all pygrametl abstractions that can read to and/or write from a
database.

:class:`.ConnectionWrapper` is the main connection wrapper provided by
pygrametl. Its interface is an abstraction on top of database operations and
provides methods, among others, for executing statements, iterating over
returned rows, and committing transactions. Note however that a connection
wrapper cannot be used by multiple threads or processes in parallel. To ensure
that database access is performed correctly in a parallel ETL program without
burdening the user with the task, the class
:class:`.parallel.SharedConnectionWrapperClient` is provided. This class can be
created from an existing connection wrapper using the function
:func:`.parallel.shareconnectionwrapper`. Each separate process can then be
given a unique copy of the shared connection to access the database safely in
parallel. For more information about the parallel capabilities of pygrametl see
:ref:`parallel`.


Experimental Connection Wrappers
--------------------------------
pygrametl also provides the experimental connection wrapper
:class:`.BackgroundConnectionWrapper`. It is provided as an alternative to
:class:`.ConnectionWrapper` and performs the database operations in a separate
thread instead of the same thread as the ETL program. As it is considered
experimental, it is not set as default upon creation, and must thus manually be
set as the default with the method :meth:`setasdefault`, available on all
connection wrappers, or be manually passed around the program.

For most usage :class:`.ConnectionWrapper` will likely provide better
performance compared to the background version. Furthermore, a connection
wrapper used in a parallel ETL program should always be wrapped using
:func:`.parallel.shareconnectionwrapper` to ensure safe parallel database
access, which itself runs the connection wrapper in a separate process.
