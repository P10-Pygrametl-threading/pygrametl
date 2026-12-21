"""This module contains functions for making parallel ETL flows."""

# Copyright (c) 2011-2020, Aalborg University (pygrametl@cs.aau.dk)
# All rights reserved.

# Redistribution and use in source and binary forms, with or without
# modification, are permitted provided that the following conditions are met:

# - Redistributions of source code must retain the above copyright notice, this
#   list of conditions and the following disclaimer.

# - Redistributions in binary form must reproduce the above copyright notice,
#   this list of conditions and the following disclaimer in the documentation
#   and/or other materials provided with the distribution.

# THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
# AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
# IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
# DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
# FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
# DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
# SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
# CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
# OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
# OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

import threading
from queue import Queue

_FLOW_CLOSED = object()
_splitno = threading.local()


def _splitworker(func, input_queue, output, splitid):
    _splitno.value = splitid
    while True:
        args, kw = input_queue.get()
        try:
            res = func(*args, **kw)
            if output is not None:
                output.put(res)
        finally:
            input_queue.task_done()


_splitpointqueues = []
_splitpointlock = threading.Lock()


def splitpoint(*arg, **kwargs):
    """To be used as an annotation to make a function run in a separate thread.

    Each call of a @splitpoint annotated function f involves adding the
    request (and arguments, if any) to a shared queue. This can be
    relatively expensive if f only uses little computation time.
    The benefits from @splitpoint are thus best obtained for a function f
    which is time-consuming. To wait for all splitpoints to finish their
    computations, call endsplits().

    @splitpoint can be used as in the following examples:

    | @splitpoint
    | def f(args):

        `The simplest case. Makes f run in a separate thread.
        All calls of f will return None immediately and f will be
        invoked in the separate thread.`

    | @splitpoint()
    | def g(args):

        `With parentheses. Has the same effect as the previous example.`

    | @splitpoint(output=queue, instances=2, queuesize=200)
    | def h(args):

        `With keyword arguments. It is not required that
        all of keyword arguments above are given.`

    Keyword arguments:

    - output: If given, it should be a queue-like object (offering the
      .put(obj) method). The annotated function's results will then be put
      in the output
    - instances: Determines how many threads should run the function.
      Each of the threads will have the value parallel.splitno set to
      a unique value between 0 (incl.) and instances (excl.).
    - queuesize: Given as an argument to a queue.Queue which holds arguments
      to the annotated function while they wait for an idle thread that will
      pass them on to the annotated function. The argument decides the maximum
      number of calls that can wait in the queue. 0 means unlimited. Default: 0
    """

    # We construct a function called decorator. We either return this
    # decorator or the decorator applied to the function to decorate.
    # It depends on the user's arguments what to do:
    #
    # When the user uses parentheses after the annotation (as in
    # "@splitpoint(output=x)" or even "@splitpoint()"), arg automatically
    # becomes empty, i.e., arg == (). In that case we return the created
    # decorator such that Python can use it to decorate some function (which
    # we don't know.
    #
    # When no arguments are given (as in "@splitpoint"), arg has a
    # single element, namely the function to annotate, arg == (<function>,).
    # We then return decorator(function).

    for kw in kwargs:
        if kw not in ("instances", "output", "queuesize"):
            raise TypeError("'%s' is an invalid keyword argument for splitpoint" % kw)

    output = kwargs.get("output", None)
    instances = kwargs.get("instances", 1)
    queuesize = kwargs.get("queuesize", 0)

    def decorator(func):
        if instances < 1:
            # A special case where there is no thread so
            # we just call func directly
            def sillywrapper(*args, **kw):
                res = func(*args, **kw)
                if output is not None:
                    output.put(res)

            return sillywrapper

        input_queue = Queue(queuesize)
        for n in range(instances):
            thread = threading.Thread(
                target=_splitworker,
                args=(func, input_queue, output, n),
                name="Thread-%d for %s" % (n, func.__name__),
                daemon=True,
            )
            thread.start()
        with _splitpointlock:
            _splitpointqueues.append(input_queue)

        def wrapper(*args, **kw):
            input_queue.put((args, kw))

        return wrapper

    if len(arg) == 0:
        return decorator
    elif len(arg) == 1:
        return decorator(*arg)
    else:
        raise ValueError("More than one *arg given")


def endsplits():
    """Wait for all splitpoints to finish"""
    with _splitpointlock:
        queues = list(_splitpointqueues)
    for q in queues:
        q.join()


def _flowworker(func, input_queue, output_queue, output_closed):
    closed = False
    try:
        while True:
            batch = input_queue.get()
            try:
                if batch is _FLOW_CLOSED:
                    closed = True
                    output_queue.put(_FLOW_CLOSED)
                    return
                for args in batch:
                    func(*args)
                output_queue.put(batch)
            finally:
                input_queue.task_done()
    finally:
        if not closed:
            output_queue.put(_FLOW_CLOSED)
        output_closed.set()


def _buildgroupfunction(funcseq):
    def groupfunc(*args):
        for f in funcseq:
            f(*args)
        groupfunc.__doc__ = "group function calling " + (
            ", ".join([f.__name__ for f in funcseq])
        )

    return groupfunc


def createflow(*functions, **options):
    """Create a flow of functions running in different threads.

    A Flow object ready for use is returned.

    A flow consists of several functions running in several threads.
    A flow created by

        flow = createflow(f1, f2, f3)

    uses three threads. Data can be inserted into the flow by calling it
    as in flow(data). The argument data is then first processed by f1(data),
    then f2(data), and finally f3(data). Return values from f1, f2, and f3
    are *not* preserved, but their side-effects are. The functions in a flow
    should all accept the same number of arguments (*args are also okay).

    Internally, a Flow object groups calls together in batches to reduce
    communication costs (see also the description of arguments below).
    In the example above, f1 could thus work on one batch, while f2 works
    on another batch and so on. Flows are thus good to use even if there
    are many calls of relatively fast functions.

    When no more data is to be inserted into a flow, it should be closed
    by calling its close method.

    Data processed by a flow can be fetched by calling get/getall or simply
    iterating the flow. This can both be done by the thread that inserted
    data into the flow or by another (possibly concurrent) thread. All
    data in a flow should be fetched again as it otherwise will remain in
    memory.

    Arguments:

    - *functions: A sequence of functions of sequences of functions.
      Each element in the sequence will be executed in a separate thread.
      For example, the argument (f1, (f2, f3), f4) leads to that
      f1 executes in thread-1, f2 and f3 execute in thread-2, and f4
      executes in thread-3.
      The functions in the sequence should all accept the same number of
      arguments.
    - **options: keyword arguments configuring details. The considered
      options are:

      - batchsize: an integer deciding how many function calls are "grouped
        together" before they are passed on between threads. The default
        is 25.
      - queuesize: an integer deciding the maximum number of batches
        that can wait in a queue between two different threads.
        0 means that there is no limit.
        The default is 0.

    """
    from .flow import Flow

    # A special case
    if not functions:
        return Flow([Queue()], [threading.Event()], 1)

    # Create functions that invoke a group of functions if needed
    resultfuncs = []
    for item in functions:
        if callable(item):
            resultfuncs.append(item)
        else:
            # Check the arguments
            if not hasattr(item, "__iter__"):
                raise TypeError("An element is neither iterable nor callable")
            for f in item:
                if not callable(f):
                    raise TypeError("An element in a sequence is not callable")
            # We can - finally - create the function
            groupfunc = _buildgroupfunction(item)
            resultfuncs.append(groupfunc)

    # resultfuncs are now the functions we need to deal with.
    # Each function in resultfuncs should run in a separate thread
    queuesize = ("queuesize" in options and options["queuesize"]) or 0
    batchsize = ("batchsize" in options and options["batchsize"]) or 25
    if batchsize < 1:
        batchsize = 25
    queues = [Queue(queuesize) for f in resultfuncs]
    queues.append(Queue(queuesize))  # for the results
    closed = [threading.Event() for q in queues]
    for i in range(len(resultfuncs)):
        thread = threading.Thread(
            target=_flowworker,
            args=(
                resultfuncs[i],
                queues[i],
                queues[i + 1],
                closed[i + 1],
            ),
            name="Thread-%d for flow" % i,
            daemon=True,
        )
        thread.start()

    # Now create and return the object which allows data to enter the flow
    return Flow(queues, closed, batchsize)


def shareconnectionwrapper(targetconnection, maxclients=10, userfuncs=()):
    """Share a ConnectionWrapper between several threads.

    When Decoupled objects are used, they can try to update the DW at the same
    time. They can use several ConnectionWrappers to avoid race conditions, but
    this is not transactionally safe. Instead, they can use a "shared"
    ConnectionWrapper obtained through this function.

    When a ConnectionWrapper is shared, it executes in a separate server
    thread, ensuring that only one operation takes place at a time. This is
    hidden from the users of the shared ConnectionWrapper. They see an
    interface similar to the normal ConnectionWrapper.

    When this method is called, it returns a SharedConnectionWrapperClient
    which can be used as a normal ConnectionWrapper. Each thread
    (i.e., each Decoupled object) should, however, get a unique
    SharedConnectionWrapperClient by calling copy() on the returned
    SharedConnectionWrapperClient.

    Note that a shared ConnectionWrapper needs to hold the complete result of
    each query in memory until it is fetched by the thread that executed the
    query. Again, this is hidden from the users.

    It is also possible to add methods to a shared ConnectionWrapper when it
    is created. When this is done and the method is invoked, no other
    operation will modify the DW at the same time. If, for example,
    the functions foo and bar are added to a shared ConnectionWrapper (by
    passing the argument userfuncs=(foo, bar) to shareconnectionwrapper),
    the returned SharedConnectionWrapperClient will offer the methods
    foo and bar which when called will be running in the separate server thread
    for the shared ConnectionWrapper. This is particularly useful for
    user-defined bulk loaders as used by BulkFactTable:

    def bulkload():
       `DBMS-specific code here.
       No other DW operation should take place concurrently`

    scw = shareconnectionwrapper(ConnectionWrapper(...), userfuncs=(bulkload,))

    facttbl = BulkFact(..., bulkloader=scw.copy().bulkload)

    .. Note:: The SharedConnectionWrapper must be copied using .copy().

    Arguments:

    - targetconnection: a pygrametl ConnectionWrapper
    - maxclients: kept for backwards compatibility; each client owns its
      response queue, so no fixed client limit is needed. Default: 10
    - userfuncs: a sequence of functions to add to the shared
      ConnectionWrapper. Default: ()
    """
    from .shared_connection_wrapper_client import SharedConnectionWrapperClient
    from .shared_connection_wrapper_server import SharedConnectionWrapperServer

    toserver = Queue(5000)
    serverCW = SharedConnectionWrapperServer(targetconnection, toserver)
    userfuncnames = []
    for func in userfuncs:
        if not (
            callable(func)
            and hasattr(func, "__name__")
            and not func.__name__ == "<lambda>"
        ):
            raise ValueError("Elements in userfunc must be callable and named")
        if hasattr(SharedConnectionWrapperClient, func.__name__):
            raise ValueError("Illegal function name: " + func.__name__)
        setattr(serverCW, "_userfunc_" + func.__name__, func)
        userfuncnames.append(func.__name__)
    serverthread = threading.Thread(
        target=serverCW.worker,
        name="Thread for shared connection wrapper",
        daemon=True,
    )
    serverthread.start()
    module = targetconnection.getunderlyingmodule()
    clientCW = SharedConnectionWrapperClient(toserver, module, userfuncnames)
    return clientCW


def getsharedsequencefactory(startvalue, intervallen=5000):
    """Creates a factory for parallel readers of a sequence.

    Returns a callable f. When f() is called, it returns a callable g.
    Whenever g(*args) is called, it returns a unique int from a sequence
    (if several g's are created, the order of the calls may lead to that
    the returned ints are not ordered, but they will be unique). The
    arguments to g are ignored, but accepted. Thus g can be used as
    idfinder for [Decoupled]Dimensions.

    The different g's can be used safely from different threads.

    Arguments:

    - startvalue: The first value to return. If None, 0 is assumed.
    - intervallen: The amount of numbers that a single g from above
      can return before synchronization is needed to get a new amount.
      Default: 5000.
    """
    if startvalue is None:
        startvalue = 0
    if intervallen < 1:
        raise ValueError("intervallen must be positive")

    next_start = [startvalue]
    lock = threading.Lock()

    def factory():
        local_lock = threading.Lock()
        nextvalue = 0
        limit = 0

        def getnextseqval(*ignored):
            nonlocal nextvalue, limit
            with local_lock:
                if nextvalue >= limit:
                    with lock:
                        start = next_start[0]
                        next_start[0] += intervallen
                    nextvalue = start
                    limit = start + intervallen
                value = nextvalue
                nextvalue += 1
                return value

        return getnextseqval

    return factory
