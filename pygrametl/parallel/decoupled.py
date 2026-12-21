"""This module contains the Decoupled class."""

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

import pygrametl

from .future_result import FutureResult

_STOP = object()


class Decoupled:
    __instances = []
    __instances_lock = threading.Lock()

    def __init__(
        self,
        obj,
        returnvalues=True,
        consumes=(),
        directupdatepositions=(),
        batchsize=500,
        queuesize=200,
        autowrap=True,
    ):
        with Decoupled.__instances_lock:
            self.__instancenumber = len(Decoupled.__instances)
            Decoupled.__instances.append(self)
        self.__lock = threading.Lock()
        self.__results_condition = threading.Condition()
        self.__futurecnt = 0
        self.__returnvalues = returnvalues
        self.__shutdown = False
        self._obj = obj
        if hasattr(obj, "_decoupling") and callable(obj._decoupling):
            obj._decoupling()
        self.batchsize = batchsize
        self.__batch = []
        self.autowrap = autowrap
        self.__toworker = Queue(queuesize)
        self.__others = {dcpld.__instancenumber: dcpld for dcpld in consumes}
        self.__directupdates = directupdatepositions

        self.__worker = threading.Thread(
            target=self.__decoupledworker,
            name="Thread for %s object for %s"
            % (
                self.__class__.__name__,
                getattr(obj, "name", "an unnamed object"),
            ),
            daemon=True,
        )
        self.__worker.start()

    # Stuff for the worker thread

    def __getresultfromother(self, future):
        return self.__others[future.creator]._getresult(future)

    def __replacefuturesindict(self, dct):
        res = {}
        for k, v in dct.items():
            if isinstance(v, FutureResult) and v.creator in self.__others:
                res[k] = self.__getresultfromother(v)
            elif isinstance(v, list):
                res[k] = self.__replacefuturesinlist(v)
            elif isinstance(v, tuple):
                res[k] = self.__replacefuturesintuple(v)
            elif isinstance(v, dict):
                res[k] = self.__replacefuturesindict(v)
            else:
                res[k] = v
        return res

    def __replacefuturesinlist(self, lst):
        res = []
        for e in lst:
            if isinstance(e, FutureResult) and e.creator in self.__others:
                res.append(self.__getresultfromother(e))
            elif isinstance(e, list):
                res.append(self.__replacefuturesinlist(e))
            elif isinstance(e, tuple):
                res.append(self.__replacefuturesintuple(e))
            elif isinstance(e, dict):
                res.append(self.__replacefuturesindict(e))
            else:
                res.append(e)
        return res

    def __replacefuturesintuple(self, tpl):
        return tuple(self.__replacefuturesinlist(tpl))

    def __replacefuturesdirectly(self, args):
        for pos in self.__directupdates:
            if len(pos) == 2:
                x, y = pos
                fut = args[x][y]
                args[x][y] = self.__getresultfromother(fut)
            elif len(pos) == 3:
                x, y, z = pos
                fut = args[x][y][z]
                args[x][y][z] = self.__getresultfromother(fut)
            else:
                raise ValueError("Positions must be of length 2 or 3")

    def __decoupledworker(self):
        if hasattr(self._obj, "_decoupled") and callable(self._obj._decoupled):
            self._obj._decoupled()

        while True:
            batch = self.__toworker.get()
            batch_results = []
            try:
                if batch is _STOP:
                    return
                for future, funcname, args in batch:
                    if self.__others and args:
                        try:
                            if self.__directupdates:
                                try:
                                    self.__replacefuturesdirectly(args)
                                except (KeyError, IndexError):
                                    args = self.__replacefuturesintuple(args)
                            else:
                                args = self.__replacefuturesintuple(args)
                        except BaseException as exc:
                            if future is not None:
                                batch_results.append((future, None, exc))
                            continue
                    try:
                        func = getattr(self._obj, funcname)
                        res = func(*args)  # side-effects on args are ignored
                    except BaseException as exc:
                        if future is not None:
                            batch_results.append((future, None, exc))
                    else:
                        if future is not None:
                            batch_results.append((future, res, None))
            finally:
                self.__toworker.task_done()
            if batch_results:
                with self.__results_condition:
                    for future, result, exception in batch_results:
                        future._state = (result, exception)
                    self.__results_condition.notify_all()

    # Stuff for the calling thread

    def __getattr__(self, name):
        if name.startswith("_Decoupled__"):
            raise AttributeError(name)
        with self.__lock:
            res = getattr(self._obj, name)
            if callable(res) and self.autowrap:

                def wrapperfunc(*args):
                    return self._enqueue(name, *args)

                res = wrapperfunc
            setattr(self, name, res)
            return res

    def _enqueue(self, funcname, *args):
        with self.__lock:
            if self.__shutdown:
                raise RuntimeError("The Decoupled instance has been shut down")
            future = FutureResult(self.__instancenumber, self.__futurecnt)
            self.__futurecnt += 1
            result_future = future if self.__returnvalues else None
            self.__batch.append([result_future, funcname, args])
            if len(self.__batch) >= self.batchsize:
                self.__endbatch_locked()
            return future

    def _enqueuenoreturn(self, funcname, *args):
        with self.__lock:
            if self.__shutdown:
                raise RuntimeError("The Decoupled instance has been shut down")
            self.__batch.append([None, funcname, args])
            if len(self.__batch) >= self.batchsize:
                self.__endbatch_locked()

    def _getresult(self, future, flush=True):
        if not self.__returnvalues:
            raise RuntimeError("Return values are not kept")
        if future.creator != self.__instancenumber:
            raise ValueError("Cannot return results from other instances")
        state = future._state
        if state is None:
            if flush:
                self._endbatch()
            with self.__results_condition:
                while future._state is None:
                    self.__results_condition.wait()
                state = future._state
        result, exception = state
        if exception is not None:
            raise exception
        return result

    def __endbatch_locked(self):
        if self.__batch:
            self.__toworker.put(self.__batch)
            self.__batch = []

    def _endbatch(self):
        with self.__lock:
            self.__endbatch_locked()

    def _join(self):
        self._endbatch()
        self.__toworker.join()

    def shutdowndecoupled(self):
        """Let the Decoupled instance finish its tasks and stop it.

        The Decoupled instance should not be used after this.
        """
        with self.__lock:
            if self.__shutdown:
                return
            self.__shutdown = True
            self.__endbatch_locked()
        self.__toworker.join()
        self.__toworker.put(_STOP)
        self.__toworker.join()
        self.__worker.join()
        try:
            pygrametl._alltables.remove(self)
        except ValueError:
            pass
