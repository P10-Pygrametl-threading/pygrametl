"""This module contains the ProcessSource class."""

# Copyright (c) 2009-2023, Aalborg University (pygrametl@cs.aau.dk)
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

from .helper import Queue, Thread

_STOP = object()
_EXCEPTION = object()


class ProcessSource:
    """A class for iterating another source in a separate worker thread."""

    def __init__(self, source, batchsize=500, queuesize=20):
        """Arguments:

        - source: the source to iterate
        - batchsize: the number of rows passed from the worker thread each
          time it passes on a batch of rows. Must be positive. Default: 500
        - queuesize: the maximum number of batches that can wait in a queue
          between the worker and consumer threads. 0 means unlimited.
          Default: 20
        """
        if not isinstance(batchsize, int) or batchsize < 1:
            raise ValueError("batchsize must be a positive integer")
        self.__source = source
        self.__batchsize = batchsize
        self.__queue = Queue(queuesize)
        self.__thread = Thread(
            target=self.__worker,
            name="Thread for ProcessSource",
            daemon=True,
        )
        self.__thread.start()

    def __worker(self):
        batch = []
        try:
            for row in self.__source:
                batch.append(row)
                if len(batch) == self.__batchsize:
                    self.__queue.put(batch)
                    batch = []
            # We're done. Send the batch if it has any data and a signal
            if batch:
                self.__queue.put(batch)
            self.__queue.put(_STOP)
        except Exception as e:
            if batch:
                self.__queue.put(batch)
            self.__queue.put(_EXCEPTION)
            self.__queue.put(e)

    def __iter__(self):
        while True:
            data = self.__queue.get()
            if data is _STOP:
                break
            elif data is _EXCEPTION:
                exc = self.__queue.get()
                raise exc
            # else we got a list of rows from the worker thread
            for row in data:
                yield row


# Descriptive alias for the thread-based implementation.
ThreadSource = ProcessSource
