"""This module contains the SharedConnectionWrapperServer class."""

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


class SharedConnectionWrapperServer:
    """Manage access to a shared ConnectionWrapper.

    Users should not create a SharedConnectionWrapperServer directly, but
    instead use shareconnectionwrapper to do this.
    """

    def __init__(self, wrapped, toserver):
        self.__toserver = toserver
        self.__wrapped = wrapped
        # Map each client's response queue to its latest (names, rows)
        self.__results = {}

    def __senddata(self, replyto, amount=0):
        # Returns (column names, rows)
        # amount: None: No rows are returned - instead an empty list is sent
        #         0: all rows in a list,
        #         1: a single row (NOT in a list),
        #         other positive numbers: max. that number of rows in a list.
        (names, data) = self.__results[replyto]
        if amount is None:
            rows = []
        elif amount == 1 and data:
            rows = data.pop(0)
        elif amount > 0 and data:
            rows = data[0:amount]
            del data[0:amount]
        else:
            rows = data[:]
            del data[:]

        replyto.put((names, rows))

    def worker(self):
        # TODO: Improved error handling such that an exception can be passed on
        # to the responsible client. It is, however, likely that we cannot
        # continue using the shared DB connection after the exception
        # occured...
        while True:
            (replyto, method, args) = self.__toserver.get()
            try:
                if method == "#get":
                    self.__senddata(replyto, *args)
                elif method.startswith("_userfunc_"):
                    target = getattr(self, method)
                    target(*args)
                    replyto.put("USERFUNC")
                elif method == "close":
                    target = getattr(self.__wrapped, method)
                    target(*args)  # Probably no arguments anyway, but ...
                else:  # it must be a function from the wrapped ConnectionWrapper
                    target = getattr(self.__wrapped, method)
                    target(*args)
                    res = self.__wrapped.fetchalltuples()
                    if not isinstance(res, list):
                        # In __senddata we pop/del from a list so a tuple won't
                        # work
                        res = list(res)
                    self.__results[replyto] = (self.__wrapped.resultnames(), res)
            finally:
                self.__toserver.task_done()
            if method == "close":
                self.__results.pop(replyto, None)
                return
