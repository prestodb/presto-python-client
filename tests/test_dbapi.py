# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
from __future__ import absolute_import
from __future__ import division
from __future__ import print_function

import datetime
import time

from prestodb import dbapi


# A couple of epoch offsets, including 0 and a value with non-zero H:M:S.
TICKS = [0, 3661, 1_600_000_000]


def test_date_from_ticks():
    for ticks in TICKS:
        assert dbapi.DateFromTicks(ticks) == datetime.date.fromtimestamp(ticks)


def test_timestamp_from_ticks():
    for ticks in TICKS:
        assert dbapi.TimestampFromTicks(ticks) == datetime.datetime.fromtimestamp(ticks)


def test_time_from_ticks():
    for ticks in TICKS:
        got = dbapi.TimeFromTicks(ticks)
        assert isinstance(got, datetime.time)
        assert got == datetime.time(*time.localtime(ticks)[3:6])
