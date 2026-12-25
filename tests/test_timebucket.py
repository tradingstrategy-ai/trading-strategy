"""Time bucket conversions."""

import datetime

import pandas as pd
import pytest

from tradingstrategy.timebucket import TimeBucket


@pytest.mark.parametrize("bucket", list(TimeBucket))
def test_every_time_bucket_has_a_duration(bucket: TimeBucket):
    """Every time bucket can be converted to a timedelta.

    Prevents a regression where a bucket is added to the enum without a duration,
    like ``d365`` was, and then fails in ``to_timedelta()`` and comparisons.
    """
    assert isinstance(bucket.to_timedelta(), datetime.timedelta)


def test_yearly_time_bucket():
    """The 365 day bucket converts and compares like the other buckets."""
    assert TimeBucket.d365.to_timedelta() == datetime.timedelta(days=365)
    assert TimeBucket.d365.to_pandas_timedelta() == pd.Timedelta(days=365)
    assert TimeBucket.d365.to_hours() == 365 * 24
    assert TimeBucket.d365 > TimeBucket.d360
    assert TimeBucket.d30 < TimeBucket.d365
