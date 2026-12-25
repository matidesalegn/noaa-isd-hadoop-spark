from isd_pipeline import quality as dq


class Lines:
    """Stands in for the bronze DataFrame: the check only counts it."""

    def __init__(self, n):
        self.n = n

    def count(self):
        return self.n


def test_every_line_that_gives_no_row_is_reported():
    assert dq.lines_without_a_row(Lines(1000), "silver", rows=1000).passed
    r = dq.lines_without_a_row(Lines(1000), "silver", rows=997)  # e.g. 30 February, or a repeated hour
    assert (r.passed, r.observed, r.severity) == (False, 3, "warn")
