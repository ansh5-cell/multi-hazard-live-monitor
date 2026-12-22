"""FIRMS helpers shared by the wildfire poller and the processor."""


def padded_time(acq_time):
    """FIRMS writes 06:24 as '624' and 00:02 as '2'. Pad to 'HHMM' ('0624', '0002')."""
    return acq_time.strip().zfill(4)


def acquisition_time_iso(row):
    """Combine acq_date ('2026-12-21') and acq_time ('624') into '2026-12-21T06:24:00+00:00'.

    FIRMS times are always UTC.
    """
    hhmm = padded_time(row["acq_time"])
    return f"{row['acq_date']}T{hhmm[:2]}:{hhmm[2:]}:00+00:00"


def detection_id(row):
    """Build a stable id, e.g. 'N21:2026-12-21T06:24:46.48893:-81.03344'.

    The same detection appears in every download for 2 days and always gets the
    same id, which is what lets the warehouse deduplicate it.
    We use the coordinate TEXT exactly as FIRMS wrote it, so rounding can
    never turn one detection into two ids.
    """
    hhmm = padded_time(row["acq_time"])
    time_text = f"{row['acq_date']}T{hhmm[:2]}:{hhmm[2:]}"
    return f"{row['satellite']}:{time_text}:{row['latitude']}:{row['longitude']}"
