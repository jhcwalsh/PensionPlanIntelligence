"""Which NYC fund a Comptroller document belongs to."""
from datetime import date

from yearnotes import city_funds as cf


def test_filenames_map_to_their_fund():
    assert cf.fund_for_filename("Monthly-Performance-Review-Material_07-2026-FIRE.pdf") == "fdny_pension"
    assert cf.fund_for_filename(
        "12.01.2026-NYC-Police-Pension-Fund-Investment-Meeting-Agenda-Package-Public.pdf") == "nycppf"
    assert cf.fund_for_filename(
        "11.18.2026-NYC-Employees-Retirement-System-Investment-Meeting-Public.pdf") == "nycers"
    assert cf.fund_for_filename("11.05.2026-Public-Agenda-Notice-TRS.pdf") == "trsnyc"
    assert cf.fund_for_filename("Monthly-Performance-Review-Material_12-2025-BERS.pdf") == "bers_nyc"


def test_one_fund_named_twice_is_still_that_fund():
    assert cf.fund_for_filename(
        "10.06.2026-NYC-Police-Pension-Fund-Investment-Meeting-Agenda-Package-POLICE.pdf") == "nycppf"


def test_unplaced_when_no_token_or_two():
    assert cf.fund_for_filename("ACFR-2025.pdf") is None
    assert cf.fund_for_filename(None) is None
    assert cf.fund_for_filename("Joint-POLICE-and-FIRE-Meeting.pdf") is None


def test_token_must_be_a_whole_word():
    assert cf.fund_for_filename("2026-NYSTRS-Minutes.pdf") is None
    assert cf.fund_for_filename("Firefly-Capital-Review.pdf") is None


def test_report_data_lags_two_months():
    assert cf.report_month("Monthly-Performance-Review-Material_09-2026-FIRE.pdf") == (2026, 9)
    assert cf.report_data_date("Monthly-Performance-Review-Material_09-2026-FIRE.pdf") == date(2026, 7, 31)
    assert cf.report_data_date("Monthly-Performance-Review-Material_01-2026-NYCERS.pdf") == date(2025, 11, 30)
    assert cf.report_data_date("12.01.2026-NYC-Police-Pension-Fund-Agenda.pdf") is None


def test_city_funds():
    assert cf.is_city_fund("nycppf") and not cf.is_city_fund("nystrs")
    assert not cf.is_city_fund(cf.COMPTROLLER_ID)
