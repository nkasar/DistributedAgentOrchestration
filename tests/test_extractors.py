from datetime import date

from travel_a2a.brains import extractors as ex

TODAY = date(2026, 11, 22)


def test_cities():
    t = "I need to fly from New York to Paris"
    assert ex.city_after(t, "from") == "New York"
    assert ex.city_after(t, "to") == "Paris"
    assert ex.city_after("going to LHR", "to") == "London"
    assert ex.city_after("I want to fly", "to") is None
    assert ex.bare_city("tokyo please") == "Tokyo"


def test_dates():
    assert ex.extract_dates("on December 15", TODAY) == ["2026-12-15"]
    assert ex.extract_dates("on March 3", TODAY) == ["2027-03-03"]
    assert ex.extract_dates("from 2026-12-15 to 20th Dec", TODAY) == ["2026-12-15", "2026-12-20"]
    assert ex.extract_dates("tomorrow", TODAY) == ["2026-11-23"]


def test_numbers():
    assert ex.explicit_party_size("for 2 people") == 2
    assert ex.explicit_party_size("three passengers") == 3
    assert ex.explicit_party_size("just me") == 1
    assert ex.explicit_nights("for 4 nights") == 4
    assert ex.explicit_nights("a week") == 7
    assert ex.bare_int("2") == 2


def test_choice_and_names():
    opts = [{"id": "A1", "total_price": 300}, {"id": "B2", "total_price": 100},
            {"id": "C3", "total_price": 200}]
    assert ex.parse_choice("the cheapest", opts, "id") == 1
    assert ex.parse_choice("option 3", opts, "id") == 2
    assert ex.parse_choice("second one", opts, "id") == 1
    assert ex.parse_choice("2", opts, "id") == 1
    assert ex.parse_choice("B2 please", opts, "id") == 1
    assert ex.parse_choice("hmm", opts, "id") is None
    assert ex.bare_name("Ada Lovelace") == "Ada Lovelace"
    assert ex.explicit_name("my name is grace hopper") == "Grace Hopper"
