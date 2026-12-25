"""Multi-turn conversations with each specialist agent over A2A (mock brains)."""
from datetime import date, timedelta

from travel_a2a.a2a import A2AClient, A2AServer, InProcessTransport, TaskState
from travel_a2a.agents import build_flight_agent, build_hotel_agent
from travel_a2a.config import Settings


def connect(build):
    return A2AClient(InProcessTransport(A2AServer(build(Settings(mode="mock")))))


def test_flight_agent_asks_for_each_missing_slot():
    c = connect(build_flight_agent)
    t = c.send_message("I want to book a flight")
    assert t.state == TaskState.INPUT_REQUIRED and "from" in t.reply_text
    t = c.send_message("Boston", task_id=t.id)
    assert "fly to" in t.reply_text
    t = c.send_message("London", task_id=t.id)
    assert "date" in t.reply_text
    t = c.send_message("2026-12-01", task_id=t.id)
    assert "passengers" in t.reply_text
    t = c.send_message("1", task_id=t.id)
    assert "1." in t.reply_text and "BOS->LHR" in t.reply_text
    t = c.send_message("number 3", task_id=t.id)
    assert "full name" in t.reply_text
    t = c.send_message("Alan Turing", task_id=t.id)
    assert t.state == TaskState.COMPLETED
    booking = t.artifacts[0].data
    assert booking["passenger_name"] == "Alan Turing" and booking["origin"] == "Boston"
    assert booking["confirmation"].startswith("FL")


def test_flight_agent_researches_when_details_change():
    c = connect(build_flight_agent)
    # relative dates: a month and day without a year means the next one from today
    day = date.today() + timedelta(days=30)
    changed = day + timedelta(days=1)
    t = c.send_message(f"Fly from Paris to Rome on {day.isoformat()} for 2 people")
    first = t.reply_text
    t = c.send_message(f"Actually make it {changed.strftime('%B')} {changed.day}", task_id=t.id)
    assert changed.isoformat() in t.reply_text and t.reply_text != first


def test_flight_agent_cancel():
    c = connect(build_flight_agent)
    t = c.send_message("Fly from Paris to Rome")
    t = c.send_message("never mind, cancel", task_id=t.id)
    assert t.state == TaskState.CANCELED


def test_cancel_booking_action_is_idempotent():
    c = connect(build_flight_agent)
    t = c.send_message("Fly from Paris to Rome on 2026-12-10 for 1 person")
    t = c.send_message("1", task_id=t.id)
    t = c.send_message("Alan Turing", task_id=t.id)
    conf = t.artifacts[0].data["confirmation"]
    for _ in range(2):
        cancel = c.send_message("cancel it", {"action": "cancel_booking", "confirmation": conf},
                                context_id=t.context_id)
        assert cancel.state == TaskState.COMPLETED
        assert cancel.artifacts[0].data["status"] == "canceled"
    bad = c.send_message("", {"action": "cancel_booking", "confirmation": "NOPE"})
    assert bad.state == TaskState.FAILED


def test_hotel_agent_uses_structured_data_from_other_agent():
    c = connect(build_hotel_agent)
    t = c.send_message("Book a hotel please",
                       {"city": "Tokyo", "check_in": "2026-12-20", "guests": 3,
                        "guest_name": "Grace Hopper"})
    assert t.state == TaskState.INPUT_REQUIRED and "nights" in t.reply_text
    t = c.send_message("5", task_id=t.id)
    assert "Tokyo" in t.reply_text and "2026-12-25" in t.reply_text
    t = c.send_message("cheapest", task_id=t.id)
    assert t.state == TaskState.COMPLETED   # name was already known -> no extra question
    b = t.artifacts[0].data
    assert (b["guest_name"], b["nights"], b["rooms"]) == ("Grace Hopper", 5, 2)
