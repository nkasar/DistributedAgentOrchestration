---
title: Changes and cancellations
category: policy
---
# Changes and cancellations

All policies in this help guide belong to the demo travel service in this sample
project. Bookings made here are simulated and no money is charged.

## How do I cancel a booking?

Type "cancel" in the chat while the Travel Agent is still collecting details, and the
open request is closed without booking anything. To cancel a confirmed flight or
hotel, give the Travel Agent its confirmation code (for example `FL6133B2` or
`HT0DF610`) and ask it to cancel. The Travel Agent sends a `cancel_booking` request to
the Flight Agent or Hotel Agent, which cancels the booking and confirms.

Cancelling twice is safe: the second request returns the same cancelled booking.

## Automatic cancellation when part of a trip fails

When you book a flight and a hotel together and the hotel system is down, you can
choose: keep the flight and wait for the hotel (up to two hours), keep only the
flight, or cancel everything. If you don't answer within 30 minutes, or the hotel
cannot be booked in time, the flight is cancelled automatically so you are not left
with half a trip. This is called compensation. You will see a message telling you
which booking was cancelled.

## Cancellation fees and refunds

- Flights cancelled within 24 hours of booking are refunded in full, as long as the
  departure is at least 7 days away.
- After 24 hours, economy fares are refunded minus a 50 USD fee per passenger.
  Premium and business fares are fully refundable until 24 hours before departure.
- Hotels can be cancelled free of charge until 48 hours before check-in. Later
  cancellations are charged one night.
- Refunds go back to the original payment method within 5 to 10 business days.

## Changing dates, names or passengers

Changes are made as cancel-and-rebook: cancel the booking, then start a new trip
(say "new trip") and search again. Name corrections of up to three letters (a typo)
are free, but the chat cannot make them: contact the airline or hotel with your
confirmation code. Adding a passenger to an existing flight booking is not possible;
book the extra traveller separately.

## Abandoned conversations

If you stop replying in the middle of a booking, the trip is closed after 30 minutes
of inactivity (the demo default). Nothing is booked for an unfinished request, and
any open requests with the Flight or Hotel Agent are cancelled.
