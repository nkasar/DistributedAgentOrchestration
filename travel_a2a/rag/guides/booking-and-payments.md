---
title: Booking and payments
category: policy
---
# Booking and payments

## How booking works

You talk to one assistant, the Travel Agent. It delegates the work to specialist
agents over the A2A (Agent2Agent) protocol: the Flight Agent searches and books flights,
the Hotel Agent searches and books hotels, and the Help Desk Agent answers questions
like this one from the help guide. You can ask a question at any time, even in the
middle of a booking; your booking waits until you answer its last question.

A typical booking: say where and when you want to fly and how many people are
travelling, pick one of the options (say "1", "option 2" or "the cheapest"), give the
lead passenger's full name, and the flight is booked. If you also want a hotel, the
Travel Agent starts the hotel booking straight after.

## Which cities can I book?

The demo inventory covers New York, London, Paris, Tokyo, San Francisco, Los Angeles,
Chicago, Seattle, Boston, Mumbai, Delhi, Dubai, Singapore, Rome, Berlin, Sydney,
Toronto, Amsterdam, Madrid and Bangkok. One-way flights only; book a return trip as a
second flight.

## Prices and currency

All prices are shown in US dollars and include taxes and airline charges. Hotel city
taxes are not included (see the hotels guide). The price shown in the options is the
price you pay; it is held while you finish the booking.

## Payment

This is a demonstration service: no payment is taken and the bookings are simulated.
In a real deployment the payment step would happen after you choose an option and
before the booking is confirmed.

## Confirmation codes

Flight confirmation codes start with FL and hotel codes start with HT, followed by six
letters or digits, for example FL6133B2. Keep the code: you need it to check in, to
change or to cancel a booking.

## Privacy

The service only keeps the details needed for the booking: names, travel dates and
the conversation. Conversations in the demo are stored in the workflow history of the
local Temporal server and are removed when it is reset.
