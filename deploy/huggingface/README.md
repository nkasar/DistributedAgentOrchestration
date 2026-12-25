---
title: Agent-to-Agent Travel
emoji: ✈️
colorFrom: blue
colorTo: purple
sdk: docker
app_port: 7860
pinned: false
short_description: Agents booking a flight + hotel over A2A, durable with Temporal
---

# Agent-to-Agent Travel

A Travel Agent talks to you and delegates to a Flight Agent and a Hotel Agent over an
A2A protocol (v1.0, JSON-RPC binding). Every trip runs as a durable Temporal workflow. The right-hand
pane shows the agent-to-agent traffic live.

This Space runs everything in one container: an embedded Temporal dev server, the
worker, both agents and the web UI. It uses the offline, rule-based agents, so it
costs nothing to run.

Try: *Fly from New York to Paris on December 15 for 2 people, and a hotel too*, then
answer the agents' questions (or click the suggestion buttons). Ask travel questions at
any time, such as *How much luggage can I check in?* A Help Desk Agent answers them with
RAG over a travel help guide and Wikivoyage (CC BY-SA 4.0).

Note: free Spaces sleep when unused and restart with an empty disk, so open trips
don't survive a restart.
