"""Agent-to-agent travel booking sample."""
from __future__ import annotations

from typing import Any

from .a2a import A2AClient, A2AServer, HttpTransport, InProcessTransport
from .agents import TravelAgent, build_flight_agent, build_help_agent, build_hotel_agent
from .config import Settings
from .trace import NULL_TRACER, Tracer

__all__ = ["Settings", "Tracer", "TravelAgent", "build_system"]


def build_system(settings: Settings, tracer: Tracer | None = None, transport: str = "inproc",
                 remote_urls: dict[str, str] | None = None, llm_client: Any = None):
    """Wire up the agents. Returns (travel_agent, http_servers).

    transport="inproc": specialists run in this process, called through JSON round-trips.
    transport="http":   specialists are served on local HTTP ports (or, if
                        ``remote_urls`` is given, already running elsewhere).
    The Help Desk Agent (RAG) is added when its packages are installed and A2A_RAG != 0.
    """
    from .a2a.http import serve_in_background

    tracer = tracer or NULL_TRACER
    servers = []
    clients: dict[str, A2AClient] = {}
    if remote_urls:
        tokens = {"flight": settings.flight_token, "hotel": settings.hotel_token,
                  "help": settings.help_token}
        for key, url in remote_urls.items():
            clients[key] = A2AClient(HttpTransport(url, token=tokens.get(key, "")), tracer, caller="Travel Agent")
    else:
        specialists: dict[str, Any] = {"flight": build_flight_agent(settings, client=llm_client),
                                       "hotel": build_hotel_agent(settings, client=llm_client)}
        help_agent = build_help_agent(settings)
        if help_agent is not None:
            specialists["help"] = help_agent
        ports = {"flight": settings.flight_port, "hotel": settings.hotel_port,
                 "help": settings.help_port}
        for key, agent in specialists.items():
            a2a = A2AServer(agent)
            if transport == "http":
                httpd = serve_in_background(a2a, port=ports[key])
                servers.append(httpd)
                t = HttpTransport(agent.card.url)
            else:
                t = InProcessTransport(a2a)
            clients[key] = A2AClient(t, tracer, caller="Travel Agent")
    return TravelAgent(settings, clients, client=llm_client), servers
