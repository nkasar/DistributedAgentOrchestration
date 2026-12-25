"""Run the three agents, each on its own port:  python -m examples.order.serve"""
import json
import threading
from pathlib import Path
from urllib.parse import urlsplit

from travel_a2a.a2a import A2AServer
from travel_a2a.a2a.http import serve_in_background

from .agents import BUILDERS

if __name__ == "__main__":
    for name, agent in json.loads(Path(__file__).with_name("agents.json").read_text()).items():
        serve_in_background(A2AServer(BUILDERS[name]()), port=urlsplit(agent["url"]).port)
        print(f"{name}: {agent['url']}/.well-known/agent-card.json")
    try:
        threading.Event().wait()
    except KeyboardInterrupt:
        pass
