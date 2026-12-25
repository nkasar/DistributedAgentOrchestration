# Deploying for free

The `web` command runs **everything in one process**: an embedded Temporal dev
server (one binary, SQLite storage), the worker, the Flight and Hotel agents and the
web UI. The [Dockerfile](../Dockerfile) packages exactly that, so one free container
is enough. Nothing in the default setup costs money: the agents are rule-based and
no API is called.

| Option | Always on? | Trips survive restarts? | Needs | Best for |
|---|---|---|---|---|
| [Hugging Face Spaces](#1-hugging-face-spaces) | Sleeps when unused | No (disk is temporary) | Free HF account | Quickest public demo |
| [Render free web service](#2-render) | Sleeps after ~15 min idle | No (disk is temporary) | Free Render account + GitHub/GitLab repo | Demo from a Git repo |
| [Oracle Cloud Always Free VM](#3-oracle-cloud-always-free-vm) | Yes | Yes (Docker volume) | Oracle account (card used to verify identity) | Showing real durability |

Free-tier rules change; check each provider's current terms before relying on them.
**Temporal Cloud** has no permanent free tier (only trial credits), which is why
this setup runs the Temporal dev server inside the container.

## Settings (environment variables)

| Variable | Default in image | Meaning |
|---|---|---|
| `PORT` | `7860` | Port the web UI listens on (Render overrides it) |
| `TRIPS_DB_FILE` | `/home/user/data/trips.db` | Temporal history (SQLite). Mount a volume on `/home/user/data` to keep it |
| `TEMPORAL_CLI_PATH` | `/usr/local/bin/temporal` | Temporal CLI baked into the image |
| `WEB_EXTRA_ARGS` | *(empty)* | Extra `web` flags, e.g. `--allow-claude --idle-timeout 900` |
| `ANTHROPIC_API_KEY` | *(unset)* | Only for `--allow-claude` or `A2A_RAG_LLM=sonnet`. **Costs money, and anyone with the URL can use it** |
| `A2A_RAG` | `1` (`0` in `render.yaml`) | RAG help desk on/off. It needs about 430 MB of extra RAM ([RAG.md](RAG.md#resources)) |
| `A2A_RAG_LLM` | `extractive` | `sonnet` has Claude Sonnet write the help desk's answers (API credits) |

The image builds the help desk's vector store during `docker build`. The help guide is
always included, and the Wikivoyage guides are too unless you pass
`--build-arg RAG_WIKIVOYAGE=0`. That takes a few minutes and needs internet at build time.

Health check: `GET /healthz`.

## Test the image locally (optional, needs Docker)

```powershell
docker build -t travel-a2a .
```
```powershell
docker run --rm -p 7860:7860 travel-a2a
```

Then open http://localhost:7860.

## 1. Hugging Face Spaces

1. Sign in at huggingface.co → **New Space** → SDK **Docker** → template **Blank** →
   hardware **CPU basic (free)**. Choose public or private.
2. Clone the Space repo, copy this project into it, and use the Space README
   (it holds the settings HF needs: `sdk: docker`, `app_port: 7860`):

   ```powershell
   git clone https://huggingface.co/spaces/<your-user>/<space-name>
   ```
   ```powershell
   robocopy C:\Projects\AgnetToAgent <space-name> /E /XD .venv .git .pytest_cache __pycache__ .claude
   ```
   ```powershell
   Copy-Item <space-name>\deploy\huggingface\README.md <space-name>\README.md -Force
   ```
3. Commit and push. HF builds the Dockerfile and starts the Space:

   ```powershell
   cd <space-name>; git add .; git commit -m "Agent-to-agent travel demo"; git push
   ```

Open the Space URL. If the Space was asleep, the first request wakes it, which takes
about a minute.

## 2. Render

1. Push this project to a GitHub or GitLab repository (`render.yaml` must be in the
   repository root; it already is).
2. In the Render dashboard: **New → Blueprint** → pick the repository → **Apply**.
   The blueprint creates a free Docker web service with a `/healthz` health check.
3. Open the `*.onrender.com` URL.

The free instance has 512 MB RAM. On a local Windows test, the app plus the embedded
Temporal server used about 235 MB (Python ~80 MB, Temporal ~155 MB) after a trip.
That should fit, but it hasn't been measured on Render itself. Keep Claude off and
traffic light. The RAG help desk would add about 430 MB, so `render.yaml` turns it off
(`A2A_RAG=0`). Questions then get "Help Desk Agent is unavailable".

## 3. Oracle Cloud Always Free VM

Use this when you want trips to survive restarts, the property Temporal is for.

1. Create an **Always Free** compute instance (Ampere A1 arm64 or the micro
   amd64 shape both work; the image builds for either) with Ubuntu.
2. In the instance's VCN **security list**, allow inbound TCP 80 (and 443 for HTTPS).
   On Ubuntu images also open the host firewall:
   ```bash
   sudo iptables -I INPUT -p tcp --dport 80 -j ACCEPT && sudo iptables -I INPUT -p tcp --dport 443 -j ACCEPT && sudo netfilter-persistent save
   ```
3. Install Docker, copy the project to the VM, and start it:
   ```bash
   curl -fsSL https://get.docker.com | sh && sudo usermod -aG docker $USER
   ```
   ```bash
   cd AgnetToAgent/deploy/oracle && docker compose up -d --build
   ```
4. Open `http://<public-ip>/`. Trips are stored in the `travel-data` volume. Restart
   the container (`docker compose restart`), reload a trip's URL, and the trip is still
   there.

**HTTPS** (optional): point a DNS name at the VM, for example a free DuckDNS
subdomain, then:

```bash
DOMAIN=trips.example.org APP_PUBLISH=127.0.0.1:7860 docker compose --profile https up -d --build
```

Caddy gets and renews the certificate automatically.

## Before making it public

* **Keep Claude off** (the default). With `--allow-claude`, anyone with the URL spends
  your API credits: up to `A2A_MAX_TRIP_COST_USD` (5) per trip, with no limit on trips.
* Anyone can start trips. Idle trips close after `--idle-timeout` (30 min by default),
  so abandoned workflows don't pile up. Lower it for a public demo.
* Don't expose the Temporal Web UI (`--temporal-ui`) publicly: it has no login.
* `/internal/events` exists only with `--no-worker`. Set `A2A_EVENTS_TOKEN` for it, and keep
  that split setup on a private network.
