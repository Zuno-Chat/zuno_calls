# zuno_calls

Synapse module serving Zuno Chat's calling backend on Cloudflare Realtime or LiveKit: it tells the app which provider carries calls, proxies Cloudflare's SFU signaling and mints its TURN credentials, mints LiveKit tokens, caps call size and removes someone from a call. Requests carry the user's Matrix access token; Synapse checks it. Endpoints live under `/_synapse/client/zuno/calls/`.

- Design and request flow: [docs/design.md](docs/design.md)
- Config: the `modules:` entry in `homeserver.yaml`, documented in docs/design.md
- Develop: `make check` (ruff, mypy, unit tests); `make e2e` runs the module inside a real Synapse in Docker

## License

Free software under the GNU Affero General Public License, version 3 or any later version. See [LICENSE](LICENSE).
