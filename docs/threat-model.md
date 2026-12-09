# Threat model

This is a local lab. It is not a deployed control system. The deployment state is NO-GO until someone actually installs it and records that install. Helm `applied` is false. The image name `edge-gateway:local` is a build tag, not a registry publication.

## Assets

Synthetic telemetry rows, the SQLite files, TLS private keys supplied at runtime, and the optional UDP HMAC secret.

## Trust boundary

Default listeners are loopback. Compose publishes `127.0.0.1` only. Inside a container the process listens on `0.0.0.0` so the compose network can reach it. Do not publish those ports on a wider address without TLS.

## What the lab defends

| Control | Where |
| --- | --- |
| TLS 1.2+ on the TCP data path, client certificates required | `security.ServerTLS` when `EDGE_TLS_CERT` is set |
| mTLS to the cloud | `EDGE_CLIENT_CERT`, `EDGE_CLIENT_KEY`, and `EDGE_CLOUD_CA` together |
| MQTT TLS | `EDGE_MQTT_CA`, optional client cert, `EDGE_MQTT_SERVER_NAME` |
| Certificate validation | Go `crypto/tls`. An untrusted client is rejected by the server. A client `Write` returning nil is not acceptance. |
| Secrets | Environment variables or mounted files. The repository scanner rejects PEM private-key markers. Tests write ephemeral ECDSA P-256 material under `t.TempDir()`. |
| Container | Non-root uid 65532, distroless static, read-only root, data on a volume. The image has not been built here. |
| Minimal exposure | Loopback defaults. No extra dashboard ports unless the lab profile is started. |

## UDP

Ordinary UDP is not TLS. Leave it on a trusted test network. If `EDGE_UDP_HMAC_SECRET` is set, the receiver requires an envelope `{sent_at, mac, event}`. The MAC is HMAC-SHA256 over the timestamp, a zero byte, and a canonical JSON encoding of the event. The window is 30 seconds. The replay cache key is the event key plus `sent_at`.

HMAC does not hide the payload. It is not a substitute for DTLS or a VPN. A skewed clock rejects a fresh packet. A new timestamp with a valid MAC is a new packet; the store still dedupes the event. The secret is a bearer secret. Anyone who has it can forge datagrams.

## What this lab does not claim

No production network policy, no secret manager, and no proof that Mosquitto TLS was negotiated against Eclipse Mosquitto. Local MQTT TLS is covered by the embedded broker test. The GitHub Actions `mosquitto` job uses the anonymous lab listener; it passed on commit `f9734d8` (run 48244092170).

Trivy 0.58.1 scans the image in the `docker` job and fails it on any fixable HIGH or CRITICAL finding. On commit `f9734d8` (run 48244092170) it reported 0 CRITICAL, 0 HIGH, 0 MEDIUM and 0 LOW across the image and the three Go binaries, plus 7 advisories with no severity score. A clean scan covers known, published advisories only.

## Abuse

Do not point the simulator or the receivers at equipment you do not own. The payload is a lab schema with wide numeric bounds. Those bounds are not a vendor rating.
