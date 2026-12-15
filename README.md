# Financial Conversion

One Compose deployment runs exactly two services: the conversion application and its API-key gateway. The application is reachable only on internal Docker port 8080. The gateway listens on internal port 8081 and is the only service attached to the existing Traefik network. Traefik is the only public entry point.

Set `CONVERSION_HOST`, `CONVERSION_GATEWAY_API_KEY`, and the actual Traefik network name in Docker Manager. Do not commit `.env`. Make both GHCR packages public before deploying.
