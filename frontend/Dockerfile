# The build context is the repository root so CI, the local release script and Docker use the same image definition.
# The same major version of Node as in engines of package.json: npm ci stops on another one (.npmrc).
FROM node:26-alpine AS build
WORKDIR /app

COPY frontend/package.json frontend/package-lock.json frontend/.npmrc ./
RUN npm ci

COPY frontend/ ./
RUN npm run build

# Official unprivileged NGINX image: listens on 8080 and runs without root. slim has no curl and no dynamic modules (XSLT,
# images, GeoIP, njs) with their libraries: static files need none of them, and each one is a source of vulnerabilities.
FROM nginx/nginx-unprivileged:1.31.10-alpine3.24-slim AS runtime
COPY frontend/nginx.conf /etc/nginx/conf.d/default.conf
COPY --from=build /app/dist/ /usr/share/nginx/html/
# Pull security fixes published after the pinned base-image tag was built. Frontend CI never takes this stage from the
# cache (no-cache-filters: runtime): with an unchanged UI the step would be reused, without the fixes released since.
USER root
RUN apk upgrade --no-cache && nginx -t
USER 101

EXPOSE 8080
