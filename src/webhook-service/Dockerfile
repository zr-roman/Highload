# Build from the repository root: docker build -f src/webhook-service/Dockerfile .
FROM golang:1.27-alpine AS build
WORKDIR /src
COPY src/webhook-service/go.mod src/webhook-service/go.sum ./
RUN go mod download
COPY src/webhook-service/ ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/webhook-service .

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/webhook-service /webhook-service
ENV WEBHOOK_ADDR=:5700
EXPOSE 5700 5701
ENTRYPOINT ["/webhook-service"]
