FROM golang:1.27-alpine AS build
WORKDIR /src
COPY src/webhook-service/go.mod src/webhook-service/go.sum ./
RUN go mod download
COPY src/webhook-service/ ./
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/webhook-sink ./cmd/webhook-sink

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/webhook-sink /webhook-sink
ENV SINK_ADDR=:5600
EXPOSE 5600
ENTRYPOINT ["/webhook-sink"]
