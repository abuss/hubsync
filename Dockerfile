FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -ldflags=-s -o /hubsync ./cmd/hubsync

FROM scratch
COPY --from=build /hubsync /hubsync
EXPOSE 8384
VOLUME /data
ENTRYPOINT ["/hubsync", "hub", "-config", "/etc/hubsync/hub.yaml"]
