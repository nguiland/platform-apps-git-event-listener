FROM golang:1.26.4-alpine3.22 AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o /git-event-listener .

# Distroless Debian 12 static image, non-root variant.
FROM gcr.io/distroless/static-debian12@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

COPY --from=builder /git-event-listener /git-event-listener

EXPOSE 8080

USER nonroot

ENTRYPOINT ["/git-event-listener"]
