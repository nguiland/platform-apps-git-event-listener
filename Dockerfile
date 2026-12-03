FROM golang:1.26.4-alpine3.22 AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN attempt=1; \
    until go mod download; do \
      if [ "$attempt" -ge 3 ]; then \
        echo "go mod download failed after ${attempt} attempts"; \
        exit 1; \
      fi; \
      attempt=$((attempt + 1)); \
      echo "go mod download failed; retrying (attempt ${attempt}/3)"; \
      sleep $((attempt * 5)); \
    done

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o /git-event-listener .

# Distroless Debian 12 static image, non-root variant.
FROM gcr.io/distroless/static-debian12@sha256:afa5c872c891853ca7fcf1f12c3edb23f7eeef36189728842dd51042ff57f7ab

COPY --from=builder /git-event-listener /git-event-listener

EXPOSE 8080

USER nonroot

ENTRYPOINT ["/git-event-listener"]
