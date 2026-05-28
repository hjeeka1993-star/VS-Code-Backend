# Multi-stage build: compile in a Go image, ship a tiny final image.
# (For "when we deploy somewhere" — not needed for local development.)

# --- build stage ---
FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/api ./cmd/api
RUN CGO_ENABLED=0 go build -o /out/worker ./cmd/worker

# --- runtime stage ---
FROM alpine:3.20
COPY --from=build /out/api /usr/local/bin/api
COPY --from=build /out/worker /usr/local/bin/worker
EXPOSE 8000
ENTRYPOINT ["api"]
