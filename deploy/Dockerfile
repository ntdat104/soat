FROM golang:1.27-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM alpine:3.22
RUN adduser -D -u 10001 soat && mkdir -p /app/reports && chown -R soat /app
WORKDIR /app
COPY --from=build /out/ /usr/local/bin/
COPY config config
COPY flows flows
COPY schemas schemas
COPY scenarios scenarios
USER soat
CMD ["soat", "serve", "--addr", "0.0.0.0:7788"]
