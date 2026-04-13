FROM golang:1.25.1-alpine3.22 AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY *.go ./

RUN CGO_ENABLED=0 go build -ldflags="-w -s" -o app .

FROM alpine:3.22.1

WORKDIR /app

COPY --from=builder /app/app .

RUN mkdir -p /app/resources

ENTRYPOINT ["./app"]