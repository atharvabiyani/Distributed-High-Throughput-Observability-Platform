FROM golang:1.23-alpine AS build
RUN apk add --no-cache git
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /ingestor .

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=build /ingestor /usr/local/bin/ingestor
USER nobody
ENTRYPOINT ["/usr/local/bin/ingestor"]
