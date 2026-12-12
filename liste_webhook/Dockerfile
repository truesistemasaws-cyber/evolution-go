FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod ./
COPY . ./
RUN CGO_ENABLED=0 go test ./... && CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /liste_webhook .

FROM alpine:3.20
RUN adduser -D -H -u 10001 app
USER app
COPY --from=build /liste_webhook /liste_webhook
EXPOSE 8080
ENTRYPOINT ["/liste_webhook"]
