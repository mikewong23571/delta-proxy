FROM golang:1.25 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod verify && go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/delta-server ./cmd/delta-server \
 && CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/delta-client ./cmd/delta-client

FROM gcr.io/distroless/static-debian12:nonroot AS server
COPY --from=build /out/delta-server /usr/local/bin/delta-server
ENTRYPOINT ["/usr/local/bin/delta-server"]

FROM gcr.io/distroless/static-debian12:nonroot AS client
COPY --from=build /out/delta-client /usr/local/bin/delta-client
ENTRYPOINT ["/usr/local/bin/delta-client"]
