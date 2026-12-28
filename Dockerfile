FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/...

FROM gcr.io/distroless/static-debian12:nonroot AS demo
COPY --from=build /out/demo /demo
ENTRYPOINT ["/demo"]

FROM gcr.io/distroless/static-debian12:nonroot AS rollwatch
COPY --from=build /out/rollwatch /rollwatch
ENTRYPOINT ["/rollwatch"]
