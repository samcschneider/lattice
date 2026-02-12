FROM golang:1.22-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY *.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -o /kafka-bench .

FROM gcr.io/distroless/static-debian12
COPY --from=build /kafka-bench /kafka-bench
ENTRYPOINT ["/kafka-bench"]
