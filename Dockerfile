# ---- build
FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /conveyor ./cmd/conveyor

# ---- runtime: static binary on a minimal, non-root image
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /conveyor /usr/local/bin/conveyor
EXPOSE 8080 9100
ENTRYPOINT ["conveyor"]
CMD ["server"]
