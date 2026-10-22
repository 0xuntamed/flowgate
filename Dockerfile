# One build stage, one small runtime image per binary:
#   docker build --target flowgate .
#   docker build --target mockbackend .
FROM golang:1.26.2 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.version=${VERSION}" \
    -o /out/ ./cmd/flowgate ./cmd/mockbackend

FROM gcr.io/distroless/static-debian13:nonroot AS flowgate
COPY --from=build /out/flowgate /flowgate
EXPOSE 8080
ENTRYPOINT ["/flowgate"]
CMD ["serve"]

FROM gcr.io/distroless/static-debian13:nonroot AS mockbackend
COPY --from=build /out/mockbackend /mockbackend
EXPOSE 9000
ENTRYPOINT ["/mockbackend"]
