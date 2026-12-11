FROM golang:1.27.5
WORKDIR /app
COPY . .
RUN touch .env
RUN go build -o main .
RUN useradd -m appuser || echo "User creation failed, using nobody" && chown -R 1000:1000 /app
USER 1000
HEALTHCHECK --interval=30s --timeout=3s CMD curl -f http://localhost:8080/ || exit 1
CMD /app/main
