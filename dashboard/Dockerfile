FROM node:20-alpine AS builder

WORKDIR /app

COPY package*.json ./
RUN npm ci

COPY . .

ARG VERSION=dev
ARG VITE_API_BASE_URL=http://localhost:8080
ARG VITE_DISPLAY_TIMEZONE=UTC

ENV VITE_API_BASE_URL=$VITE_API_BASE_URL
ENV VITE_DISPLAY_TIMEZONE=$VITE_DISPLAY_TIMEZONE

RUN npm run build

FROM nginx:1.27-alpine

ARG VERSION=dev

LABEL org.opencontainers.image.title="KafkaHook Dashboard" \
      org.opencontainers.image.description="KafkaHook monitoring and configuration UI" \
      org.opencontainers.image.source="https://github.com/kafkahook/kafkahook" \
      org.opencontainers.image.version="${VERSION}"

COPY --from=builder /app/dist /usr/share/nginx/html
COPY nginx.conf /etc/nginx/conf.d/default.conf

EXPOSE 80

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -qO- http://127.0.0.1:80/ >/dev/null || exit 1

CMD ["nginx", "-g", "daemon off;"]
