FROM node:24-alpine AS web
WORKDIR /app
COPY package.json package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY . .
RUN npm test && npm run build

# The server runs TypeScript directly and needs no packages.
FROM node:24-alpine
WORKDIR /app
COPY package.json ./
COPY core core
COPY server server
COPY --from=web /app/web/dist web/dist
USER node
EXPOSE 8080
CMD ["node", "server/main.ts"]
