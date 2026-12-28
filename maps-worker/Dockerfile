FROM node:22-bookworm

WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev
RUN npx playwright install --with-deps chromium

COPY email-extractor/src/doh-resolver.js ./email-extractor/src/doh-resolver.js
COPY maps-worker ./maps-worker

ENV NODE_ENV=production
EXPOSE 3004

CMD ["node", "maps-worker/src/server.js"]
