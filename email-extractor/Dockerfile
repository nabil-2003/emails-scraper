FROM node:22-bookworm

WORKDIR /app

ENV NODE_OPTIONS=--dns-result-order=ipv4first

COPY package*.json ./
RUN npm ci --omit=dev
RUN npx playwright install --with-deps chromium

COPY email-extractor ./email-extractor

ENV NODE_ENV=production
EXPOSE 3007

CMD ["node", "email-extractor/src/server.js"]
