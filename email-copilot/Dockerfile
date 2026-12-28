FROM node:22-bookworm

WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev

COPY src/country.js ./src/country.js
COPY email-copilot ./email-copilot

ENV NODE_ENV=production
EXPOSE 3009

CMD ["node", "email-copilot/src/server.js"]
