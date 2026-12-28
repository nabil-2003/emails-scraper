FROM node:22-bookworm

WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev

COPY src/country.js ./src/country.js
COPY copilot-scheduler ./copilot-scheduler

ENV NODE_ENV=production
EXPOSE 3008

CMD ["node", "copilot-scheduler/src/server.js"]
