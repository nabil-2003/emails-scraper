FROM node:22-alpine

WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev

COPY db ./db
COPY scripts ./scripts
COPY src ./src
COPY email-extractor/src/doh-resolver.js ./email-extractor/src/doh-resolver.js

ENV NODE_ENV=production
EXPOSE 3001

CMD ["sh", "-c", "npm run migrate && npm start"]
