FROM node:22-alpine

WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev

COPY db ./db
COPY scripts ./scripts
COPY src ./src

ENV NODE_ENV=production
EXPOSE 3001

CMD ["sh", "-c", "npm run migrate && npm start"]
