FROM node:22-alpine

WORKDIR /app

COPY package*.json ./
RUN npm ci --omit=dev

COPY search-planner ./search-planner

ENV NODE_ENV=production
EXPOSE 3003

CMD ["node", "search-planner/src/server.js"]
