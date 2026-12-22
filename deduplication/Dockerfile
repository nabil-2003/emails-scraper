FROM node:22-bookworm
WORKDIR /app
COPY package*.json ./
RUN npm ci --omit=dev
COPY deduplication ./deduplication
ENV NODE_ENV=production
EXPOSE 3006
CMD ["node","deduplication/src/server.js"]
