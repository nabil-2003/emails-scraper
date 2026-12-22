FROM node:22-bookworm
WORKDIR /app
COPY package*.json ./
RUN npm ci --omit=dev
COPY coverage-engine ./coverage-engine
ENV NODE_ENV=production
EXPOSE 3005
CMD ["node","coverage-engine/src/server.js"]
