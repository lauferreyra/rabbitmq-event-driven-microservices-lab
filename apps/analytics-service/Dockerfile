FROM node:22-alpine
WORKDIR /app
COPY apps/analytics-service/package*.json ./
RUN npm install
COPY apps/analytics-service/src ./src
COPY shared/*.js ./src/
CMD ["npm", "start"]
