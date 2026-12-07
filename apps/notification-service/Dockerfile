FROM node:22-alpine
WORKDIR /app
COPY apps/notification-service/package*.json ./
RUN npm install
COPY apps/notification-service/src ./src
COPY shared/*.js ./src/
CMD ["npm", "start"]
