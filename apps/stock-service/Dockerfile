FROM node:22-alpine
WORKDIR /app
COPY apps/stock-service/package*.json ./
RUN npm install
COPY apps/stock-service/src ./src
COPY shared/*.js ./src/
CMD ["npm", "start"]
