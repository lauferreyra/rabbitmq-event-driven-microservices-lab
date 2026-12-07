FROM node:22-alpine
WORKDIR /app
COPY apps/order-api/package*.json ./
RUN npm install
COPY apps/order-api/src ./src
COPY shared/*.js ./src/
CMD ["npm", "start"]
