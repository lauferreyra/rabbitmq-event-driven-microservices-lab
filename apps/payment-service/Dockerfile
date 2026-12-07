FROM node:22-alpine
WORKDIR /app
COPY apps/payment-service/package*.json ./
RUN npm install
COPY apps/payment-service/src ./src
COPY shared/*.js ./src/
CMD ["npm", "start"]
